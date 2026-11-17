"""gate.py keep|reg|switch BASE_RUNNER HEAD_RUNNER [--target ROW ...] [--max N] [--core N]: one speed gate (DES-053).

    .venv/bin/python tools/gate.py keep build/cmp/SHA/build/bench/runners/hl7core/hl7core_runner \\
        build/release/bench/runners/hl7core/hl7core_runner --target "new g1"
    .venv/bin/python tools/gate.py reg --base-sha SHA build/release/bench/runners/hl7core/hl7core_runner

ISS-376: --base-sha SHA replaces BASE_RUNNER: tools/gate_base.py base_tree builds (once, then reuses) build/cmp/SHA/build.
The gate holds build/meas/timing.lock EXCLUSIVE around its timed part (no external flock: it would deadlock); builds take it
shared through tools/build.sh. Both runners are copied to equal-length temp paths before timing and deleted after.

Procedure (DES-053):
 0. keep / reg: tools/symhash.sh over both trees' release libraries (core/*.a) and runner objects; identical -> PASS, no timing.
 1. Screen (keep / reg): one `perf stat` instructions:u + cycles:u run per row and side (tools/pstat.py stat). keep: every
    target row's instructions must fall; reg (a correctness item): no row's instructions may rise more than REG_INSTR.
    A screen failure is FAIL without cycle pairs. The screen run is the first A/B pair.
 2. Cycles: A/B pairs interleaved (order alternating), pinned to pin_core, one thread, --budget 0. Per row, from MIN_PAIRS
    pairs on, the row stops once its paired head/base cycles ratios (min..max) lie wholly on one side of its limit (a FAIL needs at least MIN_FAIL_PAIRS); at most
    --max pairs (owner: 5 off the hot path, 9 on it). A row that clearly fails stops the gate. switch: fixed SWITCH_PAIRS
    pairs, decided by the median ratio.
 3. Before every run pair: pstat's instantaneous quiet check of the other allowed CPUs (bounded, printed wait).
Limits (head/base cycles per message): keep: target rows <= KEEP_TARGET, other rows <= NO_ROW; reg: every row <= NO_ROW;
switch (old engine of BASE vs new engine of HEAD, flags from pstat.engines): median <= 1 / SWITCH_MIN (new >= 0.95 x old).
Rows: keep / reg = pstat rows x CORPORA; switch = phase2 rows x CORPORA. Each (corpus, row) runs on a corpus sized so one
base-side pass takes about PASS_S (gate_ab.calibrate_prefix with a cycling writer, ISS-325; no literal message counts).
Exit 0 PASS, 1 FAIL, 2 inconclusive (a row unclear at --max) or noisy (a quiet wait timed out on a row). Synthetic data only.
--rows auto [--changed FILE ...] (ISS-349): time only the rows the changed files reach (tools/rowmap.py); none -> PASS.
frugal: DES-053, ISS-324, ISS-325, ISS-349, ISS-376
"""
import argparse
import os
import shutil
import statistics as st
import subprocess
import sys
import tempfile
from functools import lru_cache
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
for _d in (ROOT / "tools", ROOT / "bench"):  # appended: tools/ and bench/ must not shadow other modules
    if str(_d) not in sys.path:
        sys.path.append(str(_d))
import gate_ab  # noqa: E402  calibrate_prefix, MSG_SEP
import gate_base  # noqa: E402  ISS-376
import rowmap  # noqa: E402  ISS-349
import phase2  # noqa: E402  switch rows, one plain run (msgs/s)
import pstat  # noqa: E402  rows, pin_core, stat (perf), Quiet

SYNTH = ROOT / "bench/data/synth"
CORPORA = phase2.CORPORA
KEEP_TARGET = 0.99  # G-keep: target row cycles -1% (step5-refactor.md)
NO_ROW = 1.005  # G-keep / G-reg: no row +0.5%
REG_INSTR = 1.002  # screen for a correctness item: instructions rise at most 0.2%
SWITCH_MIN = 0.95  # switch gate: new >= 0.95 x old
MIN_PAIRS = 3
MIN_FAIL_PAIRS = 5  # a FAIL needs this many pairs all above the limit (3 gave false FAILs on ~2% noise, REQ-075 timing 2026-11-17)
MAX_PAIRS = 5  # owner N off the hot path; pass --max 9 on it
SWITCH_PAIRS = 9
PASS_S = 0.25  # seconds of one base-side pass per run (ISS-325)
EXIT = {"PASS": 0, "FAIL": 1, "inconclusive": 2, "noisy": 2}


class Row:
    def __init__(self, corpus, name, args, side_args=([], [])):
        self.corpus, self.name, self.args, self.side_args = corpus, name, args, side_args
        self.key = f"{corpus}/{name}"
        self.path = SYNTH / f"{corpus}.hl7"
        self.limit, self.target = NO_ROW, False
        self.instr, self.cycles, self.ratios = ([], []), ([], []), []
        self.decision, self.reason, self.quiet = None, "", None


def make_rows(mode, targets=(), eng=None, log=print):
    """Rows of a mode with their limits and per-side engine flags (eng = pstat.engines of base and head; default: a
    post-5A pair, new engine the default); targets are row names ("new g1": every corpus) or keys ("vitals/new g1").
    keep / reg: old-engine rows only when both runners hold the old engine. switch: base's old engine vs head's new one."""
    eng = eng or ({"new": [], "old": ["--old-session"]},) * 2
    if mode == "switch":
        if eng[0]["old"] is None:
            raise SystemExit("gate: switch needs a BASE runner with the old engine (BedRowBuilder)")
        rows = [Row(c, n, a, (eng[0]["old"], eng[1]["new"])) for c in CORPORA for n, a in phase2.rows()]
    else:
        old = all(e["old"] is not None for e in eng)
        if not old:
            log("old rows skipped: a runner has no old engine (BedRowBuilder)", flush=True)
        rows = [Row(c, n, a, tuple(pstat.side_args(n, [], e) for e in eng)) for c in CORPORA for n, a in pstat.rows(False, old)]
    names = {r.name for r in rows} | {r.key for r in rows}
    bad = [t for t in targets if t not in names]
    if bad:
        raise SystemExit(f"gate: unknown target row(s) {bad}; rows: {sorted({r.name for r in rows})}")
    for r in rows:
        r.target = r.name in targets or r.key in targets
        r.limit = 1 / SWITCH_MIN if mode == "switch" else (KEEP_TARGET if r.target else NO_ROW)
    return rows


def auto_rows(rows, mode, classes):
    """frugal: ISS-349  The rows a change of `classes` (rowmap.classify) can reach: "all" -> every row; Session only -> the
    new-engine rows (switch: all, its rows have no engine tag); python only or nothing -> none (gate_ab --python)."""
    if "all" in classes or (classes and mode == "switch"):
        return list(rows)
    if "session" in classes:
        return [r for r in rows if pstat.engine(r.name) == "new"]
    return []


def screen_ok(mode, row, instr_ratio):
    if mode == "keep":
        return not row.target or instr_ratio < 1.0
    if mode == "reg":
        return instr_ratio <= REG_INSTR
    return True


def decide(ratios, limit, fixed=False):
    """PASS (all ratios <= limit), FAIL (all > limit over at least MIN_FAIL_PAIRS pairs), else None (fixed: the median decides)."""
    if fixed:
        return "PASS" if st.median(ratios) <= limit else "FAIL"
    if max(ratios) <= limit:
        return "PASS"
    if min(ratios) > limit and len(ratios) >= MIN_FAIL_PAIRS:
        return "FAIL"
    return None


def _pair(row, measure, i):
    row.quiet.wait()
    for s in ((0, 1) if i % 2 == 0 else (1, 0)):
        ins, cyc = measure(s, row)
        row.instr[s].append(ins)
        row.cycles[s].append(cyc)
    row.ratios.append(row.cycles[1][-1] / row.cycles[0][-1])


def run_gate(mode, rows, measure, quiet, max_pairs, min_pairs=MIN_PAIRS):
    """measure(side, row) -> (instructions, cycles) per message; quiet() -> a pstat.Quiet-like object per row.
    Sets each row's decision and reason; -> exit code."""
    fixed = mode == "switch"
    for r in rows:
        r.quiet = quiet()
    active = list(rows)
    if not fixed:  # screen = pair 1
        for r in rows:
            _pair(r, measure, 0)
            if not screen_ok(mode, r, r.instr[1][0] / r.instr[0][0]):
                r.decision, r.reason = "FAIL", "screen: instructions"
        if any(r.decision for r in rows):
            for r in rows:
                r.reason = r.reason or "not timed (screen failed)"
            return 1
    stop = None
    for i in range(1 if not fixed else 0, max_pairs):
        for r in active:
            _pair(r, measure, i)
        if fixed or i + 1 < min_pairs:
            continue
        for r in active:
            r.decision = decide(r.ratios, r.limit)
            if r.decision:
                r.reason = f"clear after {i + 1} pairs"
        if any(r.decision == "FAIL" for r in active):
            stop = f"stopped: another row failed after {i + 1} pairs"
            break
        active = [r for r in active if not r.decision]
        if not active:
            break
    for r in rows:
        if r.decision:
            continue
        if fixed:
            r.decision, r.reason = decide(r.ratios, r.limit, fixed=True), f"median of {len(r.ratios)} pairs"
        else:
            r.decision, r.reason = "inconclusive", stop or f"unclear at max {len(r.ratios)} pairs"
    for r in rows:
        if r.quiet.noisy and r.decision in ("PASS", "FAIL"):
            r.decision, r.reason = "noisy", f"{r.reason}; a quiet wait timed out"
    codes = [EXIT[r.decision] for r in rows]
    return 1 if 1 in codes else max(codes)


def table(rows):
    out = ["| row | A instr | B instr | B/A | A cycles (med) | B cycles (med) | B/A min..max (med) | pairs | limit | decision "
           "| busy |", "|---|---|---|---|---|---|---|---|---|---|---|"]
    for r in rows:
        if not r.ratios:
            out.append(f"| {r.key} | | | | | | | 0 | {r.limit:.3f} | {r.decision}: {r.reason} | |")
            continue
        ai, bi = min(r.instr[0]), min(r.instr[1])
        ac, bc = st.median(r.cycles[0]), st.median(r.cycles[1])
        out.append(f"| {r.key}{' (target)' if r.target else ''} | {ai:,.0f} | {bi:,.0f} | {bi / ai:.4f} | {ac:,.0f} | {bc:,.0f} | "
                   f"{min(r.ratios):.3f}..{max(r.ratios):.3f} ({st.median(r.ratios):.3f}) | {len(r.ratios)} | {r.limit:.3f} "
                   f"| {r.decision}: {r.reason} | {r.quiet.share()} |")
    return "\n".join(out)


# ---------------------------------------------------------------- step 0: identical code
def tree_of(runner):
    """The build tree a runner binary was built in (it sits under <tree>/bench/runners/hl7core and the tree holds
    core/libhl7core.a), or None: a copied runner (build/meas/...) has no tree of its own, so its code cannot be compared."""
    r = Path(runner).resolve()
    for p in r.parents:
        if (p / "core" / "libhl7core.a").exists():
            return p if r.is_relative_to(p / "bench" / "runners" / "hl7core") else None
    return None


def code_files(tree):
    return sorted(tree.glob("core/*.a")) + sorted((tree / "bench/runners/hl7core").rglob("*.o"))


def symhash(path):
    return subprocess.run(["bash", str(ROOT / "tools/symhash.sh"), str(path)], capture_output=True, text=True,
                          check=True).stdout


def identical(base, head, hash_fn=symhash):
    """True when both trees' libraries and runner objects have the same per-function code hashes."""
    ta, tb = tree_of(base), tree_of(head)
    if ta is None or tb is None or ta == tb:   # one tree for both sides compares nothing: never "identical"
        return False
    fa, fb = code_files(ta), code_files(tb)
    if not fa or [f.relative_to(ta) for f in fa] != [f.relative_to(tb) for f in fb]:
        return False
    return all(hash_fn(a) == hash_fn(b) for a, b in zip(fa, fb))


# ---------------------------------------------------------------- corpus sizing (ISS-325)
@lru_cache(maxsize=None)
def _records(src):
    with open(src, "r", newline="", encoding="latin-1") as f:
        return tuple(r for r in (x.strip("\r\n") for x in gate_ab.MSG_SEP.split(f.read())) if r)


def write_cycled(src, n, dst):
    """The first n records of src, cycling past its end (a corpus shorter than one PASS_S pass repeats); -> n."""
    recs = _records(str(src))
    k = -(-n // len(recs))
    with open(dst, "w", newline="", encoding="latin-1") as f:
        f.write("\n\n".join((recs * k)[:n]) + "\n")
    return n


def size_rows(rows, rate, tmp, log=print):
    """Per row: rate(row, path) -> base-side msgs/s; writes the row's corpus sized to about PASS_S per pass."""
    for r in rows:
        src = r.path
        n = gate_ab.calibrate_prefix(src, float("inf"), lambda p, r=r: rate(r, p), tmp, PASS_S, write=write_cycled)
        r.path = Path(tmp) / f"{r.corpus}_{r.name.replace(' ', '_')}.hl7"
        write_cycled(src, n, r.path)
        log(f"{r.key}: {n} messages (~{PASS_S} s per pass)", flush=True)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("mode", choices=("keep", "reg", "switch"))
    ap.add_argument("runners", nargs="+", metavar="RUNNER",
                    help="BASE HEAD hl7core_runner (switch: old-engine, new-engine side); with --base-sha: HEAD only")
    ap.add_argument("--base-sha", help="base commit: its reused tree build/cmp/SHA/build supplies the base runner (ISS-376)")
    ap.add_argument("--target", nargs="*", default=[], help="keep: the rows the change targets (name or corpus/name)")
    ap.add_argument("--max", type=int, help=f"max pairs (default {MAX_PAIRS}; switch {SWITCH_PAIRS}); 9 on the hot path")
    ap.add_argument("--rows", choices=("auto",), help="auto: time only the rows the changed files reach (tools/rowmap.py)")
    ap.add_argument("--changed", nargs="*", help="--rows auto: changed files (default: git diff --name-only HEAD)")
    ap.add_argument("--core", help="pinned CPU (default: pstat.pin_core of the allowed CPUs)")
    a = ap.parse_args(argv)
    if a.mode == "keep" and not a.target:
        ap.error("keep needs --target")
    if shutil.which("perf") is None:
        sys.exit("gate: perf not found on PATH")
    if len(a.runners) != (1 if a.base_sha else 2):
        ap.error("give BASE HEAD, or --base-sha SHA with HEAD only")
    if a.base_sha:
        tree = gate_base.base_tree(a.base_sha)
        a.runners = [str(tree / gate_base.RUNNER_REL), *a.runners]
    base, head = (str(Path(p).resolve()) for p in a.runners)
    rows = make_rows(a.mode, a.target, (pstat.engines(base), pstat.engines(head)))
    if a.rows:
        classes, why = rowmap.classify(rowmap.changed_files(a.changed))
        rows = auto_rows(rows, a.mode, classes)
        print(f"rows auto: {len(rows)} rows ({', '.join(sorted({r.name for r in rows})) or 'none'}); {why}", flush=True)
        if not rows:
            print("PASS: no row reaches the change; nothing timed")
            return 0
    if a.mode != "switch" and identical(base, head):
        print("PASS: identical code (symhash of libraries and runner objects); nothing timed")
        return 0
    cpus = os.sched_getaffinity(0)
    core = a.core or str(pstat.pin_core(cpus))
    max_pairs = a.max or (SWITCH_PAIRS if a.mode == "switch" else MAX_PAIRS)
    print(f"{a.mode}: core {core}, busy limit {pstat.busy_limit(cpus):.1f}, pairs {MIN_PAIRS if a.mode != 'switch' else max_pairs}"
          f"..{max_pairs}", flush=True)
    with tempfile.TemporaryDirectory() as td, gate_base.equal_length_copies(base, head) as runners:
        tmp = Path(td)
        out = tmp / "rate.json"
        with gate_base.timing_lock():   # ISS-376: no build runs while timing
            size_rows(rows, lambda r, p: phase2.run(str(runners[0]), core, [*r.args, *r.side_args[0]], p, out), tmp)

            def measure(s, r):
                return pstat.stat(core, str(runners[s]), [*r.args, *r.side_args[s]], r.path, tmp)

            code = run_gate(a.mode, rows, measure, lambda: pstat.Quiet(cpus, core), max_pairs)
    print(table(rows))
    print({0: "PASS", 1: "FAIL", 2: "INCONCLUSIVE (noisy or unclear): rerun on a quiet host or raise --max"}[code])
    return code


if __name__ == "__main__":
    sys.exit(main())
