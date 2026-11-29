"""gate.py keep|reg BASE_RUNNER HEAD_RUNNER [--target ROW ...] [--max N] [--core N]: one speed gate (DES-053).

    .venv/bin/python eval/perf/gate.py keep build/cmp/SHA/build/eval/benches/runners/hl7core/hl7core_runner \\
        build/release/eval/benches/runners/hl7core/hl7core_runner --target "new g1"
    .venv/bin/python eval/perf/gate.py reg --base-sha SHA build/release/eval/benches/runners/hl7core/hl7core_runner

ISS-376: --base-sha SHA replaces BASE_RUNNER: eval/perf/gate_base.py base_tree builds (once, then reuses) build/cmp/SHA/build.
The gate holds build/meas/timing.lock EXCLUSIVE around its timed part (no external flock: it would deadlock); builds take it
shared through tools/build.sh. Both runners are copied to equal-length temp paths before timing and deleted after.

Procedure (DES-053):
 0. keep / reg: eval/perf/symhash.sh over both trees' release libraries (core/*.a) and runner objects; identical -> PASS, no timing.
 1. Screen (keep / reg): one `perf stat` instructions:u + cycles:u run per row and side (eval/perf/pstat.py stat). keep: every
    target row's instructions must fall; reg (a correctness item): no row's instructions may rise more than REG_INSTR.
    A screen failure is FAIL without cycle pairs. The screen run is the first A/B pair.
 2. Cycles: A/B pairs interleaved (order alternating), pinned to pin_core, one thread, --budget 0. Per row, from MIN_PAIRS
    pairs on, the row stops once its paired head/base cycles ratios (min..max) lie wholly on one side of its limit (a FAIL needs at least MIN_FAIL_PAIRS); at most
    --max pairs (owner: 5 off the hot path, 9 on it). A row that clearly fails stops the gate.
 3. Before every run pair: pstat's instantaneous quiet check of the other allowed CPUs (bounded, printed wait).
Limits (head/base cycles per message): keep: target rows <= KEEP_TARGET, other rows <= NO_ROW; reg: every row <= NO_ROW.
Rows: pstat rows x CORPORA. Each (corpus, row) runs on a corpus sized so one
base-side pass takes about PASS_S (gate_ab.calibrate_prefix with a cycling writer, ISS-325; no literal message counts).
 4. ISS-367 in-run quiet: the other CPUs' busy load is also measured during each pair; a pair above pstat.run_limit (one
    CPU) is discarded and retried after a strict quiet wait; more than --max discards make the row `noisy`.
 5. ISS-367 layout: a row about to FAIL or stay inconclusive whose instructions are unchanged (within REG_INSTR) gets the
    layout control: gate_base.layout_band relinks the base with LAYOUT_SEEDS shuffled archive orders and times each
    against the base (MIN_PAIRS pairs, median), band lo..hi includes the shipped order (1.0); cached per host CPU model and
    base tree in build/meas/layout_band.json. Median head/base ratio within lo..hi + (hi - lo) -> `layout`, exit 0.
Exit 0 PASS or layout, 1 FAIL, 2 inconclusive (a row unclear at --max) or noisy (a quiet wait timed out on a row, or too many
pairs discarded for in-run load). Synthetic data only.
--rows auto [--changed FILE ...] (ISS-349): time only the rows the changed files reach (eval/perf/rowmap.py); none -> PASS.
ISS-435: operation rows (parse, get, validate: runner tasks; store: the C ABI store loop, runner --c-store) on pstat.OP_CORPORA
(hl7-2-large, mixed); --rows auto maps files to them (rowmap.CLASS_ROWS). A runner without --c-store skips the store row.
ISS-548: every completed run (PASS without timing too) appends one line to eval/benches/results/gates.jsonl (gate_base.record_gate).
ISS-566: CORPORA also holds stays-mixed and stays-vitals (eval/benches/data/synth_stays, realistic stays; synth_churn is the
worst case), sized and time-shifted like the others; a target name ("new g1") covers them, a key ("stays-vitals/new g1") one row.
frugal: DES-053, ISS-324, ISS-325, ISS-349, ISS-376, ISS-377, ISS-367, ISS-435, ISS-548, ISS-566
"""
import argparse
import json
import os
import shutil
import statistics as st
import subprocess
import sys
import tempfile
import time
from functools import lru_cache
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
for _d in (ROOT / "eval" / "perf", ROOT / "eval" / "benches"):  # appended: eval/perf/ and eval/benches/ must not shadow other modules
    if str(_d) not in sys.path:
        sys.path.append(str(_d))
import gate_ab  # noqa: E402  calibrate_prefix, MSG_SEP
import gate_base  # noqa: E402  ISS-376
import rowmap  # noqa: E402  ISS-349
import pstat  # noqa: E402  rows, pin_core, stat (perf), Quiet

# pstat.synth_path: pstat.SYNTH/<name>.hl7, eval/benches/data/synth_churn (frugal: ISS-377, ISS-518); frugal: ISS-566  the realistic-stays
# rows beside them: stays-<name> -> pstat.STAYS/<name>.hl7 (eval/benches/data/synth_stays), sized and shifted like the others
CORPORA = ("mixed", "vitals", "waveform", "stays-mixed", "stays-vitals")
KEEP_TARGET = 0.99  # G-keep: target row cycles -1% (step5-refactor.md)
NO_ROW = 1.005  # G-keep / G-reg: no row +0.5%
REG_INSTR = 1.002  # screen for a correctness item: instructions rise at most 0.2%
MIN_PAIRS = 3
MIN_FAIL_PAIRS = 5  # a FAIL needs this many pairs all above the limit (3 gave false FAILs on ~2% noise, REQ-075 timing 2026-11-17)
MAX_PAIRS = 5  # owner N off the hot path; pass --max 9 on it
PASS_S = 0.25  # seconds of one base-side pass per run (ISS-325)
EXIT = {"PASS": 0, "FAIL": 1, "inconclusive": 2, "noisy": 2, "layout": 0}
LAYOUT_SEEDS = MIN_PAIRS  # ISS-367: shuffled relinks per layout band = the fewest samples the pair statistics call clear


class Row:
    def __init__(self, corpus, name, args, side_args=([], [])):
        self.corpus, self.name, self.args, self.side_args = corpus, name, args, side_args
        self.key = f"{corpus}/{name}"
        self.path = pstat.synth_path(corpus)   # frugal: HL7CORE_SYNTH_DIR selects the set (pstat.SYNTH); ISS-566: stays-<name> -> pstat.STAYS
        self.limit, self.target = NO_ROW, False
        self.instr, self.cycles, self.ratios = ([], []), ([], []), []
        self.decision, self.reason, self.quiet = None, "", None


def make_rows(mode, targets=(), eng=None, log=print, store=True, skip=()):
    """Rows of a mode with their limits and per-side engine flags (eng = pstat.engines of base and head; default: a
    post-5A pair, new engine the default); targets are row names ("new g1": every corpus) or keys ("vitals/new g1").
    Old-engine rows only when both runners hold the old engine. frugal: ISS-435  Operation rows (pstat.OPS) run on
    pstat.OP_CORPORA; store=False (a runner without --c-store) drops the C ABI store row. frugal: ISS-483  skip: runner tasks
    a runner lacks (pstat.missing_tasks); their rows are dropped with one line each."""
    eng = eng or ({"new": [], "old": ["--old-session"]},) * 2
    old = all(e["old"] is not None for e in eng)
    if not old:
        log("old rows skipped: a runner has no old engine (BedRowBuilder)", flush=True)
    if not store:
        log("store row skipped: a runner has no --c-store", flush=True)
    for t in skip:
        log(f"{t} rows skipped: a runner has no --task {t}", flush=True)
    corpora = [*CORPORA, *(c for c in pstat.OP_CORPORA if c not in CORPORA)]
    rows = [Row(c, n, a, tuple(pstat.side_args(n, [], e) for e in eng)) for c in corpora for n, a in pstat.rows(False, old, store, skip)
            if c in pstat.row_corpora(n, CORPORA)]
    names = {r.name for r in rows} | {r.key for r in rows}
    bad = [t for t in targets if t not in names]
    if bad:
        raise SystemExit(f"gate: unknown target row(s) {bad}; rows: {sorted({r.name for r in rows})}")
    for r in rows:
        r.target = r.name in targets or r.key in targets
        r.limit = KEEP_TARGET if r.target else NO_ROW
    return rows


def auto_rows(rows, mode, classes):
    """frugal: ISS-349, ISS-435  The rows a change of `classes` (rowmap.classify) can reach: "all" -> every row; otherwise the
    union of rowmap.CLASS_ROWS of each class (pstat.kind of the row: new / old / bed / parse / get / validate / store);
    python only or nothing -> none (gate_ab --python)."""
    if "all" in classes:
        return list(rows)
    kinds = set().union(*(rowmap.CLASS_ROWS.get(c, ()) for c in classes))
    return [r for r in rows if pstat.kind(r.name) in kinds]


def screen_ok(mode, row, instr_ratio):
    if mode == "keep":
        return not row.target or instr_ratio < 1.0
    if mode == "reg":
        return instr_ratio <= REG_INSTR
    return True


def decide(ratios, limit):
    """PASS (all ratios <= limit), FAIL (all > limit over at least MIN_FAIL_PAIRS pairs), else None."""
    if max(ratios) <= limit:
        return "PASS"
    if min(ratios) > limit and len(ratios) >= MIN_FAIL_PAIRS:
        return "FAIL"
    return None


def _pair(row, measure, i, retries):
    """One A/B pair (order alternating with i). frugal: ISS-367  A pair whose in-run busy load exceeds the quiet object's
    run limit is discarded and retried after a strict quiet wait; -> False once row.quiet.discarded passes `retries`."""
    q, strict = row.quiet, False
    while True:
        q.wait(strict)
        q.begin()
        got = {s: measure(s, row) for s in ((0, 1) if i % 2 == 0 else (1, 0))}
        if q.end():
            break
        if q.discarded > retries:
            return False
        strict = True
    for s in (0, 1):
        row.instr[s].append(got[s][0])
        row.cycles[s].append(got[s][1])
    row.ratios.append(row.cycles[1][-1] / row.cycles[0][-1])
    return True


def _noisy_pairs(row):
    row.decision, row.reason = "noisy", f"{row.quiet.discarded} pairs discarded (other CPUs busy during the run)"


def instr_equal(row):
    """Instructions unchanged: the head/base ratio of the per-side minima within REG_INSTR either way."""
    q = min(row.instr[1]) / min(row.instr[0])
    return 1 / REG_INSTR <= q <= REG_INSTR


def layout_check(row, band):
    """frugal: ISS-367  A row about to FAIL or stay inconclusive with unchanged instructions: band(row) -> (lo, hi), this
    host's link-order spread of the cycles ratio (gate_base.layout_band), or None. Median pair ratio inside lo..hi + (hi - lo)
    (the band extended by its own width at the top: more seeds widen the tail) -> decision `layout`, True."""
    if band is None or not row.ratios or not instr_equal(row):
        return False
    b = band(row)
    if b is None:
        row.reason += "; no layout band"
        return False
    lo, hi = b
    top, med = hi + (hi - lo), st.median(row.ratios)
    if lo <= med <= top:
        row.decision, row.reason = "layout", (f"instr equal, cycles med {med:.4f} inside layout band {lo:.4f}..{hi:.4f} "
                                              f"(+{hi - lo:.4f} -> {top:.4f}); was {row.decision or 'unclear'}")
        return True
    row.reason += f"; outside layout band {lo:.4f}..{top:.4f}"
    return False


def time_pairs(row, measure, quiet, n):
    """frugal: ISS-367  n kept pairs of a copy of `row` (base side args on both sides: base vs a relink of the base) ->
    median head/base cycles ratio, or None when the pairs cannot run quiet."""
    t = Row(row.corpus, row.name, row.args, (row.side_args[0],) * 2)
    t.path, t.quiet = row.path, quiet
    for i in range(n):
        if not _pair(t, measure, i, n):
            return None
    return st.median(t.ratios)


def run_gate(mode, rows, measure, quiet, max_pairs, min_pairs=MIN_PAIRS, band=None):
    """measure(side, row) -> (instructions, cycles) per message; quiet() -> a pstat.Quiet-like object per row; band(row) ->
    the row's layout band or None (layout_check; None: no layout control). Pairs discarded for in-run load beyond
    max_pairs per row -> `noisy`. Sets each row's decision and reason; -> exit code."""
    for r in rows:
        r.quiet = quiet()
    for r in rows:  # screen = pair 1
        if not _pair(r, measure, 0, max_pairs):
            _noisy_pairs(r)
        elif not screen_ok(mode, r, r.instr[1][0] / r.instr[0][0]):
            r.decision, r.reason = "FAIL", "screen: instructions"
    if any(r.decision == "FAIL" for r in rows):
        for r in rows:
            r.reason = r.reason or "not timed (screen failed)"
        return 1
    active = [r for r in rows if not r.decision]
    stop = None
    for i in range(1, max_pairs):
        for r in active:
            if not _pair(r, measure, i, max_pairs):
                _noisy_pairs(r)
        active = [r for r in active if not r.decision]
        if i + 1 < min_pairs:
            continue
        for r in active:
            r.decision = decide(r.ratios, r.limit)
            if r.decision:
                r.reason = f"clear after {i + 1} pairs"
            if r.decision == "FAIL":
                layout_check(r, band)
        if any(r.decision == "FAIL" for r in active):
            stop = f"stopped: another row failed after {i + 1} pairs"
            break
        active = [r for r in active if not r.decision]
        if not active:
            break
    for r in rows:
        if r.decision:
            continue
        r.decision, r.reason = "inconclusive", stop or f"unclear at max {len(r.ratios)} pairs"
        if not stop:
            layout_check(r, band)
    for r in rows:
        if r.quiet.noisy and r.decision in ("PASS", "FAIL", "layout"):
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


def ledger_rows(rows):
    """frugal: ISS-548  The rows of one gate run for the verdict ledger (gate_base.record_gate)."""
    out = []
    for r in rows:
        timed = bool(r.ratios)
        out.append({"row": r.key, "decision": r.decision,
                    "instr_ratio": round(min(r.instr[1]) / min(r.instr[0]), 4) if timed else None,
                    "cycles_ratio": round(st.median(r.ratios), 4) if timed else None, "pairs": len(r.ratios), "reason": r.reason,
                    **({"target": True} if r.target else {})})  # keep mode: a row the change targets
    return out


# ---------------------------------------------------------------- step 0: identical code
def tree_of(runner):
    """The build tree a runner binary was built in (it sits under <tree>/eval/benches/runners/hl7core and the tree holds
    core/libhl7core.a), or None: a copied runner (build/meas/...) has no tree of its own, so its code cannot be compared."""
    r = Path(runner).resolve()
    for p in r.parents:
        if (p / "core" / "libhl7core.a").exists():
            return p if r.is_relative_to(p / "eval" / "benches" / "runners" / "hl7core") else None
    return None


def code_files(tree):
    # frugal: ISS-435  core/cabi/libhl7core_c.a too: the runner's --c-store row links the C ABI
    return sorted(tree.glob("core/*.a")) + sorted(tree.glob("core/cabi/*.a")) + sorted((tree / "eval/benches/runners/hl7core").rglob("*.o"))


def symhash(path):
    return subprocess.run(["bash", str(ROOT / "eval/perf/symhash.sh"), str(path)], capture_output=True, text=True,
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


@lru_cache(maxsize=None)
def _copy(src, k):
    """frugal: ISS-562  Copy k of src's records as one continuous feed (pstat.continuous_feed: every timestamp moved by k x
    pstat.time_span; pstat.shift_times exits on a message whose MSH-7 it cannot shift)."""
    recs = _records(src)
    if k == 0:
        return recs
    data = "\n\n".join(recs).encode("latin-1")
    return tuple(pstat.shift_times(data, k * pstat.time_span(data)).decode("latin-1").split("\n\n"))


def write_cycled(src, n, dst, shift=True):
    """The first n records of src, cycling past its end (a corpus shorter than one PASS_S pass repeats); -> n.
    frugal: ISS-562  shift: each repeated copy k has its times moved as pstat.continuous_feed moves them, so the ADT stale
    rule (ISS-511) sees one continuous feed, not copies it may skip. shift=False repeats the records unchanged (a generated
    corpus whose MSH-7 has no offset, pstat.REPRO: operation rows only)."""
    recs = _records(str(src))
    k = -(-n // len(recs))
    out = [r for j in range(k) for r in (_copy(str(src), j) if shift else recs)][:n]
    with open(dst, "w", newline="", encoding="latin-1") as f:
        f.write("\n\n".join(out) + "\n")
    return n


def _rate(runner, core, args, corpus, out, clock=time.monotonic):
    """frugal: ISS-377  One plain pinned run (one thread, --budget 0) -> msgs/s. frugal: ISS-435  A reuse row (get, validate:
    the parse is untimed but in every count) -> messages per second of the whole run, so the sized corpus keeps the run, not the
    timed operation alone, at PASS_S (get on hl7-2-large times about 1/1000 of its run)."""
    t0 = clock()
    subprocess.run(["taskset", "-c", core, runner, *args, "--threads", "1", "--corpus", str(corpus),
                    "--budget", "0", "--no-check", "--out", str(out)], capture_output=True, check=True)   # frugal: ISS-388
    rep = json.loads(out.read_text())[0]
    return rep["messages"] / (clock() - t0) if pstat.reuses(args) else rep["msgs_per_s"]


def size_rows(rows, rate, tmp, log=print):
    """Per row: rate(row, path) -> base-side msgs/s; writes the row's corpus sized to about PASS_S per pass."""
    for r in rows:
        src = r.path
        shift = r.corpus not in pstat.REPRO   # frugal: ISS-562  every synth corpus row (ADT / Session ones must be shifted)

        def write(s, n, d, shift=shift):
            return write_cycled(s, n, d, shift)
        n = gate_ab.calibrate_prefix(src, float("inf"), lambda p, r=r: rate(r, p), tmp, PASS_S, write=write)
        r.path = Path(tmp) / f"{r.corpus}_{r.name.replace(' ', '_')}.hl7"
        write_cycled(src, n, r.path, shift)
        log(f"{r.key}: {n} messages (~{PASS_S} s per pass)", flush=True)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("mode", choices=("keep", "reg"))
    ap.add_argument("runners", nargs="+", metavar="RUNNER",
                    help="BASE HEAD hl7core_runner; with --base-sha: HEAD only")
    ap.add_argument("--base-sha", help="base commit: its reused tree build/cmp/SHA/build supplies the base runner (ISS-376)")
    ap.add_argument("--target", nargs="*", default=[], help="keep: the rows the change targets (name or corpus/name)")
    ap.add_argument("--max", type=int, help=f"max pairs (default {MAX_PAIRS}); 9 on the hot path")
    ap.add_argument("--rows", choices=("auto",), help="auto: time only the rows the changed files reach (eval/perf/rowmap.py)")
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
    sides = (a.base_sha or gate_base.side_label(base), gate_base.side_label(head))   # frugal: ISS-548
    if identical(base, head):   # before make_rows: its task probe (ISS-483) runs both runners
        print("PASS: identical code (symhash of libraries and runner objects); nothing timed")
        gate_base.record_gate("gate.py", a.mode, *sides, [], [], "PASS", note="identical code; nothing timed")
        return 0
    rows = make_rows(a.mode, a.target, (pstat.engines(base), pstat.engines(head)), store=all(pstat.has_flag(r) for r in (base, head)),
                     skip=pstat.missing_tasks((base, head)))   # frugal: ISS-483
    if a.rows:
        classes, why = rowmap.classify(rowmap.changed_files(a.changed))
        rows = auto_rows(rows, a.mode, classes)
        print(f"rows auto: {len(rows)} rows ({', '.join(sorted({r.name for r in rows})) or 'none'}); {why}", flush=True)
        if not rows:
            print("PASS: no row reaches the change; nothing timed")
            gate_base.record_gate("gate.py", a.mode, *sides, [], [], "PASS", note="rows auto: no row reaches the change")
            return 0
    cpus = os.sched_getaffinity(0)
    core = a.core or str(pstat.pin_core(cpus))
    max_pairs = a.max or MAX_PAIRS
    print(f"{a.mode}: core {core}, busy limit {pstat.busy_limit(cpus):.1f}, pairs {MIN_PAIRS}"
          f"..{max_pairs}", flush=True)
    with tempfile.TemporaryDirectory() as td, gate_base.equal_length_copies(base, head) as runners:
        tmp = Path(td)
        for r in rows:   # frugal: ISS-435  a generated corpus (hl7-2-large): one message, size_rows cycles it
            if r.corpus in pstat.REPRO:
                r.path = pstat.corpus_file(r.corpus, tmp)
        out = tmp / "rate.json"
        with gate_base.timing_lock():   # ISS-376: no build runs while timing
            size_rows(rows, lambda r, p: _rate(str(runners[0]), core, [*r.args, *r.side_args[0]], p, out), tmp)
            for r in rows:   # frugal: ISS-435  reuse rows: passes so the operation is pstat.OP_SHARE of the run (base side, both sides run it)
                if pstat.reuses(r.args):
                    r.args = pstat.with_passes(r.args, pstat.op_passes(core, str(runners[0]), [*r.args, *r.side_args[0]], r.path, tmp))
                    print(f"{r.key}: {r.args[-1]} passes", flush=True)

            def measure(s, r):
                return pstat.stat(core, str(runners[s]), [*r.args, *r.side_args[s]], r.path, tmp)

            def band(r):  # frugal: ISS-367
                def time_relink(path):
                    return time_pairs(r, lambda s, t: pstat.stat(core, str((runners[0], path)[s]),
                                                                 [*t.args, *t.side_args[0]], t.path, tmp),
                                      pstat.Quiet(cpus, core), MIN_PAIRS)
                tree = tree_of(base)
                if tree is None:
                    print(f"{r.key}: no layout band: the base runner has no build tree", flush=True)
                    return None
                try:
                    return gate_base.layout_band(tree, runners[0], r.key, time_relink, LAYOUT_SEEDS)
                except (gate_base.LayoutUnavailable, subprocess.CalledProcessError) as e:
                    print(f"{r.key}: no layout band: {e}", flush=True)
                    return None

            code = run_gate(a.mode, rows, measure, lambda: pstat.Quiet(cpus, core), max_pairs, band=band)
    print(table(rows))
    lay = any(r.decision == "layout" for r in rows)
    print({0: "PASS (layout rows: slower within this host's link-order spread, instructions unchanged)" if lay else "PASS",
           1: "FAIL", 2: "INCONCLUSIVE (noisy or unclear): rerun on a quiet host or raise --max"}[code])
    gate_base.record_gate("gate.py", a.mode, *sides, sorted({r.corpus for r in rows}), ledger_rows(rows),
                          {0: "PASS", 1: "FAIL", 2: "INCONCLUSIVE"}[code])   # frugal: ISS-548
    return code


if __name__ == "__main__":
    sys.exit(main())
