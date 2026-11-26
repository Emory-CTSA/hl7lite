"""Step-5 speed gate (ISS-236): two hl7core_runner builds, interleaved run by run, pinned to one core, one thread.

    .venv/bin/python eval/benches/gate_ab.py BASE_RUNNER HEAD_RUNNER [--repeats 9] [--core N] [--corpus mixed vitals waveform]

Prints, per corpus, best of N (median) msgs/s of Session (full-take) and extract-bed (store_unbound 0 and 1, owner rule
2026-11-07) at --group 1 and 100, head/base, and each build's ratio to its own Session. Gate: extract g1/g100 u0
head/Session >= 0.95. Best-of-N resists intermittent host noise; Session base vs head differing by more than ~2% means the
host was busy: rerun. Build a base runner from a commit with `git archive <sha> | tar -x -C build/cmp/<sha>/src` and a
Release configure with -DHL7CORE_BUILD_BENCH=ON. --core defaults to the highest CPU this process may run on
(os.sched_getaffinity), away from core 0's interrupt load.

--python (ISS-246): BASE and HEAD are build trees (the dir holding python/hl7core, e.g. build/release); runs
eval/benches/run_bench.py hl7core-py full-take at group 1 and 100 and full-rows, same pinning, best of N, selecting the package
per side with PYTHONPATH=<tree>/python. Gates: g100 not slower, g1 faster, full-rows within noise. ISS-541: runs every corpus of each set synth_churn, synth_visits and
synth_stays (rows labelled set/corpus, same criteria; HL7CORE_SYNTH_DIR set: that one set). Build a base tree like
the runner above with -DHL7CORE_BUILD_PYTHON=ON.
The full-take g1 row (take() + touch per message, hundreds of us/msg) runs on a corpus prefix of N messages, N derived at
runtime from a measured base-side pass rate so one pass takes about PASS_S seconds; g100 and full-rows keep the whole corpus.
N is printed per corpus (ISS-295).
Before each repeat waits (bounded, printed) for eval/perf/pstat.py's instantaneous quiet check of the other allowed CPUs; each
corpus prints its worst busy share (ISS-323).
--rows auto [--changed FILE ...] (ISS-349): only the rows the changed files reach (eval/perf/rowmap.py); none -> PASS.
ISS-376: the timed part holds build/meas/timing.lock EXCLUSIVE (no external flock; builds use tools/build.sh, shared); both
sides are copied to equal-length temp paths before timing (runner file, or with --python the <tree>/python dir put on
PYTHONPATH) and deleted after. --base-sha SHA: BASE is the reused tree eval/perf/gate_base.py base_tree builds (the python tree
with --python).
ISS-548: every completed run appends one line to eval/benches/results/gates.jsonl (gate_base.record_gate): per row head/base
msgs/s (msgs_ratio); decision and verdict null, since this tool prints numbers and the reader judges them.
frugal: ISS-236, ISS-246, ISS-295, ISS-323, ISS-325, ISS-349, ISS-376, ISS-541, ISS-548
"""
import argparse
import contextlib
import json
import os
import re
import statistics as st
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.append(str(ROOT / "eval" / "perf"))  # appended: eval/perf/ must not shadow other modules
import rowmap  # noqa: E402  frugal: ISS-349
import gate_base  # noqa: E402  frugal: ISS-376
import pstat  # noqa: E402  SYNTH (HL7CORE_SYNTH_DIR)
from pstat import Quiet  # noqa: E402  frugal: ISS-323  derived busy limit, bounded waits
CFG = [(f"session g{g}", ["--task", "full-take", "--group", str(g)]) for g in (1, 100)] + \
      [(f"extract g{g} u{u}", ["--task", "extract", "--extract-bed", "--group", str(g), f"--store-unbound={u}"])
       for g in (1, 100) for u in (0, 1)]
PY_CFG = [("full-take g1", ["--task", "full-take", "--group-size", "1"]),
          ("full-take g100", ["--task", "full-take", "--group-size", "100"]),
          ("full-rows", ["--task", "full-rows"])]


PASS_S = 2.0  # frugal: ISS-295  target seconds of one g1 pass
MSG_SEP = re.compile(r"(?:\r?\n){2,}")  # the record separator of eval/benches/run_bench.py (SPEC.md "Record splitting")


# frugal: ISS-295
def prefix_count(rate, total, target_s=PASS_S):
    """N messages that take about target_s at `rate` msgs/s, within 1..total."""
    return max(1, min(total, round(rate * target_s)))


# frugal: ISS-295
def write_prefix(src, n, dst):
    """Write the first n records of the corpus file src to dst (blank-line separated); -> records written."""
    with open(src, "r", newline="", encoding="latin-1") as f:
        recs = [r.strip("\r\n") for r in MSG_SEP.split(f.read())]
    recs = [r for r in recs if r][:n]
    with open(dst, "w", newline="", encoding="latin-1") as f:
        f.write("\n\n".join(recs) + "\n")
    return len(recs)


def row_rate(row, log=print):
    """frugal: ISS-487  msgs/s of one bench row: msgs_per_s, else messages / seconds (old builds, e.g. f1e5bcf, may lack the
    first); neither -> None after one line (the caller drops the sample)."""
    r = row.get("msgs_per_s")
    if r:
        return r
    if row.get("messages") and row.get("seconds"):
        return row["messages"] / row["seconds"]
    log(f"no msgs_per_s or messages/seconds in the bench row (skipped={row.get('skipped')}, {row.get('skip_reason')}); sample dropped")
    return None


def count_records(src):
    with open(src, "r", newline="", encoding="latin-1") as f:
        return sum(1 for r in MSG_SEP.split(f.read()) if r.strip("\r\n"))


# frugal: ISS-295
def calibrate_prefix(src, total, measure, tmp, target_s=PASS_S, write=write_prefix):
    """N for the g1 row: measure(path) -> msgs/s of one base-side pass over the prefix file `path`. Grows the probe
    prefix (x4 from one message) until a pass takes target_s/8, then N = prefix_count(that rate); a prefix of the
    whole corpus ends the probe. write(src, n, dst) writes the probe (eval/perf/gate.py passes a cycling writer and total =
    inf to size past the corpus, ISS-325)."""
    n, probe = 1, Path(tmp) / "probe.hl7"
    while True:
        n = min(n, total)
        write(src, n, probe)
        rate = measure(probe)
        if n >= total or n / rate >= target_s / 8:
            return prefix_count(rate, total, target_s)
        n *= 4


def auto_cfg(cfg, python, classes):
    """frugal: ISS-349  The rows a change of `classes` (rowmap.classify) can reach: Python mode: every row for any timed
    change; runner mode: "all" -> every row, Session only -> the session rows, python only or nothing -> none."""
    if python:
        return list(cfg) if classes else []
    if "all" in classes:
        return list(cfg)
    # frugal: ISS-435  "extract" (the plan extractor, formerly "all") reaches the Session and extract-bed rows: every row here;
    # "store" and "validate" have no row here
    if "extract" in classes:
        return list(cfg)
    return [c for c in cfg if c[0].startswith("session")] if "session" in classes else []


def corpus_path(name, synth=None):
    """The synthetic corpus file of a corpus name; HL7CORE_SYNTH_DIR selects the set (pstat.SYNTH); synth: another set dir."""
    return (synth or pstat.SYNTH) / f"{name}.hl7"


# frugal: ISS-541
PY_SETS = ("synth_churn", "synth_visits", "synth_stays")  # the synthetic corpus sets of eval/benches/data


def corpus_runs(corpora, python, env=None, data=None):
    """frugal: ISS-541  [(label, path)] the gate runs: runner mode, or HL7CORE_SYNTH_DIR set: each corpus of the one set
    (label = corpus name); --python: each corpus of every set in PY_SETS (label = set/corpus, each its own rows)."""
    env = os.environ if env is None else env
    if not python or env.get("HL7CORE_SYNTH_DIR"):
        return [(c, corpus_path(c)) for c in corpora]
    data = data or ROOT / "eval/benches/data"
    return [(f"{s}/{c}", corpus_path(c, data / s)) for s in PY_SETS for c in corpora]


def harness_root(tree):
    """The source tree whose run_bench.py and profiles run with build tree `tree` (--python): the reused base tree's own
    <sha>/src (gate_base.base_tree), else this checkout. An older package rejects a newer tree's site profile."""
    src = Path(tree).resolve().parent / "src"
    return src if (src / "eval/benches/run_bench.py").exists() else ROOT


def command(a, side, args, corpus, out, root=ROOT):
    """The pinned command for one run of one side (base or head); root: the source tree of that side's harness (--python)."""
    pin = ["taskset", "-c", a.core]
    common = ["--threads", "1", "--corpus", str(corpus), "--budget", "0", "--out", str(out)]
    if a.python:
        return pin + [sys.executable, str(root / "eval/benches/run_bench.py"), "--contestants", "hl7core-py", "--no-ledger",
                      *args, *common]
    return pin + [str(side), *args, *common]


def run_env(a, side):
    if not a.python:
        return None
    return {**os.environ, "PYTHONPATH": os.pathsep.join(p for p in (str(side / "python"), os.environ.get("PYTHONPATH", "")) if p)}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("paths", nargs="+", metavar="BASE_HEAD", help="BASE HEAD (with --base-sha: HEAD only)")
    ap.add_argument("--base-sha", help="frugal: ISS-376  base commit: BASE = its reused tree build/cmp/SHA/build")
    ap.add_argument("--repeats", type=int, default=9)
    ap.add_argument("--core", default=str(max(os.sched_getaffinity(0))))  # frugal: ISS-246 (derived, not a literal core)
    ap.add_argument("--python", action="store_true", help="BASE/HEAD are hl7core Python build trees (see above)")
    ap.add_argument("--rows", choices=("auto",), help="auto: time only the rows the changed files reach (eval/perf/rowmap.py)")
    ap.add_argument("--changed", nargs="*", help="--rows auto: changed files (default: git diff --name-only HEAD)")
    ap.add_argument("--corpus", nargs="*", default=["mixed", "vitals", "waveform"])
    a = ap.parse_args(argv)
    cfg = PY_CFG if a.python else CFG
    if len(a.paths) != (1 if a.base_sha else 2):
        ap.error("give BASE HEAD, or --base-sha SHA with HEAD only")
    mode = "python" if a.python else "runner"   # frugal: ISS-548  ledger line
    sides = (a.base_sha or gate_base.side_label(a.paths[0]), gate_base.side_label(a.paths[-1]))
    if a.rows:
        classes, why = rowmap.classify(rowmap.changed_files(a.changed))
        cfg = auto_cfg(cfg, a.python, classes)
        print(f"rows auto: {', '.join(n for n, _ in cfg) or 'none'}; {why}", flush=True)
        if not cfg:
            print("PASS: no row reaches the change; nothing timed")
            gate_base.record_gate("gate_ab.py", mode, *sides, [], [], "PASS", note="rows auto: no row reaches the change")
            return 0
    if a.base_sha:
        tree = gate_base.base_tree(a.base_sha, python=a.python)
        a.paths = [str(tree if a.python else tree / gate_base.RUNNER_REL), *a.paths]
    stack = contextlib.ExitStack()  # frugal: ISS-376  equal-length copies and the exclusive timing lock, to the end
    srcs = [Path(p).resolve() for p in a.paths]
    cps = stack.enter_context(gate_base.equal_length_copies(*(p / "python" if a.python else p for p in srcs),
                                                            python=a.python))
    stack.enter_context(gate_base.timing_lock())
    bins = {"base": cps[0].parent if a.python else cps[0], "head": cps[1].parent if a.python else cps[1]}
    roots = {"base": harness_root(srcs[0]), "head": harness_root(srcs[1])}  # frugal: each side runs its own tree's harness
    out = Path(tempfile.mkdtemp()) / "r.json"
    q = Quiet(os.sched_getaffinity(0), a.core)
    print(f"core {a.core}, busy limit {q.limit:.1f} of {len(q.others)} other CPUs", flush=True)
    tmp = tempfile.TemporaryDirectory()  # the g1 prefix files; removed at exit
    done, ledger = [], []   # frugal: ISS-548  corpora with a table, ledger rows
    for c, corpus in corpus_runs(a.corpus, a.python):
        res = {(n, b): [] for n, _ in cfg for b in bins}
        g1 = corpus
        if a.python:  # frugal: ISS-295  g1 on a prefix sized to ~PASS_S s per pass
            def measure(path):
                subprocess.run(command(a, bins["base"], PY_CFG[0][1], path, out, roots["base"]), env=run_env(a, bins["base"]),
                               capture_output=True, check=True)
                return row_rate(json.loads(out.read_text())[0]) or 1.0
            total = count_records(corpus)
            n1 = calibrate_prefix(corpus, total, measure, tmp.name)
            g1 = Path(tmp.name) / f"{c.replace('/', '_')}_g1.hl7"
            write_prefix(corpus, n1, g1)
            print(f"{c}: full-take g1 on the first {n1} of {total} messages", flush=True)
        q.reset()
        for _ in range(a.repeats):
            q.wait()
            for n, args in cfg:
                for b in bins:
                    src = g1 if (a.python and n == PY_CFG[0][0]) else corpus
                    subprocess.run(command(a, bins[b], args, src, out, roots[b]), env=run_env(a, bins[b]),
                                   capture_output=True, check=True)
                    r = row_rate(json.loads(out.read_text())[0])
                    if r is not None:
                        res[(n, b)].append(r)
        if any(not v for v in res.values()):  # frugal: ISS-487  a side without any rate: no table for this corpus
            print(f"{c}: a row has no usable rate on one side; corpus skipped", flush=True)
            continue
        best = {k: max(v) for k, v in res.items()}
        cols = "" if a.python else " base/Session | head/Session |"
        print(f"\n### {c}: best of {a.repeats} (median), msgs/s, busy {q.share()}\n\n| row | base | head | head/base |{cols}\n"
              f"|---|---|---|---|{'' if a.python else '---|---|'}")
        for n, _ in cfg:
            row = (f"| {n} | {best[(n, 'base')]:.0f} ({st.median(res[(n, 'base')]):.0f}) | {best[(n, 'head')]:.0f} "
                   f"({st.median(res[(n, 'head')]):.0f}) | {best[(n, 'head')] / best[(n, 'base')]:.3f} |")
            if not a.python:
                g = n.split()[1]
                sb, sh = best[(f"session {g}", "base")], best[(f"session {g}", "head")]
                row += f" {best[(n, 'base')] / sb:.2f} | {best[(n, 'head')] / sh:.2f} |"
            print(row, flush=True)
            ledger.append({"row": f"{c}/{n}", "decision": None, "msgs_ratio": round(best[(n, 'head')] / best[(n, 'base')], 4),
                           "pairs": a.repeats, "reason": None})
            if not a.python:   # the runner gate's criterion is head/Session (see above)
                ledger[-1]["head_session"] = round(best[(n, 'head')] / sh, 4)
        done.append(c)
    tmp.cleanup()
    stack.close()
    gate_base.record_gate("gate_ab.py", mode, *sides, done, ledger, None)


if __name__ == "__main__":
    main()
