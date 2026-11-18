"""Pre-refactor throughput baseline (ISS-296, ISS-228): C++ runner, C ABI glue (cffi, nanobind) and hl7core-py rows at groups
1/8/64/512 (the C++ rows also 100), one pinned core, one thread, one pass per process, best and median of N, plus dispatch_bench.

    .venv/bin/python eval/benches/step5_baseline.py [--repeats 5] [--core N] [--note TEXT] [--ledger PATH]
        [--g1-messages CORPUS=N ...] [--reps 11] [--corpus eval/benches/data/synth/mixed.hl7 ...]

Release build (cmake --build build/release -j) and the glue (cmake --build build/glue). Cells: C++ full-take and extract-bed
(store_unbound 0 and 1); hl7core-cffi and hl7core-nb full-take; hl7core-py full-take and full-rows. Every row of every repeat is
appended to --ledger (default eval/benches/results/ledger.jsonl; a phi_* name is refused) with --note as corpus_note. The g1 rows of the
Python and C ABI cells run on a corpus prefix of N messages (gate_ab.calibrate_prefix on hl7core-py full-take, once per corpus,
printed as g1-messages); replay it after the refactor with --g1-messages CORPUS=N (CORPUS = the file stem). --core defaults to
the highest CPU this process may run on (os.sched_getaffinity), away from core 0's interrupt load.
frugal: ISS-296
"""
import argparse
import json
import os
import re
import statistics as st
import subprocess
import sys
import tempfile
from collections import namedtuple
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(ROOT / "eval" / "benches"))
import gate_ab  # noqa: E402
import run_bench  # noqa: E402

RUNNER = ROOT / "build/release/eval/benches/runners/hl7core/hl7core_runner"
DISPATCH = ROOT / "build/release/core/hl7core_dispatch_bench"
PYTHONPATH_TREE = ROOT / "build/release"  # holds python/hl7core, as gate_ab.run_env expects
CPP_EXTRA_GROUP = 100  # the C++ rows also at the batch group of the call modes (ISS-228 g100 counterpart)
Cell = namedtuple("Cell", "contestant task store_unbound group")


# frugal: ISS-296
def plan_cells():
    """The matrix of one corpus: C++ runner full-take and extract-bed u0/u1; glue and hl7core-py full-take; hl7core-py full-rows."""
    cpp_groups = (*run_bench.GROUP_SWEEP, CPP_EXTRA_GROUP)
    cells = [Cell("hl7core", "full-take", None, g) for g in cpp_groups]
    cells += [Cell("hl7core", "extract-bed", u, g) for u in (0, 1) for g in cpp_groups]
    cells += [Cell(c, t, None, g) for c, t in (("hl7core-cffi", "full-take"), ("hl7core-nb", "full-take"),
                                               ("hl7core-py", "full-take"), ("hl7core-py", "full-rows"))
              for g in run_bench.GROUP_SWEEP]
    return cells


def run_cpp(core, cell, label, path, out):
    """One runner pass -> the row relabelled to the ledger identity (task extract-bed + store_unbound, class, stream)."""
    args = ["--task", "full-take"] if cell.task == "full-take" else \
        ["--task", "extract", "--extract-bed", f"--store-unbound={cell.store_unbound}"]
    subprocess.run(["taskset", "-c", str(core), str(RUNNER), *args, "--group", str(cell.group), "--threads", "1",
                    "--corpus", str(path), "--budget", "0", "--out", str(out)], capture_output=True, check=True)
    row = run_bench.clean_row(json.loads(Path(out).read_text())[0])
    row["task"], row["class"] = cell.task, label
    if cell.store_unbound is not None:
        row["store_unbound"] = cell.store_unbound
    row["stream_files"], row["stream_bytes"] = run_bench._identity([path])
    return run_bench.stamp(row, "hl7core")


def py_command(core, contestant, task, group, label, path, out):
    """The pinned run_bench command of one Python or C ABI cell (as gate_ab.command), one thread, one pass."""
    return ["taskset", "-c", str(core), sys.executable, str(ROOT / "eval/benches/run_bench.py"), "--contestants", contestant,
            "--task", task, "--group-size", str(group), "--threads", "1", "--budget", "0", "--min-passes", "1",
            "--no-ledger", "--group", label, str(path), "--out", str(out)]


def run_py(core, cell, label, path, out):
    env = gate_ab.run_env(argparse.Namespace(python=True), PYTHONPATH_TREE)
    subprocess.run(py_command(core, cell.contestant, cell.task, cell.group, label, path, out), env=env,
                   capture_output=True, check=True)
    return json.loads(Path(out).read_text())[0]


def run_cell(core, cell, label, path, g1_path, out):
    if cell.contestant == "hl7core":
        return run_cpp(core, cell, label, path, out)
    return run_py(core, cell, label, g1_path if cell.group == 1 else path, out)


def rate_of(row):
    return None if row.get("skipped") else row["msgs_per_s"]


def table(label, cells, rows, repeats):
    print(f"\n### {label}: best (median) of {repeats}, msgs/s\n\n| contestant | task | u | group | best | median |\n|---|---|---|---|---|---|")
    for c in cells:
        rs = rows[c]
        rates = [x for x in map(rate_of, rs) if x is not None]
        if not rates:
            print(f"| {c.contestant} | {c.task} | {'' if c.store_unbound is None else c.store_unbound} | {c.group} | skipped: "
                  f"{rs[0].get('skip_reason')} {rs[0].get('skip_detail', '')} | |")
            continue
        print(f"| {c.contestant} | {c.task} | {'' if c.store_unbound is None else c.store_unbound} | {c.group} | "
              f"{max(rates):.0f} | {st.median(rates):.0f} |")


def dispatch_table(core, corpora, repeats, reps):
    print(f"\n### dispatch_bench --reps={reps}, ns/msg, median (min-max) of {repeats}\n\n| corpus | variant | ns/msg |\n|---|---|---|")
    for c in corpora:
        runs = []
        for _ in range(repeats):
            p = subprocess.run(["taskset", "-c", str(core), str(DISPATCH), f"--reps={reps}", str(ROOT / c)], capture_output=True, text=True, check=True)
            runs.append({f"{m[1]} {m[2]}": float(m[3]) for m in re.finditer(r"^(\S+)\s+([abc]_\w+)\s+\d+\s+([\d.]+)\s", p.stdout, re.M)})
        for v in runs[0]:
            x = [r[v] for r in runs]
            print(f"| {Path(c).stem} | {v} | {st.median(x):.0f} ({min(x):.0f}-{max(x):.0f}) |")


def parse_g1(items):
    out = {}
    for it in items or []:
        stem, _, n = it.partition("=")
        if not stem or not n.isdigit() or int(n) < 1:
            raise SystemExit(f"--g1-messages: expected CORPUS=N, got {it!r}")
        out[stem] = int(n)
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--core", type=int, default=max(os.sched_getaffinity(0)))
    ap.add_argument("--repeats", type=int, default=5)
    ap.add_argument("--reps", type=int, default=11)
    ap.add_argument("--corpus", nargs="*", default=[f"eval/benches/data/synth/{c}.hl7" for c in ("mixed", "vitals", "waveform")])
    ap.add_argument("--g1-messages", action="append", metavar="CORPUS=N")
    ap.add_argument("--ledger", default=str(run_bench.results_dir() / run_bench.LEDGER_NAME))
    ap.add_argument("--note", default=None)
    a = ap.parse_args(argv)
    if Path(a.ledger).name.startswith("phi_"):
        ap.error("--ledger: a phi_* ledger is for real data; this driver writes synthetic rows only")
    fixed = parse_g1(a.g1_messages)
    ctx = run_bench.ledger_context(argparse.Namespace(ledger=a.ledger))
    cells = plan_cells()
    corpora = [(Path(c).stem, ROOT / c) for c in a.corpus]
    tmp = tempfile.TemporaryDirectory()
    out = Path(tmp.name) / "r.json"
    print(f"load at start: {os.getloadavg()[0]:.2f}; core {a.core}; ledger {a.ledger}", flush=True)
    g1 = {}
    for label, path in corpora:  # one N per corpus, measured on hl7core-py so every layer replays the same prefix
        total = gate_ab.count_records(path)
        n = fixed.get(label) or gate_ab.calibrate_prefix(
            path, total, lambda p: rate_of(run_py(a.core, Cell("hl7core-py", "full-take", None, 1), label, p, out)), tmp.name)
        g1[label] = Path(tmp.name) / f"{label}_g1.hl7"
        gate_ab.write_prefix(path, n, g1[label])
        print(f"g1-messages {label}={n} of {total}", flush=True)
    rows = {(label, c): [] for label, _ in corpora for c in cells}
    for rep in range(a.repeats):
        for label, path in corpora:
            for c in cells:
                row = run_cell(a.core, c, label, path, g1[label], out)
                if a.note:
                    row["corpus_note"] = a.note
                run_bench.append_ledger(ctx, [row])
                rows[(label, c)].append(row)
        print(f"repeat {rep + 1}/{a.repeats} done", flush=True)
    for label, _ in corpora:
        table(label, cells, {c: rows[(label, c)] for c in cells}, a.repeats)
    dispatch_table(a.core, a.corpus, a.repeats, a.reps)
    print(f"\nload at end: {os.getloadavg()[0]:.2f}")
    tmp.cleanup()


if __name__ == "__main__":
    main()
