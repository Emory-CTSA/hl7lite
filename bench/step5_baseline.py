"""Step 5 baseline (ISS-228): runner rows and dispatch_bench, median and min-max over N repeats, one core, one pass.

    .venv/bin/python bench/step5_baseline.py [--core 2] [--repeats 5] [--reps 11] [--corpus bench/data/synth/mixed.hl7 ...]

Release build (cmake --build build/release -j). Prints markdown tables; stderr of the runner gives the rows/msg lines.
frugal: ISS-228
"""
import argparse
import json
import re
import statistics as st
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RUNNER = ROOT / "build/release/bench/runners/hl7core/hl7core_runner"
DISPATCH = ROOT / "build/release/core/hl7core_dispatch_bench"
ROWS = (("full", ["--task", "full"]),
        ("full-take g1", ["--task", "full-take", "--group", "1"]),
        ("full-take g100", ["--task", "full-take", "--group", "100"]),
        # frugal: ISS-229  owner rule 2026-11-07: extract-bed always both store_unbound=1 and =0
        ("extract-bed g1 unbound1", ["--task", "extract", "--extract-bed", "--group", "1", "--store-unbound=1"]),
        ("extract-bed g100 unbound1", ["--task", "extract", "--extract-bed", "--group", "100", "--store-unbound=1"]),
        ("extract-bed g1 unbound0", ["--task", "extract", "--extract-bed", "--group", "1", "--store-unbound=0"]),
        ("extract-bed g100 unbound0", ["--task", "extract", "--extract-bed", "--group", "100", "--store-unbound=0"]))


def spread(v):
    return f"{st.median(v):.0f} ({min(v):.0f}-{max(v):.0f})"


def runner(core, corpus, args, out):
    p = subprocess.run(["taskset", "-c", str(core), str(RUNNER), *args, "--corpus", str(corpus), "--budget", "0", "--out", str(out)],
                       capture_output=True, text=True, check=True)
    r = json.loads(out.read_text())[0]
    rpm = re.search(r"^(?:session|extract-bed): .*rows/msg=([\d.]+)", p.stderr, re.M)
    ex = re.search(r"^extract-bed: .*typed=(\d+) extras=(\d+)", p.stderr, re.M)
    msgs = re.search(r"^extract-bed: .*msgs=(\d+)", p.stderr, re.M)
    epm = f"{int(ex[2]) / int(msgs[1]):.1f}" if ex and msgs and int(msgs[1]) else "-"
    return r["msgs_per_s"], r["p50_us"], rpm[1] if rpm else "-", epm


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--core", type=int, default=2)
    ap.add_argument("--repeats", type=int, default=5)
    ap.add_argument("--reps", type=int, default=11)
    ap.add_argument("--corpus", nargs="*", default=[f"bench/data/synth/{c}.hl7" for c in ("mixed", "vitals", "waveform")])
    a = ap.parse_args()
    with tempfile.TemporaryDirectory() as td:
        out = Path(td) / "r.json"
        for c in a.corpus:
            print(f"\n### {c}: runner, median (min-max) of {a.repeats}\n\n| row | msgs/s | p50 us | rows/msg | extras/msg |\n|---|---|---|---|---|")
            for name, args in ROWS:
                res = [runner(a.core, ROOT / c, args, out) for _ in range(a.repeats)]
                print(f"| {name} | {spread([x[0] for x in res])} | {st.median(x[1] for x in res):.1f} | {res[0][2]} | {res[0][3]} |")
        print(f"\n### dispatch_bench --reps={a.reps}, ns/msg, median (min-max) of {a.repeats}\n\n| corpus | variant | ns/msg |\n|---|---|---|")
        for c in a.corpus:
            runs = []
            for _ in range(a.repeats):
                p = subprocess.run(["taskset", "-c", str(a.core), str(DISPATCH), f"--reps={a.reps}", str(ROOT / c)], capture_output=True, text=True, check=True)
                runs.append({f"{m[1]} {m[2]}": float(m[3]) for m in re.finditer(r"^(\S+)\s+([abc]_\w+)\s+\d+\s+([\d.]+)\s", p.stdout, re.M)})
            for v in runs[0]:
                print(f"| {Path(c).stem} | {v} | {spread([r[v] for r in runs])} |")


if __name__ == "__main__":
    main()
