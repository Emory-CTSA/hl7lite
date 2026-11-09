"""Step-5 speed gate (ISS-236): two hl7core_runner builds, interleaved run by run, pinned to one core, one thread.

    .venv/bin/python bench/gate_ab.py BASE_RUNNER HEAD_RUNNER [--repeats 9] [--core 7] [--corpus mixed vitals waveform]

Prints, per corpus, best of N (median) msgs/s of Session (full-take) and extract-bed (store_unbound 0 and 1, owner rule
2026-11-07) at --group 1 and 100, head/base, and each build's ratio to its own Session. Gate: extract g1/g100 u0
head/Session >= 0.95. Best-of-N resists intermittent host noise; Session base vs head differing by more than ~2% means the
host was busy: rerun. Build a base runner from a commit with `git archive <sha> | tar -x -C build/cmp/<sha>/src` and a
Release configure with -DHL7CORE_BUILD_BENCH=ON.
frugal: ISS-236
"""
import argparse
import json
import os
import statistics as st
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CFG = [(f"session g{g}", ["--task", "full-take", "--group", str(g)]) for g in (1, 100)] + \
      [(f"extract g{g} u{u}", ["--task", "extract", "--extract-bed", "--group", str(g), f"--store-unbound={u}"])
       for g in (1, 100) for u in (0, 1)]


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("base")
    ap.add_argument("head")
    ap.add_argument("--repeats", type=int, default=9)
    ap.add_argument("--core", default="7")
    ap.add_argument("--corpus", nargs="*", default=["mixed", "vitals", "waveform"])
    a = ap.parse_args()
    bins = {"base": Path(a.base).resolve(), "head": Path(a.head).resolve()}
    out = Path(tempfile.mkdtemp()) / "r.json"
    print(f"load at start: {os.getloadavg()[0]:.2f}", flush=True)
    for c in a.corpus:
        corpus = ROOT / f"bench/data/synth/{c}.hl7"
        res = {(n, b): [] for n, _ in CFG for b in bins}
        for _ in range(a.repeats):
            for n, args in CFG:
                for b in bins:
                    subprocess.run(["taskset", "-c", a.core, str(bins[b]), *args, "--threads", "1", "--corpus", str(corpus),
                                    "--budget", "0", "--out", str(out)], capture_output=True, check=True)
                    res[(n, b)].append(json.loads(out.read_text())[0]["msgs_per_s"])
        best = {k: max(v) for k, v in res.items()}
        print(f"\n### {c}: best of {a.repeats} (median), msgs/s\n\n"
              "| row | base | head | head/base | base/Session | head/Session |\n|---|---|---|---|---|---|")
        for n, _ in CFG:
            g = n.split()[1]
            sb, sh = best[(f"session {g}", "base")], best[(f"session {g}", "head")]
            print(f"| {n} | {best[(n, 'base')]:.0f} ({st.median(res[(n, 'base')]):.0f}) | {best[(n, 'head')]:.0f} "
                  f"({st.median(res[(n, 'head')]):.0f}) | {best[(n, 'head')] / best[(n, 'base')]:.3f} | "
                  f"{best[(n, 'base')] / sb:.2f} | {best[(n, 'head')] / sh:.2f} |", flush=True)
    print(f"\nload at end: {os.getloadavg()[0]:.2f}")


if __name__ == "__main__":
    main()
