"""pstat.py A_RUNNER B_RUNNER [repeats] [nog1]: perf stat (instructions:u, cycles:u) per message, two hl7core_runner builds.

Each row runs `perf stat -r 1` repeats times per side, A and B interleaved run by run (order alternating), pinned to the highest
CPU this process may run on, one thread, --budget 0; prints the best (min) and spread (max - min) per side and B/A of the bests.
Rows: new (PlanExtractor) and old (BedRowBuilder) Session full-take g100 / g1, extract-bed g100 u0; nog1 drops the g1 rows.
Waits before each repeat until the 1-minute load is below LOAD_FRACTION of the allowed CPUs. Corpora: vitals20 (20 x
bench/data/synth/vitals.hl7, built in a temp dir), mixed, waveform. Synthetic data only.
frugal: ISS-301
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SYNTH = ROOT / "bench/data/synth"
LOAD_FRACTION = 0.25  # owner D5: busy host = load above a quarter of the allowed CPUs
CFG = [("new g100", ["--task", "full-take", "--group", "100", "--new-session"]),
       ("new g1", ["--task", "full-take", "--group", "1", "--new-session"]),
       ("old g100", ["--task", "full-take", "--group", "100"]),
       ("old g1", ["--task", "full-take", "--group", "1"]),
       ("bed g100", ["--task", "extract", "--extract-bed", "--group", "100", "--store-unbound=0"])]


def pin_core(cpus):
    """Highest allowed CPU, away from core 0's interrupt load."""
    return max(cpus)


def load_limit(cpus):
    return LOAD_FRACTION * len(cpus)


def rows(nog1):
    return [c for c in CFG if not (nog1 and c[0].endswith(" g1"))]


def parse_perf(text):
    """perf stat -x, output -> {event: count}."""
    v = {}
    for ln in text.splitlines():
        p = ln.split(",")
        if len(p) > 3 and p[0].replace(".", "").isdigit():
            v[p[2].split(":")[0]] = float(p[0])
    return v


def best_spread(xs):
    return min(xs), max(xs) - min(xs)


def command(core, runner, args, corpus, st, out):
    return ["taskset", "-c", str(core), "perf", "stat", "-r", "1", "-x,", "-e", "instructions:u,cycles:u", "-o", str(st),
            str(runner), *args, "--threads", "1", "--corpus", str(corpus), "--budget", "0", "--out", str(out)]


def stat(core, runner, args, corpus, tmp):
    st, js = tmp / "s", tmp / "r.json"
    subprocess.run(command(core, runner, args, corpus, st, js), capture_output=True, check=True)
    v = parse_perf(st.read_text())
    n = json.loads(js.read_text())[0]["messages"]
    return v["instructions"] / n, v["cycles"] / n


def waitload(limit):
    while os.getloadavg()[0] > limit:
        time.sleep(20)


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if shutil.which("perf") is None:  # frugal: ISS-301  fail up front, not with exit 127 mid-run
        sys.exit("pstat: perf not found on PATH")
    a, b = argv[0], argv[1]
    n = int(argv[2]) if len(argv) > 2 else 9
    cfg = rows(len(argv) > 3 and argv[3] == "nog1")
    cpus = os.sched_getaffinity(0)
    core, limit = pin_core(cpus), load_limit(cpus)
    print(f"core {core}, load limit {limit:.2f}, load at start {os.getloadavg()[0]:.2f}, best of {n}", flush=True)
    print("| corpus | row | A instr | B instr | B/A | A cycles (spread) | B cycles (spread) | B/A |\n|---|---|---|---|---|---|---|---|")
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        vitals20 = tmp / "vitals20.hl7"
        vitals20.write_bytes((SYNTH / "vitals.hl7").read_bytes() * 20)
        corp = {"vitals20": vitals20, "mixed": SYNTH / "mixed.hl7", "waveform": SYNTH / "waveform.hl7"}
        for c, path in corp.items():
            for name, args in cfg:
                res = ([], [])  # A, B (by side, so A == B also works)
                for i in range(n):
                    waitload(limit)
                    for s in ((0, 1) if i % 2 == 0 else (1, 0)):
                        res[s].append(stat(core, (a, b)[s], args, path, tmp))
                (ai, _), (bi, _) = (best_spread([x[0] for x in r]) for r in res)
                (ac, asp), (bc, bsp) = (best_spread([x[1] for x in r]) for r in res)
                print(f"| {c} | {name} | {ai:,.0f} | {bi:,.0f} | {bi / ai:.3f} | {ac:,.0f} ({asp:,.0f}) | {bc:,.0f} ({bsp:,.0f}) "
                      f"| {bc / ac:.3f} |", flush=True)
    print(f"load at end: {os.getloadavg()[0]:.2f}")


if __name__ == "__main__":
    main()
