"""pstat.py A_RUNNER B_RUNNER [reps] [nog1]: perf stat -r reps (instructions:u, cycles:u) per message, A and B interleaved per
row, taskset -c 7, one thread, --budget 0. Rows: new Session g100 / g1, extract-bed g100 u0. Waits for load < 2 before each
row. Corpora: vitals20 (20 x bench/data/synth/vitals.hl7, built in a temp dir), mixed, waveform. Synthetic data only."""
import json, os, subprocess, sys, tempfile, time
from pathlib import Path

A, B = sys.argv[1], sys.argv[2]
N = sys.argv[3] if len(sys.argv) > 3 else "5"
ROOT = Path(__file__).resolve().parent.parent
SYNTH = ROOT / "bench/data/synth"
tmp = Path(tempfile.mkdtemp())
vitals20 = tmp / "vitals20.hl7"
vitals20.write_bytes((SYNTH / "vitals.hl7").read_bytes() * 20)
CORP = {"vitals20": vitals20, "mixed": SYNTH / "mixed.hl7", "waveform": SYNTH / "waveform.hl7"}
CFG = [("new g100", ["--task", "full-take", "--group", "100", "--new-session"]),
       ("new g1", ["--task", "full-take", "--group", "1", "--new-session"]),
       ("bed g100", ["--task", "extract", "--extract-bed", "--group", "100", "--store-unbound=0"])]
if len(sys.argv) > 4 and sys.argv[4] == "nog1":
    CFG = [c for c in CFG if c[0] != "new g1"]


def waitload():
    while os.getloadavg()[0] > 2.0:
        time.sleep(20)


def stat(r, args, corpus):
    st, js = tmp / "s", tmp / "r.json"
    subprocess.run(["taskset", "-c", "7", "perf", "stat", "-r", N, "-x,", "-e", "instructions:u,cycles:u", "-o", str(st), r, *args,
                    "--threads", "1", "--corpus", str(corpus), "--budget", "0", "--out", str(js)], capture_output=True, check=True)
    v = {}
    for ln in st.read_text().splitlines():
        p = ln.split(",")
        if len(p) > 3 and p[0].replace(".", "").isdigit():
            v[p[2].split(":")[0]] = float(p[0])
    n = json.loads(js.read_text())[0]["messages"]
    return v["instructions"] / n, v["cycles"] / n


print(f"load at start: {os.getloadavg()[0]:.2f}", flush=True)
print("| corpus | row | A instr | B instr | B/A | A cycles | B cycles | B/A |\n|---|---|---|---|---|---|---|---|")
for c, path in CORP.items():
    for name, args in CFG:
        waitload()
        ai, ac = stat(A, args, path)
        bi, bc = stat(B, args, path)
        print(f"| {c} | {name} | {ai:,.0f} | {bi:,.0f} | {bi / ai:.3f} | {ac:,.0f} | {bc:,.0f} | {bc / ac:.3f} |", flush=True)
print(f"load at end: {os.getloadavg()[0]:.2f}")
