"""phase2.py RUNNER [repeats] [core]: phase-2 gate (ISS-234), new Session vs old Session in one hl7core_runner build.

Interleaved run by run, pinned to one core, one thread, --budget 0, full-take at --group 100 and 1, corpora mixed / vitals /
waveform (bench/data/synth). Prints msgs/s best, median and spread (max - min) per side and new/old for best and median.
Gate: new >= old within the spread. Waits for load under pstat's derived limit before each repeat. Synthetic data only."""
import json, os, statistics as st, subprocess, sys, tempfile, time
from pathlib import Path

R = str(Path(sys.argv[1]).resolve())
N = int(sys.argv[2]) if len(sys.argv) > 2 else 9
sys.path.insert(0, str(Path(__file__).resolve().parent))
from pstat import load_limit, pin_core  # noqa: E402  derived core and load limit (no hardware literals)

_CPUS = os.sched_getaffinity(0)
CORE = sys.argv[3] if len(sys.argv) > 3 else str(pin_core(_CPUS))
LIMIT = load_limit(_CPUS)
ROOT = Path(__file__).resolve().parent.parent
out = Path(tempfile.mkdtemp()) / "r.json"
SIDES = {"old": [], "new": ["--new-session"]}


def run(args, corpus):
    subprocess.run(["taskset", "-c", CORE, R, "--task", "full-take", *args, "--threads", "1", "--corpus", str(corpus),
                    "--budget", "0", "--out", str(out)], capture_output=True, check=True)
    return json.loads(out.read_text())[0]["msgs_per_s"]


print(f"core {CORE}, load limit {LIMIT:.2f}, load at start: {os.getloadavg()[0]:.2f}", flush=True)
print("| corpus | group | old best / median / spread | new best / median / spread | new/old best | new/old median |\n"
      "|---|---|---|---|---|---|")
for c in ("mixed", "vitals", "waveform"):
    corpus = ROOT / f"bench/data/synth/{c}.hl7"
    for g in ("100", "1"):
        res = {s: [] for s in SIDES}
        for _ in range(N):
            while os.getloadavg()[0] > LIMIT:
                time.sleep(20)
            for s, extra in SIDES.items():
                res[s].append(run(["--group", g, *extra], corpus))
        b = {s: max(v) for s, v in res.items()}
        m = {s: st.median(v) for s, v in res.items()}
        cell = {s: f"{b[s]:.0f} / {m[s]:.0f} / {max(res[s]) - min(res[s]):.0f}" for s in SIDES}
        print(f"| {c} | g{g} | {cell['old']} | {cell['new']} | {b['new'] / b['old']:.3f} | {m['new'] / m['old']:.3f} |",
              flush=True)
print(f"load at end: {os.getloadavg()[0]:.2f}")
