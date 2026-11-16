"""phase2.py RUNNER [repeats] [core]: phase-2 gate (ISS-234), new Session vs old Session in one hl7core_runner build.

Interleaved run by run, pinned to one core, one thread, --budget 0, full-take at --group 100 and 1, corpora mixed / vitals /
waveform (bench/data/synth). Prints msgs/s best, median and spread (max - min) per side and new/old for best and median.
Gate: new >= old within the spread. Before each repeat waits (bounded, printed) for pstat's instantaneous quiet check of the
other allowed CPUs (ISS-323); each row prints its worst busy share. Synthetic data only. RUNNER must hold both engines
(pstat.engines: a pre-flip runner such as build/meas/hl7core_runner_preflip, or one with --old-session); else exit with a
note. Importable: CORPORA, GROUPS and rows() are the switch-gate rows of tools/gate.py (DES-053); nothing runs at import.
frugal: ISS-323"""
import json
import os
import statistics as st
import subprocess
import sys
import tempfile
from pathlib import Path

if str(Path(__file__).resolve().parent) not in sys.path:  # appended: tools/ must not shadow other modules
    sys.path.append(str(Path(__file__).resolve().parent))
from pstat import Quiet, engines, pin_core  # noqa: E402  derived core and busy limit (no hardware literals)

ROOT = Path(__file__).resolve().parent.parent
CORPORA = ("mixed", "vitals", "waveform")  # bench/data/synth/<name>.hl7
GROUPS = ("100", "1")


def rows():
    """(name, runner args) per group, full-take; a side appends its engine flags (pstat.engines)."""
    return [(f"full-take g{g}", ["--task", "full-take", "--group", g]) for g in GROUPS]


def run(runner, core, args, corpus, out):
    subprocess.run(["taskset", "-c", core, runner, *args, "--threads", "1", "--corpus", str(corpus),
                    "--budget", "0", "--out", str(out)], capture_output=True, check=True)
    return json.loads(out.read_text())[0]["msgs_per_s"]


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    runner = str(Path(argv[0]).resolve())
    n = int(argv[1]) if len(argv) > 1 else 9
    cpus = os.sched_getaffinity(0)
    core = argv[2] if len(argv) > 2 else str(pin_core(cpus))
    q = Quiet(cpus, core)
    eng = engines(runner)
    if eng["old"] is None:
        sys.exit("phase2: the runner has no old engine (BedRowBuilder); pass a two-engine runner, e.g. "
                 "build/meas/hl7core_runner_preflip")
    sides = {"old": eng["old"], "new": eng["new"]}
    out = Path(tempfile.mkdtemp()) / "r.json"
    print(f"core {core}, busy limit {q.limit:.1f} of {len(q.others)} other CPUs", flush=True)
    print("| corpus | group | old best / median / spread | new best / median / spread | new/old best | new/old median | busy |\n"
          "|---|---|---|---|---|---|---|")
    for c in CORPORA:
        corpus = ROOT / f"bench/data/synth/{c}.hl7"
        for name, args in rows():
            res = {s: [] for s in sides}
            q.reset()
            for _ in range(n):
                q.wait()
                for s, extra in sides.items():
                    res[s].append(run(runner, core, [*args, *extra], corpus, out))
            b = {s: max(v) for s, v in res.items()}
            m = {s: st.median(v) for s, v in res.items()}
            cell = {s: f"{b[s]:.0f} / {m[s]:.0f} / {max(res[s]) - min(res[s]):.0f}" for s in sides}
            print(f"| {c} | {name.split()[1]} | {cell['old']} | {cell['new']} | {b['new'] / b['old']:.3f} | "
                  f"{m['new'] / m['old']:.3f} | {q.share()} |", flush=True)


if __name__ == "__main__":
    main()
