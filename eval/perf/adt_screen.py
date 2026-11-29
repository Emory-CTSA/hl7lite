"""adt_screen.py BASE_RUNNER HEAD_RUNNER [N]: instruction screen of pstat's extraction rows (CFG) on synth_churn/adt.hl7.

Best of N (default 5), A/B interleaved, pinned core (pstat.pin_core), per message per pass (pstat.stat). The quick screen for
ADT work while iterating (docs/AGENT_PROMPT.md, owner 2026-11-29); the full eval/perf/pstat.py screen runs once at the end.
Synthetic data only.
"""
import os, sys, tempfile
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
import pstat

a, b, n = sys.argv[1], sys.argv[2], int(sys.argv[3]) if len(sys.argv) > 3 else 5
eng = (pstat.engines(a), pstat.engines(b))
core = pstat.pin_core(os.sched_getaffinity(0))
corpus = pstat.SYNTH / "adt.hl7"
print(f"core {core}, corpus {corpus.name}, best of {n}")
print("| row | A instr | B instr | B/A |\n|---|---|---|---|")
with tempfile.TemporaryDirectory() as td:
    tmp = Path(td)
    for name, args in pstat.CFG:
        if pstat.engine(name) == "old":
            continue
        res = ([], [])
        for i in range(n):
            for s in ((0, 1) if i % 2 == 0 else (1, 0)):
                res[s].append(pstat.stat(core, (a, b)[s], pstat.side_args(name, args, eng[s]), corpus, tmp)[0])
        ai, bi = min(res[0]), min(res[1])
        print(f"| {name} | {ai:,.0f} | {bi:,.0f} | {bi / ai:.4f} |", flush=True)
