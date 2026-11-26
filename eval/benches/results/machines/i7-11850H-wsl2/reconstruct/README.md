# Gate ledger reconstruction (ISS-548, ISS-549, ISS-550)

`reconstruct.py` owns every `"source": "reconstructed"` line of `eval/benches/results/gates.jsonl` (145 lines): the gate.py /
gate_ab.py runs (the 80 ISS-548 lines, plus five ISS-549 found: `tmp/ab-*.txt`, `tmp/gate_iss382*.log`) and the pstat.py,
phase2.py, block.py, mstat.py and custom runs (ISS-549). Live runs (any other `source`) are kept byte for byte; the owned lines
are merged in by ts.
Sources: `../meas-text.tar.xz`, `../tmp-text.tar.xz`, git commits, and quoted commits/items/plans. Per log, the fields a log does
not hold (base/head shas, related commits and items, notes) are data in the script (`GATE_LOGS`, `AB_LOGS`); rows, corpora,
verdict, mode and a `base tree` sha come from the log.
Every log is parsed from its source; nothing is pinned (the archives were rebuilt 2026-11-26 with `*.out` files and the
`iss489-wt` gate logs, and keep each member's original mtime through the path scrub).

Run from the repo root:
- compare (default; exit 1 on a difference): `.venv/bin/python -I eval/benches/results/machines/i7-11850H-wsl2/reconstruct/reconstruct.py`
- rewrite the owned lines: add `--write`
- read a checkout's `build/meas` and `tmp/` instead of the archives: add `--src DIR` (e.g. the main checkout)
