# Gate ledger reconstruction (ISS-549)

`reconstruct.py` rebuilds the `"source": "reconstructed"` lines of `eval/benches/results/gates.jsonl` for pstat.py, phase2.py,
block.py, mstat.py and custom runs on this laptop, plus five gate.py / gate_ab.py runs the ISS-548 lines missed (`tmp/ab-*.txt`,
`tmp/gate_iss382*.log`), from `../meas-text.tar.xz`, `../tmp-text.tar.xz`, git commits and quoted items.
Rerun from the repo root: `.venv/bin/python -I eval/benches/results/machines/i7-11850H-wsl2/reconstruct/reconstruct.py` (compare;
exit 1 on a difference), `--write` to rewrite those lines, `--src DIR` to read a checkout's build/meas and tmp/ instead of the archives.
