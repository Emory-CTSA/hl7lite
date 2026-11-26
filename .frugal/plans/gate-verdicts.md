# Gate verdict ledger (owner 2026-11-26)

`gate.py` and `gate_ab.py` print verdicts only; results survive only where a run was saved into build/meas or noted in a commit or
item. Each gate run now appends one JSON line to the tracked `eval/benches/results/gates.jsonl`; past verdicts are reconstructed
from the available history (owner: "reconstruct the gate verdict lines now with the available historic data").

## Format (one line per gate run)
`{"schema":"gate/1","ts","tool":"gate.py"|"gate_ab.py","mode","machine":{cpu_model,cores,os},"base","head","corpora",
"rows":[{"row","decision","instr_ratio","cycles_ratio"|"msgs_ratio","pairs","reason","target" (keep mode: true on a targeted row, else absent)}],"verdict","source":"run"|"reconstructed",
"evidence"}` — `evidence` (reconstructed only): the log path inside the machine archive, a commit sha or an item id.

## Scope
- `eval/perf/gate.py`, `eval/perf/gate_base.py` (shared writer), `eval/benches/gate_ab.py`: append after a completed run
  (not on --help / dry runs / test runs: the path is a module constant tests redirect).
- `eval/tests/python/test_tools_gate.py`: the line is written with the schema fields; tests write to tmp, never the tracked file.
- `eval/benches/results/gates.jsonl` (new, tracked): reconstructed lines first (oldest first), then live runs.
- `docs/TESTING.md`: one line naming the ledger.
- `.frugal/impact.json` if the new file needs classifying.

## Trace map
- CAP-006 > REQ-032 > ISS-548 (feature)

## Extension (owner 2026-11-26, ISS-549)
- gate_ab.py stays numbers-only (verdict null unless a source states one).
- The ledger also holds the other gate tools: `tool` may be `pstat.py` (screens, "best of 9" G-keep runs), `phase2.py`
  (retired 2026-11-18), `block.py` / `mstat.py` (phase-E timing and ADT prototype rounds), `custom` (named in `note`).
  Row fields as the tool reports them (instr, cycles median/spread, msgs/s); verdict only where the source states one.
- Reconstruct those runs from the machine archive (`eval/benches/results/machines/i7-11850H-wsl2/{meas,tmp}-text.tar.xz`,
  or the same files under build/meas and tmp/ while they exist), commits and items; the reconstruction scripts are kept
  (tracked) in `eval/benches/results/machines/i7-11850H-wsl2/reconstruct/`.
- Live writing for pstat.py screens (`eval/perf/pstat.py`) through the same `gate_base.record_gate` writer.
