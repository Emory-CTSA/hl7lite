# Machine: i7-11850H laptop (WSL2), phases A-E (to 2026-11-26)

The development and timing host until 2026-11-26. Every measurement, gate and calibration below was taken here; numbers from
another machine are not comparable to them except as ratios measured on that machine.

| | |
|---|---|
| CPU | 11th Gen Intel(R) Core(TM) i7-11850H @ 2.50GHz, 8 logical CPUs visible to WSL2 |
| Memory | 47 GiB visible to WSL2 |
| OS | Linux 6.18.33.2-microsoft-standard-WSL2 (Windows host, WSL2) |
| Compiler / build | gcc 13.3.0 (Ubuntu 24.04), CMake 3.28.3, ninja |
| Python | 3.12.3 (.venv), nanobind 3.x |
| perf | 4.19.84 (no `--control`: in-process perf_event_open counters for timed loops only, ISS-540) |
| Kernel crossovers (ISS-410, `HL7CORE_CALIBRATE=ON` in `build/`) | `kJump=2`, `kLinearMax=0` |
| Timing trees | Release, calibration OFF (the documented defaults) |

## Timing rules used here
- Exclusive runs; CPU >= 95% idle over 10 s from /proc/stat before and after each timed part; a part failing the after-sample is
  repeated once, then flagged.
- Host suspend: from 2026-11-26 drivers compare CLOCK_BOOTTIME and CLOCK_MONOTONIC per part (> 1 s apart: repeat once, then flag).
  The laptop slept during one run (2026-11-26), which is why.
- Speed changes need a cycles check (docs/TESTING.md, ISS-545/546), not instructions alone.
- WSL2 needs `setarch -R` for TSan (vm.mmap_rnd_bits).

## Records from this machine
- `eval/benches/results/ledger.jsonl`: every benchmark row carries `machine.cpu_model` (this CPU) and `cores`/`os`.
- `eval/benches/results/*.md`: summaries, operations rounds t1-t3, phase-E timing (`phase-e-timing.md`), ISS-540 cause and final
  timing (`iss540-cause.md`, `iss540-final.md`), ADT prototype rounds (`adt-prototype.md`), kernel records (`kernel_2026-11-17_*.jsonl`).
- `layout_band.json` (here): gate.py's measured noise bands per (CPU, tree, row) at 2026-11-22; tree keys made repo-relative.
- `meas-text.tar.xz` (here): the text results of `build/meas` (gate and screen logs, mstat/pstat tables, per-item measurement
  directories, prototype variants, `.out` gate outputs, `.dis` disassembly listings), 1121 files; copied
  source trees and any path naming phi/real/emory left out; absolute home paths rewritten (`/home/<user>/src/hl7lite/` ->
  repo-relative) with each file's original mtime kept. File list: `meas-text.files.txt`.
  Extract: `tar -xJf meas-text.tar.xz` (unpacks under `build/meas/`).
- `tmp-text.tar.xz` (here): text results and logs from the repo's untracked `tmp/` (gate_iss382*, gate-after-round, ab-*, timing-e
  drivers and logs, night runs), 196 files, same filters and path rewrite; list `tmp-text.files.txt`.
- `eval/benches/results/gates.jsonl`: gate verdicts; the 145 runs before 2026-11-26 are reconstructed (ISS-548/549/550, `source:
  "reconstructed"`, each with evidence: a `build/meas/...` or `tmp/...` path inside the archives here, a commit or an item).
  `reconstruct/reconstruct.py` regenerates all of them; compare mode prints "ledger: up to date".
- Not kept (regenerable, host-specific): perf/callgrind profiles, corpus copies, relinked and base build trees (`build/cmp`, `build/refs`).
