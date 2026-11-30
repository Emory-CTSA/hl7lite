# Machine: Intel(R) Xeon(R) CPU E3-1230 v5 @ 3.40GHz (lxc-libvirt), from 2026-11-27

Drafted by tools/migrate_setup.sh, reviewed 2026-11-27. Measurements from another machine are not
comparable to this one's except as ratios measured on that machine (see machines/i7-11850H-wsl2/profile.md).

| | |
|---|---|
| CPU | Intel(R) Xeon(R) CPU E3-1230 v5 @ 3.40GHz, 8 CPUs visible (cgroup cpu.max: n/a) |
| Memory | no container limit (libvirt-fuse /proc/meminfo reports 1048576 GiB; real host RAM not visible) |
| OS | Ubuntu 26.04.1 LTS, kernel 6.18.42-production+truenas (lxc-libvirt) |
| Compiler / build | gcc (Ubuntu 15.2.0-16ubuntu1) 15.2.0, cmake version 4.2.3, ninja |
| Python | 3.12.14 (.venv) |
| perf | perf version 7.0.14; perf_event_paranoid 2 |
| Kernel crossovers (ISS-410, `HL7CORE_CALIBRATE=ON` in `build/`) | `kJump=2`, `kLinearMax=2` |
| Timing trees | Release, calibration OFF (the documented defaults) |

## Timing rules used here
- /proc/stat is the host's, not virtualized (only /proc/meminfo is a libvirt fuse mount), so the 10 s idle check sees the whole host's load. On 2026-11-27 the host load average was about 4 to 6 on 8 CPUs, so idle checks can fail here for reasons outside this container. CPU pinning is honoured (`taskset -c 3` sets affinity 3; no cgroup cpu.max).
- instructions:u and cycles:u count here (`perf stat -e instructions:u,cycles:u true` gave 148573 instructions and 248502 cycles on 2026-11-27), so screens and gates can run.
- Speed changes need a cycles check (docs/TESTING.md, ISS-545/546); drivers detect host suspend (BOOTTIME vs MONOTONIC).

## Records from this machine
- `eval/benches/results/ledger.jsonl` rows carry this machine's `machine.cpu_model`; `eval/benches/results/gates.jsonl` lines too.
- Phase E timing, 2026-11-29 (all in `eval/benches/results/`; summary in `docs/history/2026-11-21-phase-e-review-fixes.md`):
  - item gates ISS-415, ISS-436, ISS-416 and the phase D -> E pstat record: `gates.jsonl` lines of 2026-11-29;
  - benchmark run t4: `operations_class_t4.md` and `operations_class_t4_{get_large,validate,get_py,tree}.json` (+ `.equiv.json`);
  - REQ-034: `req034_2026-11-29.json`; REQ-083: `req034_py_2026-11-29_recheck.json`, `req083_2026-11-29_quiet.json`,
    `req083_lab_2026-11-29.md`, `req034_083_2026-11-29.md`;
  - ISS-220 kernel record: `kernel_2026-11-29_v3.jsonl`, `kernel_2026-11-29_v2.jsonl` (tables in `docs/KERNEL_SELECTION.md`).
- Host load observed 2026-11-29: the busy limit for benchmark runs (0.25 x 7 other CPUs = 1.75) was exceeded for most of the
  night (3.0-4.6 busy from outside the container); quiet windows came after 6-30 min of waiting and lasted minutes. Gate pairs
  saw 3-33% busy. Plan timing in short windows and re-run rows whose ratios disagree between runs.
- TODO: archive build/meas and tmp text here before leaving the machine.
