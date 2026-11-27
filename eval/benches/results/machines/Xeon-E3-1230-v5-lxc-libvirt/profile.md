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
- TODO: list result files as they are produced; archive build/meas and tmp text here before leaving the machine.
