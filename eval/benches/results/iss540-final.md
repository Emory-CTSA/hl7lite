# ISS-540 final timing, owner cut (2026-11-26, 08:40-10:01)

Trees (Release, calibration OFF, opts = build/meas/iss540/opts.cache): HEAD = e954553 (`build/cmp/e954553`), HEAD+D = e954553 +
`build/meas/iss540/iss544.patch` (ISS-544, `build/cmp/e954553-D`, detached worktree src), f1e5bcf = reused tree
(agent-a0113ab7b9760affc `build/cmp/f1e5bcf`). Host i7-11850H, 8 CPUs, WSL2 6.18.33.2; the run had the machine to itself.
Driver `cut.py` (one process, serial); the plan was cut by the owner to: (1) ISS-544 HEAD vs HEAD+D, (2) f1e5bcf vs HEAD gate_ab on synth_visits.
Runs 1 (host suspended mid G-before) and 2 (stopped for the cut) are discarded; their logs are overwritten with a DISCARDED line.
BEFORE (faf244e) vs HEAD and synth_stays were not run (cut).

Idle rule: >= 95% idle over 10 s (/proc/stat) before and after every step; suspend check per step (CLOCK_BOOTTIME - CLOCK_MONOTONIC
growth > 1 s = suspended -> repeat once, then flag). Every step passed both on the first attempt: no repeat, no flag (lowest
sample 97.6%, suspend delta 0.000 s everywhere). gate_ab "busy" (other CPUs' share during runs) reached 16-18% on the vitals
corpora only, below the gate's busy limit; no row is flagged.

Instruments: gate_ab = `eval/benches/gate_ab.py --python` (each side its own run_bench.py harness, best of 9 msgs/s, median in
parentheses); G-D-g1 runs only the full-take g1 row (`gate_g1.py`). A / C = pstat.stat `perf stat instructions:u,cycles:u` per message
on the C++ runner, sides interleaved with the order rotated, 9 runs, instructions best, cycles median (min-max spread). A uses
vitals20 = pstat.continuous_feed (as phase-E block A). P = Python full-take g1 via each tree's own run_bench contestant (`drive.py`,
in-process perf_event_open counts inside the timed loop only, 3 measured passes, G3 prefix sizes), 9 interleaved runs.

## ISS-544 verdict: drop D
Owner criterion: keep D only if g1 cycles recover AND vitals new g1 instructions keep 6e97056's -2%. Both parts fail:
- g1 cycles do not recover: Python full-take g1 cycles HEAD+D/HEAD 0.991-1.006 (all within the run spread; no gain), gate_ab g1 msgs/s
  0.990-1.004; C++ new g1 cycles +0.75..+1.5% (A), vitals new g1 +3.1% (C, HEAD+D spread 2,190). The 6e97056 g1 cycle penalty
  (+4-6.8% in the ISS-540 analysis) no longer shows at HEAD, so D has nothing left to win back.
- vitals new g1 instructions rise with D: +1.18% (plain vitals, C), +1.16% / +1.52% (vitals20 synth_churn / synth_visits, A), i.e. D
  gives back more than half of the -2%. mixed/waveform new g1 +0.8..+1.0%; new g100 rows unchanged (-0.05..-0.15%).

## Remaining gap vs f1e5bcf (synth_visits)
HEAD is faster than f1e5bcf on every row of synth_visits: full-take g100 1.20-1.63x, full-rows 1.21-1.24x, full-take g1 3.4-3.5x.
The g1 ratio includes the harness change (each side runs its own run_bench.py: HEAD's touch skips empty batches and uses
Batch.buffers, ISS-543), so it is not a library-only number. No remaining gap on synth_visits. synth_churn (the original ISS-540
corpus) was not rerun vs f1e5bcf in the cut.

## gate_ab --python

### G-D-g1: base HEAD, head HEAD+D (msgs/s best of 9 (median)); exit 0; idle before/after 97.6%/99.5%, suspend 0.000s

| corpus | row | HEAD | HEAD+D | head/base | busy |
|---|---|---|---|---|---|
| synth_churn/mixed | full-take g1 | 4921 (4876) | 4905 (4838) | 0.997 | 4% run 0% |
| synth_churn/vitals | full-take g1 | 5043 (4936) | 4995 (4951) | 0.990 | 18% run 0% |
| synth_churn/waveform | full-take g1 | 4902 (4851) | 4858 (4825) | 0.991 | 2% run 0% |
| synth_visits/mixed | full-take g1 | 7446 (7358) | 7477 (7360) | 1.004 | 3% run 0% |
| synth_visits/vitals | full-take g1 | 7918 (7722) | 7892 (7855) | 0.997 | 1% run 0% |
| synth_visits/waveform | full-take g1 | 7509 (7433) | 7541 (7434) | 1.004 | 2% run 0% |

### G-f1e5bcf-visits: base f1e5bcf, head HEAD, HL7CORE_SYNTH_DIR = synth_visits (msgs/s best of 9 (median)); exit 0; idle 99.8%/98.7%, suspend 0.000s

| corpus | row | f1e5bcf | HEAD | head/base | busy |
|---|---|---|---|---|---|
| mixed | full-take g1 | 2295 (2272) | 7811 (7711) | 3.404 | 2% run 0% |
| mixed | full-take g100 | 60858 (60043) | 73208 (71964) | 1.203 | 2% run 0% |
| mixed | full-rows | 40681 (39874) | 49910 (49379) | 1.227 | 2% run 0% |
| vitals | full-take g1 | 2324 (2293) | 8112 (8028) | 3.491 | 16% run 0% |
| vitals | full-take g100 | 82975 (82385) | 134909 (134055) | 1.626 | 16% run 0% |
| vitals | full-rows | 48847 (48131) | 60701 (60369) | 1.243 | 16% run 0% |
| waveform | full-take g1 | 2278 (2249) | 7784 (7633) | 3.416 | 2% run 0% |
| waveform | full-take g100 | 56809 (56055) | 77502 (76588) | 1.364 | 2% run 0% |
| waveform | full-rows | 36828 (36481) | 44723 (43975) | 1.214 | 2% run 0% |

## ADT rows, HEAD vs HEAD+D (C++ runner; instr best of 9, cycles median (min-max spread))

### A synth_churn; idle 99.2%/99.6%, suspend 0.000s

| row | HEAD instr | HEAD+D instr | HEAD cycles (spread) | HEAD+D cycles (spread) | D/HEAD instr | D/HEAD cyc | busy |
|---|---|---|---|---|---|---|---|
| vitals20 new g1 | 67,671 | 68,453 | 26,910 (600) | 27,311 (660) | 1.0116 | 1.0149 | 1% run 0% |
| vitals20 new g100 | 40,300 | 40,278 | 16,793 (638) | 17,121 (472) | 0.9995 | 1.0195 | 13% run 0% |
| mixed new g1 | 86,774 | 87,534 | 34,524 (586) | 34,870 (1,104) | 1.0088 | 1.0100 | 2% run 0% |
| mixed new g100 | 60,255 | 60,189 | 25,313 (378) | 25,298 (644) | 0.9989 | 0.9994 | 2% run 0% |

### A synth_visits; idle 99.8%/99.7%, suspend 0.000s

| row | HEAD instr | HEAD+D instr | HEAD cycles (spread) | HEAD+D cycles (spread) | D/HEAD instr | D/HEAD cyc | busy |
|---|---|---|---|---|---|---|---|
| vitals20 new g1 | 53,656 | 54,472 | 20,403 (350) | 20,611 (331) | 1.0152 | 1.0102 | 1% run 0% |
| vitals20 new g100 | 27,897 | 27,877 | 11,191 (234) | 11,165 (203) | 0.9993 | 0.9977 | 1% run 0% |
| mixed new g1 | 73,172 | 73,929 | 28,473 (350) | 28,686 (354) | 1.0104 | 1.0075 | 1% run 0% |
| mixed new g100 | 47,969 | 47,897 | 19,406 (161) | 19,317 (289) | 0.9985 | 0.9954 | 1% run 0% |

## ISS-544: Python full-take g1, per message inside the timed loop (P-g1; idle 99.7%/99.8%, suspend 0.000s)

| row | HEAD instr | HEAD+D instr | HEAD cycles (spread) | HEAD+D cycles (spread) | D/HEAD instr | D/HEAD cyc | HEAD msgs/s | HEAD+D msgs/s | busy |
|---|---|---|---|---|---|---|---|---|---|
| synth_churn/mixed | 1,305,884 | 1,310,112 | 479,408 (5,967) | 482,472 (8,449) | 1.0032 | 1.0064 | 5,073 | 5,079 | 1% run 0% |
| synth_churn/vitals | 1,301,546 | 1,301,221 | 470,577 (9,600) | 471,026 (6,120) | 0.9998 | 1.0010 | 5,151 | 5,130 | 1% run 0% |
| synth_churn/waveform | 1,325,279 | 1,327,832 | 486,437 (41,168) | 488,419 (8,695) | 1.0019 | 1.0041 | 4,971 | 4,961 | 2% run 0% |
| synth_visits/mixed | 860,714 | 861,721 | 311,596 (9,474) | 313,122 (5,882) | 1.0012 | 1.0049 | 7,782 | 7,768 | 1% run 0% |
| synth_visits/vitals | 843,896 | 844,445 | 301,256 (14,436) | 298,651 (4,432) | 1.0007 | 0.9914 | 8,132 | 8,138 | 1% run 0% |
| synth_visits/waveform | 867,449 | 870,191 | 312,682 (4,036) | 314,110 (2,617) | 1.0032 | 1.0046 | 7,834 | 7,767 | 4% run 0% |

## ISS-544: C++ gate rows on the plain synth_churn corpora (C-g1; idle 99.7%/99.8%, suspend 0.000s)

| row | HEAD instr | HEAD+D instr | HEAD cycles (spread) | HEAD+D cycles (spread) | D/HEAD instr | D/HEAD cyc | busy |
|---|---|---|---|---|---|---|---|
| vitals new g1 | 69,194 | 70,010 | 27,148 (558) | 27,997 (2,190) | 1.0118 | 1.0313 | 1% run 0% |
| vitals new g100 | 42,133 | 42,110 | 17,531 (507) | 17,788 (709) | 0.9994 | 1.0147 | 1% run 0% |
| mixed new g1 | 86,774 | 87,527 | 34,479 (989) | 34,863 (842) | 1.0087 | 1.0112 | 2% run 0% |
| mixed new g100 | 60,256 | 60,183 | 25,456 (793) | 25,362 (702) | 0.9988 | 0.9963 | 1% run 0% |
| waveform new g1 | 102,627 | 103,418 | 40,009 (306) | 39,957 (709) | 1.0077 | 0.9987 | 1% run 0% |
| waveform new g100 | 75,701 | 75,670 | 31,237 (497) | 31,395 (1,744) | 0.9996 | 1.0051 | 1% run 0% |

## Files
`cut.py` (driver), `gate_g1.py` (gate_ab g1-only wrapper), `drive.py` (copy of build/meas/iss540/drive.py), `build.py` (trees),
`summarize.py` (tables -> `tables.md`), `run/cut.log` (step log with idle and suspend samples), `run/*.json` (every sample, idle
and suspend per attempt), `run/G-*.log` (gate_ab output). `final.py` / `g1.py`: the uncut plan's drivers (not run to completion).
`smoke/`: N=1 smoke runs (not results).
