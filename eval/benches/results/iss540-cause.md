# ISS-540: Python full-take/full-rows slowdown since f1e5bcf (2026-11-25)

Instrument: gate_ab.py --python (G3), synth_churn/mixed; 17 commits measured (all built). In-process instruction counts
(perf_event_open, timed loops only) plus timed pairs (idle >= 95% before/after; one flagged run repeated clean).

| row | G3 head/base | culprit | timed step | instr/msg |
|---|---|---|---|---|
| full-take g1 | 0.905-0.937 | a293b8a | 0.940 | +7.4% (2.573M -> 2.764M) |
| | | 6e97056 | 0.935 | +0.6%; cycles +4-6.8%, L1D misses +18% |
| | | a293b8a..HEAD (not bisected) | 0.975 | +0.9% |
| full-take g100 | 0.926-0.936 | a293b8a | 0.882 | +12.6% (89.8k -> 101.1k) |
| full-rows | 0.843-0.867 | a293b8a | 0.834 | +19.9% (155.7k -> 186.7k) |

f66dd9e..91b02a5 (nanobind) first made all rows 3-5% faster; e006425 won back g100 -4.7%, full-rows -3.4% instructions.
f1e5bcf -> HEAD timed 0.889 / 0.927 / 0.856 (reproduces G3).

Corpus dependence: synth_churn/mixed has 98.8% displacing bed observations. On synth_visits/mixed HEAD is cheaper than
f1e5bcf (g100 0.917x instr, 67,552 vs 61,667 msgs/s; full-rows 0.83x, 51,066 vs 42,536); g1 still +7% (extra columns).

## Root causes
- a293b8a full-rows: change rows (REQ-079) write start + end rows per displacement: 98,780 rows per 50,000 observations
  (was 50,000); 22 -> 25 columns. Records.to_row_dicts 19.1k -> 40.4k instr/msg (~2/3 of +31k); rest Session.add.
- a293b8a Session.add +9.4k instr/msg (C++): ~1/3 AdtState string-keyed hash maps (_Hash_bytes, find, observe/displace/
  erase/save/push_undo); rest change-row writes (put_p2b) and adt_event per PID/PV1 with 10 new columns. At HEAD add is
  +2.7k over f1e5bcf (after c24b787 and e006425).
- a293b8a g1: harness touch() in run_bench.py (_make_hl7core_py.touch) builds up to 3 numpy views per column of every
  batch per message (~19k instr per column); +13 columns (adt_event +10, patient_to_bed +3); adt_event empty in 95% of takes.
- 6e97056 g1: batch_runs.cpp open_col/zero_grow size runs to the call's rows instead of capacity: cycles +6.8%, L1D misses
  171M -> 202M, instructions -0.8%; spread over take/touch (malloc/free, views). Hypothesis: fresh batches grow call by call.

## Proposed fixes
1. g100/full-rows: inherent to change rows on a high-churn corpus; owner acceptance. Question: also gate Python rows on
   synth_visits/synth_stays? Optional: hash each AdtState key once per observation (core/parse/adt_state.cpp).
2. g1 extra columns: (a) one binding call per batch returning all buffers (bindings.cpp, hl7core/records.py, run_bench touch);
   (b) touch skips batches with rows == 0 (check against C++ runner column_bytes); (c) accept.
3. g1 6e97056: patch opening a fresh batch's runs to pooled capacity (batch_runs.cpp open_col, batch_pool.cpp); keep if g1
   cycles recover and vitals new g1 instructions stay -2%. Gate checks should count cycles too.
4. Recheck the 0.975 a293b8a..HEAD g1 step after 3.

Raw data, drivers, profiles: this directory (copied from the agent worktree).
