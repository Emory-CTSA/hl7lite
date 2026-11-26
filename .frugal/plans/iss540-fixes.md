# ISS-540 follow-up: Python speed fixes and gate changes (owner 2026-11-26)

Cause analysis: `build/meas/iss540/report.md`. Owner decisions: (1) accept the g100/full-rows cost of change rows on
the high-churn corpus; Python gate rows also run synth_visits and synth_stays; (2) hash each AdtState key once, now;
(3) a and b now; (4) yes; (5) yes.

## A. Python gate rows also on synth_visits and synth_stays (REQ-032)
`eval/benches/gate_ab.py --python` runs synth_churn only; it also runs synth_visits and synth_stays (the corpus sets that
model stable stays), each reported as its own rows with the same pass criteria.

## B. AdtState: hash each key once per observation (REQ-079)
`core/parse/adt_state.cpp` (and `core/parse/adt_state.hpp` if the map API changes): compute each key's hash once per
observation and reuse it across find/observe/displace/erase/save/push_undo (heterogeneous lookup with a precomputed
hash, or the existing 128-bit identity). No behaviour change: the ADT corpus pins (`[adt_corpus]`) stay identical.
Instruction screen on the ADT rows: Session.add instructions drop; no row above +0.2%.

## C. Python batch buffers in one call; benchmark touch skips empty batches (REQ-032)
(a) `bindings/python/src/bindings.cpp`: one call per batch returning every column's (validity, offsets, data) views;
`bindings/python/hl7core/records.py` uses it; `eval/benches/run_bench.py` `_make_hl7core_py.touch` uses it.
(b) `touch` skips batches with zero rows, matching the C++ runner (`eval/benches/runners/hl7core/hl7core_runner.cpp`
`batch_bytes`/`column_bytes`; change the C++ side too if it touches empty batches, so both do equal work).
Tests: bindings test for the new call (same buffers as the per-column views); bench test that an empty batch is skipped.

## D. Fresh batch buffers opened to pooled capacity (ISS-300 follow-up)
`core/parse/records/batch_runs.cpp` (open_col/zero_grow) and `core/parse/records/batch_pool.cpp`: a fresh batch's runs
open to the pooled capacity as before 6e97056; later calls keep right-sized runs. Kept only if, in the final exclusive
timing run, g1 cycles recover and vitals new g1 instructions keep 6e97056's -2%.

## E. Speed gates count cycles as well as instructions (DES-053)
`eval/perf/gate.py` / `eval/perf/gate_base.py` / `eval/perf/pstat.py`: the instruction screen also reports cycles
(perf stat cycles:u) and fails a row whose cycles rise beyond its noise band even when instructions do not.
Tests in `eval/tests/python/test_tools_gate.py`.

## Final timing (lead, exclusive, quiet machine)
gate_ab --python (all three corpora) and the ADT rows, HEAD-before-fixes vs after; D kept or dropped on its result.

## Trace map
- ISS-540 (part_of ISS-391) > A, B, C, D, E (one parent each: ISS-540)
- A, C serve REQ-032; B serves REQ-079; E serves DES-053
