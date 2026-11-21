# ISS-300: open only the rows a call needs (change to the ISS-273 open-run contract)

Status: design for owner review (planner, 2026-11-21). No code. Serves ISS-300 (deferred), ISS-273 (the contract), DES-050.

## 1. Current behaviour and cost
- `store_rows_impl` (`core/parse/extract.cpp`:880-892): kNoExtras `store_rows` only (`store_message`/`store_lean` never open runs).
  `set_view(b.rows() != 0)`: a call into an empty batch uses the append view (no runs, no row program, DES-050); otherwise
  `open_runs` when batch/epoch (ISS-404)/row count changed, `grow_runs` when the call's rows do not fit; `close_rows`/`end_rows`
  per call (:1048-1053).
- `open_runs` (:771-783) trims, then `RecordBatch::open_run` per run column (`core/parse/records/batch_runs.cpp`:28-57): validity,
  fixed slots (memset), offsets and data resized to capacity. With BatchPool reuse (ISS-237) capacity is the stream's high-water mark.
- `trim_runs` (`batch.hpp`:338-340) -> `discard_open_rows` truncates every column (`batch.cpp`:717-738), not only run columns;
  `Session::take` and `outputs()` trim every output (`session.cpp`:110, :131-133). C ABI readers already use logical lengths.
- g1 ("new g1": take after every message) always takes the append view. ISS-300 attempt 1 (runs on capacity) +2-3.5% cycles;
  attempt 2 (`build/meas/iss300b.patch`, sized to the call) +2.9-3.7% cycles, +2.0-2.6% instructions, fixed cost ~12k instr/msg
  (`open_runs` 5.8%, `open_run` 1.7%, all-column trim 2.6%). Inference: the runs view saves ~9k/msg, so the change wins only if
  the fixed cost falls below ~9k; clearly at <= 3k.
- The C store row (ISS-435) never opens runs (extras column, no row segment -> `store_message`); its cost is the extras write path
  (ISS-438), not this contract.
- Unconfirmed: `col.data.resize(col.data.capacity())` on a DefaultInitAllocator buffer (`batch_runs.cpp`:52) may compile to a loop
  over the whole capacity; check in objdump (step 0).

"Only the rows a call needs": a call storing `nrows` rows from run row `k0` sizes each run column to `base + k0 + nrows`; zero only
newly exposed validity bytes and slots; string data may use capacity unzeroed; trim/discard touch only run columns from `length`
to that end; growth at least 2x the current extent.

## 2. Contract change (C++ internal only; C ABI 8 and Python unchanged)
- `open_run(c, rows)` sizes to `base + rows`; `grow_run(r, rows)` exact (caller doubles); new `run_capacity(c)`; the batch keeps
  `run_cols_` (filled by `open_run`, cleared by trim/discard; copied/moved with `run_token_`); `trim_runs()` cuts only `run_cols_`;
  `discard_runs()` (exception path) keeps the all-column cut. Rewrite the batch.hpp:315-321 contract text.
- Extractor: `set_view(b.rows() != 0 || runs_fit(b, nrows))`; `open_runs(b, nrows)` refreshes `rc_` entries in place; `grow_runs`
  keeps doubling.
- Callers: Session rows byte-identical; C/Python store with HL7C_NO_EXTRAS and a row segment opens runs from the first call on a
  reused batch; extras/`store_message`/lean untouched.
- Edge cases: rejects (store_message, no runs); a throw on the first call (OpenRowsGuard -> discard_runs); outliers (ISS-397: take
  trims before reserve_like); row-metadata kinds (ISS-275/283) through the same open_run; dictionary/partition kinds never run items;
  multi-batch takes O(run columns) per batch; a batch alternated between extractors reopens (token/epoch, unchanged).

## 3. Options
- A (recommended, gated by step 0): sized to the call + run-column trim + in-place open. Removes the three measured fixed costs;
  est. vitals new g1 -3..-6% instructions, mixed/waveform g1 -1..-3%, g100 within noise.
- B: exact per-call runs (no cross-call state; retires ISS-404/ISS-298 machinery). g100 likely fails G-keep (~2.0k/group). Not
  recommended.
- C (fallback): row program over an append sink (no contract change); est. vitals g1 -1..-2%; second instantiation, shared appender
  inlining must stay byte-identical (`eval/perf/symhash.sh`).
Step 0: rebase attempt 2 onto the ISS-402 paths, `perf annotate` new g1 per symbol; if >= ~9k of the 12k is removable, A; else C.

## 4. Build sequence (A)
0 profile; 1 `batch.hpp`/`batch_runs.cpp`/`batch.cpp`; 2 `extract.hpp`/`extract.cpp`; 3 tests; 4 `docs/DESIGN.md` (R1 paragraph).
No hardware-dependent constants (sizes from `nrows` and capacity; 2x growth is the existing policy).

## 5. Tests and gate
- `eval/tests/core/batch_test.cpp` (:765-848): sized open zeroes only `base+rows`; trim leaves non-run columns untouched;
  copy/move/assign with open runs.
- `eval/tests/core/extract_test.cpp`: first call into a pooled empty batch equals append view and extras oracle at g1/g100; a
  throwing ScopeFill is cut back; move-assign reopen (:3610); meta kinds as run columns at g1.
- `eval/tests/core/capi_test.cpp`: HL7C_NO_EXTRAS store with a row segment into a batch with capacity (spans_of pattern ~1122).
- Python `test_canonical.py`/`test_extract.py` green; canons byte-identical; symhash; ASan stage run.
- Gate (`eval/perf/pstat.py`, `eval/perf/gate.py` G-keep): new g1 down on vitals/mixed/waveform; new g100, bed g100 and the
  parse/get/validate/store rows within noise.
- Risks: a third G-keep miss; off-by-one past the sized end (debug assert in `RunCol::mark`); `run_cols_` across copy/move/assign;
  cycles worse than instructions (as attempt 2).

## 6. Trace map
- Served: OBJ-001 > CAP-001 > REQ-068 > ISS-202 > ISS-300 (implements DES-050); ISS-273 (part_of ISS-261 > ISS-234 > ISS-202);
  edge cases ISS-275, ISS-283, ISS-404, ISS-237, ISS-397.
- Proposed (not filed): ISS "Step 0: per-symbol profile of the attempt-2 fixed cost on new g1" (part_of ISS-300); DES "Open-run
  contract v2: runs sized to the call's rows; the batch lists its run columns" (part_of REQ-068); ISS "Append-sink row program
  (fallback C)" (part_of ISS-300), deferred unless step 0 rejects A.

## 7. Owner questions
1. A after the step-0 profile (C as fallback), or C directly with no contract change?
2. Is the estimated g1 gain (-3..-6%) worth a third revision of the ISS-273 contract? Which g1 users matter (C ABI, Python per-message take)?
3. Gate statistic: median of 9 (D7, owner 2026-11-16) or best of 9 as both ISS-300 attempts used?
4. Run-column list as a `RecordBatch` member (records-layer header change) or a per-Column flag (trim stays O(columns))?
5. Doubling growth (g100-neutral) or exact per-call sizing (one resize per column per call)?
6. Rebase attempt 2 (paths moved by ISS-402) or rewrite from this plan?
