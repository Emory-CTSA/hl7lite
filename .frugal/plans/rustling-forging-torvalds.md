# Plan: comparable benchmarks (equal-work tasks for every contestant) and a streaming-latency view

## Context
P0-P4, P6, P6b of the performance plan are done (C++ `full` instr/byte vitals 138.6 -> 70.7, waveform 59 -> 19; hl7core-py
tokenize/extract now use hc.scan). The owner requires comparable benchmarks: today the contestants do different work
(hl7lite `full` = row dicts, hl7core `full` = columnar sizes-sink; hl7core tokenize/extract grouped 512 messages per call,
others per message; error definitions differ; ledger `full`/`tokenize` rows for hl7core-py mix old and new semantics).
Also: a 512-message grouped call adds latency in real-time streaming when the arrival rate is low.
Owner decisions: equal-work `full` implemented by ALL contestants (python-hl7, hl7apy, Go, Rust, Java HAPI, hl7lite versions,
hl7core-py, C++ hl7core); per-message calls are the primary numbers (group=1, per-message p50/p99) plus a group-size sweep
(1/8/64/512); the binding API never requires grouping. P5 (encoded columns, ABI 6) deferred until the new numbers are in.

## Part 0: structural speedups of `full` first (fusion study 2026-10-29; callgrind on HEAD 11f46f8; gains are ESTIMATES, no prototypes built)
Vitals `add` = 5,499 instr/row (67 instr/byte); per row: per-row appends 1,405, OBR-constant `Bulk` copies 800, time() 766, oru
walk/row setup 1,127, OBX-3 two lookups 483, parse 335. Format-neutral changes (byte-identical output, no ABI), in order:
- F1 doubling-memcpy `repeat()` + vectorized offsets fill in batch.cpp (est. -9.3 instr/byte vitals)
- F2 fixed-width timestamp fast path + O(1) fold-window cache in TimeResolver (still resets exactly as now; skipping the resolver is NOT
  equivalent) (-8.1); needs tests for explicit offsets inside fold windows and sticky state, differential against parse_reference
- F3 exact per-OBR reserve (row count already known from obx_rows_) + unchecked per-column writers (transposed writes) (-17.7; medium risk;
  fuzz old path vs new; debug check_rows kept)
- F4 one OBX-3 lookup per OBX (cache pointer in ObxRow, flat table, cheap hash) (-5.1)
- F5 trusted channel name validated once at cache insert, per-segment "has repetition" flag (first_rep free), inline segment tags, no ObxRow copy
  for non-waveform kinds (-5.5)
- F6 alarm: cache the dispatch result and lift header columns to message level; ADT: text-keyed recipe cache; waveform: list grow without zero-fill
Expected `perf_stage` (instr/byte): vitals 70 -> ~24, lab 73 -> ~25, alarm 62 -> ~25, adt 31 -> ~15, waveform 19 -> ~14.
Deferred (small after F1-F3, ABI 6 + re-pin): dictionary columns, run-end columns, projection pruning, string-view columns (no gain: values are inline).
Pins to add with F2/F3/F5: report counters (fold_second, gap_shifted, numbers.*, errors.shape) and edge-text cases (the hash pin does not
see them; the synthetic corpora use -0500 only, so they never land in a fold window).

## Task definitions (docs: bench/SPEC.md rewritten; each task states input, work, output, error definition)
- `tokenize`: parse each record into segments/fields; output = (segments, fields) counts. No value conversion.
- `extract`: tokenize + read PID, PV1, OBR and every OBX-5 (numeric text -> number); output = (segments, OBX, numeric values, sum of numeric values).
- `records` (new equal-work "full" definition, ISS tbd): per message {control_id, MSH-7 as epoch ns, PV1-3 raw bed text, PID-3 first component}
  and per OBX {OBX-3 text, OBX-4, value (double if the text is a number, else the string), OBX-6, OBX-11, OBX-14 as epoch ns}; epoch ns
  computed with a small shared calendar routine from the timestamp's own offset (corpus timestamps carry offsets; offset-less -> UTC),
  no profile/tz database; output = (messages, rows, sum of numeric values, sum of epoch ns, sum of string lengths) checksum, compared
  across contestants on the same corpus file (any mismatch = the row is marked not comparable, never hidden). Error = message the library
  fails to parse or whose required MSH fields (MSH-7, MSH-10, MSH-12) are missing; counted per message, for all contestants.
- hl7core-specific tasks stay but are labelled non-comparable: `full` (typed bed rows, columnar) and `full-rows` (row dicts); hl7lite `full-rows`.
All tasks: timed region excludes file read and equivalence counting; calls are per message (group=1) unless a sweep row says otherwise.

## Items to register (frugal-capture, part_of REQ-034)
- Q1 SPEC rewrite + schema of ledger rows: new fields `group` (messages per call), `semantics` version tag per task; summarize.py shows only
  same-semantics rows side by side; older rows with other semantics marked `superseded` via a ledger note (rows kept, never edited).
- Q2 per-message mode for hl7core-py/C++ tokenize/extract (scan with group=1 via hc.scan on a 1-element list or a new single-message entry
  point with minimal per-call overhead) and a `--group N` sweep option in bench/run_bench.py and the C++ runner; p50/p99 per message; measure
  per-call overhead (ns) and report throughput vs group size; document a recommended streaming flush policy (flush by count OR age) in
  docs/HL7CORE_PY.md; no change to the C++ builder.
- Q3 `records` task for the Python contestants: hl7lite (0.1.0/0.1.5/0.2.0 use their own tokenizer + public accessors), python-hl7, hl7apy, hl7core-py
  (Session columns or scan), shared checksum helper in bench/ (one module), tests that all agree on bench/corpus fixtures.
- Q4 `records` for C++ hl7core (BedRowBuilder rows read back, or Message walk + shared epoch routine; choose the walk so the work equals
  the other contestants and keep `full` separately), Go, Rust, Java HAPI runners (bench/runners/go, rust, java); same checksum; runners built via existing scripts.
- Q5 `extract` equal-work verification: audit each contestant's extract against the Q-definition (numeric conversion, sum) and fix gaps; register leftovers.
- Q6 P7: idle pinned-core run of tokenize/extract/records (+ sweep for hl7core-py and C++), import to the ledger, regenerate docs/BENCHMARKS and summary.

## Order and method
F1 -> F2 -> F3 -> F4 -> F5 -> F6 (C++, one at a time on bed_rows.cpp/batch.cpp; Q1/Q3 Python bench work can run alongside) ->
Q1 -> (Q2, Q3 in parallel: C++/binding vs Python bench files) -> Q4 (needs Q3's shared definition and checksum) -> Q5 -> Q6.
One agent per step, at most two in flight on disjoint files; commit per step on p0-hl7core-plan; nothing pushed.
No hl7lite or hl7core behavior changes except the additive single-message entry point; hl7lite baselines stay frozen.

## Verification
tests/test_bench_*.py (definitions, checksum agreement of all contestants on the committed fixtures incl. one reject), ctest/asan for
any C++ change, full pytest; smoke runs to the scratchpad; the real run needs a quiet machine, pinned with taskset (one core per
single-thread run); results reported with MB/s, msg/s, p50/p99 per message and the group size.

## Risks
External libraries expose different accessors (HAPI generic parser, Rust hl7-parser, Go esequiel378), so `records` may need per-library
glue that favors or hampers one library: every glue file is reviewed against the definition and listed in bench/RESULTS_NOTES.md.
Epoch-ns routine duplicated in five languages: validate against one golden table of timestamps. hl7apy/HAPI are slow, so prefix runs
(time budget) stay and are flagged. A contestant that cannot meet the definition is reported as such rather than approximated.
