# Plan: cut the cost of `full` and the Python binding overhead (hl7core C++ and hl7core-py)

## Context
Owner request 2026-10-29, corrected: the vitals/waveform msg/s "slowness" is a mischaracterization (message size). Two real
areas remain: (A) `full` is much slower than `extract` per byte; (B) hl7core-py overhead vs C++ (extract/tokenize ~13x below
C++ on adt; full limited by row-dict construction and per-message call cost). Vitals and lab are simply the worst classes
for (A) and are used as the measuring sticks.
Measured (single core, synthetic): `extract` runs 0.86-1.35 GB/s on every class (msg/s differences are message size);
C++ `full` MB/s: adt 206, waveform 139, alarm 71, mixed 72, lab 52, vitals 50. hl7core-py loses 3-4x only to
row-dict construction. Profile (instructions/byte, vitals 125): header columns copied per row 31.6; UTF-8 re-check per
string 18.0; obx_codes second pass 10.5; per-row bookkeeping ~10; time parse 8.7; whole-message UTF-8 7.0; obx_3 lookup ~7;
Message::field calls 6.9; put_bytes byte-copy 4.3; waveform per-sample float loop 31.6 of 50. Prototypes with identical
output hashes: vitals 52 -> 72 MB/s, waveform 165 -> 354 MB/s (items 1-4). Scratch prototypes/driver in the Plan agent's
scratchpad (drv/drv.cpp, abl/, py/za.py); full analysis in this conversation's last report.

Owner decisions: encoded columns / layout+ABI change ALLOWED; Arrow export via zero-copy large_string/large_list; hl7core-py
bench split into columnar `full` and a separate `full-rows`; the runner's lexical_counts moves OUTSIDE the timed region.
Defaults: no OBX-14 timestamp cache (synthetic data cannot show a gain, real-data repetition unknown; do the single-pass
`time()` cleanup only). Profile text must be UTF-8 validated at load (verify; add the check if missing) before trusting it.

## Items to register (frugal-capture, dry run -> confirm -> --apply -> approve; part_of REQ-034 or REQ-068)
- P0 baseline: output-hash pin test over a slice of each corpus class (all output buffers, extend core/tests/digests.txt
  style, fixtures from bench/corpus via a small committed sample) + runner lexical_counts outside the timed region
  (bench/runners/hl7core/hl7core_runner.cpp, bench/run_bench.py contestant, SPEC.md note) + per-stage instructions-per-byte bench
- P1 strings: trusted appends for pieces cut from the already-checked message; fix `put_bytes` byte-wise copy; SIMD ASCII fast
  path in `valid_utf8` with hardware-independent dispatch (AVX2 -> SSE2 -> scalar, CON-009 gate); profile loader UTF-8 validation
- P2 waveform: use the `decode_floats` kernel (text.hpp) for samples with per-token fallback preserving NaN/rounded/too_wide counters
- P3 headers: write OBR-constant columns once per OBR with bulk copy and validity bits; end-of-row check once per OBR
  (keep a debug-mode per-row invariant check)
- P4 per-row: one OBX-3 cache per BedRowBuilder (REQ-033: member, not thread_local; cleared on separator change; recipe error
  counts preserved), fixed array instead of `done_` vector, channel name as view, single field walk per OBX, high-water reserve
  after take; single-pass `time()` (no timestamp cache)
- P5 encoded columns (ABI bump to 6, additive reader support kept for 5): dictionary/run-end encoding for header and
  low-cardinality columns; schemagen support; Python/Arrow mapping (dictionary arrays); only after P1-P4 are measured
- P6 Python: zero-copy `KindBatch.to_arrow` (large_string/large_list over existing buffers), `Outputs.to_arrow`/`Session.take_arrow`,
  numpy views primary; bench `full` = columnar, new `full-rows` = row dicts; compat keeps row dicts
- P6b Python per-call overhead (area B): profile hl7core-py `tokenize`/`extract`/`full` contestants (bench/run_bench.py maker,
  Session.add/add_list/add_buffer, Outcome objects, split_buffer, counters) on adt/alarm/lab (small messages) and find why extract is
  ~13x below C++ (does the contestant run the whole builder?); fix: bulk `add_buffer` path with no per-message Python objects
  (lazy Outcomes), tokenize-only and extract-only entry points in the binding if the contestant lacks them, GIL-free batch call
  (contract REQ-033 kept); target: Python within 1.3x of C++ on adt/alarm/lab for the columnar `full` and within 2x for
  tokenize/extract; regression guard like test_session's overhead guard
- P7 re-bench on an idle machine pinned to one core; import to ledger; update docs/BENCHMARKS and the register notes

## Order
P0 -> P1 -> P2 -> P3 -> P4 -> P6 and P6b (parallel with the C++ steps, disjoint files) -> P5 -> P7. One agent per step, at most two in flight on disjoint
files (P6 Python can overlap P3/P4 C++). Commit per step on p0-hl7core-plan; nothing pushed. A step lands only if the output
hash pin is identical (except P5 which re-pins with a documented format change), ctest/asan/pytest green, and CON-009 holds.

## Verification
cmake build + ctest, `tools/test_matrix.sh asan` (exact-size buffers, UTF-8 straddling 32-byte boundaries), full pytest,
`perf stat -e instructions` per stage on core 5 (hardware-independent comparison), real timing only on a quiet pinned core.
Targets (single core, C++ `full`, MB/s; from prototypes): vitals 50 -> >=72 after P1-P4 (about 120 projected), lab 59 -> 73
(115), alarm 81 -> 108 (150), waveform 165 -> 354, adt 242 -> 316; hl7core-py columnar `full` equal to C++.

## Risks
Weaker per-row invariant (P3); UTF-8 trust (P1); SIMD dispatch must stay hardware-independent; every cache/scratch is a member
(REQ-033); large_* Arrow types visible to consumers; P5 is an ABI/format change (digests re-pinned, differential pins reviewed).
