# Plan: S5 prototypes — record splitting, field splitting, time parsing (ISS-032, REQ-016/REQ-043/REQ-020/REQ-036)

Supersedes the S3c/S4 plan (done and committed as 9e1a677; matrix 213/213/200/213/213/213). S5 is "prototypes, keep only winners": three independent
targets, each measured as bench variants first, promoted into the library only on a win. Rules unchanged: beat noise (3%, worst 7.5%) and lose on no regime
(CON-009); results bit-identical to the current functions; six-preset matrix; pinned benchmarks (`--cpu=2`, `setarch -R`, min of 5); nothing committed
without your request.

## Baselines (SIMD_BASELINE, to be re-taken pinned: cycles)
- `RecordSplitter::next`: ADT 943 per record (~1.1 KB, ~20 segments, 0.85 cycle/byte), waveform 686 per record (~4.4 KB, one long segment, 0.15 cycle/byte).
  It is `memchr('\n')` per segment plus a scalar terminator-chain check, ~45 cycles per segment.
- `for_each_split` (memchr per piece): 28.5 cycles per field for 5-60 byte pieces of 2-11 components, 32 for tiny 5-20 byte pieces (about 10 of it is the call per piece).
- `TimeParser::parse`: 92 (14 digits + offset), 200 (14 digits, local America/New_York), 126 (with fraction). Cost centres read from `time.cpp`: the validation loop `k`
  and six `digits()` loops (two passes over the same 14 bytes), `days_from_civil`, and for local time a binary search over ~240 tzdb spans (~10 iterations).

## Candidates per target (each kept or dropped on its own numbers; all outputs identical to today's)
**R — RecordSplitter (core/src/corpus.cpp).** A record boundary is a terminator run (CR/LF bytes) with at least two LFs; counts (`lf_lf`, `crlf_crlf`, `other`)
and the trimmed record views must stay identical.
- R1: block scan with SSE2/AVX2 LF mask `ml` per 32 bytes; blocks without an LF are skipped (long segments, as cheap as `memchr`'s speed allows); in blocks with LFs
  `m2 = ml & (ml>>1 | (mc>>1 & ml>>2))` finds LF-LF and LF-CR-LF with the shifts carried over a 2-byte overlap (64-byte step reading 66 bytes, scalar tail), the run extent
  and the counters scalar once per boundary.
- R2: the same but `memchr` for the LF search in blocks the mask scan finds empty for a whole 256 bytes (hybrid for the waveform regime where `memchr` runs at 32 B/cycle).
  Keep the hybrid only if the plain R1 loses on the waveform rows.
**F — `for_each_split` (text.hpp).** A mask walk: separator mask per 32 (AVX2) or 16 (SSE2) bytes, pieces emitted with `tzcnt`/`blsr` and no call per piece, `memchr`/scalar
for the last block; empty pieces included, an empty view gives one empty piece, same callback order. Compare with the current form on 5-20 and 30-60 byte pieces and 2-11
components (the existing `split/*` rows) and on very long pieces (must not lose to `memchr`). Used by `for_each_repetition/component/subcomponent` and the recipe code.
**T — `TimeParser::parse` (core/src/time.cpp).**
- T1: validate and convert the 14 digits with SWAR on two overlapping 8-byte words (one validity test, pair/quad multiplies for year, month, day, hh, mm, ss), replacing the `k` loop
  and the six `digits()` loops; the error codes (`too_short`, `bad_char`, `bad_date`, `bad_time`, ...) and their precedence stay exactly as they are (checked by differential tests).
- T2: local-time span lookup without the binary search: a per-year index of the first span (built in the constructor, immutable, so `parse` stays const and thread-safe), then a
  linear check of the 1-4 spans of that year; gap/fold/`ambiguous_local`/`nonexistent_local` logic unchanged. (A cached "last span" was rejected: mutable state in a const
  method, and tsan.)
- T3 (only if the above leave it): the fraction loop and offset snapping as table lookups.

## Steps (each ends with matrix, `frugal index`, `annotate check`, `status`; no commit unless you ask)
- **P0 baselines:** pinned min-of-5 of `record/*`, `split/*`, `time/*` (existing rows; `--filter=` group shortcuts for `split/`, `record/`, `time/` so each takes seconds) plus
  added rows: split with 1-3 pieces per field and with long (> 1 KB) pieces; record with many tiny segments and with CR-only/odd terminators (`other` counter); time with 2-9 fraction
  digits, local times near DST transitions. Cycles per piece / per record / per timestamp and per byte.
- **P1 prototypes in the bench** (`kSplitVariants`, `kRecordVariants`, `kTimeVariants`): R1, R2, F, T1 as standalone functions on the bench's inputs, checked against `current` on every
  generated unit before timing (abort on a difference). T2 needs the span table: prototyped inside `TimeParser` as a private alternative path selected for the A/B and removed after.
- **P2 decide and promote winners** into the library; losers removed with their numbers recorded in SIMD_BASELINE.
- **P3 tests (persisted):** `corpus_test.cpp`: the new splitter against the old one kept in the test as the reference, random inputs over `\r \n` and a letter alphabet (every length 0..300,
  every start offset, runs of 1-5 terminators, CR-only), all fixtures, counters equal; `text_test.cpp`: `for_each_split` against a naive reference for every separator position pattern on exact-size
  buffers (asan: no read outside); `time_test.cpp`: differential test of the new `parse` against the old one kept as a reference over random timestamps (all error classes: short, bad chars, bad date,
  bad time, bad offset, fractions of 0-10 digits), the full 1900-2100 range of local times with DST gaps and folds for several zones, offsets that snap.
- **P4 docs/items:** SIMD_BASELINE S5 section (tables with winners and dropped variants), DESIGN entries for the winners, ISS-032 `implemented` with the parts that stayed as is stated.

## Items (proposal `s5-items.json`: dry run, your confirmation, `--apply`; approvals via your permission prompt)
ISS-032 is the parent. New tasks: S5-P0/P1 baselines and prototypes (part_of REQ-043), S5-R record splitter (part_of REQ-016), S5-F field split (part_of REQ-043), S5-T time parse
(part_of REQ-020); DES items are created only for the winners that are promoted (after the numbers), not up front.

## Risks
R1 and F may not beat `memchr` on long lines (then the hybrid, or nothing: `memchr` is hard to beat at 32 B/cycle); the block scan reads up to 2 bytes past a 64-byte step, so the tail must
fall to the scalar path exactly (exact-size buffers under asan); T1's gain is bounded by the ~25 cycles of `days_from_civil` and offset logic; layout noise of up to 14% was seen on separately
instantiated bench variants, so decisions use `perf stat` instruction counts as a cross-check for any row within +-8%.

## Verification
`tools/test_matrix.sh` (six presets); the differential tests under asan/asan-avx2; `frugal test --changed`; benchmark rows pinned, min of 5, on the avx2 and sse2 release builds; end-to-end
effect is S6.
