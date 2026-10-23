> SUPERSEDED (kept as a record). This was the first S3a draft, written before S3b existed. It proposed a window on a padded copy and bounded overlapping loads with a SWAR value;
> both were measured and dropped. What was built and the numbers: docs/SIMD_BASELINE.md (S3a) and DES-027; the approved plan was `.frugal/plans/velvety-petting-dream.md` at that time.

# Plan: S3a tiny-field kernel (REQ-050, DES-027, ISS-038)

Supersedes the typed-integer plan `velvety-petting-dream.md` (T0-T3 done: ISS-037/040/041/042 are `implemented`, matrix green 195/195/182/195/195/195).
Rules unchanged: keep a variant only if it beats noise (3%, worst 7.5%) and loses on no regime (CON-009); bit-identical to the scalar
reference (`for_each_number_split`); six-preset matrix; benchmarks pinned (`--cpu=2`, `setarch -R`, min of 5); nothing committed.

## Context
Fields under 16 bytes (single values `7.4`, `142`, `98.6`, `0.85`, a few tokens) take `number_walk<NumWin::scalar>`: a byte loop
(text.hpp ~L922-965). Measured (SIMD_BASELINE, field-size sweep): scalar path 14-28 cycles/token plus about 20 cycles/field;
`decode_numbers` costs 15-20 cycles/field more than the callback on 1-4 token fields; `short_fields` 51 cycles/token-field.
`decode_ints` has the same tier (`int_token` + exact byte loop near the end of the text); its window needs >= 40 bytes.
T0 results to reuse: branch-free SWAR + validity (`swar_int`, `digits_ok8`) is the best scalar converter; tables lose.

## Design (amends DES-027)
**Kernel `tiny_walk`** for `obx5.size() < 16` (called where `number_walk_as` now falls to the scalar walk):
1. Build the field in one 128-bit register with **overlapping loads, no stack copy** (a store of two 8-byte halves then a 16-byte
   load would stall on failed store forwarding): n 9..15: `lo=load64(p)`, `hi=load64(p+n-8) >> 8*(16-n)`; n 4..8: two 32/64-bit
   overlapping loads; n 1..3: byte/16-bit loads. All loads inside the field. Bytes past n are zero. (DES-027's "zeroed local copy"
   is replaced by this; reword the item.)
2. One compare gives the separator mask (`rep | comp`, plus a forced terminator bit at position n) and one the dot mask; tokens are
   walked with `tzcnt`/`blsr`.
3. Per token (<= 8 digits after the sign, at most one dot): token word by two-qword shifts, `swar_int`-style validity
   (`digits_ok8` over the dot-removed word), dot removed by `low | high << 8` merge at the dot position, `swar_value`, then
   `m / kPow10[frac]` (one exactly rounded division: same value as `parse_double`'s fast path, since m < 1e8 and the power are exact).
4. A token the kernel does not take (junk, exponent, > 8 digits, second dot, sign without digit, empty) ends the kernel: the rest of
   the field goes to the existing byte loop from that token (same mechanism as the 32-byte window's offending token), so accept/reject
   and values stay those of the reference by construction. Empty tokens are skipped as today.
5. Sinks unchanged (`CallSink`, `ArraySink`), counter `tok_tiny` (NumberStats, with `tok_*` once-per-token invariant kept).
**Step B (only if A wins):** the same front end for `decode_ints` fields < 40 bytes (replaces `int_token`'s exact-loop tail for tiny
fields; typed range/bad semantics unchanged).

## Steps
- **A0 baseline, bench only.** Add decimal short-field regimes to `core/bench/simd_bench.cpp` (`short_dec`: `7.4`, `98.6`, `0.85`,
  signed; 1-3 tokens) next to `short_fields` and `fld_L*_n*`; report cycles per field and per token, callback and array sink.
- **A1 kernel + parity.** `tiny_walk` in `text.hpp`; parity test (extend `simd_parity_test.cpp`): every length 1..40, every
  offset into an exact-size heap buffer (asan/asan-avx2: no read outside the field), all token shapes (integers, decimals, signs,
  empty tokens, junk, 9+ digits, exponent), both separators, `~`/`^` and number-character separators (still the split path).
  `number_stats_test`: tiny tokens counted once.
- **A2 measure.** Same rows pinned, min of 5; keep only on a win beyond noise on every short-field regime, otherwise drop and
  document with numbers. Unconditional on the AVX2 gate? The kernel needs only SSE2 + BMI-free `tzcnt` (`std::countr_zero`), so
  it builds in all presets; decide after A2 whether it also helps the scalar/sse2 presets.
- **A3 docs.** `docs/SIMD_BASELINE.md` (S3a section: tables, dropped variants), DES-027 reword, `frugal index`, `annotate check`,
  `status`; matrix. Mark ISS-038 `implemented` on success.

## Trace map
Serves REQ-050 (CAP-001) via DES-027 (reworded) and ISS-038 (depends on ISS-037, ISS-040: done). No new items; DES-027 edit leaves
it suspect until `frugal design baseline DES-027`. Risks: store-forward-free build costs more instructions than the byte loop on
1-2 digit fields (then a threshold on n); `-Wpedantic` rules out `__int128` (two-qword shifts instead).

## Verification
`tools/test_matrix.sh` (six presets), parity test above with the asan presets, `frugal test --changed`, benchmark rows pinned and
repeated; regimes compared: short_fields, short_dec, fld_L{1,3,6}_n{1..4}, int_L3_f4-8 (must not lose), plus long-field rows
unchanged (kernel is not reached for >= 16 bytes).
