# Plan: S3b decimal kernels (ISS-030, REQ-043); S3a tiny fields follows (`s3a-tiny-fields.md`, to be re-scoped after S3b)

Rules: keep a variant only if it beats noise (3%, worst 7.5%) and loses on no regime (CON-009); bit-identical to `for_each_number_split`
/`parse_double` (parsed, bad, every double bit pattern); six-preset matrix; benchmarks pinned (`--cpu=2`, `setarch -R`, min of 5), cycles
per token reported per setup (as for the integer tables); nothing committed.

## Context
Decimals are the one regime with no SIMD path: a `.` makes the 32-byte window's validity test fail (`bad`), so the field runs on the
byte loop (text.hpp ~L922-965) with window retries backing off 9..72 tokens. Baseline (ns/token, cycles): fixed 2 fraction digits
22.7 (57), variable fraction 32.8 (83), 3-12 significant digits 42.8 (108). Integers cost 1-2 cycles locked, ~10 windowed.
Exactness: `parse_double`'s fast path is `m / 10^f` (m < 2^53, f <= 22 exact doubles, one IEEE division). `vdivpd` is the same
correctly rounded division, so it is bit-identical; multiplying by 10^-f is not (decided in round 2, Markstein only if the divide
exceeds ~25% of the kernel). Sign applied after the division by xor (`-0.00` gives -0.0 as the scalar does).
Token size limit: one token incl. sign and dot must fit an 8-byte lane word (as the integer window excludes sign + 8 digits): decimals
with <= 7 digit+dot bytes unsigned or <= 6 digits signed (e.g. `12.345`, `-0.125`, `1234.56`). Longer decimals (3-12 significant digits
regime) stay on the byte loop and are reported as not helped.

## Design
**D1. Decimal window (variable lengths, one dot per token optional).** In `number_window32`, when `bad` is set, test `bad & dotmask`
(one extra compare, only on the failing branch, so integer-only windows pay nothing); if the first offending byte is a `.`, call
`number_window32_dec(p, ...)` on the same window instead of converting the integer prefix.
- Validity (vector-wide): bytes up to the last separator are digit | separator | sign-at-token-start | dot; a dot needs a digit on both
  sides (`md & ~(mdig<<1)` and `md & ~(mdig>>1)` empty); sign still followed by a digit; no empty token (batched path as today).
- Per token (4 per group, mask walk as now): start s, end e, `len = e - s` <= 8 (else flag), dots in token = `(md >> s) & ((1<<len)-1)`
  (more than one bit: flag), dot offset k = tzcnt, fraction digits f = len - 1 - k (0 when no dot). Load the 8-byte word, shift the token to
  the top, remove the dot byte (`(y & ~low(j+1)) | ((y & low(j)) << 8)`, j = 8-len+k; integers pass with a no-op mask), four words go to
  `batch_to_double` split into integer part (m as double) and sign: `d = m / divisors` with divisors `{kPow10[f0..f3]}` (four loads +
  unpack, or one `vgatherdpd` if measured faster; a splat when f is equal, to be measured) then `xor sign`. A flagged group is discarded and
  p stays at its first token, so the byte loop takes it (same fallback contract as the integer window).
- Mixed integers and decimals in one window work (f = 0 gives `m / 1`, exact).
**D2. Locked fixed-width decimals (sign?, a digits, '.', b digits), L <= 8.** Lock framework gains a dot position K (runtime, table-driven;
template only on L): layout class 4 = `.` at K in `lock_geo`/`lock_vec`; `vpshufb` control per (L, K) skips the dot byte so the lane
holds the digits (dot removal is free); reduction as today (T = 4 lanes for L >= 5, T = 8 narrow for the digits-only widths <= 4);
`vdivpd` by a splat `kPow10[b]` (b = L-1-K-sign), sign xor. Sniff: the decimal window recognizes equal-length tokens with the same dot
offset (stride mask + dot-pattern mask) and hands (L, K) to the lock; tail padding gets the dot via a phase vector. Mode 2 (per-token sign)
is not included in this step; add only if the numbers say so.
**Order:** D1 first (variable widths are what formatted floats look like: `dec_fixed2` has 1-4 integer digits), then D2 (constant width,
highest gain). Each step keeps or drops on its own numbers.

## Steps (each ends with matrix, `frugal index`, `annotate check`, `status`; no commit)
- **B0 bench regimes** (`simd_bench.cpp`): fixed-width `dec_w{4,6,8}` (`d.dd`, `ddd.dd`, `ddddd.dd`), signed fixed-width (`-d.ddd`, ECG-style),
  variable integer part with fixed fraction (existing `dec_fixed2`), `dec_varfrac`, mixed integer+decimal windows, over-limit tokens
  (`dec_sig3-12`, expected unchanged); baseline numbers as cycles/token for callback and array sink.
- **B1 D1 window + parity.** Extend `simd_parity_test.cpp`: decimals at every window offset, shapes (`d.d` .. `dddddd.d`, leading `0.`,
  leading zeros, `-0.00`, signs), invalid dots (`.5`, `5.`, `1..2`, `1.2.3`, `-.5`, sign without digit, `+.`), 7/8/9+-byte tokens, mixed
  with integers and junk, exact-size heap buffers (asan, asan-avx2), capacity limits via `decode_numbers`, both separators; exhaustive
  double bit-identity of `m / 10^f` for all m < 10^7 per f (seeded 2^26 samples when slower) in a dedicated test case.
  `number_stats_test`: new `tok_dec` counter, once-per-token invariant.
- **B2 measure D1** pinned; keep/drop with numbers.
- **B3 D2 lock + parity** (same test file: locked decimal runs, tails, deviating token at every index, shape changes mid-field).
- **B4 measure D2; docs**: SIMD_BASELINE S3b section (cycles/token per setup, dropped variants), DES entry (new DES-029, implements
  REQ-043; DES-024/026 reworded to drop "S3 hooks here"), mark ISS-030 `implemented`.

## Trace map
Serves REQ-043 (CAP-001) via ISS-030 (S3b; depends on ISS-029 done). New item proposed: DES-029 "Decimal window and locked decimal
kernels (dot removal in the token word / shuffle, vdivpd by 10^f)" implements REQ-043 (JSON `s3b-items.json` after your approval, dry run
first). No new REQ: REQ-043 already names decimal tokens.

## Risks
`vdivpd` throughput (8 cycles per 4 on this core, ~2/token) bounds the locked kernel at about 3-4 cycles/token; per-token f makes the window
divisor vector costlier than a splat (measure splat-when-equal); the extra window compare on the failing branch could cost
integer-with-junk shapes (measure int_L4_bad1, mixed); the over-limit regime must not regress (backoff unchanged); 21 (L, K) shapes
are table-driven to keep code size and compile time flat.

## Verification
`tools/test_matrix.sh` six presets; the new parity cases under asan/asan-avx2; `frugal test --changed`; benchmark rows `dec_*`, `short_fields`,
integer rows (unchanged within noise), `int_L4_bad1`, and the whole-text runner `bench/runners/hl7core` extract/tokenize if a decimal waveform
row exists.
