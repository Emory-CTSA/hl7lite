# Plan: SIMD number decode, round 2 (S2 follow-ups, decimals, short fields, typed ints, matrix)

Continues the approved SIMD plan (REQ-043..047, DES-024/025). S1 (bench, baseline) and S2 (AVX2 window, batched integers,
stride path, `decode_numbers`) are done and committed/pending as noted below; this revision replaces the old S3+ outline
with what the S2 measurements and the user's review changed. Rules unchanged: keep a variant only if it beats run-to-run
noise (3%, worst 7.5%) and loses on no regime (CON-009); bit-identical to the scalar reference (`for_each_number_split`,
`parse_double`); scalar/SSE2/AVX2/asan/asan-avx2/tsan matrix; benchmarks one at a time on a quiet machine.

## What S2 showed (AVX2, ns/token, before -> after)
L1 6.1->2.5, L2 6.4->3.0, L3 6.5->3.0, **L4 6.2->4.5, L5 8.8->4.4, L6 8.9->4.4, L7 8.7->4.3, L8 10.7->6.6**, mixed 12.5->5.1,
signed 16.3->5.3, decimals -2..-8% (only incidental: decimals still use the scalar digit loop), short_fields -3%.
Why L4-L8 lag L1-L3: a 32-byte window holds 32/(L+1) tokens: L1 16, L2 10, L3 8, **L4 6, L5 5, L6 4, L7 4, L8 3**. Only whole
groups of 4 are taken (L4 uses 4 of 6, L5 4 of 5, L8 has no whole group), and for L6/L7 one window feeds one group, so the
~25-instruction window test is not amortized over two groups as it is for L1-L3. Window overhead, not conversion, now
dominates long tokens.

## Answers to the review questions
- **Decimals / S3:** the SIMD decimal conversion does not exist yet; S2 touched integers only. Decimals still run the
  scalar digit loop (`m = m*10 + d`, one `parse_double`-style division): 21-43 ns/token = 53-108 cycles.
- **Multiplication vs division:** `m * 10^-k` is NOT bit-identical (10^-k is not an exact double; double rounding differs
  from the correctly rounded `m / 10^k` by 1 ulp in some cases), so it fails the parity rule. A bit-identical multiply
  form exists (Markstein: `q = m*inv; r = fma(-p,q,m); q' = fma(r,inv,q)`, inv = RN(1/p)), but it is 3 dependent ops
  (about the latency of one `divsd`, ~13-15 cycles), so it only helps batched throughput: `vdivpd ymm` is ~8 cycles per 4
  doubles (2 cycles/value) on this CPU, versus 53+ cycles/token spent in the digit loop. Plan: build the decimal kernel
  with `vdivpd` (shape-locked, one shared divisor per field), measure the divide's share, and try the Markstein form
  only if division is more than ~25% of the kernel; it must pass an exhaustive/seeded bit-identity test or be dropped.
- **Sniff overhead / how often does shape change:** per window the sniff is one compare of the separator mask with
  `kStrideMask[L]` after a popcount/ctz (about 3-5 cycles of a ~30-40 cycle window), and it replaces the mask walk, so
  net cost is negative (stride is -20..-26% vs the plain walk on L1-L7). How often real data changes shape is NOT known:
  no real-data statistic exists. Plan S2b adds off-by-default counters (windows/groups per kernel, re-sniffs, thrash
  back-offs) and a runner flag that prints numbers only, so you can run it on the real corpora.
- **Negative signs and the stride path:** the stride length L includes the sign byte, so a field of uniformly negative
  (`-123`) or uniformly same-total-length tokens strides fine (int_neg_L4 -46%). Mixed `-123` and `123` have lengths 4 and
  3 and leave the stride path; they use the (still batched) mask walk: signed 1-5 = 5.3 ns/token. The shape-locked group
  kernel (S2b) validates per token start (digit, `+`/`-`) and per separator position, so it can lock on "4 digits, optional
  sign" only if lengths still match; mixed-sign data stays on the mask walk.
- **"Array batching" and the stall (dropped variant b):** keep token words (each token's up-to-8 bytes shifted so its
  digits are at the top of a 64-bit word) in a small stack array `y[4]` carried across windows so groups of 4 are not cut at
  window ends; when 4 are filled, load the array as one 256-bit vector. Written: four separate 8-byte stores into the
  array. Read: one 32-byte load covering all four. A load that spans several earlier, still-in-flight stores cannot be
  satisfied by store-to-load forwarding (forwarding only works from one store that fully contains the load), so the load
  waits until the stores drain to L1 (~12+ cycles). GCC also turned the four scalar reads into one 32-byte load, which is
  how the stall appeared. The kept code builds the vector in registers (`_mm256_set_epi64x`: movq/pinsrq/inserti128), so
  there is no memory round trip.
- **Partial groups with zero fill (your idea):** the kept code already does it for the last group of a window that has
  fewer than 4 tokens (lanes past the last token are computed from in-bounds loads and not sent). For windows with 4+ tokens
  the agent tried sending the 1-3 leftover tokens as a zero-filled group (dropped variant d): L5 7.2 vs 6.3 ns, because a
  mostly empty group still costs a full convert (~12 cycles), more than re-scanning the leftover bytes. S2b removes the
  question: a locked group loop has no per-window leftovers; only the end of the field has a final partial group, which is
  converted zero-filled and truncated (as you suggest).
- **SSE2 gain looks low (-9%..+3%):** expected: S2 left the SSE2 path unchanged apart from inlining. The big wins came
  from the AVX2 batching. Evidence of room: the dropped variant (a) (32-byte window, whole-window validity test, per-token
  `swar_value`, branch-free sign) was already -40% on mixed and -51% on signed vs the 16-byte path; the 16-byte SSE2 window
  still validates every token separately (`swar_int`) and branches on the sign. Porting that structure to the 16-byte window
  is S3c. SSSE3 `pmaddubsw` batching (2 tokens per register) is not planned: no matrix build targets x86-64-v2, so it would
  be untested code.
- **Single-value numeric strings (most non-waveform fields):** yes, room. `for_each_number` uses a window only for fields
  of 16+ bytes; shorter fields take the byte loop (`m = m*10+d` per digit, variable length, so the loop exit mispredicts,
  ~15-20 cycles each) then one division. Short-field cost is 20 ns/token (short_fields regime). S3a adds a tiny-field kernel
  for fields up to 15 bytes (plan below).
- **DES-024 title/body:** reword to "per-window shape dispatch" (S0).
- **asan_avx2 in the matrix and CI:** `docs/TESTING.md` already lists `build/asan-avx2` (the agent created a second dir
  `build/asan_avx2`; they are the same idea, to be unified), but there is no CMake preset for it and no CI configuration in
  the repo (no `.github/workflows`). Plan: add presets and a matrix script (S0).

## Steps (one agent each, sequential; each ends with the matrix, `frugal index`, `frugal annotate check`, no commit)
**S0 (lead, small):** (1) reword DES-024 (title: "SIMD number decode: AVX2 window, per-window shape dispatch, batched
integer conversion"; remove "length-guided reduction depth"), re-baseline suspect DES-016/017/018 after review.
(2) CMake presets `scalar`, `sse2`, `avx2` (exists as test-avx2), `asan` (exists), `asan-avx2`
(`-march=x86-64-v3 -O1`, asan+ubsan, so every AVX2 guard is compiled and checked: REQ-045), `tsan` (exists); unify
`build/asan-avx2` and `build/asan_avx2` into `build/asan-avx2` (delete the stray one only with your approval).
(3) `tools/test_matrix.sh` (POSIX sh): configures, builds and runs ctest for each preset, applies `setarch x86_64 -R` for
asan/tsan when the kernel needs it, prints one line per preset; docs/TESTING.md updated. There is no CI service in this
repo; the script is what a CI job would call. (4) register the new items below (frugal-capture, you confirm) after the plan
is approved.

**S2b: shape-locked group kernels for integers (AVX2).** After the general/window path, sniff the first 4-8 tokens of a
field: lock a shape only if they agree (kind, sign pattern, digit count). Then run a tight loop of groups of 4 tokens (two
independent groups per iteration for ILP): per group one 32-byte load, a validity test against the locked layout (digits at
digit positions, `+`/`-` allowed only at token starts when the shape has signs, the locked separators at the locked
positions, no 9+ digit run), 4 token loads, `batch_to_double`, store. First failing group: drop the lock, convert the
offending token on the general path, re-sniff from there (per your instruction: fall back to re-sniffing, not to the general
path for the rest of the field); thrash guard: a re-sniff window that finds no shape backs off 9..72 general tokens as now.
The per-window dispatch stays as the sniffing front end. The field tail (fewer than 4 tokens) is a zero-filled final group
truncated to the real count. **Narrow-lane 8-wide variant for L <= 4** (sign included, so 1-4 bytes per token): in a locked
stride shape the token positions are constants, so one `vpshufb` per 128-bit half (after a `vpermq`/offset load where a token
straddles the halves, as for L4) places 4 tokens per half into 32-bit lanes, 8 tokens per register; the reduction is 2 steps
(`maddubs` 10/1, `madd` 100/1) giving 8 int32 directly (no 64-bit combine): 8 doubles need two `cvtdq2pd`, and
`decode_ints<int32_t>` stores all 8 with one 256-bit store. Kept per measurement (L1-L4 first). Counters for shape statistics behind `HL7CORE_NUMBER_STATS` (off by default, zero cost) and a
`--number-stats` runner flag printing numbers only. Targets: L4-L8 from 4.3-6.6 to about 3 ns/token (the L3 level),
signed/mixed unchanged or better, short_fields not worse. Keep/drop by measurement; if it does not beat the S2 numbers by
more than noise on L4-L8 it is dropped and documented (DES-024 note).

**S2c: typed integer output `decode_ints`.** `decode_ints(obx5, seps, I* out, cap, IntCount&)` for `I` = `int32_t` and
`int64_t` (template; static_assert on others), same kernels without `cvtdq2pd`/sign xor (negate with a sign mask), stores 4
int32 per 128-bit or 4 int64 per 256-bit store, no allocation, stops at capacity like `decode_numbers`. Semantics:
a token that is a plain integer (`[+-]digits`) is stored; a valid number that is not an integer (has `.` or exponent, or
exceeds `I`'s range) is counted in `IntCount::non_integer` and not stored; junk is `bad`. int32 holds up to 9 digits fully
and 10 digits when <= 2147483647, tokens beyond go through the checked scalar path (`std::from_chars<int64>`).
Parity: values equal `parse_double` result cast exactly when the token is an integer in range (a test compares
int and double decodes of the same text; `-0` stores 0); same exact-size buffers. Bench rows next to the double rows.

**S3a: tiny-field kernel (single value and fields under 16 bytes, any number format).** For `size <= 8` (the usual lab
value `7.4`, `142`, `0.85`, `98.6`): one 8-byte word built from overlapping loads (sizes 4..8: first and last 4 bytes;
1..3 byte loads, no variable-length `memcpy`), SWAR validity (digits, one optional `.`, optional leading sign), dot
position from a SWAR byte-equal mask, dot removed by shifting the part below it, digits aligned to the top, `swar_value`,
then `m / kPow10[frac]` (one division, correctly rounded and identical to the scalar fast path; the same `sig <= 15`
rule), else general path. For `8 < size <= 15` with separators: copy into a 16-byte zeroed local (two overlapping 8-byte
loads) with a separator appended, run the existing 16-byte window kernel on it (valid for any field, because the copy
guarantees 16 readable bytes). The window path today requires 16+ bytes; this lowers the threshold with a bounded copy.
Everything branch-free on length where possible. Measure on `short_fields` (add decimal short fields: `d.d`, `dd.d`,
`ddd.dd`, `0.dd`, single integers 1-8 digits, signed) and keep per measurement. Target: 20 -> about 10 ns/token (guess).

**S3b: shape-locked decimal kernel (AVX2).** Within the S2b lock framework: lock "sign?, `a` integer digits, `.`, `b` fraction
digits" (same layout across the 4-8 sniffed tokens). Per group: 4 tokens, the dot removed with a constant per-shape
`vpshufb`/byte shift (same position for every token), digits aligned and reduced as integers (mantissa up to 15 digits;
more -> general path; 9..15 digit mantissas use the 64-bit reduce `mul_epu32`), then `vdivpd` by the shared `kPow10[b]`
(exact; bit-identical to the scalar fast path), sign by xor. Variable-fraction fields (`1.5`, `12.25`, `0.125` mixed)
stay on the general path unless a locked layout covers them. Keep only on a win over the S2 decimal numbers (21-43 ns).
Then, only if the divide share is above 25%, try the Markstein multiply form; keep only if bit-identical on a seeded
2^26 samples per fraction length 1..9 plus the corner cases (m = 0, 1, 10^k-1, 2^53-1 boundaries) and faster.

**S3c: SSE2 16-byte window, same structure as the 32-byte one.** Whole-window validity test with SSE2
(`cmpeq`, `min_epu8` -> `movemask`), per-token `swar_value` without a per-token validity test, branch-free sign. No new
instruction set. Keep per measurement on the `sse2` build (baseline: -9%..+3% vs HEAD; expect mixed and signed -30..-40%
by the (a) evidence); drop if not above noise.

**S4 (unchanged): escape flag in the parse scan.** `Message::has_escape()`, handler-like loop, measure tokenize overhead.
**S5 (unchanged): record/field splitting and time-parse prototypes** (baseline in docs/SIMD_BASELINE.md; keep only winners).
**S6: end-to-end** runner before/after at 1 thread on synthetic adt/mixed/waveform, `--number-stats` and the real-data
command for you to run (numbers only).

## New items to register after approval (proposal JSON `.frugal/plans/simd2-items.json`, you confirm, then approve)
- REQ: `decode_ints` typed integer output (impl, test) — part_of CAP-001, parent of S2c; DES: shape-locked group kernels with
  re-sniffing (implements REQ-043); DES: short-field kernel and the 16-byte copy rule (implements REQ-043);
  REQ: number-shape statistics counters and runner flag, numbers only (impl, test).
- Issues (tasks): S0 matrix presets+script; S2b, S2c, S3a, S3b, S3c; reword DES-024 (S0).
- Existing S3 task ISS-0xx (decimal decode) is retitled/split into S3a/S3b; S4/S5/S6 tasks unchanged.

## Files
`core/include/hl7core/text.hpp` (kernels, `decode_ints`, counters), `bench/runners/hl7core/hl7core_runner.cpp`
(`--number-stats`, the `HL7CORE_RUNNER_BULK` switch stays), `core/bench/simd_bench.cpp` (rows/regimes),
`core/tests/simd_parity_test.cpp` (+ `decode_ints`, shape-change and tiny-field cases), `CMakePresets.json`,
`tools/test_matrix.sh`, `docs/TESTING.md`, `docs/DESIGN.md` (dropped variants), `docs/SIMD_BASELINE.md` (result tables).

## Verification
Parity: every kernel equals `for_each_number_split`/`parse_double` bit for bit (doubles) and exactly (ints), on randomized
shapes, mid-field shape changes, tokens failing at group/sniff boundaries, exact-size heap buffers, fields of 1..40 bytes
at every alignment; matrix `tools/test_matrix.sh` (scalar, sse2, avx2, asan, asan-avx2, tsan) plus `frugal test --changed`,
`frugal annotate check`. Benchmarks: `hl7core_simd_bench --filter=number` twice per variant on a quiet machine (uptime
before/after, runs within 5%), medians vs the S2 numbers above; a kernel stays only on a win above noise with no
regime losing; end-to-end S6 on synthetic corpora, then your real-data run.

## Risks
Per-group validation could cost more than the window test saves on short fields (measured in S2b; the window path is the
fallback). The tiny-field copy adds a few cycles to 9-15 byte fields. Markstein parity may fail on some (m, k): then dropped.
Counters must compile away when off (checked by comparing the bench with and without).
