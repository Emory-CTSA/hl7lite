# Plan: SIMD for sample decode, escapes, splitting and time parsing (hl7core text layer)

## Context
Real-data results (user run, 1 thread, hl7core -O3 -march=x86-64-v3): ADT tokenize 1,139 MB/s vs extract 1,041 MB/s (decode is
cheap there, few numbers), but **mixed tokenize 3,054 MB/s vs extract 411 MB/s**: on waveform-like data numeric OBX.5 decode is
about 7x the cost of indexing. Decode (`for_each_number` in `core/include/hl7core/text.hpp`) is therefore the dominant remaining
cost, and P4 handlers will write the samples into record columns. Today `number_walk` has a 16-byte SSE2 separator window plus
SWAR digit conversion (DES-018); AVX2 is used only in the message scan (`core/src/message.cpp`, `Avx2Scan`). Rules: every kept
change must beat noise (CON-009); results must be bit-identical to the scalar reference (`for_each_number_split`,
`parse_double`); scalar and SSE2 paths stay (build matrix scalar, SSE2, AVX2, ASan, TSan). `count_rep_comp` in the runner
stays where it is (user decision). The 16-byte window and the SWAR conversion stay the SSE2 fallback.

Measure-first policy: each item ends with a keep/drop decision from a micro-benchmark and the runner on the synthetic corpus
(waveform, mixed, adt), then the user's real-data run for the numbers that matter. Items marked INVESTIGATE are implemented only
as a prototype and kept only if they win.

## Algorithms (details)

### A. AVX2 window for `number_walk` (text.hpp)
- Window 32 bytes (`HL7CORE_NUMBER_WINDOW32`, needs AVX2 + little-endian; SSE2 16-byte path unchanged as fallback).
- Per window: `x = loadu256(p)`; `msep = movemask(cmpeq(x,rep) | cmpeq(x,comp))`; digits `d = x - '0'`;
  `mdig = movemask(cmpeq(min_epu8(d, 9), d))`; signs `msg = movemask(cmpeq(x,'-') | cmpeq(x,'+'))`.
- **Whole-window validity test (one test, replaces per-token SWAR validity):** the window is "plain integer" iff
  `~(mdig | msep | (msg & tokstart)) & window_mask == 0`, where `tokstart = (msep << 1) | 1` (a sign may only start a token).
  The token walk then follows `msep` with tzcnt/blsr exactly as now; each token length = gap between separators.
- Window advance: past the last separator in the window (same rule as today). A token running past the window end stays
  for the next window (restart at its start), so no token is split.
- Expected: removes per-token validity work and halves window loads on waveform. INVESTIGATE gain (my estimate: small; tokens
  are 1-8 digits, so per-token conversion dominates). Keep only if it beats the 16-byte path by more than noise.

### B. Integer decode, batched (the main item)
Today each token is converted separately (SWAR, `swar_int`) and `f(double)` is called per token. Proposal:
1. **Batch of up to 4 tokens per step** (one 256-bit register, one 64-bit lane per token): for each token, `loadu64` at its start
   (the window already guarantees 8 readable bytes or falls back), insert into lanes (`_mm_cvtsi64_si128`, `pinsrq`,
   `vinserti128`).
2. **Align digits:** `vpsllvq` shifts each lane left by `8*(8-len)` (per-lane variable shift, AVX2): the token's digits move to the
   top bytes and the bytes after the token fall off the register top, leaving leading zeros below (same layout as `swar_int`).
3. **Validity:** subtract '0', `min_epu8(d,9)==d` on the aligned bytes where len mask is set; one `movemask` for the whole
   batch; any failure sends that batch to the existing scalar path (so accept/reject is identical).
4. **Reduction depth guided by SIMD-detected token length.** `maxlen = max over the batch` (from the mask gaps already computed):
   - `maxlen <= 2`: 1 step: `vpmaddubsw(x, [10,1,...])` -> 16-bit values (the token value is in the top 16 bits of the lane).
   - `maxlen <= 4`: 2 steps: + `vpmaddwd(.., [100,1,...])` -> 32-bit values.
   - `maxlen <= 8`: 3 steps: + `vpackusdw`/shuffle and `vpmaddwd(.., [10000,1,...])` or `vpmuludq` -> 64-bit values.
   A `switch` on depth (predictable because token length is stable within a series).
5. **Sign:** per-token `-` flag from `msg` (mask bits at the token start positions) -> `vpmovzx`/table of 4-lane sign masks;
   `vpxor` with the double sign bit after conversion.
6. **To double:** `vcvtdq2pd` (int32 lanes, up to 9 digits) or int64->double via the 2^52 magic trick for 3-step results;
   4 doubles per register.
7. **Output:** keep `f(double)` per token (the batch is unpacked after conversion; the compiler inlines it), and add a
   **bulk API** for handlers: `decode_numbers(std::string_view obx5, const Separators&, double* out, std::size_t cap, NumberCount&)`
   (and a vector-append variant) that stores 4 doubles per 256-bit store with no callback. This is where P4 sample decode wants
   to write straight into a column.
- Equal-length fast path (INVESTIGATE inside B): if the window mask equals the repeat pattern of one stride `L+1`
  (`m == repunit(L+1)<<L`, constants for L=1..8) then a single `vpshufb` with a fixed per-L control vector replaces the per-token
  loads and handles 32/(L+1) tokens at once. Worth it only if real streams have uniform token lengths (unknown; the micro-bench
  has both regimes).

### C. Decimal decode (`[+-]ddd.ddd`)
Current scalar path: digit loop, `m` up to 15 digits, one `vdivsd` by `kPow10[frac]`. SIMD version, two tokens per 256-bit
register (a 16-byte lane per token, tokens up to 16 bytes including the dot):
1. Load each token (`loadu128` at its start); locate the dot: `cmpeq('.')` -> `movemask` -> position `dp` (0 or 1 dot allowed,
   else fall back).
2. **Remove the dot** with `vpshufb` using a 16-entry control table indexed by `dp` (and shift digits right-aligned by length with
   a second table indexed by digit count): produces up to 15 contiguous digits, zero-padded on the left.
3. **Validity:** all digit bytes `<= 9` after `- '0'` (one compare/movemask for both tokens); more than 15 significant digits,
   exponent, or junk -> existing scalar / `from_chars` path.
4. **Reduce with depth by digit count** (known from length and `dp`): <=4 digits: maddubs + maddwd (2 steps); <=8: 3 steps; <=16:
   4 steps (two 8-digit halves combined with `vpmuludq` by 10^8 and an add) -> 64-bit mantissa `m` (exact in a double for <=15 digits).
5. **Scale:** `r = (double)m / kPow10[frac]` with `frac = len - dp - 1`, via `vdivpd` and a gather-free lookup of two doubles
   from `kPow10`; because `m` and `10^frac` are exact doubles, IEEE division is correctly rounded: **bit-identical to the current
   fast path** (test requires equality, not tolerance).
6. Sign by xor as in B. Output as in B.
Honest expectation: gain smaller than integers (two tokens per register, 4-step reduction, division latency; `vdivpd` ymm is
about 8-13 cycles per 4). Keep only on a measured win; otherwise only the AVX2 window (A) benefits decimals.

### D. Escape detection (parse scan)
- In `Message::parse_impl` (`core/src/message.cpp`) the block loop already builds `mf` (field separators) and `mt` (CR/LF).
  Add `me = movemask(cmpeq(v, esc))` (1 compare + 1 movemask per block) and OR it into one accumulator; per message set a flag
  `has_escape()` (and optionally the count via popcount). The escape character is known after the MSH/encoding parse.
- Consumers: `unescape(s, seps, out)` already starts with `memchr(s, esc)` per field; handlers check
  `if (!m.has_escape()) use field as-is` and skip the memchr and the string copy for the whole message. Per-field flags are not
  planned (would need token mapping per block: too costly).
- Costs and gain: parse gains ~2 instructions per block (expect 1-3% on tokenize); gain only shows in handler loops that call
  `unescape` per string field (P4). Benchmark both: tokenize overhead and a handler-like loop (every text field unescaped) with
  and without the flag. Keep only if the sum is a net win on realistic messages (ADT has escapes rarely).

### E. Record and field splitting (INVESTIGATE)
- **Record splitting** (`RecordSplitter::next`, `core/src/corpus.cpp`): today `memchr('\n')` per segment, then a scalar chain
  check for a blank-line boundary. SIMD: per 32-byte block compute `lf`, `cr` masks; a boundary candidate is
  `lf & ((lf>>1) | ((cr>>1) & (lf>>2)))` (LF followed by LF, or by CR LF), with one-block carry; candidates go to the existing
  exact scalar check (keeps the canonical rule bit-identical). Blocks with no candidate are skipped 32 bytes at a time with
  no per-LF call. Measure the splitter alone (records/s over a mapped synthetic file) and its share of the runner time first;
  proceed only if it is at least about 3% of a pass (my estimate: ADT, about 20 memchr calls per message, 3-4%).
- **Fusing split and parse** (one pass over the bytes) is not proposed: the parse needs the record end before it starts, and the
  scalar chain rule is cheap once the candidates are known.
- **Field splitting** (`for_each_split`: `memchr` per piece, used by `for_each_component`, `_repetition`, `_subcomponent`): for
  short pieces a window mask walk (one 32-byte load, iterate set bits of `cmpeq(sep)`) avoids a libc call per piece
  (about 10-20 cycles each). Micro-benchmark on realistic PV1.3/PID.3 strings (5-60 bytes, 2-11 components); keep only if it beats
  memchr by more than noise on pieces under ~16 bytes (and falls back to memchr for long pieces).

### F. Time parsing (INVESTIGATE; `core/src/time.cpp`)
SSSE3/SSE4.1 (inside x86-64-v3): load the first 16 bytes (only when 16 bytes are readable, else the scalar path),
`x = bytes - '0'`; validity `min_epu8(x,9)==x` on bytes 0-13; `vpmaddubsw([10,1])` -> 16-bit pairs `YY YY MM DD hh mm ss`;
a second `vpmaddwd([100,1,...])` gives the year; range checks of month/day/hour/min/sec in one vector compare against a
constant vector; scalar `days_from_civil` and the zone table stay (they are integer-only already). Fraction digits and offset
are parsed as now. Expected: digit parsing about 2x faster (about 50 -> 25 cycles); end-to-end negligible, because there is
about one timestamp per message. Keep only if parity (all 5,336 cases) is exact and the parse call itself is at least 1.5x.

## Files
- Edit: `core/include/hl7core/text.hpp` (A, B, C, bulk API), `core/src/message.cpp` + `core/include/hl7core/message.hpp`
  (D, `has_escape`), possibly `core/src/corpus.cpp` (E), `core/src/time.cpp` (F), `bench/runners/hl7core/hl7core_runner.cpp`
  (call the bulk API behind a flag for the A/B comparison; `count_rep_comp` untouched).
- New: `core/bench/simd_bench.cpp` (+ CMake option `HL7CORE_BUILD_MICROBENCH`, off by default): token generators (uniform lengths
  1..8, mixed, signed, decimals with fixed and variable fraction, separators `~` and `^`), ns/token and cycles/token per variant;
  `core/tests/simd_parity_test.cpp`: randomized parity of every SIMD variant against `for_each_number_split` and `parse_double`
  (signs, empties, `+`, leading zeros, 8/9/15/16-digit tokens, long mantissas, exponents, junk, windows ending mid-token,
  buffers ending exactly at the last byte so over-read bugs show under ASan); `frugal: verifies` markers.

## Steps (one agent each, sequential; each ends with ctest on scalar, SSE2, AVX2, ASan/UBSan and TSan, `frugal index`)
1. **S1** micro-benchmark harness and baseline numbers (current code), parity test skeleton. No library change.
2. **S2** A (AVX2 window) and B (batched integers, depth switch, bulk API); keep/drop per variant from S1's harness.
3. **S3** C (decimals).
4. **S4** D (escape flag) with the handler-like loop.
5. **S5** E and F prototypes and measurements; keep only winners; document drops in `docs/DESIGN.md` (as DES-017/018 did).
6. **S6** end-to-end: `hl7core_runner` extract/tokenize on synthetic adt, mixed, waveform at 1 thread (before and after, same
   build flags, quiet machine, sequential); a command for the user's real-data run (numbers only).
Items: new DES "SIMD number decode: AVX2 window, batched integer and decimal conversion with length-guided reduction depth,
bit-identical to the scalar reference" (implements REQ-034 area, part_of CAP-001 or the CAP that owns DES-018; confirm with
`frugal trace-req`), plus one DES for the escape flag; both proposed, you approve.

## Verification
- Parity: every variant equal to the scalar reference on all randomized cases (millions) and on the existing text/message/fuzz
  tests, in scalar, SSE2, AVX2 and ASan/UBSan builds (ASan checks the over-read guards), TSan unaffected.
- Benchmarks: micro-bench table (ns/token by variant and regime); runner extract/tokenize before/after with `perf stat`
  cycles/byte where available (as in the DES-018 notes); a variant is kept only if it wins by more than run-to-run noise on the
  synthetic corpus and does not lose on any class.
- `frugal verify`, `frugal annotate check`, `frugal tree OBJ-001`; no change to `bench/results`.

## Risks
- Over-reads: 8-byte token loads and 32-byte windows must never read past the buffer (guards `end - p >= 32`, scalar tail);
  tested with exact-size buffers under ASan.
- AVX2 downclock / port pressure on some CPUs: measured on this machine only (i7-11850H); results may differ on other hardware,
  so the dispatch stays compile-time with the SSE2 and scalar fallbacks (runtime CPU dispatch is a separate, later item).
- Gains may be small: tokens are short, and the per-token callback and double conversion dominate; the plan accepts "drop".
