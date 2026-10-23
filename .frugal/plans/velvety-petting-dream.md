# Plan: S3c (SSE2 16-byte window, validity first) then S4 (escape flag in the parse scan) — ISS-039/REQ-043, ISS-031/REQ-046/DES-025

Supersedes the S3a plan (done: tiny fields, ISS-038/048-051 `implemented`, matrix 209/209/196/209/209/209). Order from you: S3c, then S4.
Rules unchanged: keep a variant only if it beats noise (3%, worst 7.5%) and loses on no regime (CON-009); bit-identical to the scalar reference; six-preset
matrix; benchmarks pinned (`--cpu=2`, `setarch -R`, min of 5), cycles per token (S3c) and per byte/message (S4); nothing committed.

---------------------------------------------------------------------------------------------------------------------------------------
## S3c — SSE2 16-byte window with a whole-window validity test (ISS-039)

### Context
`number_walk`'s 16-byte window (`#if HL7CORE_NUMBER_WINDOW`, text.hpp ~L872-920) finds the separators of 16 bytes with SSE2, then validates **each token**
with `swar_int` (per-token validity, branch per token, break on the first failure). It is the whole fast path of an SSE2-only build (`sse2` preset,
`-march=x86-64`) and, in AVX2 builds, the path for windows the 32-byte window does not take (fewer than 32 bytes left, the `w16` row of the bench). The 32-byte
window already tests the *whole* window at once (digits | separators | signs at token starts, a digit after every sign, no 9-byte token) and then converts
without per-token validity. T0 measured the per-token validity at 3.8-8.5 cycles; the S2 notes expected -30..-40% on mixed and signed integers for the SSE2
build (-9..+3% so far).

### Design (D-c)
New `detail::number_window16<Sink>` beside `number_window32` (same contract: converts the complete tokens of the window, moves `p` past the last separator,
returns false with `p` at the first offending token): 16-bit masks from `cmpeq`/`sub`+`min_epu8`/`movemask` (SSE2 only, no new instruction set), `bad` =
`~(mdig|msep|sg) | ((sg<<1)&~mdig) | run9 | ((sg<<1)&run8)` restricted to the bytes up to the last separator (16-bit run tests), empty tokens skipped, then per token
`swar_value((w ^ 0x30..) << (8*(8-len)))` with the sign set by an or into bit 63 (`-0` gives -0.0) and **no per-token validity**; token loads use the
`end`-bounded form of `number_window32` (8 bytes at the token, or the 8 ending at `end`), so the `end - p >= 16` gate stays. Counters: `tok_w16` as now.
Added next to the old window as `NumWin::w16v` so both are measured on the same build; the loser is removed.

### Steps (each ends with matrix, `frugal index`, `annotate check`, `status`; no commit)
- **C0 baseline:** a second release build with `-DHL7CORE_MARCH=x86-64` (`build/release_sse2`, scratch) next to `build/release`; `hl7core_simd_bench --filter=number/` rows
  `w16` for every regime (L1..L8, mixed 1-5, signed 1-5, `int_chg8-64`, `int_L3_f4-8`, `int_L6_f4-8`, `short_fields`, decimals, `fld_L*_n*`) on both builds,
  cycles/token and cycles/field; recorded in SIMD_BASELINE.
- **C1 kernel + parity:** `number_window16`, `NumWin::w16v` (bench variants `w16v`, `bulk_w16v`), wired into `number_walk` and `decode_numbers`; `simd_parity_test.cpp`
  gets `w16v` in `check_case` (callback and bulk, caps, every shape/offset already generated there), exact-size buffers under asan.
- **C2 measure/decide:** keep `w16v` (and delete the old inline window) only if it beats noise on the sse2 build's integer regimes and loses on no regime on either
  build; otherwise remove it and record the numbers. Docs: SIMD_BASELINE S3c section, DES entry, ISS-039 `implemented` (or its outcome).

---------------------------------------------------------------------------------------------------------------------------------------
## S4 — escape flag in the parse scan (ISS-031, REQ-046, DES-025)

### Context
`Message::parse_impl<V>` (core/src/message.cpp) scans the body in `V::kW`-byte blocks (`Sse2Scan` 16, `Avx2Scan` 32) with `masks()` giving the field-separator and
CR/LF masks, plus a scalar tail and a scalar reference (`ScalarScan`). `unescape` (text.hpp) memchr-searches every field it is given for the escape character.
REQ-046: `Message::has_escape()` set by the scan, so a handler can skip `unescape` and its memchr for the whole message when false; accepted when it equals a
scalar search for every message of the corpora (non-default escape characters included) and the tokenize overhead is measured. DES-025: one extra compare and
movemask per block ORed into a per-message accumulator; kept only if the tokenize overhead is below the saving in handler loops.

### Design (D-4)
- **Semantics (to confirm):** `has_escape()` is true iff `seps.esc` occurs in the body **outside the encoding-characters field** (bytes 4..ek of MSH): that field
  contains the escape character by construction, so a plain search would always be true. Documented in message.hpp.
- **Scan:** `masks()` gains the escape compare (`cmpeq` + `movemask`: 2 uops per block); the per-block value is ORed into one accumulator; blocks that overlap the
  encoding field (`i < ek`) mask off the bits below `ek` (a predictable branch, first block only); the scalar tail compares `c == esc`; the scalar reference does
  the same. `Message::clear()` resets the flag; copies/moves carry it. If the extra work shows in the per-block cost, the alternative measured against it is
  `memchr` over `body[ek..)` after the scan (candidate B).
- **Handler loop:** the benchmark's handler-like loop unescapes every text field (OBX.5 of non-numeric types, PID names, NTE) with `unescape`, once unguarded
  and once behind `if (!m.has_escape())`; the saving per message is reported next to the tokenize overhead.

### Steps
- **E0 baseline:** micro-bench group `escape/` in `simd_bench.cpp` (`--filter=escape/` skips the other groups' self-checks): `parse` cost per message and per byte for the
  fixtures (ADT, ORU with waveform, a text-heavy NTE message, a message with escapes) on avx2 and sse2 builds, and the unguarded handler loop.
- **E1 implementation:** `has_escape_` in `Message` (message.hpp), the three scan paths in message.cpp, the accessor with its comment.
- **E2 tests (persisted):** `message_test.cpp`: `has_escape()` equals `body.find(esc, ek) != npos` for every fixture and corpus message, for messages with the escape
  character placed at every position 0..80 of a long body (block and header edges, CRLF and LF), for non-default escape characters (`MSH|!@#$`-style, 5-character
  encoding field), and for all three scan kernels (`parse_as`); a message with no escape; an escape only in MSH.2.
- **E3 measure:** tokenize overhead = parse with and without the flag (the same bench source against a library built with the flag compiled out by a temporary macro,
  removed afterwards), pinned min of 5, per message and per byte; handler loop saving; the runner's tokenize-only mode on a synthetic corpus as the end-to-end check.
- **E4 docs/items:** SIMD_BASELINE S4 section, DES-025 reworded to what was built (semantics, mask of the encoding field), ISS-031/REQ-046 `implemented` (or the outcome if
  the overhead exceeds the saving: reported to you, not decided silently).

---------------------------------------------------------------------------------------------------------------------------------------
## Items (proposal `s3c-s4-items.json`: dry run, your confirmation, `--apply`; approvals via your permission prompt)
ISS-039 and ISS-031 already exist and are the parents. New: DES (S3c validity-first 16-byte window, implements REQ-043); tasks part_of REQ-043 / REQ-046 for the
steps above (S3c: C0 baseline rows, C1 kernel + parity, C2 measure + docs; S4: E1 implementation + tests, E3 bench + docs). DES-025 gets reworded (not new).

## Risks
S3c may land inside noise on the AVX2 build (the 16-byte window is a fallback there) and only win on the SSE2 build — then it stays only if the SSE2 gain is real and
nothing loses; the `end - p >= 16` gate keeps tails on the same path as today. S4: the encoding-field mask must not cost the common block; `has_escape()` must also
be right for a body whose first block is shorter than the header (small messages); per-block cost of two more uops is the thing measured.

## Verification
`tools/test_matrix.sh` (six presets); parity and message tests under asan/asan-avx2; `frugal test --changed`; benchmark rows pinned, min of 5, on both the avx2 and the sse2 release builds.
