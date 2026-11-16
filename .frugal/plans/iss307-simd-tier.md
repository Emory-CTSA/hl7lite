# ISS-307: one per-call SimdTier template parameter for every tiered kernel (R24), fixing ISS-210

Draft 2026-11-16, read-only survey. Unblocks ISS-220 (kernel_bench waits for this, owner 2026-11-16 Q1/Q2).

## What the code shows
- Three enums for one concept: `SimdTier {scalar, sse2, avx2}` engine.hpp:47 (caps only); `detail::Scan` message.hpp:114 (run-time arg
  of `parse_as` message.cpp:306, `valid_utf8_as` batch.cpp:312); `NumWin` f64.hpp:125 (template, clamped to `kNumWinMax` f64.hpp:895-916).
- Per build (`#if`) only: `decode_ints` ints.hpp:413-490 (AVX2 or scalar, no SSE2 path); `decode_floats_impl<bool UseWindow>`
  f32.hpp:675-763 (AVX2 or scalar; `UseWindow=false` has no caller); `for_each_split` split.hpp:114-121 over `split_mask` :30-109
  (memchr / SSE2 / AVX2); `find_boundary` corpus.cpp:21-73, plus a second, memchr-only copy of the boundary search inside
  `RecordSplitter::next` :101-127; `delim_mask16` slicer.hpp:43-63 (SSE2 or scalar; no AVX2).
- ISS-210: `kBuildTier` engine.hpp:104-111 follows HL7CORE_NUMBER_WINDOW, so `IntEngine` :199 and `F32` :222 claim sse2 in an SSE2
  build that runs scalar. Nothing else reads `caps.simd` (grep); tools/gen_engine_parity.py ignores tiers.
- Latent bug: kernels/simd.hpp:6-18 reads HL7CORE_HAVE_SSE2/AVX2, defined only in message.hpp:30-35; a file including a kernel
  header first silently gets scalar kernels (`#pragma once` freezes the macros; one-definition-rule break). No file does it today.

## Design
1. `kernels/simd.hpp` becomes the one tier header (R14): the HAVE_* macros (moved from message.hpp, which includes simd.hpp),
   `SimdTier` (moved from engine.hpp), `kMaxTier` = highest compiled tier from the compiler's ISA macros (derived, no literal),
   and `pick(T, tiers)` = highest tier in a kernel's tier set that is <= T (scalar always present) - the NumWin clamp rule.
2. Each tiered kernel takes `SimdTier T = kMaxTier` (first template parameter where F is deduced) and has one tier-set constant beside
   it, built from the same macros: ints {scalar, avx2}, f32 {scalar, avx2}, split {scalar, sse2, avx2}, boundary {scalar, avx2},
   delim_mask16 {scalar, sse2}, f64 {scalar, sse2 (w16), avx2 (lock8)}. Vector code stays inside its `#if` (MSVC/scalar builds) and
   gains `if constexpr (pick(T, set) == ...)`. Scalar tier = no hl7core vector intrinsics (also drops the 16-byte token-end compare,
   ints.hpp:460-465), matching the FORCE_SCALAR build. `decode_floats_impl`'s bool becomes the tier.
3. `find_boundary<T>` declared in corpus.hpp `detail`, defined plus explicit instances for the compiled tiers in corpus.cpp
   (the `valid_utf8_as` pattern); the scalar tier is the memchr loop; `RecordSplitter::next` keeps one body calling
   `find_boundary<kMaxTier>`.
4. ISS-210: `EngineCaps::simd` = `pick(kMaxTier, <kernel tier set>)` per engine; `kBuildTier` removed.
5. Callers (engines, extract.cpp, bed_rows.cpp, slice_field, RecordSplitter) keep the default; no call-site edits.

## Edit scope
`core/include/hl7core/kernels/simd.hpp`, `core/include/hl7core/message.hpp`, `core/include/hl7core/engine.hpp`,
`core/include/hl7core/engines/ints.hpp`, `core/include/hl7core/engines/f32.hpp`, `core/include/hl7core/engines/f64.hpp`,
`core/include/hl7core/kernels/split.hpp`, `core/include/hl7core/slicer.hpp`, `core/include/hl7core/corpus.hpp`, `core/src/corpus.cpp`,
`core/tests/decode_ints_test.cpp`, `core/tests/decode_floats_test.cpp`, `core/tests/text_test.cpp`, `core/tests/slicer_test.cpp`,
`core/tests/corpus_test.cpp`, `core/tests/engine_test.cpp`, `docs/API_REVIEW_2026-11-14.md` (5.4.1 "Tier chosen", R24 status).
Not touched: extract.cpp/.hpp, simd_bench.cpp (in use by other work).

## Sequence
simd.hpp + message.hpp (macros, SimdTier, kMaxTier, pick) -> engine.hpp caps (ISS-210) -> split, delim_mask16 -> ints, f32 ->
find_boundary -> tests -> gate. Before stage 9 (it moves corpus.cpp to framing).

## Tests (extend existing files; seeded synthetic inputs in exact-size heap buffers so ASan sees overreads)
Every compiled tier equals the scalar tier: decode_ints (4 types), decode_floats and decode_floats_marked (bit-equal values, counts,
bad_at, empty), for_each_split (lengths 0..80 across 8/16/32), delim_mask16 (tails), find_boundary (extend the terminator-soup test,
corpus_test.cpp:133; closes ISS-216's boundary half). engine_test: caps.simd equals the kernel tier per build. Run in release, scalar
and sse2 presets (tools/test_matrix.sh).

## Gates
Builds of all presets; `frugal test`; disassembly: `tools/symhash.sh` on release libhl7core.a, A vs B, matching bodies across the
renamed template symbols. Identical -> no timing gate (owner rule); otherwise G-keep best of 9 on the hot path. ASan at phase close.

## Risks
Template renames change symbol names (compare bodies, not names). Turning a plain function into a template breaks `&decode_floats`
(no users today). corpus.cpp is also edited in stage 9 (do ISS-307 first).

## Owner questions (recommendation in brackets)
Q1 Fold `detail::Scan` into SimdTier (`using Scan = SimdTier`, same values; parse_as/valid_utf8_as keep the run-time argument)? [yes:
   one term; NumWin stays, it selects windows (N18)]
Q2 Forcing a tier a kernel lacks: clamp to the highest tier it has (NumWin rule) or compile error? [clamp; tests and the bench label
   rows with the tier set]
Q3 Parameter on kernels only, not on engines / slice_field / RecordSplitter? [yes; an engine parameter changes every engine type]
Q4 No `sse4` enumerator and no AVX2 delim_mask16 (16-byte mask) in this item? [yes; SSE4 tiers are separate R24 work]
Q5 Replace RecordSplitter::next's second (memchr) boundary search with find_boundary<scalar>? [yes; changes non-v3 builds only]

## Trace map
ISS-307 > REQ-058 > CAP-001 > OBJ-001; fixes ISS-210 (REQ-058); half of ISS-216 (sample_tokens half goes at 5f); unblocks ISS-220;
R24, R14, CON-007, REQ-065, owner Q4 2026-11-14. Proposed: $tierdes (design) part_of CAP-001, implements REQ-058.
Markers: `frugal: ISS-307` and the design ID on SimdTier/kMaxTier/pick and each tier set; `frugal: ISS-210` on the caps;
`frugal: verifies ISS-307` on the five parity tests; `verifies ISS-210` (engine_test); `verifies ISS-216` (corpus_test).

## Owner decisions 2026-11-16
Q1 yes (Scan = SimdTier alias; NumWin stays). Q2 clamp to the highest tier the kernel has AND issue a warning: a forced tier the
kernel lacks emits a compile-time diagnostic (e.g. a `[[deprecated("...")]]`-attributed marker named in the clamped `if constexpr`
branch), so the clamp is visible at build time. Q3-Q5 as recommended. Macro bug: fix in step 1 plus a regression test (a test file
that includes only kernels/split.hpp and static_asserts the compiled tier).
