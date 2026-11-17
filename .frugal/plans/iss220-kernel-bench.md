# ISS-220: kernel_bench and the per-kernel, per-ISA-level selection table (R24) — plan only, owner decision needed

Draft 2026-11-16 (overnight rule, .frugal/plans/step5-refactor.md). Not implemented: the item's output conflicts with the later owner
decision Q4, and its prerequisites are not built (below).

## Item vs recorded decisions
- Item (before 2026-11-14): kernel_bench in eval/benches/micro; every implementation of every tiered kernel (API_REVIEW 5.4.1) on short
  fields, long NA lists, long messages; v2 build (scalar/SSE2/SSE4) and v3 build (+AVX2); output a checked-in selection table
  {v2, v3} per kernel with its measurements; >= 2 v3 machines before an entry is fixed (CON-007).
- Q4 (owner 2026-11-14): CPUID picks the highest compiled tier at load by default; a per-kernel override only when kernel_bench shows a
  consistent loss on >= 2 machines, with provenance; a table measured on one machine is a tuned literal (AGENTS rule 2).
- So with one machine the table can hold measurements only, no selection entries; and nothing at run time reads a table (no
  multi-versioning yet, R14).

## Prerequisites not built
1. No `x86-64-v2` preset (R24 agreed; CMakePresets.json has scalar, sse2, release v3).
2. No SSE4/SSSE3 tier in any kernel (5.4.1): a v2 build runs the SSE2 or scalar paths.
3. Per-call tier forcing exists for 3 kernels only (`Scan` message scan, `valid_utf8_as`, f64 `NumWin`); decode_ints, decode_floats,
   for_each_split, find_boundary, slicer `delim_mask16` are per build (R24's one `SimdTier` template parameter is not done; kBuildTier
   is wrong for ints/f32, ISS-210).
4. eval/ does not exist (directory move, step 10, ISS-207).

## Proposed design (once decided)
- `core/bench/kernel_bench.cpp` (target hl7core_kernel_bench, HL7CORE_BUILD_MICROBENCH): one row per (kernel, tier, input), inputs
  short fields / long NA lists / long messages from a fixed-seed generator (as simd_bench); tiers: every per-call tier the build has,
  plus the build tier for the per-build kernels; best of N passes (N from the command line), TSC cycles/byte and ns/op; one JSON line
  per row with the build's -march and CPU model (provenance).
- `tools/kernel_table.py`: runs kernel_bench from each preset build (scalar, sse2, v2, release), merges rows into
  `docs/KERNEL_SELECTION.md` (measurements, machine, commit, date) with the selection column "highest compiled tier (Q4)" until a
  second machine shows a consistent loss; an override row names its machines.
- `CMakePresets.json`: `v2` preset (`HL7CORE_MARCH=x86-64-v2`); `tools/test_matrix.sh` gains it (R24).
Edit scope: `core/bench/kernel_bench.cpp`, `core/CMakeLists.txt`, `CMakePresets.json`, `tools/test_matrix.sh`, `tools/kernel_table.py`,
`tests/test_tools_kernel_table.py`, `docs/KERNEL_SELECTION.md`, `docs/TESTING.md`.
Tests: kernel_table merge/selection logic (pytest, `frugal: verifies ISS-220`); kernel_bench `--check` mode (every tier's output equal
to the scalar tier on the bench inputs) as a ctest. Gates: builds (all presets), frugal test, ASan; no product code changes, so no G-keep (off the hot path: best of 5 interleaved if a
product row is ever measured, owner 2026-11-16).

## Owner questions (with recommendations)
Q1 Under Q4, what does ISS-220 deliver now? (a) kernel_bench + a measurement record with provenance and no selection entries; (b) wait
for R24's `SimdTier` parameter and SSE4 tiers so every tier is measurable in one binary; (c) re-scope the item to "measurement
record", and file the selection table under R14 multi-versioning. [recommend (a) now, retitle per (c)]
Q2 Order: R24's per-call `SimdTier` parameter (and ISS-210 kBuildTier) before kernel_bench, so kernels are measured per call in one
build instead of per preset? [recommend yes: fewer builds, comparable runs; kernel_bench then needs no tools/kernel_table merge]
Q3 Add the `x86-64-v2` preset now (R24 agreed) even though no kernel has an SSE4 tier? [recommend yes, with ISS-220 or before]
Q4 Location: `core/bench/` until the step-10 move (item says eval/benches/micro)? [recommend yes]
Q5 Table file: `docs/KERNEL_SELECTION.md` (human-read, provenance) rather than a data file read by code (nothing reads it)? [recommend yes]

## Trace map
ISS-220 > REQ-058; R24, R14, CON-007, Q4; related ISS-210, ISS-216, ISS-207; API_REVIEW_2026-11-14 stage 8.

## Owner decisions 2026-11-16
Q1: wait for R24's per-call `SimdTier` parameter before building kernel_bench. Q2-Q5 as recommended (SimdTier and ISS-210 first;
add the x86-64-v2 preset; core/bench/ until step 10; docs/KERNEL_SELECTION.md). ISS-220 stays open, blocked on SimdTier.

## Refresh 2026-11-17 (ISS-307 per-call SimdTier now in the tree)
One release binary measures every tier of every kernel (no per-preset builds, no merge tool). Rows: decode_ints<int32_t,T>
(kIntsTiers), decode_floats_impl<T> (kF32Tiers), f64 number_walk_as<NumWin> mapped scalar/sse2=w16/avx2=lock8 (kF64Tiers; no SimdTier
entry), for_each_split<T>, delim_mask16<T>, find_boundary_tier<R>, parse_as/valid_utf8_as (run-time Scan). Inputs: short fields, long
NA lists, long messages (fixed-seed splitmix64). CLI `hl7core_kernel_bench [--check] [--reps=N] [--filter=S]`; pass size from the L2
size read at run time; JSON lines with kernel, tier, input, ns_op, ns_byte, cyc_byte, march, cpu, compiler. `--check`: every tier
equals scalar, as ctest `core:kernel_bench_check` (dev preset). Record docs/KERNEL_SELECTION.md (measurement record; "highest
compiled tier" for every kernel; no selection entries from one machine). Edit scope: `core/bench/kernel_bench.cpp`,
`core/CMakeLists.txt`, `docs/KERNEL_SELECTION.md`, `docs/TESTING.md`, `docs/API_REVIEW_2026-11-14.md`. Sequence: commit ISS-307 ->
kernel_bench + --check -> timing mode -> ASan at stage end -> record on a quiet machine after dev work (v3 release + a release
configure with -DHL7CORE_MARCH=x86-64-v2). No product code: no timing gate.
Owner questions: Q1 v2 record from a separate release configure (the x86-64-v2 preset is Debug, microbench off) [yes];
Q2 f64 rows only for scalar/w16/lock8 [yes]; Q3 retitle ISS-220 to "measurement record", selection table to R14 [yes];
Q4 decode_ints int32 only [yes]; Q5 --check ctest only in dev, matrix presets rely on unit parity tests [yes].
Owner decisions 2026-11-17: Q1 v2 record from a separate release configure (-DHL7CORE_MARCH=x86-64-v2), no new preset; Q2 f64 three mapped windows; Q3 retitle ISS-220 to a measurement record, selection table later under R14; Q4 decode_ints int32 only; Q5 --check ctest in the dev preset only.
