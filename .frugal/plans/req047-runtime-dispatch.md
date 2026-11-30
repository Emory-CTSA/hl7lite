# REQ-047 runtime CPU dispatch: design draft (2026-11-30)

Owner review 2026-11-30: R14 kept (x86-64-v3 baseline, no v2 floor); R24 without an SSE4 tier (option b); REQ-047 rescoped to
AVX-512 kernels picked at run time on the v3 baseline, deferred until AVX-512 hardware. This draft is kept as a record: its
per-message dispatch, ODR containment and ISA-leak guard apply when the AVX-512 work starts. Questions 3-8 are moot; the
proposed items are not applied.

## Context
REQ-047: one binary built without -mavx2 selects the AVX2 scan and decode kernels on an AVX2 CPU; forced scalar and SSE2
switches for tests; parity tests on every kernel. Phase F, design item first (`.frugal/plans/phase-f.md` section 2). Today the
tier is fixed at compile time: `CMakeLists.txt:59-62` (`HL7CORE_MARCH` default `x86-64-v3`), `kernels/simd.hpp:12-32`
(`HL7CORE_HAVE_SSE2/AVX2`, `HL7CORE_NUMBER_WINDOW(32)` from `__SSE2__`/`__AVX2__`), `kMaxTier` (`simd.hpp:57-64`) as each
kernel's default; DES-051 tier-set and clamp machinery (`simd.hpp:66-101`). Wheels keep the v3 floor until this lands.

## 1. Inventory (paths under core/parse/ unless noted)
| kernel | ISA branch | tiers | callers | selection today |
|---|---|---|---|---|
| message scan `parse_impl<Scan>` | `parsers/message.cpp:78-121`, `parse_as` `:414-420`, `parse()` `:428-434` | scalar, sse2, avx2 | `extract.cpp:220`, `extract_site.cpp:1648`, `cabi/src/c_api.cpp:1072` | out of line; highest compiled tier by `#if`; `parse_as(Scan)` switches only over compiled tiers (`message.hpp:105-120`) |
| `valid_utf8` | `records/batch.cpp:267-336` | scalar, sse2, avx2 | out of line, per cell: `extract_internal.hpp:269,288`, `extract_put.cpp:598,701,745`, `extract.cpp:292,383,404,428`, `extract_site.cpp:1376,1387,1647` | `#if` at `batch.cpp:329-336` |
| `delim_mask16` (slicer) | `dispatch/include/.../slicer.hpp:28-30,53-82` | scalar, sse2 | inline in `slice_field` (`slicer.hpp:195,232`) <- `extract_put.cpp:497` | `kDelimTier` |
| `for_each_split` | `parsers/include/.../kernels/split.hpp:18-20,37,54,122-135` | scalar, sse2, avx2 | inline everywhere (f64 walk, sites, validate) | `kSplitTier` |
| f64 number walk | `decoders/f64.hpp:127-936` | scalar, sse2 (w16), avx2 (lock8) | inline via `engines/f64_engine.hpp:16-18` | `kNumWin` (`f64.hpp:895-901`) |
| `decode_floats(_marked)` | `decoders/f32.hpp:145,675-809` | scalar, avx2 | `engines/f32_engine.hpp:77`, `extract_put.cpp:122,360`, `extract_site.cpp:1176` | `kF32Tier` |
| `decode_ints` | `decoders/ints.hpp:110-490` | scalar, avx2 | `engines/int_engine.hpp:46` | `kIntsTier` |
| lock group primitives | `kernels/lock.hpp:9` | avx2 only | f64, f32, ints kernels | `#if` |
| `list_gaps` | `extract_internal.hpp:20-22,185-200+` | scalar, sse2 | `extract_put.cpp:364` | `#if` |
| `find_boundary` (tools/io) | `tools/io/include/hl7core/io/split.hpp:18-41`, `split_scan.hpp:11`, `tools/io/split.cpp:18-79` | scalar, avx2 | RecordSplitter (not in the wheel) | `kBoundaryTier` |
| caps report | `engines/engine.hpp:79` and the engines | - | `eval/tests/core/engine_test.cpp:257-265` | constexpr |
| ISA check (ISS-406) | `kernels/isa_check.hpp:14-42`, `cabi/src/c_api.cpp:116-127` | baseline/v2/v3 | C handle constructors | `kBuildIsa` |

Outside the library: runner sinks `eval/benches/runners/hl7core/hl7core_runner.cpp:35,152,239` (flags in its CMakeLists:4);
calibration `tools/calibrate/calibrate.cpp:39`, `cmake/Calibrate.cmake:37` (KJUMP needs AVX2); bench glue
`eval/benches/glue/CMakeLists.txt:25-34`. Tests: `simd_parity_test.cpp:612-630`, `kernel_tier_test.cpp:12-30`,
`corpus_test.cpp:160,168,209`, `decode_floats_test.cpp:582`, `decode_ints_test.cpp:289`, `text_test.cpp:420`,
`slicer_test.cpp:306`, kernel_bench `--check` (`core/CMakeLists.txt:92-106`). Matrix presets (`CMakePresets.json:69-119`):
scalar (x86-64 + FORCE_SCALAR), sse2 (x86-64), x86-64-v2, test-avx2 (v3), asan (x86-64), asan-avx2 (v3), tsan (x86-64).

## 2. Options
Lessons: lost inlining cost +96 instructions per get (ISS-436); a per-token call cost -20% (DES-024, `simd.hpp:33-34`). Kernels
are header templates inlined into the extractor TUs, so a per-kernel call boundary lands inside per-field or per-token loops.
- A. GCC `target_clones` per kernel: header kernels become ifunc calls at every call site (per field, per cell, per 16 bytes);
  callers cannot inline them; poor fit for templates and lambdas. Reject for the hot path.
- B. Per-TU tier variants plus a table resolved once: full inlining inside each variant (the AVX2 variant is today's v3 code).
  Risk: COMDAT/ODR - an inline function emitted in a v3 TU and a v2 TU folds to one copy; if the v3 copy wins, baseline code
  runs VEX (SIGILL on old CPUs). Duplicate strong symbols fail at link time. Viable with containment.
- C. ifunc resolvers: same indirection as B, ELF/glibc only, resolvers run before sanitizer setup, no in-process forcing. Reject.
- D. Per-tier template instantiation with one dispatch per message or batch: DES-051 already gives kernels a `SimdTier T`;
  but GCC needs an avx2 target where the template is defined, so the avx2 instantiation must live in a v3 TU (or the kernel
  headers be re-included under `#pragma GCC target`, Highway style, about 2,000 lines). In practice D needs B's per-TU build.
- E. Whole-library variants chosen at load: `_core` built for v2 and v3 (release `_core.abi3.so` 2.5 MB), picked at import.
  No ODR risk, zero hot-path cost, exact parity; not "one binary", and the C ABI library needs a loader shim. Owner question.

## 3. Recommended design: B + D
Compilation:
- `HL7CORE_MARCH` default `x86-64-v2`. On x86-64 GCC/Clang, when the baseline lacks `__AVX2__`, an OBJECT library compiles the
  hot TU set again with `-march=x86-64-v3 -DHL7CORE_TIER_VARIANT=2`, added after the baseline objects. First cut: the scan
  kernels and `parse_impl` of `parsers/message.cpp`, the utf8 kernels split out of `records/batch.cpp`, `extract.cpp`,
  `extract_put.cpp`, `extract_decode.cpp`. `extract_site.cpp` (SiteLayer, inline members) stays baseline in the first cut and
  reaches the tiers through the per-call switches; widen only if the screen shows a cost.
- `HL7CORE_MARCH` v3/native: no variant, today's behaviour (the screen's A side).
- `HL7CORE_HAVE_*` keep meaning "what this TU was compiled with".

ODR containment:
1. Every function compiled in the v3 variant has a symbol distinct from baseline ones: hot members as member templates on `T`
   explicitly instantiated per variant; engines `decode<T>`; `slice_field<T>` -> `delim_mask16<T>`, `list_gaps<T>`,
   `valid_utf8_t<T>`; kernels pass the requested `T` to sub-kernels, not the clamped tier, so `X<sse2>` never compiles in both
   a v2 and a v3 TU.
2. Non-template definitions in variant TUs compile once (baseline only, or cold code moved out); hot functions stay in one TU.
3. ISA-leak guard ctest: objdump of `libhl7core-c.so`, `_core*.so` and one test binary fails on any VEX/EVEX instruction in a
   function whose name lacks the avx2 tier argument.
4. `kMaxTier` and the `k*Tier` defaults get internal linkage (they differ between TUs); hot paths stop relying on defaults.

Dispatch: one predictable `switch (tier_)` with direct calls per message: `parse()` (`message.cpp:427-435`);
`ParsePlanExtractor::store_record`, `store_rows`, `store_message` (`extract.cpp:49-65,205-245,822-879`; reached per message
from the C ABI and per OBR group or fixed output from SiteLayer); the public `valid_utf8` for code outside the tiers. No
dispatch inside token or cell loops. `ParsePlanExtractor` holds `SimdTier tier_` from `active_tier()` at construction.

Tier resolution (new `kernels/cpu_tier.{hpp,cpp}`, reusing `cpu_has` from `isa_check.hpp:24-35`): once per process; avx2
needs the full v3 feature set (AVX2, BMI1/2, FMA, LZCNT, MOVBE, F16C); sse2 is the baseline; no hardware literals (CON-007).

Forcing for tests: env `HL7CORE_SIMD_TIER=scalar|sse2|avx2|auto` (read once; above the CPU is clamped with one stderr note);
internal `detail::force_tier(SimdTier)` for in-process parity tests; read-only `hl7core.simd_tier()` and a C getter.
`HL7CORE_FORCE_SCALAR` stays as the no-intrinsics compile check.

Presets and parity: scalar and sse2 presets unchanged; the x86-64-v2 preset becomes the dispatch build and `test_matrix.sh`
runs its ctest with `HL7CORE_SIMD_TIER=scalar`, `sse2`, `avx2`; test-avx2 stays static v3; asan becomes dispatch plus one
forced-sse2 run (asan-avx2's future: owner). Per-kernel parity files get a v3 variant TU that SKIPs on CPUs without v3. New
end-to-end parity: the corpora through Session/extractor under each forced tier give identical batches. kernel_bench built
with the variant flags so ISS-220 records keep an avx2 column.

ISS-406: `kBuildIsa` v2 in baseline TUs; `isa_error` refuses only pre-v2 CPUs; static v3 builds keep today's behaviour.
Wheel floor: x86-64-v2. Calibration: the AVX2 KJUMP calibration compiles with v3 flags.

## 4. Verification
1. Parity: every kernel x tier in one dispatch binary; end-to-end forced-tier parity; Python under the env variable.
2. ISA-leak guard ctest.
3. Instruction screen: pstat A = static v3 runner, B = v2 + dispatch runner (the runner's own TU at v3 so its SIMD sinks do not
   confound), hot extraction rows (churn and stays) and OPS rows within noise; cycles via gate.py on a quiet machine only.
4. Matrix with the tier runs; ASan once per stage.
5. ISS-406 on a forced non-AVX2 `has()`: the dispatch build runs at sse2; a static v3 build refuses cleanly.

## 5. Sequence
T1 spike -> T2 tier resolution, T3 CMake -> T4 thread `T` -> T5 guard -> T6 parity -> T7 presets/runner -> T8 gate -> T9 floor/docs.

## 6. Proposed items (not applied)
```json
[
  {"ref":"$1","type":"design","title":"Runtime CPU dispatch: x86-64-v2 baseline plus an x86-64-v3 compiled variant of the hot TUs, one SimdTier switch per message","body":"Plan .frugal/plans/req047-runtime-dispatch.md. Hot TUs compiled again with -march=x86-64-v3; hot extractor members and engine decode are templates on SimdTier, explicitly instantiated per variant; parse() and the ParsePlanExtractor store entries switch once per message on a tier resolved at construction (CPUID; HL7CORE_SIMD_TIER and detail::force_tier for tests). No dispatch inside token or cell loops (ISS-436, DES-024). ODR containment: distinct symbols per tier plus an objdump ISA-leak ctest. Rejected: target_clones/ifunc per kernel. Wheel floor x86-64-v2; ISS-406 refuses only pre-v2 CPUs.","links":{"implements":["REQ-047"]}},
  {"ref":"$2","type":"issue","title":"REQ-047 spike: v3 variant of extract_put.cpp + message.cpp, ISA-leak check, instruction screen vs static v3","tags":["task"],"body":"Go/no-go for the design: pstat hot rows within noise, no VEX outside tier-2 symbols; record compile time and .so size growth.","links":{"part_of":["$1"]}},
  {"ref":"$3","type":"issue","title":"Tier resolution: active_tier(), HL7CORE_SIMD_TIER, detail::force_tier, ISS-406 floor v2, tier reporting in C ABI and Python","tags":["task"],"links":{"part_of":["$1"],"depends_on":["$2"]}},
  {"ref":"$4","type":"issue","title":"CMake: HL7CORE_MARCH default x86-64-v2, v3 variant object library for the hot TUs, Calibrate.cmake v3 flags","tags":["task"],"links":{"part_of":["$1"],"depends_on":["$2"]}},
  {"ref":"$5","type":"issue","title":"Thread SimdTier through engines, slicer, list_gaps, valid_utf8 and the hot ParsePlanExtractor members; per-message switch at parse() and store entries","tags":["task"],"links":{"part_of":["$1"],"depends_on":["$3","$4"]}},
  {"ref":"$6","type":"issue","title":"ISA-leak guard ctest: no VEX/EVEX instruction outside SimdTier avx2 symbols in the shipped libraries","tags":["task"],"links":{"part_of":["$1"],"depends_on":["$4"]}},
  {"ref":"$7","type":"issue","title":"Parity on every kernel per tier in one dispatch binary (v3 variant test TUs, end-to-end forced-tier parity, Python env run)","tags":["task"],"links":{"part_of":["$1"],"verifies":["REQ-047"],"depends_on":["$5"]}},
  {"ref":"$8","type":"issue","title":"Matrix presets and test_matrix.sh tier runs; runner and kernel_bench v3 flags for the screen","tags":["task"],"links":{"part_of":["$1"],"depends_on":["$5"]}},
  {"ref":"$9","type":"issue","title":"REQ-047 gate: instruction screen static v3 vs v2+dispatch, matrix, ASan once","tags":["task"],"links":{"part_of":["$1"],"depends_on":["$6","$7","$8"]}},
  {"ref":"$10","type":"issue","title":"Wheel ISA floor to x86-64-v2; update ISS-559 note, phase-f.md and install docs","tags":["task"],"links":{"part_of":["$1"],"depends_on":["$9"]}}
]
```

## 7. Open questions for the owner
1. R14 conflict: `docs/API_REVIEW.md:714` (owner 2026-11-07) chose "v3 baseline (not v2 + AVX2 clone)", multi-versioning
   reserved for AVX-512; phase-f.md section 1 says the floor drops to v2. Does v2 now supersede R14?
2. SSE4 tier: R24 (`API_REVIEW.md:724`) names an SSE4/SSSE3 tier; `SimdTier` has scalar/sse2/avx2 only. In scope?
3. Option E (two whole `_core` builds chosen at import) instead of one binary?
4. Hot set: keep `extract_site.cpp` at baseline in the first cut?
5. tools/io `find_boundary` (not in the wheel): in scope or a follow-up?
6. Forcing: env plus internal API only, or also a public Python/C setter?
7. Presets: replace asan-avx2 (the per-stage run) with asan dispatch plus a forced-tier run? Should the dev preset build the
   v3 variant (extra compile time) or offer a static-tier option?
8. Lower-tier wins (`docs/KERNEL_SELECTION.md`) stay measurements only; the design could route avx2 to a lower-tier kernel at
   compile time later if the owner decides an override.

## Trace map
- REQ-047 > design ($1) > tasks $2-$10 (proposal above, applied after owner review).
