# ISS-087: split text.hpp into kernels/ and engines/ behind the full timing gate

Draft 2026-11-16 at 8f9f4f7 (overnight rule, .frugal/plans/step5-refactor.md). Decided layout: D18 (velvety-petting-dream.md:55,
"`core/include/hl7core/engines/`, `kernels/`"); API_REVIEW_2026-11-14 Rec. 4 (splitters, f64 walker, f32 decoder, int decoder;
`NumberStats` to its own perf-hook header); the later move to core/parse/parsers is step 10 (ISS-207), not here.

## Design
Pure move of code, byte-for-byte; no renames of functions (the section 3 renames `parse_f64_token`, `decode_f32` ... are not
decided per name: out of scope). Definition order inside each engine is kept; shared primitives move earlier (definition before use).
- `kernels/simd.hpp`: the tier macros (HL7CORE_NUMBER_WINDOW, _WINDOW32) and HL7CORE_HOT / _LAMBDA_HOT / _NOINLINE.
- `kernels/split.hpp`: split_memchr, split_mask, for_each_split, for_each_repetition/component/subcomponent.
- `kernels/number_stats.hpp`: NumberStats, kNumberStats, number_stats(), number_stats_reset(), HL7CORE_NSTAT (the perf-hook header).
- `kernels/swar.hpp`: swar_int, is_number_char, swar_value.
- `kernels/lock.hpp` (AVX2): LockGeo, lock_geo, LockGeoDots, LockVec, lock_vec, lock_load, lock_ok, lock_ints, LockPm, lock_pm_vec,
  lock_pm_ok, SignCtl, ints_reduce, lock_vec_dot, lock_pm_vec_dot, floats_reduce (used by f64, ints and f32).
- `engines/f64.hpp`: kPow10, parse_double, for_each_number_split, sinks, batch_to_double, emit4, stride kernels, number_window32/16,
  LockFill and the f64 lock runs, number_dlock, NumWin, number_walk(_as), for_each_number_f64, decode_numbers_f64.
- `engines/ints.hpp`: decode_ints and its detail. `engines/f32.hpp`: float_token ... decode_floats, decode_floats_marked.
- `text.hpp`: umbrella (includes all of the above, so every includer is unchanged) plus the deprecated forwarders
  (decode_numbers x2, for_each_number) and the `NumberCount` alias.
- N17 (agreed, partial): the moved code spells `NumberCounts`; the `NumberCount` alias stays in text.hpp for its outside users
  (bed_rows.cpp is untouchable tonight; runner, `_bench`, benches, tests): migrating them and removing the alias is left to 5f
  (one pass when bed_rows.cpp goes), not churned twice.

## Edit scope
`core/include/hl7core/text.hpp`, `core/include/hl7core/kernels/simd.hpp`, `core/include/hl7core/kernels/split.hpp`,
`core/include/hl7core/kernels/number_stats.hpp`, `core/include/hl7core/kernels/swar.hpp`, `core/include/hl7core/kernels/lock.hpp`,
`core/include/hl7core/engines/f64.hpp`, `core/include/hl7core/engines/ints.hpp`, `core/include/hl7core/engines/f32.hpp`;
`core/include/hl7core/report.hpp` (comment) and docs naming text.hpp's contents (`docs/DESIGN.md`, `docs/API_REVIEW_2026-11-14.md`
status), `core/CMakeLists.txt` only if headers are listed by name. Not touched: `core/src/session.cpp`, `core/src/bed_rows.cpp` and their headers.

## Tests
No new logic path (code moved, not changed): no new test. One check that each new header is self-contained (compiles alone) only if
an existing header-compile test exists to extend; otherwise none (offer it). Existing parity/decoder tests cover behaviour.

## Gates
1. Object identity: release objects of every TU that includes text.hpp disassemble identically A vs B (objdump -d, addresses
   stripped); differences are listed.
2. Full timing gate (owner): every kernel row (core benches: simd/doubles/ints/floats, best of 9) and every pstat.py row
   (best of 9) A = 8f9f4f7+ISS-292, B = this change: no row slower outside the spread; layout rule (cycles-only, identical
   instructions, path not run) flagged, not a failure.
3. builds (dev, release), frugal test (full), tools/test_matrix.sh (all presets: scalar/sse2 change which headers compile).
Fail: revert, save the patch to build/meas/iss087.patch, numbers into ISS-087.

## Risks
Inlining/layout change (D18: once 13 -> 21 cycles): mitigated by identical-object check. Install/packaging if headers are globbed.

## Owner questions
None blocking. Q (recommend yes, done here): `NumberStats` header named `kernels/number_stats.hpp` (the "perf-hook header").

## Trace map
ISS-087 > REQ-065 > CAP/OBJ (frugal tree); depends on ISS-086 (implemented). Related: R14/R24 (step 8), N17 (ISS-191), ISS-207.

## Result (2026-11-16)
- Object identity (release, 35 objects): 32 identical; hl7core_runner.cpp, doubles_bench.cpp, simd_bench.cpp differ in function and
  section order only (same instructions per function; one call in simd_bench's walk_sum<w32> is shown under a different nearest
  symbol because of the new order). libhl7core, session.cpp, extract.cpp, bed_rows.cpp objects: identical.
- Owner 2026-11-16: identical disassembly is enough for a pure move. Measured anyway before that decision: pstat.py best of 9
  (15 rows): identical instructions, every cycles B/A 0.995-1.005 within the spread; doubles_bench 93 rows, none slower outside the
  spread. The simd_bench A/B run was stopped after the decision.
- `NumberCount` alias in text.hpp (N17 partial, as planned). builds, frugal test (full) PASS, tools/test_matrix.sh: see report.
