# ISS-289: `_bench` over the C ABI (plan only; owner decides per entry)

Draft 2026-11-16 at 8f9f4f7 (overnight rule; no code: the item says "the plan decides per entry", an owner decision).
Owner Q5 (API_REVIEW_2026-11-14): CON-011 stays as written; `_bench` stops binding C++ directly.

## State
`bindings/python/src/bench.cpp` (300 lines, pybind11) includes extract.hpp, message.hpp, profile.hpp, separators.hpp, text.hpp,
time.hpp. Entries and what they call today:
| entry | calls | C++ needed today |
|---|---|---|
| `scan`, `scan_one`, `scan_buffer` | `hl7cb_scan*` (core/bench_c, `hl7core/bench/scan_c.h`) | none: already a bench C entry point |
| `segment_field_table` | `ExtrasView` over `hl7c_column_info/data/offsets` | none: already a C ABI client |
| `extras_numbers` | `hl7core::decode_numbers_f64` per extras entry | f64 number engine |
| `extras_epoch_ns` | `hl7core::TimeParser{Profile{}}.parse` | time parser |
| `EqExtract` | `load_profile`, `PlanExtractor::set_value_rules/begin/plan`, `parse`, `decode_numbers` (f32), `for_each_number_f64` | plan per OBX + both engines |

## Options per entry (recommendation in brackets)
- scan*, segment_field_table: keep as they are [keep; only the includes go].
- extras_numbers, extras_epoch_ns: (a) bench-only C entry points in hl7core_bench_c (`hl7cb_decode_f64(text, len, comp, rep, out,
  cap, &counts)`, `hl7cb_epoch_ns(text, len, &ns)`), outside the product ABI like `hl7c_scan_*`; (b) product C ABI calls; (c) a
  Python reference decoder (puts a parser in Python: against ISS-193 "no rule or parser lives here"). [(a)]
- EqExtract: (a) bench C entry point `hl7cb_eq_*` (open with profile JSON, run(message) -> touched, tokens, per-OBX arrays via a
  callback or a caller buffer) in hl7core_bench_c, a port of the runner's process_eq; (b) drop the Python binding: the Python
  equal-work row calls the C++ runner (`--task` process_eq) as a subprocess; (c) product ABI (`hl7c_extractor_*` has no per-OBX plan
  query; adding one widens ABI 6 before its freeze). [(a): keeps the Python row's glue cost comparable to the other Python rows; (b)
  if the owner prefers fewer C entry points]
- Binding layer: stay pybind11 over the C entry points (as today) [yes]; nanobind is `_core`'s choice, not needed here.

## Edit scope (after the decisions, option (a) everywhere)
`bindings/python/src/bench.cpp`, `core/bench_c/include/hl7core/bench/scan_c.h` (or a new `core/bench_c/include/hl7core/bench/eq_c.h`),
`core/bench_c/src/scan.cpp` (+ new `core/bench_c/src/eq.cpp`), `core/bench_c/CMakeLists.txt`, `bindings/python/CMakeLists.txt` (drop
the hl7core C++ link of `_bench` if only hl7core_bench_c is needed), `core/bench_c/tests/*` (C tests of the new entry points),
`docs/API_REVIEW_2026-11-14.md` (status), `tools/cabi_lint` if one exists by then (step 9, R17).

## Tests
Checksums bit-identical before/after: `tests/test_bench_hl7core_py.py`, `tests/test_bench_extract_equal_work.py`,
`tests/test_bench_segment_field_table.py` (existing). New: one C test per new bench entry point (`frugal: verifies ISS-289`), and a
check that bench.cpp includes no `hl7core/*.hpp` (grep-style CMake test, as `no_double_number_api.cmake`).

## Gates
Build dev + release, frugal test (full: bindings change), packaging test (`bindings/python/CMakeLists.txt` changes), ASan matrix.
Speed: Python bench rows that use these entries within the spread of before (glue only).

## Risks
Bench checksum drift if the C entry point changes token counting; `_bench` link changes affect packaging (the wheel ships neither
hl7core/bench nor _bench after R21; check).

## Owner questions
Q1 extras_numbers / extras_epoch_ns: bench C entry points (a)? [recommend yes]
Q2 EqExtract: bench C entry point (a) or runner subprocess (b)? [recommend (a)]
Q3 One bench C header (`scan_c.h` grows) or one per area (`eq_c.h`)? [recommend one per area]

## Trace map
ISS-289 > (frugal tree: its part_of) ; CON-011; R23; API_REVIEW_2026-11-14 Q5, stage 10. Related: ISS-184, ISS-193, ISS-206.

## Owner decisions 2026-11-16
Q1-Q3 as recommended: extras_numbers / extras_epoch_ns and EqExtract become bench-only C entry points in hl7core_bench_c; one bench C header per area.
