# Overnight verify (read-only; no build/tests run)

| ID | Verdict | Evidence |
|---|---|---|
| ISS-003 | DONE | 25c5e25 (deps, EVN, collection, goldens); tests/integration/test_golden.py |
| ISS-004 | DONE | 0d9966f..8aa4e98; bench/, docs/BENCHMARKS*.md |
| ISS-005 | DONE | b28a5ba; schema/*.yaml, core/include/hl7core/hl7core_c.h, bindings/python/src/bindings.cpp |
| ISS-006 | DONE | 5c2bf52; core/src/message.cpp, core/tests/fuzz_test.cpp |
| ISS-007 | DONE | core/src/profile.cpp, profiles/, core/tests/profile_test.cpp, emory_test.cpp, profile_parity.cmake |
| ISS-008 | DONE | core/src/recipe.cpp, schema kinds (adt, alarm, lab_result, numeric_sample, waveform), canonical_test.cpp |
| ISS-009 | PARTIAL | only canonical text + JSON (bindings/python/hl7core/canonical.py, core/src/json.cpp); no Parquet/HDF5/SQL writers or readers in the binding |
| ISS-010 | NOT DONE | hl7lite/__init__.py is version only; hl7lite/*.py are the old code, no shim over hl7core; no migration note in docs/README |
| ISS-028 | DONE | 0e77a78; core/bench/simd_bench.cpp, simd_parity_test.cpp, docs/SIMD_BASELINE.md |
| ISS-029 | DONE | DES-024 text in docs/DESIGN.md:100 (AVX2 window, decode_numbers bulk API); decode_ints_test.cpp |
| ISS-034 | DONE | CMakePresets.json scalar/sse2/avx2/asan/asan-avx2/tsan; tools/test_matrix.sh; docs/TESTING.md:79,88 |
| ISS-035 | DONE | DES-024 reworded to per-window shape dispatch (docs/DESIGN.md:100) |
| ISS-036 | DONE | 470074b (shape-locked kernels, sniff, i4 window run); DESIGN.md:100 re-sniff |
| ISS-061 | DONE | engine.hpp F32 engine; deprecated_api_test.cpp |
| ISS-062 | DONE | core/bench/floats_bench.cpp, tools/floats_report.py, SIMD_BASELINE.md |
| ISS-063 | DONE | too_wide in Verdict (engine.hpp:64); decode_floats_test.cpp, decode_ints_test.cpp |
| ISS-064 | DONE | batch.hpp target_columns (REQ-062); batch_test.cpp |
| ISS-065 | DONE | separators.hpp; slicer_test.cpp (own separators, subcomponent); time_bench/ints_bench |
| ISS-066 | DONE | a28840e runner to float32, SIMD_BASELINE.md:1688 |
| ISS-068 | DONE | schema/hl7_structures v21..v282 (12 files), tools/gen_hl7_structures.py, gen_field_engines.py, test_hl7_structures.py |
| ISS-069 | DONE | core/include/hl7core/engine.hpp, docs/ENGINES.md, engines_bench.cpp, engine_test.cpp |
| ISS-070 | DONE | core/src/router.cpp, router_test.cpp, router_bench.cpp |
| ISS-072 | DONE | e02fe92/ed18eec; tools/data/engine_ids.yaml, generated/engine_ids.hpp, test_engine_ids.py, tiny_fields_test.cpp |
| ISS-074 | DONE | no_double_number_api.cmake, deprecated_api_test.cpp |
| ISS-076 | DONE | ed18eec; profiles/field_engines/*.h7fe, test_engine_policy.py |
| ISS-077 | DONE | 1c60f6b router/slicer; slicer_test.cpp (scalar oracle), router_bench.cpp; BatchReport.undecoded (message.hpp) |
| ISS-078 | DONE | 4ded2b6; engine.hpp Dec, dec.hpp, dec_test.cpp |
| ISS-079 | DONE | engine.hpp Tod:398, tod_test.cpp |
| ISS-080 | DONE | engine.hpp Code16/Code8, code_test.cpp, gen_code_tables.py |
| ISS-081 | DONE | engine.hpp Cmp:552, cmp_test.cpp |
| ISS-082 | NOT DONE | no Date32 engine: not in engine.hpp Engines list (:688); date32 only a router/batch/extract target name (router.hpp:23, batch.hpp:39 n==0, extract.cpp:27) |
| ISS-084 | DONE | batch.hpp target_columns for int16/32/64, float, double, dt, tod, dec, code, cmp; extract wiring docs/EXTRACT_WIRING.md (date32/b64 excluded: no engine, load error) |
| ISS-086 | DONE | a28840e; SIMD_BASELINE.md:1688 |
| ISS-090 | DONE | message.hpp BatchReport (REQ-066); engine_test.cpp:323 regression test |
| ISS-097 | DONE | 4ded2b6; engine.hpp I64:281, ints tests, int64 column in batch.hpp |

b64 also has no engine (target name only); no issue in this list claims it.
