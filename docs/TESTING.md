# Testing

## Layout

```
tests/
  conftest.py                      fixtures: oru_waveform_msg, adt_msg, oru_file (synthetic messages; fake names/ids)
  test_smoke.py                    import checks for every module + both Cython extensions
  test_bed_id.py                   NOT a pytest suite: CLI script (see Gaps)
  unit/test_tokenizer.py           tokenize_hl7_message, level depth helpers, _segment_to_fields, get_with_default
  unit/test_datatypes.py           fix_time, parse_time_python, convert_field (scalar/missing/list/as_string), missing_values
  unit/test_string_utils.py        sanitize_nonascii_python, compress/decompress roundtrip (zlib, lz4, none)
  integration/test_hl7_parsing.py  tokenizer -> HierarchicalMessage -> hl7_data_factory -> to_row_dicts, convert_msg_to_json
  integration/test_parquet_roundtrip.py  write_hl7data_parquet, load_bed_parquet(s2)
```

Config: `pyproject.toml` `[tool.pytest.ini_options] testpaths=["tests"], addopts="-v"`.

## Coverage by suite

- **Tokenizer**: return type, segment count, segment names, MSH-first check, depth levels 2-5, repetition split, MSH.2 preserved, missing/unknown field handling.
- **Datatypes**: timezone offset repair (`-0359/-0401/-0459/-0501`), Python time parser (tz, no tz, fraction, epoch ns, error), conversions for each `DataType`, sentinels.
- **String utils**: unicode-to-ASCII substitution, compression roundtrips and base64 shape.
- **HL7 parsing (integration)**: required MSH/PID/PV1, OBR/OBX nesting, factory dispatch (waveform, ADT, unknown OBR raises), row dict keys, JSON output validity.
- **Parquet**: file creation/append, directory creation, bed key and column preservation, multi-file load.
- **Smoke**: imports and Cython modules load.

## Running

Prerequisites: build the extensions (`python setup.py build_ext --inplace`, needs C compiler, Cython, numpy) and install runtime deps (`pandas`, `numpy`, `wfdb`, `fastparquet`, plus **`lz4`**, which is undeclared in `pyproject.toml`). Then:

```
pytest tests/unit tests/integration tests/test_smoke.py
pytest tests/unit/test_tokenizer.py -k level      # subset
```

Run `pytest tests` only after fixing `test_bed_id.py` collection (below). Baseline observed on 2026-10-16 in an environment lacking `lz4` and `fastparquet`: 107 passed, 3 failed (`test_evn_stored_for_adt` real defect; `test_import_string_utils`, `test_import_io_utils` environment), plus collection errors for `test_string_utils.py` and `test_parquet_roundtrip.py` from the missing packages.

## Gaps

- `tests/test_bed_id.py` runs code at import (`sys.argv`, `sys.exit(1)`, reads a file) and is collected by `pytest tests`, breaking the run; it needs `BEDS.tsv` data that is not in `tests/`. Convert to a parametrised test with synthetic PV1.3 strings.
- No tests for: `hl7_extractor_obx` (`extract_pid_from_obx`, `_pid_codes`), `extract_pid`, `hl7_waveform`, `hl7_aecg_test._verify_hl7_msg`, `hl7_io.read_hl7_file*`/`update_patient_info`, `io_utils/wfdb_io.py`, `emory/fs_utils.py`.
- Bed-id parsing only covered via the string form in fixtures; no per-format cases (Epic 11, Neuron 9, SJ/JC 4-5, EUH 2) or canonicalisation maps.
- Cython time parser tested only for import (smoke) and via the Python reference `parse_time_python`; `c_parse_time` lacks direct tests (fraction >9 digits, no-offset DST, bad input).
- Vitals and alarm message paths have no fixture; only waveform and ADT messages exist.
- Tokenizer non-default separators and escape sequences untested (and unsupported).
- Parquet schema/row column mismatch (`pat_fn` vs `first_name`) is not caught because tests build their own DataFrame.
- Suggested regression tests: EVN stored for ADT (exists, failing); OBX before OBR; `Signal` with unknown OBR type; custom MSH separators; `lz4` in declared deps (import check).
- No CI configuration or coverage tooling found in the repo.

## C++ and binding tests

- Configure and build: `cmake --preset dev`, `cmake --build build`; run `ctest --test-dir build`. The `asan` preset builds with sanitizers.
- Binding: `pip install -e bindings/python --no-build-isolation`, then `pytest bindings/python/tests`.
- ctest test names equal the Catch2 `TEST_CASE` names, so `frugal test` can select them.
- Regenerate the committed schema outputs with the `schemagen_regen` target, then rebuild and rerun the digest tests.

## hl7core tests (P2)

- `message_test.cpp` (parse/emit round trip, numbering, errors), `text_test.cpp` (components, escapes, numeric decode), `corpus_test.cpp` (record splitting), `fuzz_test.cpp` (`kFuzzIterations` = 20000 parse/emit iterations; about 1 s dev, 5.7 s under ASan). Shared helpers: `test_util.hpp`.
- Scalar-reference tests (DES-017): `fuzz_test.cpp` compares every vector scan path in the build (SSE2, AVX2) with the scalar reference (`detail::parse_as`) on the raw index arrays, for samples, fixtures, seeded fuzz mutations and edge shapes (lengths 0..130, a delimiter at every offset, CR/LF runs across vector boundaries, BOM/MLLP); `text_test.cpp` compares the fused number scan with split-then-parse. DES-018 adds: every field/terminator density per 32-byte block against the scalar reference; the windowed SWAR number scan against split-then-parse for every token length, sign, shape and offset (exact-size buffers, so the asan builds catch over-reads); `for_each_field` against `field()`. The dev/asan presets build for baseline x86-64 (SSE2 only); to exercise AVX2 run `cmake -B build/asan-avx2 -DCMAKE_CXX_FLAGS="-mavx2 -mpopcnt" -DHL7CORE_ENABLE_ASAN=ON ...`, and `-DHL7CORE_FORCE_SCALAR=ON` for the scalar-only build.
- DES-019 tests (`fuzz_test.cpp`): single-pass index vs scalar reference (lengths 0..200, capacity growth, second fuzz seed), Message reuse large/small/large with copy and move, MLLP framing combinations, lazy tag vs byte loop for names 0..6 at every offset on exact-size buffers. Test matrix before finishing a change to the scan: `build/scalar` (`-DHL7CORE_FORCE_SCALAR=ON`), `build/sse2` (`-DHL7CORE_MARCH=x86-64`, Debug), `build/avx2` (`cmake --preset test-avx2`, Release, -march=x86-64-v3, no schemagen so fewer tests), `build/asan-avx2` (asan+ubsan, -mavx2 -mpopcnt) and `build/asan` (SSE2). Sanitizer builds are for testing only, never for benchmarking.
- Benchmark runner: `cmake --preset release && cmake --build build/release --target hl7core_runner`. Conformance against the malformed-form matrix: `frugal test tests/test_bench_conformance.py` (hl7core is in `ALL`/`EXT`/`EXPECT`; the runner lists there are hard-coded, not manifest-driven).
- Benchmark: `python bench/run_bench.py --task tokenize extract --contestants hl7core hl7lite ...` (see `bench/SPEC.md`), then `python bench/summarize.py FILE`.
