# Testing

## Layout

```
tests/
  conftest.py                      fixtures: oru_waveform_msg, adt_msg, oru_file (synthetic messages; fake names/ids)
  test_smoke.py                    import checks for every module (Cython extensions removed in B4)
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
- **Smoke**: imports load (the Cython modules were removed in B4).

## Running

Prerequisites: the repo venv (`python3 -m venv .venv && .venv/bin/pip install -r requirements.txt`), then build the hl7core binding (`pip install bindings/python`; the Cython extensions and `setup.py` were removed in B4) and install runtime deps (`pandas`, `numpy`, `wfdb`, `fastparquet`, plus **`lz4`**, which is undeclared in `pyproject.toml`). Then:

```
pytest tests/unit tests/integration tests/hl7lite tests/differential
pytest tests/hl7lite/test_tokenizer.py -k level      # subset
```

Run `pytest tests` only after fixing `test_bed_id.py` collection (below). Baseline observed on 2026-10-16 in an environment lacking `lz4` and `fastparquet`: 107 passed, 3 failed (`test_evn_stored_for_adt` real defect; `test_import_string_utils`, `test_import_io_utils` environment), plus collection errors for `test_string_utils.py` and `test_parquet_roundtrip.py` from the missing packages.

## Selecting an hl7lite baseline

- `pytest --hl7lite-ref 0.1.0|0.1.5|0.2.0|main|PATH` (or env `HL7LITE_REF`) runs `tests/hl7lite/` against that hl7lite version or checkout.
- `tools/hl7lite_ref.sh VERSION` prepares a reference checkout for a version.
- Per-version expectations (known xfail/skip) live in `tests/hl7lite/versions.py`.
- `frugal test` skips pytest: also run the full `.venv/bin/python -m pytest -q`.
- Known hl7lite/hl7core differences: `docs/HL7LITE_HL7CORE_DIVERGENCES.md`.

## Tiers (REQ-042)

| Tier | Command | Typical time |
|---|---|---|
| Build | `cmake --preset <name> && cmake --build --preset <name>` (compile only) | per preset |
| Correctness | `ctest --preset <name>`; `pytest` (default addopts `-m 'not slow'`). Bench tests that assert counts or structure only pass `--budget 0` (whole passes, no time budget, ISS-327); corpus-head checks read the first 40 (records: 10) messages of each bench/corpus file from head files written once per test process (ISS-326); no throughput claims | `tests/test_bench_*.py` (800 node ids): about 250 s serial, was about 470 s (2026-11-16, WSL2, host not quiet) |
| Slow correctness | `pytest -m slow` (overrides the default), or `frugal test --cmd-file tools/slow_tests.cmd`; run at phase close-out (next to `tools/test_matrix.sh asan`) and before a release | 17 tests, about 6 min serial (2026-11-10) |
| Packaging (selected only) | `ctest --test-dir build -L packaging` (registered as `packaging_clean_install` in the dev preset, `HL7CORE_PKG_TEST=ON`; it exits 77 = skipped unless ctest's command line names `packaging` or `HL7CORE_PKG_RUN=1`, so plain `ctest`, `frugal test` and `tools/test_matrix.sh` (also `-LE packaging`) never run it; frugal's `packaging` component selects it on a packaging-input edit). Standalone: `tools/packaging_test.sh` (`cmake -S . -B build/pkg -DHL7CORE_PKG_TEST=ON -DHL7CORE_BUILD_TESTS=OFF && ctest --test-dir build/pkg -L packaging`) (REQ-069: install into a temp prefix, C consumer via `find_package(hl7core)` on the static `hl7core::hl7core_c` and on the shared `hl7core::hl7core_c_shared` (libhl7core-c.so.<HL7C_ABI_VERSION>, ISS-312), wheel + sdist (the wheel must ship neither `hl7core/bench` nor `hl7core/testing`, `wheel.exclude`; `_bench` is built only with `HL7CORE_BUILD_BENCH`, ON in the dev and release presets, ISS-313), fresh venv under `$TMPDIR`). Needs scikit-build-core and pybind11 installed (`--no-build-isolation`) and a package index for numpy; with no network set `HL7CORE_PKG_OFFLINE=1` (wheel installed `--no-deps`, host numpy via `.pth`) | about 90 s |
| Benchmarks | `python bench/run_bench.py ...`, the ledger and `bench/summarize.py` only; real-data runs are the data owner's | hours |

Slow is a classification, not a runtime constant: a test that measured over about 10 s serial (`pytest --durations=0 -o addopts=""`)
when it was classified carries `@pytest.mark.slow` (or a `pytest.param(..., marks=pytest.mark.slow)` for one variant; never a
node-id hook). Exempt: the PHI canaries in `tests/test_bench_report.py` (`test_leak_markers_only_in_out_file`, fixture `run`), which
stay in the default set whatever their time. Tests that assert pass counts or a throughput ratio keep their own budget (they test
budget behaviour); count-only runner tests pass `--budget 0` (one measured pass) and assert `passes == 1`. `frugal test` picks the
marker setting up from `pyproject.toml`, so slow tests show as `deselected` in its log. Times measured 2026-11-10 on WSL2.

### Module test sets (REQ-074, DES-048)

A change runs the tests of the module it touches (C++ by include graph, Python by name graph), not the whole suite:
core (`core:` Catch cases, `number_digest`, `no_double_number_api`, `ctest_names_no_spaces`), cabi (`cabi:` cases, `c_abi_*`, `abi_*`, `conformance_c`),
scan-hooks (`scan:`), profile-tool (`profile:`, `profile_parity_script_*`), schemagen, spec-tools (`tests/unit`), pybind
(`bindings/python/tests`, `tests/hl7core_py`), hl7lite-legacy (`tests/hl7lite`), differential, bench-harness (the harness-only
`tests/test_bench_*.py`), and one bench file per contestant: `tests/test_bench_{runner_hl7core,hl7core_py,ext_python,ext_java,
ext_rust,ext_go,ext_cppsplit}.py` (bodies in `tests/bench_support.py`). Catch cases are prefixed per binary (`ctest -R '^cabi:'`).
Fast per-change coverage of core behaviour without the bench: the `extract/4` case of `core/tests/extract_test.cpp` against the
pinned `core/tests/extract_oracle.txt`, `python_contestant_matches_oracle[*-hl7core-py]`, `scan:` cases, `test_dv_pin`.

Scenarios that run everything (not a module subset): `tools/data/engine_{ids,policy}.yaml`, `schema/*.yaml`, `schema/generated/*`,
`hl7core_c.h`, `bench/profiles/extract4.profile.json`, every `CMakeLists.txt`, `pyproject.toml`, `conftest.py`, `tests/conftest.py`,
`hl7core_pybuild.py`, `requirements.txt`. Phase close-out: all tests, the slow tests, `tools/test_matrix.sh asan`.
Packaging (`tools/packaging_test.sh`) runs at release, at phase close-out and, through the `packaging` component, on a packaging-input edit
(`cmake/*`, `bindings/python/pyproject.toml`, `tests/packaging/*`; `bindings/python/CMakeLists.txt` maps to pybind, so run it by hand there).

## Benchmark run tiers (REQ-041; contract in `bench/SPEC.md`)

```
python bench/run_bench.py --corpus bench/corpus/*.hl7                  # ledger run: measured contestants + frozen ones with no current row
python bench/run_bench.py --corpus bench/corpus/*.hl7 --refresh python-hl7   # rerun one frozen contestant
python bench/run_bench.py --corpus bench/corpus/*.hl7 --all            # everything, frozen included
python bench/run_bench.py ... --parallel 1 --cap-bytes 500000 --min-passes 1    # sequential, smaller cap, one pass
pytest tests/test_bench_runtime.py                                     # run-time reduction tests, fake runners, a few seconds
```

Slow contestants (python-hl7, hl7apy, HAPI) run a capped prefix (2 MB synthetic, 50 MB real), so their rows carry
`capped_bytes` and are prefix rates. The correctness tests use tiny budgets and never assert throughput.

## Gaps

- `tests/hl7lite/test_bed_id.py` runs code at import (`sys.argv`, `sys.exit(1)`, reads a file) and is collected by `pytest tests`, breaking the run; it needs `BEDS.tsv` data that is not in `tests/`. Convert to a parametrised test with synthetic PV1.3 strings.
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
  Debug trees (dev and the sanitizer presets) build `-O1 -g` with asserts (ISS-329); `cmake --preset debug-o0` (build/debug-o0,
  `HL7CORE_DEBUG_OPT=0`) is the plain `-O0` tree for stepping in a debugger.
  With `ccache` on PATH every tree compiles through it (ISS-331; `-DHL7CORE_CCACHE=OFF` turns it off): base dir = the source root
  and `-ffile-prefix-map`, so a gate base tree (`build/cmp/SHA/src`) reuses the main tree's objects; a compile whose cache dir is
  not writable (a sandboxed agent) runs the compiler directly.
- Binding: no install needed. With `-DHL7CORE_BUILD_PYTHON=ON` the build stages `<tree>/python/hl7core` (symlinks to `bindings/python/hl7core` plus built `_core`, `_bench`, `_testing`). The root `conftest.py` (`hl7core_pybuild.py`) binds `hl7core` to `$HL7CORE_PY_BUILD/python` (default `build`; the installed editable copy is bypassed), so `cmake --build <tree>` updates C++, C ABI and Python together. If `_core`/`_bench` is missing or older than `core/{include,src,bench_c,testing}` or `bindings/python/src`, pytest stops with the `cmake --build` line to run. `HL7CORE_PY_BUILD=installed` opts out. `pytest bindings/python/tests` uses the same hook. One-time: `cmake -S . -B build -DHL7CORE_BUILD_PYTHON=ON`.
- ctest test names are the binary's prefix plus the Catch2 `TEST_CASE` name with `_` for each space (`core:x_-_std::int16_t` for
  `x - std::int16_t`), so `frugal test` can select them (frugal ISS-371) and ctest's cost data parses them; `core/tests/ctest_names.cmake`
  rewrites the discovered names after each build, and the ctest `ctest_names_no_spaces` fails on any registered name with a space.
- Regenerate the committed schema outputs with the `schemagen_regen` target, then rebuild and rerun the digest tests.

## Perf baselines (ISS-150)

- Output-hash pin: `core/tests/perf_hash_test.cpp` hashes every column buffer of every output kind over `core/tests/fixtures/perf/*.hl7` (first records of each synthetic class) plus hand-made rejects, against `core/tests/perf_hashes.txt`; regenerate with `HL7CORE_UPDATE_HASHES=1 build/core/tests/hl7core_tests "[perf_hash]"` and review the diff (output must not change in a perf step).
- `tools/perf_stage.sh CORPUS_FILE [CORE]` runs the release `hl7core_runner --task full` pinned with `taskset -c CORE` (default last core) under `perf stat -e instructions` and prints instructions per input byte (hardware-independent; clear message when perf or its counters are missing). It passes the runner's `--no-check`, which skips the untimed prefix pass and lexical checks so only timed-region work is counted (default runs keep them).
- Bench `full` counts (segments/obx/values) are taken outside the timed region; `full` figures before 2026-10-29 included that cost.

## hl7core tests (P2)

- `message_test.cpp` (parse/emit round trip, numbering, errors), `text_test.cpp` (components, escapes, numeric decode), `corpus_test.cpp` (record splitting), `fuzz_test.cpp` (`kFuzzIterations` = 20000 parse/emit iterations; about 1 s dev, 5.7 s under ASan). Shared helpers: `test_util.hpp`.
- Scalar-reference tests (DES-017): `fuzz_test.cpp` compares every vector scan path in the build (SSE2, AVX2) with the scalar reference (`detail::parse_as`) on the raw index arrays, for samples, fixtures, seeded fuzz mutations and edge shapes (lengths 0..130, a delimiter at every offset, CR/LF runs across vector boundaries, BOM/MLLP); `text_test.cpp` compares the fused number scan with split-then-parse. DES-018 adds: every field/terminator density per 32-byte block against the scalar reference; the windowed SWAR number scan against split-then-parse for every token length, sign, shape and offset (exact-size buffers, so the asan builds catch over-reads); `for_each_field` against `field()`. Every build type gets `-march=${HL7CORE_MARCH}` (default `x86-64-v3`, so the default Debug build runs the AVX2 tier; on a CPU without AVX2 configure with `-DHL7CORE_MARCH=x86-64` or `native`, else SIGILL). The scalar/sse2/asan/tsan presets pin `HL7CORE_MARCH=x86-64` (SSE2 only), so the AVX2 code and its over-read guards (REQ-045) are compiled and checked only by the `asan-avx2` preset (`HL7CORE_MARCH=x86-64-v3`, asan+ubsan); the `scalar` preset is the scalar-only build.
- DES-019 tests (`fuzz_test.cpp`): single-pass index vs scalar reference (lengths 0..200, capacity growth, second fuzz seed), Message reuse large/small/large with copy and move, MLLP framing combinations, lazy tag vs byte loop for names 0..6 at every offset on exact-size buffers. Test matrix before finishing a change to the scan or the number decode: `tools/test_matrix.sh` (one line per preset; a preset name argument runs just that one; `tools/test_matrix.sh stage` is the per-stage sanitizer run, asan-avx2 only, and the seven presets run at phase close-out (ISS-330); the matrix presets inherit the hidden `matrix` preset, so they build neither the microbenches nor the Python module; wraps the sanitizer presets in `setarch -R`, no CI service exists in this repo and a CI job would call this script): `scalar` (build/scalar), `sse2` (build/sse2, `HL7CORE_MARCH=x86-64`, Debug), `x86-64-v2` (build/x86-64-v2, `HL7CORE_MARCH=x86-64-v2`, Debug: SSE4.2/POPCNT allowed to the compiler; no kernel has an SSE4 tier yet, so it runs the SSE2 paths, ISS-308), `test-avx2` (build/avx2, Release, -march=x86-64-v3, no schemagen so fewer tests), `asan` (SSE2), `asan-avx2` and `tsan`. Sanitizer builds are for testing only, never for benchmarking. End-to-end before/after of the number and parse work: `tools/e2e_bench.sh [--corpus PATH... | --group LABEL PATH...] [--glob PATTERN] [--no-recursive] [--cpu N] [--repeat N] [--out DIR] [--stats-only]` (corpus arguments as `bench/run_bench.py`; default: the synthetic set) (builds the pre-SIMD library as a reference tree, runs the hl7core runner at one thread, pinned, and prints numbers-only tables by `tools/e2e_report.py`; results in docs/SIMD_BASELINE.md, S6).
- Benchmark runner: `cmake --preset release && cmake --build build/release --target hl7core_runner`. Conformance against the malformed-form matrix: `frugal test tests/test_bench_runner_hl7core.py` (and the other `tests/test_bench_{ext_*}.py` per contestant; the forms table `EXPECT` and the runner lists are in `tests/bench_support.py`, hard-coded, not manifest-driven).
- Benchmark: `python bench/run_bench.py --task tokenize extract --contestants hl7core hl7lite ...` (see `bench/SPEC.md`), then `python bench/summarize.py FILE`.

## Profile tool and coding tables (P3: S3, S3b)

- `core/tests/coding_test.cpp` (always built, REQ-038): SHA-256 NIST vectors, CSV compile and mmap lookup round trip, unsorted and duplicate keys rejected by row number, hash/version mismatch, damaged files, `load_pinned_coding` pins and overlay chains, overlay add/override with the base file bytes unchanged, empty table, and a large synthetic table (200,000 rows; `HL7CORE_BIG=1` for 1,000,000) whose lookups must allocate nothing (the counting `operator new` of `recipe_test.cpp`). It prints the ns per lookup (no timing assertion); Debug builds are far slower than Release.
- `core/tests/profile_tool_test.cpp` (only with `-DHL7CORE_BUILD_PROFILE_TOOL=ON`, ON in the `dev` preset; executable `hl7core_profile_tests`, ctest names: `profile:` + test name, `_` for spaces): the YAML coercion check, `site_a.yaml` (layers `base`, `vendor/alpha`) compiling to a document equal to `site_a.json`, every merge op and its defects, one failing fixture per class under `core/tests/fixtures/profile/yaml/`, examples (a wrong example fails and the output names only its id), CLI exit codes, `resolve` counts, `table compile/verify`, coding pins, and the shipped `profiles/base.yaml` with its empty table.
- `core/tests/time_test.cpp` (DES-022, REQ-020/033): `time.json` (5336 synthetic timestamps through the legacy `fix_time` + `parse_time_python`, regenerated by `python tools/gen_profile_goldens.py` in the `aecg` env) replayed with exact equality on UTC ns and offset; cases tagged `diff` are the documented differences (`short` under 14 digits, `leap_second` :60/:61, wider `repair` snap to the 15-minute grid, `bad_offset` for legacy-accepted off-grid offsets beyond the tolerance such as `-0302`/`+0010`/`+2359`; 5336 cases: 4578 agree, 270 `leap_second`, 341 `repair`, 141 `bad_offset`, 6 `short`) and are checked against the stated code or repaired value; `time_zones.json` (Kolkata, London, Lord_Howe, UTC via the same pandas calls); two zones interleaved; repair as profile data; fixed offset, UTC default, unknown zone as values; an 8-thread stress test (one shared `Profile` and `TimeParser`, a `Resolver` per thread). Known libstdc++ 13 defect: offset-less local times before 1884 get a wrong LMT offset (New_York -3:03:58, should be -4:56:02), so those cases (66) must parse but their value is not compared.
- ThreadSanitizer: `cmake --preset tsan && setarch x86_64 -R cmake --build build/tsan && setarch x86_64 -R ctest --test-dir build/tsan` (build/tsan, Debug, `HL7CORE_ENABLE_TSAN`; mutually exclusive with ASan; testing only, never for benchmarks). `setarch -R` (no ASLR) is needed on kernels with `vm.mmap_rnd_bits` above 28 (WSL2 6.x), where TSan aborts with "unexpected memory mapping"; it must wrap the build too because ctest discovery runs the test binary then. `TimeParser` copies the zone's transitions out of tzdb in its constructor because libstdc++'s lazy per-zone cache is reported as a race when `get_info` runs from several threads. The tests replace global `operator new` (`recipe_test.cpp`), including the nothrow forms libstdc++'s tzdb uses.
- Regenerate the shipped table after editing its CSV: `build/core/tools/profile/hl7core-profile table compile profiles/coding/hl7_value_coding.csv -o profiles/coding/hl7_value_coding.v1.h7ct --force` (a changed table is a new version and a new file, not an edit: see docs/PROFILES.md), then update the pin in `profiles/base.yaml`; the test `shipped base profile` compares the source and the compiled file.
- Release and sanitizer builds that should also run the tool tests are configured with `-DHL7CORE_BUILD_PROFILE_TOOL=ON`.

## hl7spec-derived tables and reports (REQ-055, REQ-056)
- `tests/unit/test_hl7_structures.py`, `test_hl7_reports.py` and the widths join in `test_loc_stats.py` run on a small synthetic spec (`tests/unit/hl7spec_mini.py`), so edits to the live hl7spec files cannot break them.
- `tests/unit/test_hl7_spec_live.py` checks the live YAML (lock matches, generated tables and docs current, HAPI cross-check) and is opt-in. After the hl7spec YAML changes, regenerate and then check: `python3 tools/gen_field_engines.py && python3 tools/render_field_tables.py && python3 tools/hl7_widths.py && python3 tools/hl7_conversions.py`, then `HL7SPEC_CHECK=1 python3 -m pytest -q tests/unit/test_hl7_spec_live.py`.
