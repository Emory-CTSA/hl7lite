# Testing

## Layout

```
eval/tests/core/            C++ (Catch2) and C ABI tests (eval/tests/core/c); ctest
eval/tests/support/         test support library hl7core_testing (fixtures, canonical writer)
eval/tests/bindings/python/      hl7core Python binding
eval/tests/support/python/hl7core_testing/  Python test helpers (file reading, `split_buffer` / `add_buffer` on the test-only `hl7core._testing` extension, parquet, canonical text); eval/benches/hl7core_bench/ scan hooks; both are staged at build/python next to hl7core and are not in the wheel
eval/tests/python/hl7core_py/           hl7core Session/records/threading; compat.py (test-only hl7lite-shaped API, legacy parity)
eval/tests/python/unit/                 spec tools and generated tables
eval/benches/tests/test_bench_*.py       benchmark harness and one file per contestant (bodies in eval/benches/tests/bench_support.py)
eval/tests/python/packaging/            install and wheel checks (selected only)
eval/tests/python/test_migration_note.py  docs/MIGRATION.md names exist in hl7core (ISS-010)
eval/tests/python/hl7lite/              legacy-parity suite: hl7lite tests run on an hl7lite baseline or on compat.py
eval/tests/python/differential/         legacy-parity suite: hl7lite baseline vs hl7core, per divergence row
eval/tests/fixtures/             synthetic messages, goldens, profiles
```

Config: `pyproject.toml` `[tool.pytest.ini_options]` (`testpaths`, default `-m 'not slow'`). The venv:
`python3 -m venv .venv && .venv/bin/pip install -r requirements.txt`; the binding is staged by the build (section "C++ and
binding tests").

## Legacy-parity suites (hl7lite)

hl7lite left `main` in ISS-129; these suites keep hl7core comparable to it (users: `docs/MIGRATION.md`).
- `pytest eval/tests/python/hl7lite --hl7lite-ref 0.1.0|0.1.5|0.2.0|PATH` (or env `HL7LITE_REF`; default 0.2.0) runs `eval/tests/python/hl7lite/`
  against that hl7lite baseline (tag `hl7lite-vVERSION`, prepared by `tools/hl7lite_ref.sh VERSION`); `--backend=hl7core`
  runs the same tests on `eval/tests/python/hl7core_py/compat.py`.
- Per-version expectations (known xfail/skip) live in `eval/tests/python/hl7lite/versions.py`; each hl7core difference names a row
  of `docs/HL7LITE_HL7CORE_DIVERGENCES.md`.
- `eval/tests/python/differential/` compares a baseline with hl7core row by row.
- The hl7lite-era layout, coverage and gaps (untested legacy modules) were listed here until ISS-010 (`git show 1777eb3:docs/TESTING.md`).

## Tiers (REQ-042)

Benchmark-harness tests (`eval/benches/tests/test_bench_*.py`) test the harness and the competitor runners, not the product. `eval/tests/python/conftest.py` marks them `bench` and deselects them unless the invocation names the file (frugal narrow selection that reaches a `bench-*` component does) or `-m` mentions `bench`; a default or `--all` run skips them. The hl7core checks (`test_bench_runner_hl7core.py`, `test_bench_hl7core_py.py`, `test_bench_segment_field_table.py`) stay in the default run. `-m slow` alone does not include slow bench tests; `-m bench` does (ISS-374).

| Tier | Command | Typical time |
|---|---|---|
| Build | `cmake --preset <name> && cmake --build --preset <name>` (compile only) | per preset |
| Correctness | `ctest --preset <name>`; `pytest` (default addopts `-m 'not slow'`). Bench tests that assert counts or structure only pass `--budget 0` (whole passes, no time budget, ISS-327); corpus-head checks read the first 40 (records: 10) messages of each eval/benches/corpus file from head files written once per test process (ISS-326); no throughput claims | `eval/benches/tests/test_bench_*.py` (800 node ids): about 250 s serial, was about 470 s (2026-11-16, WSL2, host not quiet) |
| Slow correctness | `pytest -m slow` (overrides the default), or `frugal test --cmd-file eval/perf/slow_tests.cmd`; run at phase close-out (next to `eval/perf/test_matrix.sh asan`) and before a release | 17 tests, about 6 min serial (2026-11-10) |
| Packaging (selected only) | `ctest --test-dir build -L packaging` (registered as `packaging_clean_install` in the dev preset, `HL7CORE_PKG_TEST=ON`; it exits 77 = skipped unless ctest's command line names `packaging` or `HL7CORE_PKG_RUN=1`, so plain `ctest`, `frugal test` and `eval/perf/test_matrix.sh` (also `-LE packaging`) never run it; frugal's `packaging` component selects it on a packaging-input edit). Standalone: `eval/perf/packaging_test.sh` (`cmake -S . -B build/pkg -DHL7CORE_PKG_TEST=ON -DHL7CORE_BUILD_TESTS=OFF && ctest --test-dir build/pkg -L packaging`) (REQ-069: install into a temp prefix, C consumer via `find_package(hl7core)` on the static `hl7core::hl7core_c` and on the shared `hl7core::hl7core_c_shared` (libhl7core-c.so.<HL7C_ABI_VERSION>, ISS-312), wheel + sdist (the wheel must ship neither `hl7core_bench` nor `hl7core_testing` (packages under `eval/`, ISS-347) nor the `_testing` extension, which only `HL7CORE_BUILD_TESTS` builds, so the sdist needs no `eval/tests/support`; `_bench` is built only with `HL7CORE_BUILD_BENCH`, ON in the dev and release presets, ISS-313), fresh venv under `$TMPDIR`, where `import hl7core.store` must fail with the `pip install hl7core[store]` hint and the wheel must carry no store code; REQ-084, ISS-561: the `hl7core-store` wheel and sdist of `tools/build_store_wheel.sh` (libduckdb and libsqlite3 bundled by `auditwheel repair`, `Requires-Dist: hl7core==<version>`), then `pip install --no-index --find-links hl7core[store]` from the two local wheels in another fresh venv, run with no `LD_LIBRARY_PATH` through a DuckDB and a SQLite round trip on the bundled libraries and a faked C ABI mismatch (ImportError with both numbers), and both sdists (`tools/stage_sdist.py core|store`) rebuilt to wheels; the store part is skipped with the reason when the DuckDB C library, `sqlite3.h` or auditwheel is missing). Needs scikit-build-core and pybind11 installed (`--no-build-isolation`) and a package index for numpy; with no network set `HL7CORE_PKG_OFFLINE=1` (wheel installed `--no-deps`, host numpy via `.pth`) | about 90 s |
| Benchmark harness | `frugal test --cmd-file eval/perf/bench_tests.cmd` (`pytest -m bench`); phase close-out and before a benchmark run | eval/benches/tests/test_bench_* (ISS-374) |
| Benchmarks | `python eval/benches/run_bench.py ...`, the ledger and `eval/benches/summarize.py` only; real-data runs are the data owner's | hours |

Slow is a classification, not a runtime constant: a test that measured over about 10 s serial (`pytest --durations=0 -o addopts=""`)
when it was classified carries `@pytest.mark.slow` (or a `pytest.param(..., marks=pytest.mark.slow)` for one variant; never a
node-id hook). Exempt: the PHI canaries in `eval/benches/tests/test_bench_report.py` (`test_leak_markers_only_in_out_file`, fixture `run`), which
stay in the default set whatever their time. Tests that assert pass counts or a throughput ratio keep their own budget (they test
budget behaviour); count-only runner tests pass `--budget 0` (one measured pass) and assert `passes == 1`. `frugal test` picks the
marker setting up from `pyproject.toml`, so slow tests show as `deselected` in its log. Times measured 2026-11-10 on WSL2.

ISS-350 (default suite 7.5 min -> under 4 min): slow-tagged bench-runner checks, each still run by `pytest -m slow`: the corpus-head oracle checks of `java-hapi-hl7v2`,
`dotnet-*`, `go-bugs5382-hl7` (`test_bench_operations.py`; `test_bench_ext_dotnet.py` keeps `dotnet-hl7-v2`), `hl7apy` (`test_bench_ext_python.py`), the Rust wall-cap test, the external Rust and Go `--budget 0` checks, the `waveform` corpus NA-token
check, and the `--budget 0` check of every new contestant after the first per language (`new_contestant_tests` in `eval/benches/tests/bench_support.py`).

### Module test sets (REQ-074, DES-048)

A change runs the tests of the module it touches (C++ by include graph, Python by name graph), not the whole suite:
core (`core:` Catch cases, `number_digest`, `no_double_number_api`, `ctest_names_no_spaces`), cabi (`cabi:` cases, `c_abi_*`, `abi_*`, `conformance_c`),
scan-hooks (`scan:`), profile-tool (`profile:`, `profile_parity_script_*`), schemagen, spec-tools (`eval/tests/python/unit`), pybind
(`eval/tests/bindings/python`, `eval/tests/python/hl7core_py`), hl7lite-legacy (`eval/tests/python/hl7lite`), differential, bench-harness (the harness-only
`eval/benches/tests/test_bench_*.py`), and one bench file per contestant: `eval/benches/tests/test_bench_{runner_hl7core,hl7core_py,ext_python,ext_java,
ext_rust,ext_go,ext_cppsplit}.py` (bodies in `eval/benches/tests/bench_support.py`). Catch cases are prefixed per binary (`ctest -R '^cabi:'`).
Fast per-change coverage of core behaviour without the bench: the `extract/4` case of `eval/tests/core/extract_test.cpp` against the
pinned `eval/tests/core/extract_oracle.txt`, `python_contestant_matches_oracle[*-hl7core-py]`, `scan:` cases, `test_dv_pin`.

Scenarios that run everything (not a module subset): `tools/codegen/data/engine_{ids,policy}.yaml`, `profiles/records/*.yaml`, `core/generated/records/*`, `tools/pipeline/ddl/*`,
`hl7core_c.h`, `eval/benches/profiles/extract4.profile.json`, every `CMakeLists.txt`, `pyproject.toml`, `conftest.py`, `eval/tests/python/conftest.py`,
`hl7core_pybuild.py`, `requirements.txt`. Phase close-out: all tests, the slow tests, `eval/perf/test_matrix.sh asan`.
Packaging (`eval/perf/packaging_test.sh`) runs at release, at phase close-out and, through the `packaging` component, on a packaging-input edit
(`cmake/*`, `bindings/python/pyproject.toml`, `bindings/python-store/pyproject.toml`, `tools/build_store_wheel.sh`, `tools/stage_sdist.py`, `eval/tests/python/packaging/*`; `bindings/python/CMakeLists.txt` maps to pybind, so run it by hand there).

## Benchmark run tiers (REQ-041; contract in `eval/benches/SPEC.md`)

```
python eval/benches/run_bench.py --corpus eval/benches/corpus/*.hl7                  # ledger run: measured contestants + frozen ones with no current row
python eval/benches/run_bench.py --corpus eval/benches/corpus/*.hl7 --refresh python-hl7   # rerun one frozen contestant
python eval/benches/run_bench.py --corpus eval/benches/corpus/*.hl7 --all            # everything, frozen included
python eval/benches/run_bench.py ... --parallel 1 --cap-bytes 500000 --min-passes 1    # sequential, smaller cap, one pass
pytest eval/benches/tests/test_bench_runtime.py                                     # run-time reduction tests, fake runners, a few seconds
```

Slow contestants (python-hl7, hl7apy, HAPI) run a capped prefix (2 MB synthetic, 50 MB real), so their rows carry
`capped_bytes` and are prefix rates. The correctness tests use tiny budgets and never assert throughput.

## C++ and binding tests

- Configure and build: `cmake --preset dev`, `cmake --build build`; run `ctest --test-dir build`. The `asan` preset builds with sanitizers.
  Debug trees (dev and the sanitizer presets) build `-O1 -g` with asserts (ISS-329); `cmake --preset debug-o0` (build/debug-o0,
  `HL7CORE_DEBUG_OPT=0`) is the plain `-O0` tree for stepping in a debugger.
  With `ccache` on PATH every tree compiles through it (ISS-331; `-DHL7CORE_CCACHE=OFF` turns it off): base dir = the source root
  and `-ffile-prefix-map`, so a gate base tree (`build/cmp/SHA/src`) reuses the main tree's objects; a compile whose cache dir is
  not writable (a sandboxed agent) runs the compiler directly. Cache size (`cmake/CcacheSize.cmake`, at configure): non-hidden
  configure presets x this tree's object bytes / the cache's compression ratio x 8 source revisions, written to
  `.ccache/ccache.conf` (git-ignored) with `ccache --max-size`; it only grows, and a tree not built yet leaves it alone.
- Agent worktree: `tools/agent_worktree.sh NAME BASE` creates `.claude/worktrees/NAME` (branch NAME from BASE), links `.venv`,
  `eval/benches/data` and `eval/benches/corpus`, configures its `build/` with the main `build/` options (calibration included) and
  the main `.ccache`, and builds its own sources with `-j` = nproc / (agent worktrees building, this one included).
  Unchanged files hit the cache except objects with an absolute source path in their command line (the test path defines).
- Binding: no install needed. With `-DHL7CORE_BUILD_PYTHON=ON` the build stages `<tree>/python/hl7core` (symlinks to `bindings/python/hl7core` plus built `_core`, `_bench`, `_testing`). The root `conftest.py` (`hl7core_pybuild.py`) binds `hl7core` to `$HL7CORE_PY_BUILD/python` (default `build`; the installed editable copy is bypassed), so `cmake --build <tree>` updates C++, C ABI and Python together. If `_core`/`_bench` is missing or older than `core/{include,src,testing}` or `eval/benches/c` or `bindings/python/src`, pytest stops with the `cmake --build` line to run. `HL7CORE_PY_BUILD=installed` opts out. `pytest eval/tests/bindings/python` uses the same hook. One-time: `cmake -S . -B build -DHL7CORE_BUILD_PYTHON=ON`.
- ctest test names are the binary's prefix plus the Catch2 `TEST_CASE` name with `_` for each space (`core:x_-_std::int16_t` for
  `x - std::int16_t`), so `frugal test` can select them (frugal ISS-371) and ctest's cost data parses them; `eval/tests/core/ctest_names.cmake`
  rewrites the discovered names after each build, and the ctest `ctest_names_no_spaces` fails on any registered name with a space.
- Regenerate the committed schema outputs with the `schemagen_regen` target (also writes the DDL to `tools/pipeline/ddl`), then rebuild and rerun the digest tests.

## CI (GitHub Actions, ISS-247)

Two workflows under `.github/workflows/`, on GitHub-hosted `ubuntu-24.04` runners. The owner pushes; nothing here pushes or
triggers a run, and no agent does either. CI sees synthetic data only: no corpus, real or `phi_*` file ever goes to CI, and the
corpus tests (ctest label `slow`) skip themselves when their corpus is absent.

- `sanitizers.yml` (nightly 03:17 UTC, and by hand: `workflow_dispatch`): the stage-end matrix, `eval/perf/test_matrix.sh PRESET`
  with slow tests included, as one parallel job per preset (`scalar sse2 x86-64-v2 test-avx2 asan asan-avx2 tsan`). Packages as
  `tools/migrate_setup.sh --store` (apt, plus `g++-14`), the DuckDB C library at its pinned `DUCKDB_VERSION` in `~/.local` (store
  ON, as the presets have it), a bare `.venv` (the presets' Python3 path). `HL7_TEST_JOBS` = the runner's `nproc`; `.ccache` is
  cached per preset. On failure the build logs and ctest's `LastTest*.log` are uploaded (`logs-PRESET`, 14 days).
- `wheels.yml` (by hand, and on tags `v*`): the release wheels of ISS-559 with cibuildwheel in the `manylinux_2_28` image, x86_64:
  hl7core and hl7core-store, each per-version cp312 cp313 cp314 cp314t (`[tool.cibuildwheel]` of `bindings/python` and
  `bindings/python-store`) plus the cp312-abi3 pyproject default (ISS-486); `auditwheel repair` + `auditwheel show`, a smoke import
  per wheel (the store's also asserts both engines), a tag check, and both sdists (`tools/stage_sdist.py`). The store's
  `before-all` installs `sqlite-devel` and the same pinned DuckDB release. Artifacts: `wheels-hl7core`, `wheels-hl7core-store`,
  `sdists`; nothing is published to PyPI.

## Perf baselines (ISS-150)

- Output-hash pin: `eval/tests/core/perf_hash_test.cpp` hashes every column buffer of every output kind over `eval/tests/core/fixtures/perf/*.hl7` (first records of each synthetic class) plus hand-made rejects, against `eval/tests/core/perf_hashes.txt`; regenerate with `HL7CORE_UPDATE_HASHES=1 build/core/tests/hl7core_tests "[perf_hash]"` and review the diff (output must not change in a perf step).
- `eval/perf/perf_stage.sh CORPUS_FILE [CORE]` runs the release `hl7core_runner --task full` pinned with `taskset -c CORE` (default last core) under `perf stat -e instructions` and prints instructions per input byte (hardware-independent; clear message when perf or its counters are missing). It passes the runner's `--no-check`, which skips the untimed prefix pass and lexical checks so only timed-region work is counted (default runs keep them).
- Bench `full` counts (segments/obx/values) are taken outside the timed region; `full` figures before 2026-10-29 included that cost.

## hl7core tests (P2)

- Named-target builds (ISS-379): `cmake --build build` compiles every default target and a kernel-header edit recompiles most of them; build just what an edit needs, under the shared timing lock: `tools/build.sh build --target hl7core_tests` (then `ctest --test-dir build -R NAME` or `frugal test`). `hl7core_simd_bench` (150-200 s to compile) is `EXCLUDE_FROM_ALL`: build it with `tools/build.sh build --target hl7core_simd_bench` before a measurement; the ctest `core:simd_bench_time_smoke` builds it itself through the fixture test `core:simd_bench_build`.

- `message_test.cpp` (parse/emit round trip, numbering, errors), `text_test.cpp` (components, escapes, numeric decode), `corpus_test.cpp` (record splitting and message framing: the `hl7core_split` library of `tools/io`, not part of libhl7core; ISS-409), `fuzz_test.cpp` (`kFuzzIterations` = 20000 parse/emit iterations; about 1 s dev, 5.7 s under ASan). Shared helpers: `test_util.hpp`.
- Scalar-reference tests (DES-017): `fuzz_test.cpp` compares every vector scan path in the build (SSE2, AVX2) with the scalar reference (`detail::parse_as`) on the raw index arrays, for samples, fixtures, seeded fuzz mutations and edge shapes (lengths 0..130, a delimiter at every offset, CR/LF runs across vector boundaries, BOM/MLLP); `text_test.cpp` compares the fused number scan with split-then-parse. DES-018 adds: every field/terminator density per 32-byte block against the scalar reference; the windowed SWAR number scan against split-then-parse for every token length, sign, shape and offset (exact-size buffers, so the asan builds catch over-reads); `for_each_field` against `field()`. Every build type gets `-march=${HL7CORE_MARCH}` (default `x86-64-v3`, so the default Debug build runs the AVX2 tier; on a CPU without AVX2 configure with `-DHL7CORE_MARCH=x86-64` or `native`, else SIGILL). The scalar/sse2/asan/tsan presets pin `HL7CORE_MARCH=x86-64` (SSE2 only), so the AVX2 code and its over-read guards (REQ-045) are compiled and checked only by the `asan-avx2` preset (`HL7CORE_MARCH=x86-64-v3`, asan+ubsan); the `scalar` preset is the scalar-only build. `HL7CORE_JCC_ALIGN` (ISS-571, `cmake/JccAlign.cmake`; default ON, owner 2026-12-01 after the quiet-machine measurement) adds `-Wa,-mbranches-within-32B-boundaries` to every C/C++ compile (library, C ABI, Python modules, runners, tests; the glue build takes it from the core tree's cache) when ON and a test compile accepts it. Assembler padding only, so no test behaves differently; for an A/B timing configure a second tree with the other setting (e.g. `build/release-jcc`) and compare with `eval/perf/pstat.py`.
- DES-019 tests (`fuzz_test.cpp`): single-pass index vs scalar reference (lengths 0..200, capacity growth, second fuzz seed), Message reuse large/small/large with copy and move, MLLP framing combinations, lazy tag vs byte loop for names 0..6 at every offset on exact-size buffers. Test matrix before finishing a change to the scan or the number decode: `eval/perf/test_matrix.sh` (one line per preset; a preset name argument runs just that one; `eval/perf/test_matrix.sh stage` is the per-stage sanitizer run, asan-avx2 only, and the seven presets run at phase close-out (ISS-330); the matrix presets inherit the hidden `matrix` preset, so they build neither the microbenches nor the Python module; wraps the sanitizer presets in `setarch -R`; the nightly CI job `.github/workflows/sanitizers.yml` calls it per preset, see CI above): `scalar` (build/scalar), `sse2` (build/sse2, `HL7CORE_MARCH=x86-64`, Debug), `x86-64-v2` (build/x86-64-v2, `HL7CORE_MARCH=x86-64-v2`, Debug: SSE4.2/POPCNT allowed to the compiler; no kernel has an SSE4 tier yet, so it runs the SSE2 paths, ISS-308), `test-avx2` (build/avx2, Release, -march=x86-64-v3, no schemagen so fewer tests), `asan` (SSE2), `asan-avx2` and `tsan`. Sanitizer builds are for testing only, never for benchmarking. End-to-end before/after of the number and parse work: `eval/perf/e2e_bench.sh [--corpus PATH... | --group LABEL PATH...] [--glob PATTERN] [--no-recursive] [--cpu N] [--repeat N] [--out DIR] [--stats-only]` (corpus arguments as `eval/benches/run_bench.py`; default: the synthetic set) (builds the pre-SIMD library as a reference tree, runs the hl7core runner at one thread, pinned, and prints numbers-only tables by `eval/perf/e2e_report.py`; results in docs/SIMD_BASELINE.md, S6).
- Kernel tiers (ISS-220, R24): `hl7core_kernel_bench` (HL7CORE_BUILD_MICROBENCH) runs every tier this build compiles of every tiered kernel (decode_ints int32, decode_floats, the f64 number walk as scalar/w16/lock8, for_each_split, delim_mask16, find_boundary, parse_as, valid_utf8_as) on fixed-seed short fields, long NA lists and long messages, each input half the L2 size read at run time; best of `--reps=N` passes (default 11), one JSON line per kernel x tier x input with ns/op, ns/byte, TSC cycles/byte and provenance (-march, CPU, compiler, TSC MHz); `--filter=S` keeps rows whose kernel/tier/input contains S. `--check` compares every tier with the scalar tier unit by unit (exit 1 on a mismatch) and is the ctest `core:kernel_bench_check`, dev preset only (the matrix presets rely on the unit parity tests). A measurement record, not a selection table (owner Q4: the highest compiled tier runs; selection later under R14): measure a `release` build and a separate release configure with `-DHL7CORE_MARCH=x86-64-v2`, on a quiet machine, pinned (`taskset -c N`).
- Benchmark runner: `cmake --preset release && cmake --build build/release --target hl7core_runner`. Conformance against the malformed-form matrix: `frugal test eval/benches/tests/test_bench_runner_hl7core.py` (and the other `eval/benches/tests/test_bench_{ext_*}.py` per contestant; the forms table `EXPECT` and the runner lists are in `eval/benches/tests/bench_support.py`, hard-coded, not manifest-driven).
- Benchmark: `python eval/benches/run_bench.py --task tokenize extract --contestants hl7core hl7lite ...` (see `eval/benches/SPEC.md`), then `python eval/benches/summarize.py FILE`.

## Profile tool and coding tables (P3: S3, S3b)

- `eval/tests/core/coding_test.cpp` (always built, REQ-038): SHA-256 NIST vectors, CSV compile and mmap lookup round trip, unsorted and duplicate keys rejected by row number, hash/version mismatch, damaged files, `load_pinned_coding` pins and overlay chains, overlay add/override with the base file bytes unchanged, empty table, and a large synthetic table (200,000 rows; `HL7CORE_BIG=1` for 1,000,000) whose lookups must allocate nothing (the counting `operator new` of `recipe_test.cpp`). It prints the ns per lookup (no timing assertion); Debug builds are far slower than Release.
- `eval/tests/core/profile_tool_test.cpp` (only with `-DHL7CORE_BUILD_PROFILE_TOOL=ON`, ON in the `dev` preset; executable `hl7core_profile_tests`, ctest names: `profile:` + test name, `_` for spaces): the YAML coercion check, `site_a.yaml` (layers `base`, `vendor/alpha`) compiling to a document equal to `site_a.json`, every merge op and its defects, one failing fixture per class under `eval/tests/core/fixtures/profile/yaml/`, examples (a wrong example fails and the output names only its id), CLI exit codes, `resolve` counts, `table compile/verify`, coding pins, and the shipped `profiles/base.yaml` with its empty table.
- `eval/tests/core/time_test.cpp` (DES-022, REQ-020/033): `time.json` (5336 synthetic timestamps through the legacy `fix_time` + `parse_time_python`, regenerated by `python tools/codegen/gen_profile_goldens.py` in the `aecg` env) replayed with exact equality on UTC ns and offset; cases tagged `diff` are the documented differences (`short` under 14 digits, `leap_second` :60/:61, wider `repair` snap to the 15-minute grid, `bad_offset` for legacy-accepted off-grid offsets beyond the tolerance such as `-0302`/`+0010`/`+2359`; 5336 cases: 4578 agree, 270 `leap_second`, 341 `repair`, 141 `bad_offset`, 6 `short`) and are checked against the stated code or repaired value; `time_zones.json` (Kolkata, London, Lord_Howe, UTC via the same pandas calls); two zones interleaved; repair as site data; fixed offset, UTC default, unknown zone as values; an 8-thread stress test (one shared `Site` and `TimeParser`, a `Resolver` per thread). Known libstdc++ 13 defect: offset-less local times before 1884 get a wrong LMT offset (New_York -3:03:58, should be -4:56:02), so those cases (66) must parse but their value is not compared.
- ThreadSanitizer: `cmake --preset tsan && setarch x86_64 -R cmake --build build/tsan && setarch x86_64 -R ctest --test-dir build/tsan` (build/tsan, Debug, `HL7CORE_ENABLE_TSAN`; mutually exclusive with ASan; testing only, never for benchmarks). `setarch -R` (no ASLR) is needed on kernels with `vm.mmap_rnd_bits` above 28 (WSL2 6.x), where TSan aborts with "unexpected memory mapping"; it must wrap the build too because ctest discovery runs the test binary then. `TimeParser` copies the zone's transitions out of tzdb in its constructor because libstdc++'s lazy per-zone cache is reported as a race when `get_info` runs from several threads. The tests replace global `operator new` (`recipe_test.cpp`), including the nothrow forms libstdc++'s tzdb uses.
- Regenerate the shipped table after editing its CSV: `build/core/tools/profile/hl7core-profile table compile profiles/coding/hl7_value_coding.csv -o core/generated/hl7/hl7_value_coding.v1.h7ct --force` (a changed table is a new version and a new file, not an edit: see docs/PROFILES.md), then update the pin in `profiles/base.yaml`; the test `shipped base profile` compares the source and the compiled file.
- Release and sanitizer builds that should also run the tool tests are configured with `-DHL7CORE_BUILD_PROFILE_TOOL=ON`.

## hl7spec-derived tables and reports (REQ-055, REQ-056)
- `eval/tests/python/unit/test_hl7_structures.py`, `test_hl7_reports.py` and the widths join in `test_loc_stats.py` run on a small synthetic spec (`eval/tests/python/unit/hl7spec_mini.py`), so edits to the live hl7spec files cannot break them.
- `eval/tests/python/unit/test_hl7_spec_live.py` checks the live YAML (lock matches, generated tables and docs current, HAPI cross-check) and is opt-in. After the hl7spec YAML changes, regenerate and then check: `python3 tools/codegen/gen_routing_tables.py && python3 tools/codegen/render_field_tables.py && python3 tools/codegen/hl7_widths.py && python3 tools/codegen/hl7_conversions.py`, then `HL7SPEC_CHECK=1 python3 -m pytest -q eval/tests/python/unit/test_hl7_spec_live.py`.

## Speed gate row selection (ISS-349)
- `eval/perf/gate.py` and `eval/benches/gate_ab.py` take `--rows auto [--changed FILE ...]` (default: `git diff --name-only HEAD` plus untracked files; nothing found -> all rows, so pass `--changed` when the base is older than HEAD): the table in `eval/perf/rowmap.py` maps the changed files to the rows they reach (C ABI / `bindings/python` -> `gate_ab.py --python` rows; Session only -> the `new` / `session` rows; anything else in core or unlisted -> all rows; the hl7core runner -> all; only other `eval/benches/`, `tools/`, `docs/`, `tests/` -> none, PASS). The chosen rows and the reason print on one line; without `--rows` nothing changes.

## Speed gate setup (ISS-376)
- ISS-541: `gate_ab.py --python` runs each corpus (mixed, vitals, waveform) of the sets `synth_churn`, `synth_visits` and `synth_stays`, each its own rows labelled `set/corpus` with the same criteria (`HL7CORE_SYNTH_DIR` set: that one set).
- Rule (ISS-545): a speed change is accepted only after a cycles check: `gate.py` timed pairs, or a `pstat.py` screen with no `cycles:` flag (6e97056 passed an instructions-only screen while g1 cycles rose ~7%).
- `build/meas/timing.lock`: `eval/perf/gate.py` and `eval/benches/gate_ab.py` hold it exclusive around their timed part (no external `flock`: it would deadlock); builds take it shared, so agents and scripts build through `tools/build.sh BUILD_DIR [args]` (or `eval/perf/gate_base.py build ...`). `frugal test` only runs ctest/pytest and never builds (it has no lock hook); wrap a build in `frugal test --cmd-file` with `flock -s` if needed.
- `--base-sha SHA` (replaces the BASE argument: `gate.py reg --base-sha SHA HEAD_RUNNER`): `eval/perf/gate_base.py base_tree` makes `build/cmp/SHA/build` once (git archive, Release, the `HL7CORE_*` options of `build/release/CMakeCache.txt`, runner only; `gate_ab.py --python` also the package) and reuses it while its recorded options match.
- Both runners (or both `<tree>/python` dirs) are copied to temp dirs of equal full-path length under `build/meas` before timing and deleted after; the runner links core statically (no RPATH), so the single file suffices.
- Gate verdict ledger (ISS-548, ISS-549): every completed `gate.py` / `gate_ab.py` run and `pstat.py` screen appends one JSON line (schema `gate/1`: tool, mode, machine, base, head, rows, verdict) to the tracked `eval/benches/results/gates.jsonl` (`gate_base.record_gate`); lines with `"source": "reconstructed"` come from older logs, commits and items (`evidence` names the source); commit the new line with the change it gates.
- Runner checks (ISS-388): `eval/perf/gate.py` and `eval/perf/pstat.py` run the hl7core runner with `--no-check` (no untimed prefix pass, no lexical counts), so those counts no longer dilute a row (they were 9-21% of full-take rows, 48-76% of parse rows). `eval/benches/run_bench.py` keeps the checks. Gate instruction and cycle history from before this change is not comparable with later runs (DES-053).
- In-run quiet (ISS-367): besides the busy wait before each pair, `eval/perf/gate.py` reads `/proc/stat` before and after each timed pair; a pair whose other CPUs averaged more than one busy CPU (`pstat.run_limit`, at most the wait limit) is discarded and retried after a wait for that stricter limit. More discards than `--max` make the row `noisy` (exit 2), so a busy host cannot give a 3-pair PASS.
- SMT sibling quiet (ISS-378): `pstat.pin_core` prefers a CPU whose SMT siblings (`/sys/devices/system/cpu/cpuN/topology/thread_siblings_list`) are all allowed; the pre-pair wait and the in-run check also need those siblings idle (`busy_limit` of the sibling set) and print the busy sibling; no topology info -> unchanged behaviour.
- `layout` verdict (ISS-367, exit 0): a row about to FAIL or stay inconclusive with unchanged instructions (within `REG_INSTR` either way) gets a link-order control: `gate_base.layout_band` relinks the base runner from its own tree with `MIN_PAIRS` seeded shuffled `libhl7core.a` member orders (seed 0 must reproduce the base byte for byte) and times each against the base (`MIN_PAIRS` pairs, median). The band lo..hi includes 1.0 (the shipped order); a median head/base ratio within lo..hi + (hi - lo) is `layout`, printed with the band. Bands are cached per CPU model, base tree and row in `build/meas/layout_band.json` and remeasured when the base tree is newer. Only such rows pay for the relinks.
