# Plan: per-module test sets (test-modules)

Status: draft 2026-11-10, owner open questions A1-A9. Planner: read-only queries on HEAD 840b302 (frugal select/affected,
ctest -N, pytest --collect-only). Items: test-modules-items.json (hl7lite), test-modules-frugal-items.json (frugal repo).

## 0. Bugs found
- B1. Current class_rules are inert for the Stop gate: `frugal test --changed` applies class_rules only when the policy
  has components (frugal impact.py:225, lead-verified); ours has none. Fix: components ($8); frugal F6 warning.
- B2. core/include/hl7core/text.hpp and core/tests/simd_parity_test.cpp are in class_rules.none (b75f12a): a SIMD
  number-decode edit selects nothing in policy mode. Fix $9.
- B3. Cross-language name edges: extract.cpp reaches tests/hl7lite/test_golden.py via C++ Session::State.add -> Python
  parse_message; Runner.java reaches 527 Python tests. Selections ~680 s under coverage, over the gate's 120 s budget,
  so the gate defers. Fix: frugal F2.
- B4. schema/*.yaml: policy mode full "0/0" (select.py:668), --changed none. Fix: class all ($8), frugal F4.
- B5. hl7core_c.h under --changed selects 5 C++ files, misses c_abi_*, abi_*, conformance_c and Python. Fix: class all.
- B6. tests/conftest.py edit selects 28 tests though its hooks affect all. Fix: class all; frugal F8.
- B7. Policy-mode Python-only component emits a ctest filter matching nothing -> RunError (run.py:433). Blocks Python
  module selection until frugal F10.
- B8. tools/test_matrix.sh:24 `ctest -j 4` literal (lead-verified). Fix $10.
- B9 (suspected). Count-only runner tests 22-44 s at --budget 0.2: harness.hpp:264-269 repeats passes to the budget.
  Fix: --budget 0 (one pass). Measure first ($5).
- B10. tests/test_bench_tokenize_untimed.py:18 imports a test file. Fix: tests/bench_support.py ($4).
- B11. tests/conftest.py:112-116 marks slow by node-id prefix. Fix: pytest.param marks ($4).
- B12. gate_owner.out is tracked (committed in 52a6681 by the lead by mistake). Fix: `git rm` (owner approval).
- Correction: C++ tests are Catch2 (catch_discover_tests), not doctest; 453 ctest entries, no prefix.

## 1. Module map
Python tests collected: 1606 (tests 546, tests/unit 426, tests/differential 260, tests/hl7lite 257,
bindings/python/tests 78, tests/hl7core_py 39).

| Module | Sources | Tests | Depends on |
|---|---|---|---|
| core | core/src/* except c_api.cpp, core/include/hl7core/*.hpp, generated/*, core/tools/profile/coding_compile.* | core/tests/*_test.cpp except capi/conformance (prefix core:); number_stats; ctest number_digest, no_double_number_api. Shared: core/tests/{test_util,text_helpers,golden_replay,time_ref}.hpp, fixtures, perf_hashes.txt, core/testing/* | - |
| cabi | core/src/c_api.cpp, hl7core_c.h (all) | capi_test.cpp, conformance_test.cpp (cabi:); c_abi_*, abi_*, conformance_c. Shared: core/tests/c, compat, abi_surface.txt, digests.txt, canon_dump.cpp | core |
| scan-hooks | core/bench_c/* | core/bench_c/tests/scan_test.cpp (scan:) | cabi |
| profile-tool | core/tools/profile/{cli,main,profile_yaml}*, tools/profile_parity.py | profile_tool_test.cpp (profile:); profile_parity_script_* | core |
| schemagen | core/tools/schemagen/*; schema/*.yaml, schema/generated/* (all) | schemagen_* | - |
| spec-tools | tools/*.py, tools/data/* (engine yamls: all), generated docs FIELD_ENGINES/WIDTHS/CONVERSIONS | tests/unit/test_*.py except test_pybuild_guard | - |
| pybind | bindings/python/{src,hl7core}/*, CMakeLists.txt, pyproject.toml | bindings/python/tests, tests/hl7core_py, tests/unit/test_pybuild_guard.py | cabi, scan-hooks, core/testing |
| hl7lite-legacy | tools/hl7lite_ref.sh, tests/hl7core_py/compat.py (A3) | tests/hl7lite | pybind |
| differential | - | tests/differential | pybind |
| bench-harness | bench/{run_bench,records,records_glue,ledger,summarize,group_report,debug_records,inspect_record,extract_audit,extract_records,import_reports,step5_baseline,gen_corpus,gen_synth_corpus}.py, manifest.json, runners/cpp/harness.hpp, bench/profiles/* | test_bench_{report,ledger,ledger_run,runtime,debug,layer,semantics,baselines,tokenize_pure,extract}.py, test_gen_synth_corpus.py, harness-only parts of the mixed files; new tests/bench_support.py | surface of all bench-* |
| bench-hl7core | bench/runners/hl7core/* | new test_bench_runner_hl7core.py | core, bench-harness |
| bench-hl7core-py | - | new test_bench_hl7core_py.py | pybind, bench-harness |
| bench-ext-python | - | new test_bench_ext_python.py | bench-harness |
| bench-ext-java/rust/go/cppsplit | bench/runners/{java,rust,go}/*, runners/cpp/split_baseline.cpp | new test_bench_ext_{java,rust,go,cppsplit}.py | bench-harness |
| test-infra | pyproject.toml, conftest.py, tests/conftest.py, hl7core_pybuild.py, CMakeLists.txt (all) | tests/test_conftest_exit.py | - |
| packaging | tests/packaging/*, cmake/* | packaging_clean_install (opt-in) | release only |
| untested | bench/glue/*, core/bench/*, bench/gate_ab.py | none (flag: bench/glue untested) | |

## 2. Policy
- changed(M) = graph-reached tests of M (C++: include graph, exact within one language; A1); full(M) = all non-slow
  tests of M. srcs edit -> changed(M); shared edit -> full(M); surface edit -> full(M) + full(dependents); class all or
  scenario -> everything.
- Scenarios (class all): tools/data/engine_{ids,policy}.yaml, schema/*.yaml, schema/generated/*, hl7core_c.h,
  bench/profiles/extract4.profile.json, every CMakeLists.txt, pyproject.toml, conftest.py, tests/conftest.py,
  hl7core_pybuild.py, requirements.txt, environment.yml. Phase close-out: frugal test --all + slow + test_matrix asan.
  Release: close-out + packaging.
- Phase 1 (expressible today): components[].tests; impl_component (exact files, generated from git ls-files);
  component_ctest (core ^no_double_number_api$ ^number_digest$; cabi ^c_abi_ ^abi_ ^conformance_c$; schemagen
  ^schemagen_; profile-tool ^profile_parity_script_); Catch TEST_PREFIX per binary ($3); class_rules all = scenarios,
  none = .frugal/*, root *.md, bench/results/*, bench/{RESULTS_NOTES,SPEC}.md, core/bench/*, bench/glue/*,
  bench/gate_ab.py, CMakePresets.json, tools/{test_matrix,e2e_bench,perf_stage}.sh, scripts/*, opencode.json,
  tests/packaging/*, cmake/*, docs/*.md by name except the 3 generated; select = ["*"]; drop schema path_ctest; tests
  globs; python_dirs [tests, bindings/python/tests]; integration {}.
- Not expressible yet (frugal, parent REQ-004): F1 module semantics (srcs/shared/surface/depends_on); F2 cross-language
  edges only via declared bridges; F3 a hit component runs its own Python tests, node ids not -k; F4 "0/0" fallback;
  F5 optional per-param component marker; F6 warn inert class_rules; F7 marker passthrough (slow) in frugal test;
  F8 conftest hook edits -> full of directory; F9 negated globs; F10 per-component runner kind (B7).

## 3. Test splits
- tests/bench_support.py: RUNNERS, TAG, MANIFEST, _cmd, _checksums, oracle, _want, _v4, CORPUS, LIMIT, _inproc, _fn,
  check bodies. New thin per-family files: test_bench_{runner_hl7core,hl7core_py,ext_python,ext_java,ext_rust,ext_go,
  ext_cppsplit}.py.
- Split: test_bench_extract_equal_work.py :347, :360, :382 (per runner), :151/:164/:177 (hl7core-py vs others), :371
  (parametrize then split), :242-294 and :524-575 (hl7core_py), :222 (ext_python); oracle/definition tests stay.
  test_bench_records_runners.py :101/:118/:142/:153; test_bench_tokenize_untimed.py :82 (per family), :98
  (runner_hl7core); test_bench_records.py :144 (per contestant vs a reference, A6), :159; test_bench_conformance.py
  :137/:148/:210; test_bench_group.py :179, :290, :310, :103ff.
- Unchanged: test_bench_report.py python-contestant uses (harness behaviour), differential/test_baseline_dv.py.
- Move oru_waveform_msg, adt_msg, oru_file from tests/conftest.py to tests/hl7lite/conftest.py.

## 4. Slow markers (existing >10 s rule; classification only, not a runtime constant)
- Slow: corpus_heads[java] (both files), hl7core_py first_300 (15.6 s), corpus_sweep[0.1.0|0.1.5|0.2.0] (13.6 s each),
  budget_zero[cpp-split-baseline] (11.3 s), measured slow variants of the split corpus-heads loops; tokenize tests
  (44.4 s, 22.1 s) only if still >10 s after $5.
- Exempt (A4): PHI canaries test_leak_markers_only_in_out_file (10.4 s), fixture `run` (16.0 s setup).
- Fast per-change hl7core coverage kept: on_fixtures[cpp], python_contestant_matches_oracle[*-hl7core-py],
  hl7core_py_extract_agrees_with_the_definition, new core ctest $7; scan_test.cpp:98, [extract_edge-cpp];
  out_of_order-hl7core canonical; test_dv_pin.
- Close-out ($11): AGENTS.md adds the slow tests next to test_matrix asan; docs/TESTING.md tiers and scenarios.

## 5. Validation (today on 840b302 -> after phase 2)
| Path | Today policy | Today --changed | After |
|---|---|---|---|
| core/src/extract.cpp | none | 535 Py + 32 C++ files | changed(core) + C++ include-graph cases in cabi/scan; no Python |
| bench/runners/java/Runner.java | none | 527 Py + 32 C++ | full(bench-ext-java) minus slow |
| hl7core_c.h | none | 5 C++ files | all |
| schema/numeric_sample.yaml | full "0/0" | none | all |
| bindings/python/hl7core/session.py | none | 530 Py + 32 C++ | changed(pybind) + full of bench-hl7core-py, differential, hl7lite-legacy (A2) |
| bench/run_bench.py | none | 542 Py + 32 C++ | full(bench-harness) + full of every bench-* |
| tests/conftest.py | none | 28 | all |
Phase 1 alone: B4-B6 rows become all; extract/java/session rows stay wide until F2; Python modules hit B7 until F10.
Commands: frugal select --policy ... --validate-policy; select --policy/--changed per path; ctest -N -R prefixes;
pytest --collect-only node-id comparison per contestant.

After phase 2 (ISS-257, 2026-11-14 on 71d8fe0; non-slow counts; totals 512 ctest + 1690 pytest). Policy = `select --policy`
(hit components run in full): ctest + pytest. --changed = `select --changed PATH` with every symbol of the file edited (upper
bound of a real edit): C++ test files + pytest tests, and tests dropped by module scope.
| Path (kind) | Phase 2 policy | Phase 2 --changed |
|---|---|---|
| core/src/extract.cpp (core srcs) | core, cabi, pybind, bench-hl7core: 476 + 151 | 27 files + 24 py; 26 dropped |
| core/include/hl7core/message.hpp (core surface) | + profile, scan: 498 + 151 | 35 files + 151 py; 2 dropped |
| core/include/hl7core/json.hpp (core srcs header) | core, cabi, profile, pybind, bench-hl7core: 496 + 151 | 28 files + 0 py |
| core/src/c_api.cpp (cabi srcs) | cabi: 42 + 0 | 2 files + 95 py; 30 dropped |
| core/include/hl7core/hl7core_c.h (class all) | full: 512 + 1690 | full |
| bindings/python/src/bindings.cpp (pybind shared) | pybind: 0 + 128 | 128 py; 34 dropped |
| bindings/python/hl7core/session.py (pybind surface) | pybind, bench-hl7core-py, differential, hl7lite-legacy: 0 + 671 | 671 py; 351 dropped |
| bench/run_bench.py (bench-harness surface) | bench-harness + 7 bench-*: 0 + 564 | 569 py; 256 dropped |
| bench/runners/java/Runner.java (contestant srcs) | bench-ext-java: 0 + 19 | 1 py; 16 dropped |
| bench/runners/hl7core/hl7core_runner.cpp (srcs) | bench-hl7core: 0 + 23 | 4 py; 52 dropped |
| docs/DESIGN.md | none | none |
| cmake/hl7core-config.cmake.in (packaging shared) | packaging: 1 (packaging_clean_install, slow label) + 7 | 7 py; 1 dropped |
| schema/numeric_sample.yaml | full | full |
| tests/conftest.py | full | full |
Notes: (a) policy mode runs a reached dependent in full, so a core .cpp edit still runs pybind and bench-hl7core (A9 meant
header edits only); the Stop gate's --changed mode stays narrow. (b) hl7core_c.h as cabi `surface` instead of class all would
select cabi, scan, pybind: 44 + 128 (not applied; plan says all). (c) bench-harness declares no `depends_on` pybind (per s1),
though bench/run_bench.py and records_glue.py import hl7core lazily for the hl7core-py contestant. (d) packaging needs
`"runner": "ctest"`: with only .py tests frugal infers `python` and drops its component_ctest.

## 6. Time per change (serial s, no coverage; coverage ~1.33x)
Default suite 565 -> ~289 (~225 with $5), 8-shard wall ~4.9 min -> ~1 min; extract.cpp ~510 -> ~0 Python + core;
Runner.java ~500 -> 20-30; session.py ~500 -> 70-95; run_bench.py ~510 -> ~160; ABI/schema/conftest: under-selected
today -> full default suite (~289) + all ctest by design. C++ run time unmeasured (A8).

## 7. Trace map and order
- $1 (req) under CAP-006; slow/docs items under REQ-042 (advances ISS-027); $10 under ISS-247.
- Order: $3 -> $4 -> $5 -> $6 -> $7 -> $8 (+$9) -> $11 -> frugal F1/F2/F3/F10 -> $12.
- Tests: $3 rename (check ctest -R conformance docs, test_matrix); $4 move (node-id comparison); $5 passes == 1;
  $7 Catch case + table currency; $8 tests/test_impact_policy.py (validate_policy, ext files name only their runner).
- Markers: implements $3 on TEST_PREFIX lines; implements $1 in bench_support.py; verifies $1 on test_impact_policy.py;
  verifies $1, ISS-206 on the $7 case.

## Owner answers 2026-11-10
A1 yes. A3 compat.py -> pybind. A4 PHI canaries exempt. A5 split by file; by-marker selection saved as frugal F5.
A6 reference = bench/records.py. A7 packaging runs at release, phase close-out and on packaging-input edits (cmake/*,
bindings/python/{pyproject.toml,CMakeLists.txt}, tests/packaging/*, install rules; move install rules to
cmake/install.cmake so the trigger is precise). A9 core surface = headers the bench runner includes (+ transitive), on
condition that $7 (core oracle ctest) lands first: .cpp behaviour changes are covered by core tests + $7, bench-hl7core
runs on header edits and at close-out. A2: surface = __init__.py, session.py, bench/__init__.py, bench.cpp; other
bindings/python/src/* files are pybind shared (edit -> full(pybind), 117 tests) until frugal ISS-280 bridges allow
changed(pybind). Order: this plan before F4-F10.
4 CMake files class all until frugal ISS-288 (core/tests, core/testing, core/bench_c, core/tools/profile CMakeLists.txt).
Packaging trigger (b): packaging_clean_install registered in build/ (dev preset), skips itself (exit 77) unless ctest
names `packaging`; `packaging` component (component_ctest ^packaging_clean_install$) owns cmake/*, tests/packaging/*,
bindings/python/pyproject.toml; bindings/python/CMakeLists.txt stays pybind (one file, one component).

## Open questions (owner, original)
A1 include-graph cases in cabi/scan count as changed for a core edit (rec: yes). A2 pybind surface files
(__init__, session, canonical, bench/__init__, bindings.cpp)? A3 compat.py: pybind or hl7lite-legacy? A4 PHI canaries
exempt from slow (rec: yes). A5 split by file (rec) vs marker (needs F5). A6 reference for per-contestant
contestants_agree: hl7core-py or bench/records.py? A7 packaging release-only? A8 time ctest once. A9 core surface = the
headers the runner includes?
