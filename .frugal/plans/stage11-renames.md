# Stage 11 renames: ISS-361..364 (planner 2026-11-19, read-only; owner answers pending)

Trace map: ISS-200 > ISS-361 (B2 site), ISS-362 (B3 parse_plan), ISS-363 (B4 parse_plan_routing), ISS-364 (B5 docs/items); part_of ISS-200; depend on ISS-207.
Lead note: the planner's issue 3 (AGENTS.md stale paths) is wrong: S8 updated them.

I've planned stage 11 (ISS-361..364) read-only: no edits, builds or tests. Counts come from `git grep -w` over tracked files at HEAD plus the working tree, while the S10 move was still running. They leave out `.frugal/items|plans`, `docs/API_REVIEW_2026-11-14.md` and the compat pins, but include `docs/API_REVIEW.md` and docs prose. Re-count once S10 is committed.

## Issues to fix first
1. **Name collision.** `PlanExtractor` already has a private nested `struct Site` (`core/parse/include/hl7core/parse/extract.hpp:721`, defined in `core/parse/extract_site.cpp:291`), with `SiteDelete`. Inside the class, `Site` would mean that nested struct, not the renamed `hl7core::Site`. Fix: rename the nested struct first (C4 below), e.g. `Site` -> `SiteLayer` and `SiteDelete` -> `SiteLayerDelete` (Q3).
2. **ISS-207 is still `accepted`.** ISS-361..364 depend on it. Fix: you set ISS-207 implemented once S10 is committed, or confirm that stage 11 may start before that (Q11).
3. **Stale paths in `AGENTS.md`.** The hl7lite rules name `tools/test_matrix.sh` and `tools/{slow,bench,packaging}_test(s).cmd`, but these moved to `eval/perf/` in S8 (bdade3e). Fix: update the owner block in `AGENTS.md` (you own that block).
4. **Stale glossary row.** `docs/GLOSSARY.md:18` says `hl7c_profile_kind*` keeps its name, but ABI 7 calls it `hl7c_site_kind*`. Fix in B5.
5. **Check after S10:** `profiles/sites/emory.profile.json` names its coding file as `../core/generated/hl7/hl7_value_coding.v1.h7ct`. Confirm the loader resolves it from `profiles/sites/`.

## What must NOT change (all items)
- The ABI 7 C names (`hl7c_site*`, `hl7c_parse_plan_extractor_*`, `HL7C_*`) and `eval/tests/core/abi_surface.txt`. Run no `abi_surface_update`.
- The pinned headers `eval/tests/core/compat/abi{5,6,7}/hl7core_c.h`. They mention `PlanExtractor` in a comment; leave it.
- The tool `hl7core-profile`, `tools/codegen/profile/`, `profiles/`, `*.profile.json`, and the JSON key `profile_format` / `kProfileFormat`.
- The value_rules JSON key `"plan"` (`profile.cpp:475`, `eval/benches/profiles/extract4.profile.json`).
- Two other senses of "profile": the HL7 message profile (MSH-21: `msg_profile`, `f_msg_profile`) and the HL7 Conformance Profile XML (`tools/codegen/hl7_field_types.py`, `test_hl7_field_types.py`).
- `docs/API_REVIEW*.md`, past entries in `docs/ABI_CHANGES.md`, `.frugal/plans/*`, and the bodies of closed items.
- `eval/tests/core/profile_tool_test.cpp`, `eval/parity/profile_parity.py`, `gen_profile_goldens.py` (tool/file sense).

## Rename tables

### ISS-363 (B4) parse_plan_routing — commits C1, C2
| old | new | refs |
|---|---|---|
| `router.hpp` / `router.cpp` (`core/parse/dispatch/...`) | `plan_routing.hpp` / `plan_routing.cpp` (Q1) | file |
| `eval/tests/core/router_test.cpp`, `eval/benches/micro/router_bench.cpp` | `plan_routing_test.cpp`, `plan_routing_bench.cpp` (Q1) | file |
| `RoutingTable` | `PlanRoutingTable` | 112 |
| `RoutingErr` | `PlanRoutingErr` | 51 |
| `routing_key` | `plan_routing_key` | 24 |
| `build_routing` | `build_plan_routing` | 19 |
| `routing_version_index` | `plan_routing_version_index` | 14 |
| `RoutingSpec` / `RoutingSegSpec` / `RoutingVersionSpec` | `PlanRoutingSpec` / `PlanRoutingSegSpec` / `PlanRoutingVersionSpec` | 10 / 7 / 4 |
| `RoutingPlanSpec` | `ParsePlanSpec` (Q4) | 4 |
| `routing_err_name` | `plan_routing_err_name` | 5 |
| runner `process_router` / `router_slice` / `g_router` | `process_plan_routing` / `plan_routing_slice` / `g_plan_routing` (Q7) | 9 / 5 / 3 |
| generated `kRouting*` (11 constants) | `kPlanRouting*` (Q6; commit C2b) | ~60 |

Keep: the runner CLI flag `--router` (Q7) and the `routing_tables.hpp` / `gen_routing_tables.py` file names. Also keep the H7FE2 file format, which also means keeping the `field_engines.v2.h7fe` name.

### ISS-362 (B3) parse_plan — commit C3
| old | new | refs |
|---|---|---|
| `PlanExtractor` | `ParsePlanExtractor` | 451 |
| `PlanRef` | `ParsePlanRef` | 90 |
| `PlanEntry` | `ParsePlanEntry` | 64 |
| Python `hl7core.Extractor` (pybind `_core.Extractor`) | `hl7core.ParsePlanExtractor`, no alias | 113 (includes prose) |
| `engine_plan`, `obx5_plan`, `plan_shape`, `plan_maxc` | Q5 (recommended: `engine_parse_plan`, `obx5_parse_plan`, `parse_plan_shape`, `parse_plan_maxc`) | 29 / 25 / 10 / 7 |

Keep: member functions `plan()`, `plan_at()`, `plan_id`, `plan_name`, `plan_count`, `RoutingTable::Plan`, `type_plan` (Q5).

### ISS-361 (B2) site — commits C4, C5
| old | new | refs |
|---|---|---|
| `PlanExtractor::Site` / `SiteDelete` (nested) | `ParsePlanExtractor::SiteLayer` / `SiteLayerDelete` (Q3) | ~10 |
| `sites/include/.../profile.hpp`, `sites/profile.cpp`, `sites/profile_loader.hpp` | `site.hpp`, `site.cpp`, `site_loader.hpp` (Q1) | files |
| `bindings/python/hl7core/profile.py` (module `hl7core.profile`) | `hl7core/site.py` (Q1) | file |
| `eval/tests/core/profile_test.cpp` | `site_test.cpp` (Q1) | file |
| `Profile` (C++ struct, Python class, pybind `_core.Profile`) | `Site` | 210, minus the XML sense |
| `ProfileError` | `SiteError` | 36 |
| `ProfileErr`, `kProfileErrCount` | `SiteErr`, `kSiteErrCount` (Q2) | 347 / 4 |
| `load_profile` | `load_site` | 139 |
| `profile_err_name` | `site_err_name` | 24 |
| runner `full_profile` | `full_site` | 8 |
| `check_site_profile` | `check_site` (Q2) | 8 |
| `site_profile()`, `Session::profile()` | `site()` (Q2) | 5 + ~3 |
| `LoadResult::profile` member | `site` (Q2) | ~120 `.profile` / `->profile` hits, mostly tests |
| `profile_impl` namespace | `site_impl` | 7 |
| `_core.profile_load`, `_core.profile_error_names` | `site_load`, `site_error_names` | 8 / 3 |
| Python `Session.profile`, `Outputs.profile`, `Session(prof)`, `Extractor(profile_json=)`, `format_time(zone="profile")` | Q2 (recommended: `.site`, `site=`, `site_json=`, `zone="site"`) | ~15 |
| Text `"profile rejected: ..."`, `Profile(...)` repr | `"site rejected"`, `Site(...)` | 2 |

**Python public API with no alias** (`bindings/python/hl7core/__init__.py`, `session.py`, `site.py`): `Profile`, `ProfileError`, `load_profile`, `Extractor` (C3), the `hl7core.profile` module, and the Q2 attributes and keywords. Tests to update:
- `eval/tests/python/hl7core_py/{test_session,test_scan,test_threading,test_pybuild_probe,conftest,compat}.py`
- `eval/tests/python/differential/{_harness,test_wheel_profile}.py`
- `eval/tests/python/{test_gen_synth_corpus,unit/test_pybuild_guard}.py`
- `eval/tests/bindings/python/{test_abi,test_conformance,test_e2e,test_extract,test_bench_extras,test_bench_eq_extract}.py`
- `eval/tests/support/python/hl7core_testing/files.py`
- `eval/benches/tests/{test_bench_group,test_bench_hl7core_py,test_bench_baselines,test_bench_extract_equal_work,test_bench_runtime,test_bench_segment_field_table}.py`
- `eval/benches/{run_bench,records_glue,extract_audit}.py`, `eval/benches/glue/{glue_bench,cffi_glue}.py`

Regression test to propose: no test pins the public surface today. Add one asserting the exact `hl7core.__all__` and that the old names are gone (`not hasattr(hc, "Profile")`, `"Extractor"`, `"load_profile"`, and `import hl7core.profile` raises). Put it in `eval/tests/python/hl7core_py/test_session.py`; you decide.

### ISS-364 (B5) docs and items — commit C6
- Mechanical identifier mentions in living docs go in C1–C5, so no doc names a dead identifier. C6 then:
  - rewords prose by sense: plan -> parse_plan, router/routing -> parse_plan_routing, profile (performance) -> profiling, profile (site) -> site;
  - sets the GLOSSARY rows to "done (ISS-36x)" and fixes row 18;
  - updates the open items and all 64 titles that contain profile/plan/router/routing/profiling, through `frugal-capture` / `items apply`;
  - runs `frugal index`.
- Living docs: `README.md`, `TODO.md`, and in `docs/`: `ARCHITECTURE`, `DESIGN`, `ENGINES`, `EXTRACT_WIRING`, `FIELD_PLANS`, `FIELD_ENGINES`, `HL7CORE_PY`, `MIGRATION`, `PROFILES`, `SIMD_BASELINE`, `TESTING`, `GLOSSARY`, `BATCH_TARGETS`, `BENCHMARKS_REALDATA`, plus `eval/benches/SPEC.md`.
- Leave as history (Q8): `docs/ROUTER_DESIGN_DISCUSSION.md`, `docs/HL7CORE_REVIEW.md`, `eval/benches/RESULTS_NOTES.md`, `eval/benches/results/*`, `docs/ABI_CHANGES.md`.

## Order and commits
The order is C1 -> C2 (-> C2b) -> C3 -> C4 -> C5 -> C6. File moves go first so later identifier commits land on the final paths and git sees clean renames (moves only, plus include lines). Each message has one `Renamed: OLD -> NEW` line per pair, and the issue ID in the subject.

| commit | content | edit scope |
|---|---|---|
| C1 (ISS-363) | `git mv` of the router files and their test/bench; `#include` lines; CMake; impact policy | `core/parse/dispatch/include/hl7core/parse/dispatch/router.hpp`, `core/parse/dispatch/router.cpp`, `core/CMakeLists.txt`, `eval/tests/core/CMakeLists.txt`, `eval/tests/core/router_test.cpp`, `eval/benches/micro/router_bench.cpp`, `.frugal/impact.json`, and every includer: `core/parse/include/hl7core/parse/extract.hpp`, `core/parse/dispatch/include/hl7core/parse/dispatch/slicer.hpp`, `core/parse/dispatch/engines/include/hl7core/parse/dispatch/engines/code.hpp`, `core/parse/parsers/include/hl7core/parse/parsers/time.hpp`, `core/parse/sites/include/hl7core/parse/sites/recipe.hpp`, `eval/benches/runners/hl7core/hl7core_runner.cpp`, `eval/benches/micro/dispatch_bench.cpp`, `eval/stats/digit_stats.cpp` (confirm the list with `frugal deps --reverse` on `router.hpp`) |
| C2 (ISS-363) | routing identifiers; runner names | the C1 files plus `core/parse/dispatch/include/hl7core/parse/dispatch/sha256.hpp`, `core/parse/parsers/include/hl7core/parse/parsers/separators.hpp`, `core/parse/parsers/time.cpp`, `core/parse/sites/profile.cpp`, `core/parse/sites/recipe.cpp`, `eval/tests/core/{code_test,e2e_test,extract_test,slicer_test}.cpp`, `eval/benches/tests/test_bench_runner_hl7core.py`, `docs/{DESIGN,EXTRACT_WIRING,SIMD_BASELINE,GLOSSARY}.md` |
| C2b (Q6) | `kRouting*` -> `kPlanRouting*`: change the emitter and regenerate; never hand-edit the output | `tools/codegen/gen_routing_tables.py`, `tools/codegen/gen_engine_ids.py`, `tools/codegen/gen_code_tables.py`, `tools/codegen/data/engine_ids.yaml`, `core/generated/hl7/include/hl7core/generated/hl7/{routing_tables,engine_ids}.hpp`, `core/parse/extract_internal.hpp`, `eval/tests/core/code_test.cpp`, `eval/tests/python/unit/{test_code_tables,test_engine_ids,test_engine_policy}.py`, plus the C2 `kRouting*` users |
| C3 (ISS-362) | ParsePlan*; the Python `ParsePlanExtractor`; emitter comments (`gen_engine_ids.py:86`, then regenerate `engine_ids.hpp`; `schemagen.cpp:434`) | the 73 files from `git grep -l` on the B3 names, minus the compat pins and dated docs. Main ones: `core/parse/{extract,extract_decode,extract_named,extract_prepare,extract_put,extract_site,session}.cpp`, `core/parse/extract_internal.hpp`, `core/parse/include/hl7core/parse/{extract,session}.hpp`, `cabi/src/c_api.cpp`, `cabi/include/hl7core/cabi/hl7core_c.h` (comment only, Q10), `bindings/python/src/{bindings.cpp,extras_view.hpp}`, `bindings/python/hl7core/__init__.py`, `profiles/records/common.yaml` (comment only), `tools/codegen/{gen_engine_ids,gen_routing_tables}.py`, `tools/codegen/schemagen/schemagen.cpp`, `eval/tests/core/{extract_test,capi_test,slicer_test,e2e_test,conformance/conformance_test,batch_test}.cpp`, and the Python tests and benches listed above |
| C4 (ISS-361) | nested `Site` -> `SiteLayer`; `git mv` of the profile.hpp/.cpp/loader/test and Python module; includes and imports | `core/parse/include/hl7core/parse/extract.hpp`, `core/parse/extract_site.cpp`, `core/parse/sites/include/hl7core/parse/sites/profile.hpp`, `core/parse/sites/profile.cpp`, `core/parse/sites/profile_loader.hpp`, `core/parse/sites/recipe_compile.cpp`, `core/CMakeLists.txt`, `eval/tests/core/profile_test.cpp`, `eval/tests/core/CMakeLists.txt`, `bindings/python/hl7core/profile.py`, `bindings/python/hl7core/session.py`, `.frugal/impact.json`, plus every includer of `profile.hpp` (`frugal deps --reverse`) |
| C5 (ISS-361) | site identifiers in C++ and Python, plus their tests | the 85 files from `git grep -l` on the B2 names, excluding `tools/codegen/hl7_field_types.py` and `eval/tests/python/unit/test_hl7_field_types.py` (XML sense). Includes `tools/codegen/profile/{profile_yaml,coding_compile,coding}.{cpp,hpp}` and `cli.cpp`, `eval/benches/runners/hl7core/{hl7core_runner.cpp,records.hpp}`, `eval/benches/c/src/eq.cpp`, `eval/benches/c/tests/eq_test.cpp`, `eval/benches/glue/nb/core_nb.cpp`, `docs/{HL7CORE_PY,MIGRATION,PROFILES}.md` |
| C6 (ISS-364) | docs prose, GLOSSARY, items and titles | the living docs above, `.frugal/items/*` (through `items apply`) |

## Risks
- **Generated code:** `kRouting*` and the generated comments are emitted by `tools/codegen/gen_*.py`. Edit the emitter and regenerate. The freshness tests in `eval/tests/python/unit/` fail if only one side changes.
- **Site data keys:** none of the renames touches a YAML or JSON key. `profile_format` and `"plan"` stay. Any key change would mean a `profile_format` bump, recompiling `emory.profile.json` and new goldens; that is your call and is not proposed.
- **symhash will differ:** `eval/perf/symhash.sh` hashes demangled names and the names of call targets, so a rename always changes it. The replacement gate is Q9.
- **C ABI:** `abi_surface` strips comments, so comment edits in `cabi/include/hl7core/cabi/hl7core_c.h` pass. The installed header bytes still change; no `ABI_CHANGES.md` entry is needed.
- **Python staging:** the dev tree links `bindings/python/hl7core/*`. A renamed `profile.py` leaves a dangling link in `build/python/hl7core/`. Reconfigure (glob with `CONFIGURE_DEPENDS`) so tests don't see a stale module.
- **frugal:** markers name item IDs, so they follow the symbol. Tests linked through renamed files (`router_test.cpp`, `profile_test.cpp`) and symbol baselines go `suspect` or `broken`. After each commit run `frugal index`, `frugal annotate check`, `frugal status`, then `frugal req baseline <ids>`. `.frugal/impact.json` file entries move with C1 and C4.
- **Completeness check per commit:** `frugal refs OLD --limit 0` may hit only the allowed set: dated docs, `.frugal` history, compat pins, history docs, and the other "profile" senses. List what is left in the commit report.

## Gates per commit
- `frugal select --policy .frugal/impact.json` will say `full` (core headers), so run the full `frugal test`. That includes `abi_surface*` and `abi_compat_abi{5,6,7}` passing with no snapshot update, plus pybind and differential.
- Packaging (`frugal test --cmd-file eval/perf/packaging_test.cmd`) after C3, C4 and C5: these change the wheel's module files and public names.
- Stage end only: `eval/perf/test_matrix.sh stage` (ASan+UBSan), and the code-identity gate against the pre-stage SHA (Q9).
- No hardware-dependent constants are introduced.

## Questions for you
| # | question | options | recommendation |
|---|---|---|---|
| Q1 | Rename the files too? | (a) headers, sources, Python module and tests; (b) identifiers only | (a); `tools/codegen/profile/` and the tool tests keep their names |
| Q2 | Site sense beyond the five named identifiers | (a) also `ProfileErr`, `check_site_profile`, `site_profile()`, `Session::profile()`, `LoadResult::profile`, `profile_impl`, `_core.*`, and the Python attributes and keywords listed above; (b) only the five | (a); one meaning, and no alias anyway. Local variable names (`prof`, `prof_`) stay |
| Q3 | Name for the nested `PlanExtractor::Site` | `SiteLayer` / `SiteState` | `SiteLayer` (the docs say "site layer") |
| Q4 | `RoutingPlanSpec` | `ParsePlanSpec` / `PlanRoutingPlanSpec` | `ParsePlanSpec` (it describes one parse_plan) |
| Q5 | Plan free functions and members | (a) rename the 4 free functions, keep members; (b) also members; (c) keep all | (a) |
| Q6 | Generated `kRouting*` and the `engine_ids.yaml` entry | (a) rename in C2b; (b) defer | (a); follows the PlanRouting* form, emitter-driven |
| Q7 | Runner names | `process_plan_routing` (PlanRouting* form) / `process_extract_routed` (undecided proposal in API_REVIEW); CLI `--router` keep or rename | `process_plan_routing`; keep `--router` (manifests and result tags) |
| Q8 | History docs | (a) leave as is; (b) reword | (a); add one "names as of DATE" line at most |
| Q9 | Code-identity gate | (a) `eval/perf/gate.py reg --base-sha` once at stage end (screen, then timing); (b) add a rename-map option to `symhash.sh` for "identical modulo names"; (c) tests only | (a) at stage end; (b) only if you want a per-commit check (new tool code) |
| Q10 | Comments in the public C header | (a) update (passes `abi_surface`); (b) freeze | (a); compat pins never change |
| Q11 | ISS-207 status before starting | (a) you set it implemented after S10; (b) start anyway | (a) |

## Owner decisions 2026-11-19
4 commits, one per item, in order ISS-363, ISS-362, ISS-361, ISS-364 (supersedes C1-C6 above: file moves, generated kPlanRouting* and the nested Site -> SiteLayer ride in their item's commit). Q1-Q11: recommendations accepted (Q1 a, Q2 a, Q3 SiteLayer, Q4 ParsePlanSpec, Q5 a, Q6 a, Q7 process_plan_routing + keep --router, Q8 a, Q9 a, Q10 a, Q11 a). Regression test: pin hl7core.__all__ and the absence of the old names (in ISS-361's commit). Start after ISS-348 and ISS-389, with ISS-207 implemented; re-count refs then.
