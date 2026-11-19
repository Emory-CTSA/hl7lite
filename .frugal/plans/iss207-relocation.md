# ISS-207: step 10 relocation (directory move, R27, R28) - plan

Draft 2026-11-16 at ce10678, read-only survey. Sources: API_REVIEW_2026-11-14 "Directory layout", 1.1a-1.7, R17/R21/R27/R28,
5.3 step 10, Q6/Q12; TODO.md bullets 7-11; stage9-framing-cabi-lint.md, iss290-extract-split.md, iss289-bench-over-c-abi.md.

## Scope
In: the owner layout (review "Directory layout", agreed) as file moves; R27 (ISS-290); R28 N1 placement (Q6); N10 rename;
1.7 #3 (Python canonical out of hl7core.__all__), #5 (digit_stats_mode to eval/stats); the number forwarders (owner Q9).
Out: renames N2/N4 and float_token naming (ISS-191/200); splitter and Scan/SimdTier (step 8, ISS-307); doc rewording (step 11);
R20 pipeline code (Q7); bench_c vs runner process() duplicate (1.7 #10, low priority); engine.hpp split (Q8).

## Findings
F1 R28 N1 is stale for Sha256: router.cpp:125 (RoutingTable::load checks the SHA-256 trailer, ISS-268) and :438 are run-time
   callers. Sha256 stays in libhl7core (core/parse/dispatch). Fix the 1.3 row and R28 N1 in docs/API_REVIEW_2026-11-14.md.
F2 extract.cpp is 2226 lines now (ISS-290 says 2106); the cut is by symbol: re-check at the split.
F3 core/testing/src/fixtures_c.cpp:5 includes ../../src/batch_internal.hpp: breaks on any move; PRIVATE include dir instead (S1).

## Target layout (each module dir: include/hl7core/... public headers, spelling unchanged, beside its .cpp and private headers)
core/generated/hl7/      generated/*.hpp (4); *.h7ct, *.h7fe (from profiles/coding, profiles/field_engines)
core/generated/records/  hl7core_schema.h, records.hpp, schema.json (from schema/generated)
core/parse/              session, extract (.hpp + ISS-290 parts), report.hpp, text_memo.hpp
core/parse/records/      batch.hpp, batch.cpp, batch_runs.cpp, batch_pool.{hpp,cpp}
core/parse/sites/        profile, profile_loader.hpp, recipe, recipe_compile.cpp, json
core/parse/parsers/      message, separators, text, time, dec (Q2), kernels/, engines/ (ISS-087 number decoders, Q7)
core/parse/framing/      framing.{hpp,cpp} (ISS-309)
core/parse/dispatch/     router, slicer, sha256 (F1); engines/: engine.hpp, code.hpp, cmp.hpp
cabi/                    hl7core_c.h, c_api.cpp, batch_internal.hpp; hl7core_c static + ISS-312 shared
bindings/python/         unchanged (_core, hl7core package; Q4 for testing/bench/canonical)
tools/codegen/           profile/ (hl7core-profile, coding compiler + reader per Q3), schemagen/, gen_*.py, render_*.py, hl7_*.py, data/
tools/io/                MappedFile (Q3);  tools/pipeline/ddl/: postgres.sql, cql.cql
tools/ (stays)           dev-loop scripts named in AGENTS.md: test_matrix.sh, symhash.sh, slow_tests.cmd, packaging_test.* (Q5)
eval/tests/core          core/tests (c/, compat/, conformance/, fixtures/, schemagen/) (Q6);  eval/tests/support: core/testing
eval/tests/python        tests/ minus bench tests;  eval/tests/bindings/python: bindings/python/tests
eval/benches/            bench/* (harness, runners, glue, profiles, results); tests/test_bench_*, bench_support.py -> eval/benches/tests
eval/benches/micro, c    core/bench, core/bench_c (ISS-289 entry points land here)
eval/perf, eval/stats    perf_stage.sh, e2e_*, *_report.py, pstat.py, gate.py, phase2.py; digit_stats tool from the runner
profiles/hl7|records|sites|vendors   schema/hl7_structures + lock, schema/*.yaml, profiles/site, profiles/vendor

## Include paths and compat (Q1)
Recommended (A): spelling stays hl7core/<name>.hpp; hl7core gets one PUBLIC include dir per module, PRIVATE dirs for private
headers; install merges all into include/hl7core (installed layout unchanged). No forwarding headers, no #include edits, git sees
pure renames, so in-flight branches rebase by rename detection. (B) spelling mirrors dirs: ~112 files edited, forwarding headers.

## Code moves once
- ISS-309: RecordSplitter's content move (corpus.cpp -> framing.cpp) happens only in ISS-309; under (A) it writes straight into
  core/parse/framing/ if S5 made the dirs, else at core/include + core/src and S5 renames the files.
- ISS-290: S5 moves extract.cpp unchanged into core/parse/ (symhash); S6 splits it there, the only content move.
- ISS-289: new bench C entry points go to eval/benches/c if S2 landed, else core/bench_c and move with it.
- ISS-328 / ISS-307 (in-flight edits in engines/, kernels/): parsers move after both. ISS-310/311 before S4; S4 updates the lint path.

## CMake
core/CMakeLists.txt: sources by module path, include dirs per (A), HL7CORE_GENERATED_DIR -> core/generated/records, install per
module include dir. New cabi/CMakeLists.txt. Top level adds cabi, eval/tests/{core,support}, eval/benches/{micro,c,runners/hl7core},
tools/codegen/{profile,schemagen} under the existing options. New target only eval/stats digit_stats (HL7CORE_BUILD_BENCH).
Same commit as each move: hl7core_pybuild.py SHARED_SOURCES/MODULE_SOURCES, pyproject testpaths, .frugal/impact.json and config.toml
globs, tests/test_impact_policy.py, test_packaging_guard.py, test_pybuild_guard.py, runner compile definitions (*_PROFILES_DIR).

## Sequence (one commit per step; Moved: lines; frugal index + frugal annotate check after each)
S1 core/testing -> eval/tests/support, core/tests -> eval/tests/core (+F3).   S2 core/bench, core/bench_c -> eval/benches/{micro,c}.
S3 bench/ -> eval/benches, bench tests -> eval/benches/tests.                 S4 cabi/ (after ISS-310, 311, 312).
S5 core modules, one commit each: generated, records, sites, dispatch(+engines, sha256), framing, parse; parsers last.
S5b number forwarders (Q9), separate commit.   S6 ISS-290 split in core/parse.
S7 tools/codegen + N10 rename + N1 per Q3 + DDL to tools/pipeline/ddl.         S8 eval/perf scripts; digit_stats to eval/stats.
S9 Python suites to eval/tests; Q4 packages.   S10 profiles data moves.   S11 API_REVIEW layout "Today" column, 1.3/R28 (F1).
S1-S3, S7-S10 do not touch in-flight core files and can start any time; S4-S6 wait as noted.

## Gates
Pure-move steps: release tree tools/symhash.sh on libhl7core.a and libhl7core_c.a, before/after diff empty -> no timing gate;
same test inventory (ctest -N names; pytest --collect-only count); frugal test (CMake edits: full). S5b: symhash identical.
S6: symhash differs (TU boundaries) -> instruction screen (gate.py), then best of 9. S7 N1: libhl7core symhash = before minus the
moved coding-reader symbols. Packaging test at S4, S5, S7, S9. Stage end: tools/test_matrix.sh stage + slow tests.

## Tests
No new tests for pure moves. S8: test_digit_stats.py / test_e2e_report.py retarget the new tool. S7: coding_test and
profile_tool_test link the codegen library. Completeness per step: git grep the old path strings; docs left for step 11 listed.

## Risks
In-flight files (ISS-328/307 kernels, ISS-310 extract.*, untracked bench/results): move a group only when its files are clean.
Keep moves content-free (git rename detection). Likely misses: path strings in run_bench.py, bench_support.py, cffi_glue.py,
canonical.py, e2e_bench.sh. If Q5 moves dev-loop scripts, AGENTS.md and docs/TESTING.md change.

## Owner questions (recommendation)
Q1 Include spelling (A) unchanged + per-module include dirs, no forwarding headers, or (B)? [A]
Q2 dec.hpp: parsers or dispatch/engines? [parsers; code.hpp, cmp.hpp to dispatch/engines]
Q3 Coding reader to the codegen/profile library, MappedFile to tools/io, Sha256 stays (F1)? [yes]
Q4 Python hl7core/testing, hl7core/bench, canonical.py: (a) stay, wheel excludes them (ISS-313), canonical into hl7core.testing;
   (b) move to eval under new import names (~50 import edits). [(a)]
Q5 Dev-loop scripts named in AGENTS.md stay in tools/? [yes]
Q6 C ABI tests: eval/tests/core/c or cabi/tests? [eval/tests/core]
Q7 Rename ISS-087's engines/ (number decoders) e.g. decoders/, as an ISS-200 rename after the move? [yes, own item]
Q8 Split engine.hpp per engine? [not now; after ISS-307/328]
Q9 Number forwarders decode_numbers(double*), for_each_number: remove (S5b) or keep? [remove]

## Trace map
ISS-207 > CAP-001 (step 10). Same stage: ISS-290, ISS-289, ISS-292 (done). Upstream: ISS-309, ISS-310/311, ISS-312/313, ISS-307,
ISS-328. Proposed in iss207-relocation-items.json: $layout design part_of CAP-001; S1-S10 tasks part_of ISS-207 (implements $layout
except $forwarders). After capture: ISS-290 depends_on $coremods.

## Owner decisions 2026-11-16
Q1 (B): include spelling mirrors the directories (e.g. hl7core/parse/parsers/decoders/f64.hpp); every #include and the installed
header layout change; decide forwarding headers for the old public spellings per module at implementation (owner review: packaging
consumer and abi6 compat clients must still build). Q2 dec.hpp -> parsers. Q3 coding reader -> codegen/profile library, MappedFile ->
tools/io (corpus.hpp -> mapped_file.hpp), Sha256 stays (F1). Q4 (b): Python hl7core/testing and hl7core/bench move to eval under new
import names (hl7core_testing, hl7core_bench), canonical into hl7core_testing; ~50 import edits. Q5: the dev-loop scripts named in
AGENTS.md move to eval/ too; AGENTS.md (owner section) and docs/TESTING.md follow. Q6 C ABI tests -> eval/tests/core/c. Q7: the
number decoders get their own directory core/parse/parsers/decoders/ holding f64, ints, f32 and dec (one term: "decoder"; "engine"
keeps the Engine-interface meaning in dispatch/engines). Q8: split engine.hpp into one header per engine in this relocation (after
ISS-307 and ISS-328 land). Q9: remove the number forwarders.

## Revision 2026-11-17 at d0cbdab (planner; owner Q10-Q13 open)
Upstream done: ISS-307, ISS-309..313, ISS-289, ISS-359/360; ISS-342 (S5) waits only on ISS-370 (ISS-238 S6, ABI 7 frozen).
extract.cpp is 2320 lines (ISS-290 title stale); ISS-238 S3 adds core/src/extract_site.cpp to the parse module.
Findings: F4 gate.py tree_of/code_files and test_tools_gate hard-code <tree>/bench/runners/hl7core and <tree>/core/*.a (a gate across
S3 times all rows); F5 test_cabi_wrapper.py assumes one public include root (fix at S5); F6 ~70 Python/shell files compute ROOT
from their depth (fix in the moving step); F7 scan_test.cpp:121 corpus path via fixtures dir (compile definition at S3); F8 files
that get RecordSplitter through corpus.hpp must include framing.hpp at S7; F9 clean_install_test stage_sdist_tree lists
(S2/S4/S5/S10); F11 untracked bench/results files must be committed or dropped before S3; F12 compat/abi7 stand_ins.cmake include
dirs change at S4/S5.
Per-step path changes: see the planner's revision list (S1 CMake/impact/test_impact_policy/TESTING; S2 core/CMakeLists 87-110,
hl7core_pybuild.py:19, packaging guard; S3 rowmap RULES, gate.py, gate_ab.py, impact bench-*, pyproject, F6/F7; S4 cabi target,
rowmap, test_cabi_wrapper, abi7 glue; S5 rowmap session paths, test_cabi_wrapper include roots, hl7core_pybuild SHARED_SOURCES;
S8 tools -> eval/perf incl. AGENTS.md owner section and docs/TESTING.md; S9 tests -> eval/tests/python, fixtures dirs, 49 depth fixes).
Every step: git grep old path strings, frugal index, frugal annotate check.
Recommended order: (1) S2 now (disjoint from ISS-238); (2) ISS-238 S1..S6; (3) S1; (4) S3 after ISS-371..373 and a clean bench/;
(5) S4; (6) S5 modules, ISS-343, S6 (ISS-290), S7, S8, S9, S10, docs; (7) ISS-200 B2-B5.
Owner questions: Q10 C header spelling stays "hl7core/hl7core_c.h" (and bench_c headers as is)? Q11 may S4/S5 edit compat/abi7 build
glue (not pinned headers/clients)? Q12 gate across S3 just times all rows (no dual-layout code)? Q13 sdist includes
eval/tests/support for _testing?
Owner answers 2026-11-17: Q10 C header spellings mirror the directories ("hl7core/cabi/hl7core_c.h", eval bench C headers likewise);
the spelling change rides the ABI 7 bump, so step-10 S4 (cabi move) runs before ISS-238 S5. Q11 S4/S5 may edit compat/abi7 build
glue only (never pinned headers or clients). Q12/Q13 not asked yet (defaults: a gate across S3 times all rows; verify sdist at S1).

## S8 done 2026-11-19 (ISS-346)
tools/{perf_stage,e2e_bench,test_matrix,symhash,packaging_test}.sh, e2e_lists/e2e_report/{floats,ints,tiny}_report/pstat/gate/gate_base/rowmap.py,
slow_tests.cmd, bench_tests.cmd, packaging_test.cmd -> eval/perf (Q5). tools/build.sh, hash_code.py, hl7lite_ref.sh, gen_*/hl7_*: not moved (not named by the plan or Q5).
digit_stats_mode -> eval/stats/digit_stats.cpp, target `digit_stats` (HL7CORE_BUILD_BENCH); CLI is the old --digit-stats without the flag.

## S1 done 2026-11-19 (ISS-338)
core/testing -> eval/tests/support, core/tests -> eval/tests/core (C ABI tests stay in eval/tests/core/c). Binary dirs stay build/*/core/{testing,tests}
(add_subdirectory with explicit binary dir); `hl7core/testing/*` include spellings unchanged. F3 already done at S4 (cabi/src include dir). core/CMakeLists.txt adds
hl7core_testing only with HL7CORE_BUILD_TESTS (was TESTS or PYTHON; the only consumers are tests-only) so a wheel/sdist tree needs no eval/tests.
simd_bench.cpp relative include to text_helpers.hpp fixed. ctest -N names identical (573); libhl7core.a symhash identical; frugal items still link old core/tests paths (broken, not edited).

Owner 2026-11-19 (S5 headers): no forwarding headers at the old C++ spellings; every #include is updated in the same commit.
Owner 2026-11-19: S10 also moves tools/profile_parity.py to eval/parity/ (an evaluation tool, not codegen).
