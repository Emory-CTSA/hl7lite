# ISS-286, ISS-285, ISS-288, ISS-287, ISS-291: implementation plan

Planner draft 2026-11-14 (read-only); owner review pending. Stages: 6 (ISS-285, ISS-286), the 5f blocker (ISS-288), 3 (ISS-287), 8 (ISS-291).

## Bugs found
1. `asan-avx2` preset `-O1` (CMAKE_CXX_FLAGS) never takes effect: `add_compile_options(-g3 -O0)` comes later (compile_commands shows
   `-O1 -g ... -g3 -O0`). Fixed in ISS-291 per Q4.
2. `sse2` preset `HL7CORE_MARCH=x86-64` does nothing (read only for Release; sse2 is Debug); SSE2 only by compiler default. Fixed by ISS-291.
3. `HL7CORE_FORCE_SCALAR` misses `list_gaps`: `core/src/extract.cpp`:15 and :184 test `defined(__SSE2__)`, not `HL7CORE_HAVE_SSE2`, so
   the scalar preset runs the SSE2 list_gaps and its scalar fallback is never tested. Fix: `HL7CORE_HAVE_SSE2` at both lines. Q5.
4. ISS-288 text: the `BedRowBuilder::check` call at `c_api.cpp`:571 is in `hl7c_profile_load`, not `hl7c_session_create`.
5. `Session::check` (`session.hpp`:31-32) has no code caller: ISS-288 deletes it.

## Order (each cycle runs the full suite)
1. ISS-286 then ISS-285 (shared profile.hpp/profile.cpp/profile_test.cpp/docs; R6 is done only after the examples move).
2. ISS-288 then ISS-287 (both edit c_api.cpp and capi_test.cpp; ISS-288 also profile.*: after cycle 1). ISS-287 waits for the
   ISS-296 harness edits to bench/glue/cffi_glue.py to be committed.
3. ISS-291 alone, then tools/test_matrix.sh (all presets) and the close-out (asan, slow tests).

## ISS-287 (ABI 6 cleanup; size M, ~150 mechanical lines, 17 files; selection full)
Remove hl7c_extractor_report, hl7c_report, hl7c_extractor_store_message, hl7c_extractor_store_rows; rename hl7c_batch_rows ->
hl7c_batch_row_count; 46 -> 43 functions.
- `core/include/hl7core/hl7core_c.h`: :114 rename; delete hl7c_report (:136-145), store_message (:176-177), store_rows (:178-179),
  extractor_report (:185-186); comments :126, :180-182, :194.
- `core/src/c_api.cpp`: :350 rename; delete :489-495, :502-510 (keep private store() and hl7c_extractor_store).
- `core/tests/abi_surface.txt`: regenerate (`cmake --build build --target abi_surface_update`). `core/tests/abi_surface_test.cpp`: drop the hl7c_report probe (:230-233).
- `core/tests/capi_test.cpp`: 19 renames; store_message(e,b,m,n) -> hl7c_extractor_store(e,b,m,n,nullptr,0) (:200 :263 :268 :269 :297
  :385 :809 :1008 :1054); store_rows(...,"OBX") -> hl7c_extractor_store(...,"OBX",0) (:197 :382 :1009 :1084); extractor_report
  (:211 :322 :1066) -> hl7c_extractor_counter (compare the counter map with the C++ rep in :205-245).
- `core/tests/c/conformance_client.c`: :44 :65 :210 rename; :208 store; :215-220 `# report` line from hl7c_extractor_counter names
  (same keys, canon files unchanged). `core/tests/c/c_abi_test.c`:116, `core/tests/c/canon_writer.h`:97 rename;
  `core/tests/conformance/conformance_test.cpp`:30 comment.
- `bindings/python/src/bindings.cpp`:272 rename (Python store_message/store_rows already use hl7c_extractor_store).
- `bench/glue/cffi_glue.py`:26, `bench/glue/nb/core_nb.cpp`:135 rename.
- Re-pin like a7621e6: `core/tests/compat/abi6/hl7core_c.h` (copy), `core/tests/compat/abi6/compat_client.c` (renames, store calls,
  drop report block and STRUCT_LAYOUT(hl7c_report)), `core/tests/compat/abi6/README.md` ("Again (ISS-287, owner Q1/Q3 2026-11-14)").
- `docs/ABI_CHANGES.md` (ABI 6 bullet; :23 :83 :176), `docs/API_REVIEW_2026-11-14.md` (N5, N6 done; step 3 line).
- Tests: no new case; `// frugal: verifies ISS-287` on the capi_test store case. Trace: ISS-208 > REQ-027 > CAP-004 > OBJ-001.

## ISS-285 (step 6 leftovers; size S; full, shares cycle 1)
- `core/include/hl7core/batch.hpp`:250, `core/src/batch.cpp`:479-483: delete list_push_i16.
- `docs/ARCHITECTURE.md`:127, `docs/EXTRACT_WIRING.md`:5, `docs/API_REVIEW.md` (:91 :199 :204 :328 :329; R6/R7/R13 status :706 :707 :713),
  `docs/API_REVIEW_2026-11-14.md` (:333 :337 :557 :629 :656), `TODO.md` (:34 :58), `.frugal/plans/night/step6.md`, `.frugal/plans/api-review-stages.md`.
- Done when `frugal refs list_push_i16` is empty. Trace: ISS-207 > CAP-001 > OBJ-001.

## ISS-286 (examples to the profile tool; size M ~200 lines + regenerated JSON; full)
YAML: compile_yaml splits `examples` out before emit (compiled JSON has none) into `Compiled::examples_json`; JSON input: load_profile
ignores the key, the tool reads root `examples` via json::Document; both: new tool `parse_examples` fills `Compiled::examples`,
check_examples runs them; same error codes and `/examples/i/...` paths; duplicate ids via unordered_set (O(n)).
- `core/include/hl7core/profile.hpp`: delete struct Example (:248-255), Profile::examples (:296).
- `core/src/profile.cpp`: delete Loader::examples (:539-619); keep "examples" in check_keys (:672), drop sect("examples") (:704), comment.
- `core/src/profile_loader.hpp`:258: drop the declaration.
- `core/tools/profile/profile_yaml.hpp` / `core/tools/profile/profile_yaml.cpp`: Example + parse_examples; Compiled gains examples and
  examples_json; check_examples(profile, examples); compile_yaml (:721), check_yaml (:748), load_any (:772), :800-827.
- `core/tools/profile/cli.cpp`: :129 :154 :158; cmd_check accepts .json; usage :24.
- `profiles/site/emory.profile.json`: regenerate (drops 58 examples; re-pins the recompile test).
- `docs/PROFILES.md` (:43 :59 :335-338 :437 :465 :527), `docs/API_REVIEW_2026-11-14.md`:333.
- Tests: `core/tests/profile_test.cpp` (drop :73; move :264-268, :357-358 to the tool test; new: any `examples` shape still loads,
  verifies ISS-286); `core/tests/profile_tool_test.cpp` (moved classes + duplicate_id with codes and paths, verifies REQ-019; :104 :590
  :132 :401 :412-419 :437-438; new: check/examples on fixtures/profile/site_a.json run its 21 examples, REQ-039). Then baseline
  REQ-019, REQ-021, REQ-039. Trace: ISS-207 > CAP-001 > OBJ-001; REQ-019, REQ-021, REQ-039, DES-021.

## ISS-288 (site-profile check to the profile loader; size S ~30 lines; full)
- `core/include/hl7core/profile.hpp`: `ProfileError check_site_profile(const Profile&)` next to load_profile (Q2).
- `core/src/profile.cpp`: define it after load_profile (:714) with the body of bed_rows.cpp:351-358.
- `core/src/c_api.cpp`:571 (hl7c_profile_load), `core/src/session.cpp`:393: call it.
- `core/src/bed_rows.cpp`: delete BedRowBuilder::check (:351-358); ctor :362 calls check_site_profile. `core/include/hl7core/bed_rows.hpp`:290.
- `core/include/hl7core/session.hpp`:31-32: delete Session::check (dead).
- `docs/API_REVIEW_2026-11-14.md` (N7 done: :131 :143 :188 :253 :271 :331).
- Tests: move `core/tests/bed_rows_test.cpp`:146 to `core/tests/profile_test.cpp` (verifies ISS-288); capi_test :476-483,
  compat_client.c:110, tests/hl7core_py/test_session.py:35 keep codes/paths. Trace: ISS-235 > ISS-202 > REQ-068; REQ-019.

## ISS-291 (Debug -march; size S ~15 lines + 15-line test; full + tools/test_matrix.sh)
- `CMakeLists.txt`:35-44: HL7CORE_MARCH default and add_compile_options(-march=...) for every build type; Debug keeps -g3 -O0.
- `CMakePresets.json` (Q3/Q4): scalar, asan, tsan `"HL7CORE_MARCH": "x86-64"`; asan-avx2 `"HL7CORE_MARCH": "x86-64-v3"` (march out of
  CMAKE_CXX_FLAGS; -O1 dropped per Q4).
- `core/tests/CMakeLists.txt`: pass HL7CORE_TEST_MARCH to simd_parity_test; `core/tests/simd_parity_test.cpp`: x86-64-v3 (not forced
  scalar) requires HL7CORE_HAVE_AVX2, x86-64 requires it undefined (verifies ISS-291, REQ-065).
- `docs/API_REVIEW_2026-11-14.md` (:606 :673), `docs/TESTING.md` (Debug gets -march; `-DHL7CORE_MARCH=x86-64` or native on a CPU without AVX2).
- Optional (Q5): `core/src/extract.cpp`:15, :184.
- Risk: a Debug build on a CPU without AVX2 dies with SIGILL (documented override). Trace: REQ-065 > CAP-001 > OBJ-001.

## Owner questions
Q1 (ISS-288) move only today's rule (missing_key at /kinds); the options check stays in the ctors; no new rejection.
Q2 (ISS-288) name `check_site_profile`.
Q3 (ISS-291) pin x86-64 on scalar/sse2/asan/tsan, asan-avx2 x86-64-v3, so tiers stay unchanged.
Q4 (ISS-291) drop asan-avx2's never-effective -O1.
Q5 bug 3 inside ISS-291 or a new item.
Q6 (ISS-286) keep `examples` and `check` subcommands separate; check gains JSON input.
Q7 (ISS-286) REQ-039 wording unchanged.

## Owner decisions (2026-11-14)
Q1, Q2: yes (today's rule only, `check_site_profile`; Session::check deleted). Q3, Q4: pin tiers (scalar/sse2/asan/tsan x86-64,
asan-avx2 x86-64-v3), drop asan-avx2 -O1. Q5: bug 3 inside ISS-291. Q6, Q7: subcommands separate, check gains JSON; REQ-039 unchanged.
Plan approved; cycle order 286+285, 288+287, 291.
