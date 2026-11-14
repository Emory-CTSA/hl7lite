# Step 6 refresh (R6, R7, R13) as of 352a26c

Read-only review 2026-11-14 (planner) for the owner's morning review. Finding: step 6 is done (4b8ba2e, "Steps 3, 6, 7a");
`.frugal/plans/night/step6.md` records done work; `TODO.md` A.1.3 "6 rest" is stale. Umbrella item ISS-207 (part_of
CAP-001); acceptance REQ-018, REQ-019, REQ-021. No items are named after R6/R7/R13.

## Status
- R6 split the loader: done (`recipe_compile.cpp`, `profile_loader.hpp` Fld table, profile.cpp 734 lines, check_examples in
  the profile tool). Deviation: `examples` stay in the runtime loader (`profile.cpp:539`, `Profile::examples`
  `profile.hpp:296`); emory.profile.json ships an `"examples"` array (validated at load, never run; O(n^2) duplicate-id check
  over ~72 entries).
- R7 shrink the DSL: done at the middle option (steps take_before, regex_rewrite, table_lookup, recipe, `profile.hpp:102`;
  9 unused steps -> unknown_transform). Compiler + interpreter ~849 lines. Open from step6.md:36-37: `equals` matcher key
  (`recipe_compile.cpp:61-71`), `text:` condition key (`recipe_compile.cpp:234`; no profile uses it; `recipe_test.cpp:196-198`).
  `dsl-shrink-proposal.md` stays as the survey record.
- R13 dead code: mostly done (HookRegistry, engine_for, plan_narrowing/plan_unbuilt/version_name/bytes, Message::emit,
  unescape gone). Leftovers:
  - `RecordBatch::list_push_i16` dead (`batch.hpp:250`, `batch.cpp:479`; no caller, test or schema need): delete.
  - `BedOutputs::find` (`bed_rows.cpp:328`) used only by `bed_rows_test.cpp`: with ISS-235.
  - duplicates `text_only` (`session.cpp:155`, `bed_rows.cpp:343`), `nul`, `comp`, `Row`: removed by ISS-235.
  - `NumberStats` (`text.hpp:228-285`) to a profiling header: step 8 (R14) with the text.hpp split.
- Stale docs: `docs/ARCHITECTURE.md:127` (HookRegistry; check_examples in recipe.hpp), `docs/EXTRACT_WIRING.md:5`
  (engine_for), `docs/API_REVIEW.md` :91 :199 :204 :328 (HookRegistry), R6/R7/R13 rows :706 :707 :713 have no done status.
  `docs/ROUTER_DESIGN_DISCUSSION.md` is historical; leave.
- REQ-019 (and REQ-021) NOT PROVEN in frugal: profile_test cases never-run in frugal's records.

## Problems
1. Dead `RecordBatch::list_push_i16` (R13 missed it): delete declaration and definition.
2. Stale hook/engine_for docs (step 6 doc pass covered PROFILES.md only).
3. One label, two meanings: step-5 round-2 items reuse API_REVIEW R labels (ISS-261 "R1", ISS-262 "R6", ISS-263 "R5";
   `TODO.md` "R1x/R6/R5/R4"). Rename (Q5).
4. REQ-019/REQ-021 unverified in frugal: run their tests, baseline.
5. Low: `kDefaultMemoEntries = 4096` (`recipe.hpp:57`) is a literal cache cap (memory bound, not machine-tuned): leave.

## Steps
- 6.1 Delete `list_push_i16`: `core/include/hl7core/batch.hpp`, `core/src/batch.cpp`; no new test; completeness via
  `frugal refs list_push_i16`.
- 6.2 Verify: `frugal test` on profile_test, recipe_test, profile_tool_test, emory_test; `frugal req baseline REQ-019 REQ-021`.
- 6.3 Docs (after ISS-246): `docs/API_REVIEW.md`, `docs/ARCHITECTURE.md`, `docs/EXTRACT_WIRING.md`, `TODO.md`,
  `.frugal/plans/night/step6.md` status header.
- 6.4 With ISS-235 (after ISS-242): `BedOutputs::find`, duplicate helpers.
- 6.5 Step 8: NumberStats move (`core/tests/number_stats_test.cpp` with HL7CORE_NUMBER_STATS=1).
- 6.6 Only if Q2 = remove: `core/src/recipe_compile.cpp`, `core/tests/recipe_test.cpp`, `core/tests/profile_test.cpp`,
  `docs/PROFILES.md`.

## Items (owner confirms via frugal-capture)
- New ISS "Step 6 leftovers: delete RecordBatch::list_push_i16; mark R6/R7/R13 done in API_REVIEW and TODO; drop stale
  hook/engine_for doc references", part_of ISS-207 (steps 6.1-6.3).
- Update ISS-235: add BedOutputs::find and the duplicate helpers.
- Q5 rename: retitle ISS-261..263 (no new item).

## Owner questions
Q1 Keep the explicit `equals` key? Recommend keep (vendor match/test have no bare-string form).
Q2 Keep the `text:` condition key? Recommend keep (only whole-field predicate in a `when`; ~3 lines).
Q3 Accept the R6 deviation (examples in the runtime loader, shipped in emory.profile.json)? Recommend accept.
Q4 Close R7 at the middle option? Recommend yes.
Q5 Rename the step-5 round-2 labels (e.g. "S5-" prefix) so R6 means one thing? Recommend yes.
Q6 NumberStats in step 8, not now? Recommend step 8.

Owner answers 2026-11-14: Q1 keep `equals`; Q2 keep `text:`; Q3 NO: examples are a profile-tool responsibility, move them
out of the runtime loader (new item, step6-refresh-items.json `$ex`); Q4 close R7 at the middle option, annotated "may
revisit later"; Q5 yes (ISS-261..265 retitled "S5-R1" etc.); Q6 NumberStats in step 8. Items: new leftovers item and the
examples item, both part_of ISS-207; ISS-235 gains BedOutputs::find and the duplicate helpers.
