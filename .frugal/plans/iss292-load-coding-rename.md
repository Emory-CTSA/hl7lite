# ISS-292: rename the profile tool's pin loader `load_coding` -> `load_pinned_coding`

Draft 2026-11-16 at 8f9f4f7 (overnight rule, .frugal/plans/step5-refactor.md: non-step-5 items that do not touch Session).

## Design
Two functions are named `load_coding`: the run-time reader over a byte buffer (`core/include/hl7core/coding.hpp`:127, kept) and the
profile tool's pin loader (`core/tools/profile/coding_compile.hpp`:59). Rename the pin loader to `load_pinned_coding` (the review's
section 3 name; docs already call it "the pin loader"; its output type is `LoadedCoding`). Pure rename, no behaviour change.
Not in scope: the other R28 leftovers (N4 `KindSpec::output` touches session.cpp/bed_rows.cpp, excluded tonight; N17 `NumberCount`
alias goes with the text.hpp split, ISS-087; N1 placement is Q6, step 10).

## Edit scope
`core/tools/profile/coding_compile.hpp`, `core/tools/profile/coding_compile.cpp`, `core/tools/profile/profile_yaml.cpp`,
`core/include/hl7core/profile.hpp` (comments), `core/tests/coding_test.cpp`, `core/tests/profile_tool_test.cpp`, `docs/PROFILES.md`,
`docs/TESTING.md`, `docs/API_REVIEW_2026-11-14.md` (status note in the N1/section 3 rows).

## Tests
Rename only: no new logic path, no new test. Existing `coding_test` ("coding pins in a profile are verified by ...") and
`profile_tool_test` cover the renamed function. Completeness check: no `load_coding(` call with a profile argument left; history docs
(docs/API_REVIEW.md, .frugal/plans/*) keep the old name as history.

## Gates
`cmake --build build`, `cmake --build build/release`; `frugal index`; `frugal select` + `frugal test`; `tools/test_matrix.sh asan`.

## Risks
None beyond a missed caller (build fails). Not in the public C ABI or Python.

## Owner questions
None: the item names the change; the name follows the review's section 3 suggestion.

## Trace map
ISS-292 > ISS-191 (R28 naming leftovers); API_REVIEW_2026-11-14 stage 10.
