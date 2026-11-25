# Phase E final review fixes (owner decisions 2026-11-24)

Source: `docs/reviews/2026-11-24-phase-e-final-review.md` (18 findings). Owner: F-I1 option (a); all medium and low findings fixed
now; F-I8 option (b) (docs only). Items: `.frugal/plans/phase-e-final-review-fixes-items.json`.

## Decisions
- F-I1 (a): a placement whose message time is later than the host clock is stored with a null time (no stale test against it);
  no tolerance constant; tests inject the clock.
- F-S2: the probe bound is derived from the table size (no tuned literal); past it the message fails as a counted error and rolls
  back. ISS-496 note: persist the ID text beside each identity.
- F-I8 (b): the OBX patient ID is not made a name; fix ISS-513's text and `docs/HL7CORE_PY.md`.
- F-I11: additive, inside ABI 9 (not released).

## Agents
- A (strong): all `core/` items, in one worktree (same files): F-I1, F-S1, F-S2, F-S3, F-I2, F-I3, F-I4, F-I5, F-I6, F-I7, F-I9,
  F-I10, F-I11, F-P1, F-I8 doc. Gates: precheck, `frugal test --changed`, `eval/perf/adt_corpus.cmd`, packaging (ABI/bindings),
  instruction screen on synth_churn / synth_stays / synth_visits (+0.2%).
- B (mid): F-T1, F-T2 in the benchmark tools. Gates: precheck, `frugal test --changed`, `eval/perf/bench_tests.cmd`.

## Edit scope
`core/parse/adt_state.hpp`, `core/parse/adt_state.cpp`, `core/parse/hash128.hpp`, `core/parse/extract_site.cpp`,
`core/parse/include/hl7core/parse/extract.hpp`, `core/parse/include/hl7core/parse/session.hpp`, `core/parse/session.cpp`,
`core/cabi/include/hl7core/cabi/hl7core_c.h`, `core/cabi/c_api.cpp`, `bindings/python/src/bindings.cpp`,
`bindings/python/hl7core/__init__.py`, `bindings/python/hl7core/_core.pyi`, `docs/HL7CORE_PY.md`, `docs/ABI_CHANGES.md`,
`docs/PROFILES.md`, `eval/tests/core/session_test.cpp`, `eval/tests/core/capi_test.cpp`, `eval/tests/core/abi_surface.txt`,
`eval/tests/core/adt_corpus_hashes.txt`, `eval/tests/core/perf_hashes.txt`, `eval/tests/python/hl7core_py/test_session.py`,
`eval/tests/python/hl7core_py/test_extract.py`, `eval/benches/runners/cpp/harness.hpp`,
`eval/benches/runners/hl7core/hl7core_runner.cpp`, `eval/benches/run_bench.py`, `eval/benches/contestants/`,
`eval/perf/pstat.py`, `eval/tests/python/test_tools_pstat.py`, `eval/benches/tests/test_bench_runtime.py`,
`.frugal/items/ISS-513.md`, `.frugal/items/ISS-496.md`, `.frugal/impact.json`.

## Trace map
OBJ-001 > CAP-003 > REQ-079 / REQ-080; ISS-489 (benchmark items). Items below, each with one `part_of`.

## Owner decisions, second round (2026-11-24)
- F-I1 / ISS-521: the host-clock rule is dropped (every corpus is dated 2029-2030; a host clock adds a third time-synchronization
  variable). Rule: stale test only against a confirmed start time (another message from the same source has reached it); no
  constant, no clock, no option. See ISS-521.
- `core/parse/include/hl7core/parse/site_types.hpp` joins the edit scope (ISS-523 counted error as an appended `SessionErr`,
  ISS-524 gauge `adt_state.beds`, ISS-531 rename of `adt_state.patients`).
- Scope correction: the C ABI lives in `cabi/include/hl7core/cabi/hl7core_c.h` and `cabi/src/c_api.cpp` (not `core/cabi/`).
