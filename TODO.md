# TODO

## Site tables
- **Bed name mapping.** A site table maps the PV1.3 location (point of care^room^bed^facility) and device-feed bed/monitor names to one canonical bed id. It loads at run time with the site profile. It is site data passed by path, never stored in the repo; tests use synthetic names.
- **CAPSULE code semantic mapping.** A site table maps OBX.3 codes in the `CAPSULE` coding system (for example `1930^^CAPSULE`) to their meaning: quantity, unit, value kind, or "identifier, do not decode". It feeds `value_rules` (engine per code) and flags codes whose OBX.5 carries PHI, so extraction and statistics skip them. Related: the pinned coding tables (REQ-038) and the planned `code` engine.

* revise and update documentation.  include API documentation and  examples, overall workflow, specific optimization approach documentation.
* reorganize and consolidate code for benchmark and tests into appropriate directories.  tools should also be split.  Goal is to have a clear grouping of minimal core package, core binding packages, testing package, and benchmarking, and tools packages including io, for deployment.
* reorg repo so that schema handling, profile loading, routing, and value generators (parsers) are placed in logically organized directories, IF they can be considered as modules.
* clean up and simplify code.  should engine.hpp and engine.cpp be split into multiple engines?
* build the API documentation.

## Plan outline (owner 2026-11-10; current status first, details in the linked plans)
File/DB output is out of scope for A. Plan files for steps 8-11 are written when each step comes up.

- **A. HL7 v2 processor: parsing, typed output records, input framing** (OBJ-001; CAP-001..008)
  - **A.1 Code refactor and clean-up**: `docs/API_REVIEW.md` 5.3 steps 1-12; decisions and order in
    `.frugal/plans/roadmap-2026-10-31.md`.
    - Steps 1-4 done (R1/R20, R2/R23 `r2-r23-bench.md`, ABI 6 `night/step3-abi6.md`, R4/R5 `r4-r5-reports-tables.md`).
    - **A.1.1 Session on PlanExtractor + optimizations** (step 5, ISS-234; HELD by the owner 2026-11-14 until the API_REVIEW
      refresh, `.frugal/plans/api-review-refresh.md` -> `docs/API_REVIEW_2026-11-14.md`, is reviewed): `session-on-planextractor.md`,
      `step5-gate-items.json`. Done: 5c, 5d, 5e phase 1, dt timestamps, F1-F3 (066e22f), round 1 F4-F10 (F5, F8, F9
      kept; F4, F6, F7, F10 reverted; `step5-f4-f10.md`, docs/DESIGN.md), round 2 so far (R2, R3 kept; R0 retired, R1a
      reverted; bugs ISS-266, ISS-270, ISS-271, ISS-176, ISS-214, ISS-245 fixed, ISS-211 found done). Fold anchoring DES-049
      (`fold-order-independent.md`): ISS-267 and ISS-268 (rule 5, `fold-content-impl.md`) done; ISS-269 (anomaly counters,
      debug log; `fold-anomaly-counters.md`) steps 1-4 committed (520b8f5, docs 50cfc76), step 5 (C ABI, Python logging,
      extractor `time.*`) in progress. Next: S3 row-metadata kinds (ISS-275) in the C ABI and Python (ABI 6); R1 redesign
      (S5-R1 ISS-261, batch-wide runs) then S5-R1x/R6/R5/R4 (`step5-f4-f10.md`; step-5 labels, not API_REVIEW's R; deferred patches in `build/meas/`: S4 ISS-276, S6
      ISS-278, S5-R5 ISS-263, G3 ISS-282, re-measure before use); phase-2 gate decision (owner; the frugal update has landed),
      phase 2 switch of `hl7c_session_*` and Python Session, 5f (ISS-235), R10; later ISS-238 single named engine
      (`single-engine-items.json`).
    - **A.1.2 Binding slimming** (step 7b, ISS-239..246): `step7b-r11-r12.md`; approved, not started. Step 7a (R8) done
      (`night/step7-r8-and-fixes.md`).
    - **A.1.3 Remaining steps**: 6 done (R6/R7/R13; ISS-285, ISS-286; `night/step6.md`, `dsl-shrink-proposal.md`); 8 SIMD tiers (R14);
      9 framing in core, C ABI lint, build targets (R17/R21); 10 directory move (ISS-207); 11 docs (R16);
      12 spec validation (R15, CAP-008, waits for the spec YAML).
    - **A.1.4 Parity R24-R26** alongside steps 5 and 8: `night/r26-suite.md`.
- **A.2 Test runtime reduction** (REQ-074, DES-048): `test-modules.md`, `test-modules-items.json`; ISS-248..256 in
  progress, ISS-257 (impact.json phase 2) unblocked (frugal updated; was waiting on frugal ISS-279..287,
  `test-modules-frugal-items.json`, and ISS-278, `frugal-test-lock-items.json`); a full run takes ~6 min, mostly serial
  pytest bench tests (`tests/test_bench_*`, ~260 s): reduce by `slow` tags (>10 s rule) and ISS-257 selection (owner: no
  parallel pytest);
  CI job ISS-247 (`ci-sanitizers-items.json`) once a CI service exists. ctest labels: every test `unit`, 36 end-to-end tests
  also `integration`, packaging `slow` (3ee2956, e63e182); frugal's ctest suite bugs (frugal ISS-328, 330, 331, 332) fixed.
- **Phase close-out** (AGENTS.md): `frugal usage collect` + phase label, `tools/test_matrix.sh asan`, slow tests and
  packaging (after ISS-256).
- **Smaller follow-ups**: ISS-237 (Buffer type, take reuse); u16 dict overflow and largest u8 code table checks.

### Plan files by outline node (paths under `.frugal/plans/` unless stated)
| Node | Plan | Items / notes |
|---|---|---|
| A | `roadmap-2026-10-31.md`; `docs/API_REVIEW.md` section 5 | `review-2026-10-31-items.json`, `decisions-2026-10-31b-items.json` |
| A.1 steps 1-2 | `r2-r23-bench.md`; `phase-b.md` | `r2-r23-bench-items.json`, `refactor-goal-and-parity-items.json` |
| A.1 step 3 | `night/step3-abi6.md`; `night/README.md` | |
| A.1 step 4 | `r4-r5-reports-tables.md` | `r4-r5-reports-tables-items.json` |
| A.1.1 (step 5) | `session-on-planextractor.md` (section 9: owner decisions); `night/step5-bench.md` | `session-on-planextractor-items.json`, `step5-gate-items.json`, `single-engine-items.json` (ISS-238) |
| A.1.2 (step 7b) | `step7b-r11-r12.md` | `step7b-r11-r12-items.json` (ISS-239..246) |
| A.1.3 step 6 | `night/step6.md`; `dsl-shrink-proposal.md` | done (ISS-285, ISS-286) |
| A.1.3 step 7a | `night/step7-r8-and-fixes.md` | |
| A.1.3 steps 8-12 | written when each step comes up | |
| A.1.4 | `night/r26-suite.md` | |
| A.2 | `test-modules.md` | `test-modules-items.json` (REQ-074, DES-048, ISS-248..257), `test-modules-frugal-items.json` (frugal ISS-279..287), `frugal-test-lock-items.json` (frugal ISS-278), `ci-sanitizers-items.json` (ISS-247), `pybuild-guard-items.json` (REQ-073) |

## Roadmap
Order of work, owner decisions and open questions: `.frugal/plans/roadmap-2026-10-31.md` (items ISS-189 to ISS-208; API placement, names and deprecations: `docs/API_REVIEW.md`; renames: `docs/GLOSSARY.md`). The reorganization bullets above (packages, directories, engine split, documentation) belong to phase D of that roadmap and have no items yet.

## History
Earlier status notes (phases A-C, 2026-11-02 and 2026-11-07) are in git history (`git log -p TODO.md`) and
`.frugal/plans/roadmap-2026-10-31.md`.
