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
    - **A.1.1 Session on PlanExtractor + optimizations** (step 5, ISS-234): `session-on-planextractor.md`,
      `step5-gate-items.json`. Done: 5c, 5d, 5e phase 1, dt timestamps, F1-F3 (066e22f), round 1 F4-F10 (F5, F8, F9
      kept; F4, F6, F7, F10 reverted; `step5-f4-f10.md`, docs/DESIGN.md), round 2 so far (R2, R3 kept; R0 retired, R1a
      reverted; bugs ISS-266, ISS-270, ISS-271, ISS-176, ISS-214, ISS-245 fixed, ISS-211 found done). Next: R1 redesign (ISS-261,
      batch-wide runs) then R1x/R6/R5/R4 (`step5-f4-f10.md`), fold anchoring DES-049 (ISS-267..269, `fold-order-independent.md`),
      phase-2 gate decision (owner, after the frugal update), phase 2 switch of `hl7c_session_*` and Python Session, 5f (ISS-235), R10;
      later ISS-238 single named engine (`single-engine-items.json`).
    - **A.1.2 Binding slimming** (step 7b, ISS-239..246): `step7b-r11-r12.md`; approved, not started. Step 7a (R8) done
      (`night/step7-r8-and-fixes.md`).
    - **A.1.3 Remaining steps**: 6 rest (R6/R7/R13; `night/step6.md`, `dsl-shrink-proposal.md`); 8 SIMD tiers (R14);
      9 framing in core, C ABI lint, build targets (R17/R21); 10 directory move (ISS-207); 11 docs (R16);
      12 spec validation (R15, CAP-008, waits for the spec YAML).
    - **A.1.4 Parity R24-R26** alongside steps 5 and 8: `night/r26-suite.md`.
- **A.2 Test runtime reduction** (REQ-074, DES-048): `test-modules.md`, `test-modules-items.json`; ISS-248..256 in
  progress, ISS-257 (impact.json phase 2) waits on frugal ISS-279..287 (`test-modules-frugal-items.json`) and ISS-278
  (`frugal-test-lock-items.json`, concurrent-run lock); CI job ISS-247 (`ci-sanitizers-items.json`) once a CI service exists.
- **Phase close-out** (AGENTS.md): `frugal usage collect` + phase label, `tools/test_matrix.sh asan`, slow tests and
  packaging (after ISS-256).
- **Smaller follow-ups**: ISS-237 (Buffer type, take reuse); u16 dict overflow and largest u8 code table checks; mark
  ISS-232/233/236 implemented (owner prompts); delete build/cmp, build/prof, build/bisect, build/5e-expected* (owner yes).

### Plan files by outline node (paths under `.frugal/plans/` unless stated)
| Node | Plan | Items / notes |
|---|---|---|
| A | `roadmap-2026-10-31.md`; `docs/API_REVIEW.md` section 5 | `review-2026-10-31-items.json`, `decisions-2026-10-31b-items.json` |
| A.1 steps 1-2 | `r2-r23-bench.md`; `phase-b.md` | `r2-r23-bench-items.json`, `refactor-goal-and-parity-items.json` |
| A.1 step 3 | `night/step3-abi6.md`; `night/README.md` | |
| A.1 step 4 | `r4-r5-reports-tables.md` | `r4-r5-reports-tables-items.json` |
| A.1.1 (step 5) | `session-on-planextractor.md` (section 9: owner decisions); `night/step5-bench.md` | `session-on-planextractor-items.json`, `step5-gate-items.json`, `single-engine-items.json` (ISS-238) |
| A.1.2 (step 7b) | `step7b-r11-r12.md` | `step7b-r11-r12-items.json` (ISS-239..246) |
| A.1.3 step 6 | `night/step6.md`; `dsl-shrink-proposal.md` | |
| A.1.3 step 7a | `night/step7-r8-and-fixes.md` | |
| A.1.3 steps 8-12 | written when each step comes up | |
| A.1.4 | `night/r26-suite.md` | |
| A.2 | `test-modules.md` | `test-modules-items.json` (REQ-074, DES-048, ISS-248..257), `test-modules-frugal-items.json` (frugal ISS-279..287), `frugal-test-lock-items.json` (frugal ISS-278), `ci-sanitizers-items.json` (ISS-247), `pybuild-guard-items.json` (REQ-073) |

## Roadmap
Order of work, owner decisions and open questions: `.frugal/plans/roadmap-2026-10-31.md` (items ISS-189 to ISS-208; API placement, names and deprecations: `docs/API_REVIEW.md`; renames: `docs/GLOSSARY.md`). The reorganization bullets above (packages, directories, engine split, documentation) belong to phase D of that roadmap and have no items yet.

## Status 2026-11-07 (phase C done: `docs/API_REVIEW.md` section 5 is the plan; commits fa53372, 1dc1fb4, 6c68fbf)
Directory layout decided; refactor plan R1-R26 and parity assessment (5.4) written with the owner's answers; items CAP-008,
CON-010/011, REQ-071, DES-046, ISS-209..221 registered and approved. The reorganization bullets above now map to: docs -> R16
(ISS-200, ISS-010); packages and directories -> the Directory layout table, R17, R21 (ISS-207 after the deletions);
engine split -> R24 and the Directory layout (core/parse/dispatch/engines); clean-up -> R3-R13.
Next, in order: ISS-209 (owner edits OBJ-001/DES-008, retires ISS-009); benches ISS-221, 217, 218, 219, 220
(`.frugal/plans/r2-r23-bench.md`), owner runs them on a pinned core; decisions into R2/R10/R23/R24 Review cells; ABI 6 batch
(ISS-208: R3, R9, R18, R19, R22); then 5.3 steps 4-12. Q6 (ISS-170) folds into the bench runs.

## Status 2026-11-02 (phases A and B committed at `17114ba`; API review synced at `e0cab2c`, tag `phases-ab-done`)
Done: ISS-198, 199, 204, 205, 195 (A); ISS-194, 193, 197, 201, 206, 189 and the `--budget 0` fix (B). Details and owner decisions: `.frugal/plans/roadmap-2026-10-31.md`, `.frugal/plans/phase-b.md`.
Next, in order:
1. Phase C (owner): review `docs/API_REVIEW.md` (ISS-190 placements, ISS-191 names, ISS-192 deprecations); `docs/GLOSSARY.md` renames before ISS-200.
2. Read-only audit of `core/src/c_api.cpp` (binding-specific vs core logic; the C ABI gets its own directory); recorded in ISS-207 (`.frugal/items/ISS-207.md`).
3. Phase D: ISS-200, 203, 202 (design first), 207, 208 (ABI policy incl. C++-only API: `docs/HL7CORE_PY.md` 4b, `docs/ABI_CHANGES.md`); register items for the reorganization bullets above after step 1.
4. Phase E (owner, idle pinned core): Q6 = ISS-170 (also ISS-073, 100, 025); include ISS-199 before/after for `bed_rows`, hl7core-py `extract/4` timing, group 1 vs 100 contrast; pre-flight in the roadmap file; copy the built `_bench` (and `_testing`) extensions into the venv after each reinstall (`bench/RESULTS_NOTES.md`).
Open: ISS-196 retired; REQ-053 reworded (`.frugal/items/REQ-053.md`); Session/`bed_rows` too_wide has a count but no error flag or position (verified in `core/src/bed_rows.cpp`; fix plan in the roadmap file; propose an issue via frugal-capture, ABI addition bundled with ISS-208). `docs/API_REVIEW.md` is updated to the current code and awaits your phase C review.
