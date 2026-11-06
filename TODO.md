# TODO

## Site tables
- **Bed name mapping.** A site table maps the PV1.3 location (point of care^room^bed^facility) and device-feed bed/monitor names to one canonical bed id. It loads at run time with the site profile. It is site data passed by path, never stored in the repo; tests use synthetic names.
- **CAPSULE code semantic mapping.** A site table maps OBX.3 codes in the `CAPSULE` coding system (for example `1930^^CAPSULE`) to their meaning: quantity, unit, value kind, or "identifier, do not decode". It feeds `value_rules` (engine per code) and flags codes whose OBX.5 carries PHI, so extraction and statistics skip them. Related: the pinned coding tables (REQ-038) and the planned `code` engine.

* revise and update documentation.  include API documentation and  examples, overall workflow, specific optimization approach documentation.
* reorganize and consolidate code for benchmark and tests into appropriate directories.  tools should also be split.  Goal is to have a clear grouping of minimal core package, core binding packages, testing package, and benchmarking, and tools packages including io, for deployment.
* reorg repo so that schema handling, profile loading, routing, and value generators (parsers) are placed in logically organized directories, IF they can be considered as modules.
* clean up and simplify code.  should engine.hpp and engine.cpp be split into multiple engines?
* build the API documentation.

## Roadmap
Order of work, owner decisions and open questions: `.frugal/plans/roadmap-2026-10-31.md` (items ISS-189 to ISS-208; API placement, names and deprecations: `docs/API_REVIEW.md`; renames: `docs/GLOSSARY.md`). The reorganization bullets above (packages, directories, engine split, documentation) belong to phase D of that roadmap and have no items yet.

## Status 2026-11-02 (phases A and B committed at `17114ba`; API review synced at `e0cab2c`, tag `phases-ab-done`)
Done: ISS-198, 199, 204, 205, 195 (A); ISS-194, 193, 197, 201, 206, 189 and the `--budget 0` fix (B). Details and owner decisions: `.frugal/plans/roadmap-2026-10-31.md`, `.frugal/plans/phase-b.md`.
Next, in order:
1. Phase C (owner): review `docs/API_REVIEW.md` (ISS-190 placements, ISS-191 names, ISS-192 deprecations); `docs/GLOSSARY.md` renames before ISS-200.
2. Read-only audit of `core/src/c_api.cpp` (binding-specific vs core logic; the C ABI gets its own directory); recorded in ISS-207 (`.frugal/items/ISS-207.md`).
3. Phase D: ISS-200, 203, 202 (design first), 207, 208 (ABI policy incl. C++-only API: `docs/HL7CORE_PY.md` 4b, `docs/ABI_CHANGES.md`); register items for the reorganization bullets above after step 1.
4. Phase E (owner, idle pinned core): Q6 = ISS-170 (also ISS-073, 100, 025); include ISS-199 before/after for `bed_rows`, hl7core-py `extract/4` timing, group 1 vs 100 contrast; pre-flight in the roadmap file; copy the built `_bench` (and `_testing`) extensions into the venv after each reinstall (`bench/RESULTS_NOTES.md`).
Open: ISS-196 retired; REQ-053 reworded (`.frugal/items/REQ-053.md`); Session/`bed_rows` too_wide has a count but no error flag or position (verified in `core/src/bed_rows.cpp`; fix plan in the roadmap file; propose an issue via frugal-capture, ABI addition bundled with ISS-208). `docs/API_REVIEW.md` is updated to the current code and awaits your phase C review.
