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
