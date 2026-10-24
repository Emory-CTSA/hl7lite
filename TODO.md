# TODO

## Site tables
- **Bed name mapping.** A site table maps the PV1.3 location (point of care^room^bed^facility) and device-feed bed/monitor names to one canonical bed id. It loads at run time with the site profile. It is site data passed by path, never stored in the repo; tests use synthetic names.
- **CAPSULE code semantic mapping.** A site table maps OBX.3 codes in the `CAPSULE` coding system (for example `1930^^CAPSULE`) to their meaning: quantity, unit, value kind, or "identifier, do not decode". It feeds `value_rules` (engine per code) and flags codes whose OBX.5 carries PHI, so extraction and statistics skip them. Related: the pinned coding tables (REQ-038) and the planned `code` engine.
