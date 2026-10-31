# P3 item amendments (proposal; nothing applied, nothing approved)

Accepted items are not edited in place. `frugal design` has no `edit` subcommand (only new, list, show, baseline, approve,
set-status, renumber, link, set-needs), so the reworded text is either applied by the user editing the item file and
re-approving, or by retiring the item and creating a replacement (`frugal design new ... --by claude-code:sonnet-5-5`,
then `frugal design approve ID` at the prompt).

## 1. DES-007 body

Current: "... YAML chosen because yaml-cpp is already a rapids dependency."
Proposed (last sentence only):
"YAML is the authoring format, compiled to a dependency-free file (canonical JSON) that the core loads with its own strict
reader; yaml-cpp is used only by the offline profile and schema tools (`hl7core-profile`, `schemagen`), never by the core
or an embedder such as rapids."

Option A (edit in place, then re-baseline): edit `.frugal/items/DES-007.md` body, then
  frugal design approve DES-007        # human prompt
Option B (replace): 
  frugal design new --by claude-code:sonnet-5-5 --title-file T.txt --body-file B.txt   # then link implements REQ-018, part_of CAP-002
  frugal design approve DES-NEW
  frugal design set-status DES-007 retired

## 2. CON-008 body

Current: "C++20, CMake 3.25+, Ninja, pybind11, Catch2 3, fmt 10+, yaml-cpp; Arrow/Parquet/HDF5 stay optional CMake features, off by default."
Proposed:
"C++20, CMake 3.25+, Ninja, pybind11, Catch2 3, fmt 10+; yaml-cpp only in the offline profile and schema tools (optional
build, off by default; the core and its runtime have no YAML dependency); Arrow/Parquet/HDF5 stay optional CMake features,
off by default."
Title may stay "Toolchain aligned with rapids". Edit `.frugal/items/CON-008.md`, then:
  frugal constraint approve CON-008    # if the CLI offers it; otherwise `frugal design approve CON-008` (check --help)

## 3. Retire DES-001 and DES-002

Reason: the Emory location data now lives in `profiles/site/emory.yaml` (compiled `emory.profile.json`), proven equal to
the legacy output by goldens (REQ-021). The JSON data file and the importlib.resources loading remain only in the legacy
Python until M6; the plan said to retire after M6, so retire when the legacy package is removed, or now if the user
prefers to mark them superseded. DES-002 is `part_of` DES-001, so retire DES-002 first (or both in one go).

  frugal design set-status DES-002 retired --by "Tony Pan"
  frugal design set-status DES-001 retired --by "Tony Pan"
  frugal status                        # check no violations (both have needs: impl; retired items should drop out)

Not run. Nothing approved.
