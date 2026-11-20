# ISS-402 header layers plan (planner 2026-11-19; owner answers pending)

Lead note: the planner's AGENTS.md stale-path finding is wrong (S8 already updated it).

# ISS-402 plan: header layers (D2 in the 2026-11-19 code review)

Read-only. Nothing was edited, built or tested. Paths are relative to `/home/tpan/src/hl7lite`, so the lead can save this as `.frugal/plans/iss402-header-layers.md`.

**Trace.** ISS-402 [accepted], part_of ISS-391, under OBJ-001. No requirement needs new `needs:` coverage. Add these markers:
- `frugal: ISS-402` in the top comment of each new header.
- `frugal: verifies ISS-402` on the new test.
- Moved symbols keep their existing markers.

This item runs last in the design batch. Before step 1, redo the inventory (section 2). These items edit the same files:
- S1/D1 (ISS-392): `site.hpp` regex.
- ISS-409: framing leaves core.
- I5: Outcome becomes a reference.
- S5: `text_hash` in `text_memo.hpp`.
- D3, D4, D7, D8, D10.

## 1. Target layer order

Rule: a file may include its own module or any module of a lower rank. Two modules of the same rank may not include each other.

| rank | module | files | may include |
|---|---|---|---|
| 0 | generated | `core/generated/**` (records + hl7) | generated |
| 1 | parsers | `core/parse/parsers/**` (kernels, decoders, separators, message, text, time, report after step 1) | 0 |
| 2 | records | `core/parse/records/**` | 0-1 |
| 2 | framing (until ISS-409 removes it) | `core/parse/framing/**` | 0-1 |
| 3 | engines | `core/parse/dispatch/engines/**` | 0-2 |
| 4 | dispatch | `core/parse/dispatch/**` except engines | 0-3 |
| 5 | sites | `core/parse/sites/**` (after step 7 also `text_memo.hpp`) | 0-4 |
| 6 | extract | the rest of `core/parse` (extract*, `extract_internal.hpp`, `site_types.hpp`, `batch_report.hpp`) | 0-5 |
| 7 | session | `core/parse/session.cpp`, `core/parse/include/hl7core/parse/session.hpp` | 0-6 |
| 8 | cabi | `cabi/**` | 0-7 |

## 2. Include graph between modules today (taken from every `#include "` line under `core/`)

These edges are allowed:
- generated/hl7 -> generated/records: `engine_ids.hpp:7`
- framing -> parsers: `framing.hpp:11`, `framing.cpp:6`
- records -> generated: `batch.hpp:25,27`
- records -> parsers: `batch.hpp:26`, `batch.cpp:13`
- engines -> generated: `cmp.hpp:16`, `code.hpp:15`, `engine.hpp:36`
- engines -> parsers: `engine.hpp:37-39,41`
- dispatch -> engines: `plan_routing.hpp:16`
- dispatch -> parsers: `slicer.hpp:24,26`
- dispatch -> generated: `plan_routing.cpp:9`
- sites -> engines: `recipe.hpp:28`, `site.cpp:9`, `recipe_compile.cpp:3`
- sites -> parsers: `recipe.hpp:29`
- sites -> dispatch: `recipe.hpp:31`, `recipe.cpp:2`, `site.cpp:12`
- sites -> records: `site.cpp:8`
- sites -> generated: `site.cpp:10`, `recipe_compile.cpp:4`
- extract -> all lower ranks: `extract.hpp:36-41,43-44`, `extract_internal.hpp:18`, `extract_site.cpp:20`
- session -> lower ranks: `session.hpp:58-62`, `session.cpp:16-17`
- cabi -> core: `c_api.cpp:15-21`, `batch_internal.hpp:8`

Violations:

| # | edge | file:line |
|---|---|---|
| V1-V6 | parsers -> extract (`report.hpp`) | `parsers/message.hpp:19`, `parsers/text.hpp:9`, `decoders/f32.hpp:17`, `decoders/f64.hpp:18`, `decoders/ints.hpp:17`, `parsers/time.cpp:3` |
| V7 | parsers -> sites | `parsers/time.hpp:38` (TimeParser(const Site&)) |
| V8 | parsers -> dispatch | `parsers/time.cpp:4` (`PlanRoutingTable::builtin().time_roles()` at time.cpp:458; `time.hpp:42` forward-declares `TimeRoleKind` from plan_routing.hpp) |
| V9 | records -> session | `records/batch_pool.hpp:13` (`take_outputs`/`refill` take `SessionOutputs`, `KindSpec`) |
| V10 | sites -> extract (private header) | `sites/recipe.cpp:3` "text_memo.hpp" (found through the PRIVATE include dir `core/parse`, `core/CMakeLists.txt:26`) |
| V11 | extract -> session | `parse/extract.hpp:42` (`Session::Outcome` at extract.hpp:756,759; `SessionOptions` at 738; `SessionReport` at 762) |
| V12 | extract -> session | `extract_named.cpp:13` |
| V13 | wrong-layer content (not an include edge) | `message.hpp:359-452`: `BatchReport` holds extract-layer counters in parsers |

Hidden transitive includes that break when V1-V6 are removed:
- `engines/engine.hpp` and `parsers/time.hpp` use `NumberCounts` / `TimeCounter` but get `report.hpp` only through `message.hpp`.
- `parsers/time.hpp:42` relies on plan_routing.hpp defining `TimeRoleKind`.

## 3. Change for each violation

| step | removes | change |
|---|---|---|
| 1 | V1-V6 | `git mv` `core/parse/include/hl7core/parse/report.hpp` to `core/parse/parsers/include/hl7core/parse/parsers/report.hpp` (name and content kept; the header comment lists its includers). Update every include spelling: message, text, decoders x3, `time.cpp`, `eval/tests/core/time_test.cpp`. Add explicit includes in `engine.hpp` and `time.hpp`. Only declarations move. (Q1) |
| 2 | V13, then V1 again | New `core/parse/include/hl7core/parse/batch_report.hpp` (extract layer) takes, unchanged, `Quarantine`, `kNoOffset`, `BatchReport`, `for_each_counter(const BatchReport&)` and `parse_batch`. It includes `parsers/message.hpp` and `parsers/report.hpp`. `message.hpp` drops the report include. `extract.hpp` includes `batch_report.hpp`. Users that do not include extract.hpp add the include: `message_test.cpp`, `fuzz_test.cpp`, `engine_test.cpp`. The public API stays at a new path: update `docs/HL7CORE_PY.md` 4b (lines 329, 336). Only declarations move. (Q2) |
| 3 | prepares V8 | Move `TimeRoleKind` and `TimeRole` from `plan_routing.hpp:61-68` to `time.hpp`. `plan_routing.hpp` includes `time.hpp` directly. Delete the forward declaration at `time.hpp:42`. Only declarations move. |
| 4 | V8, V7 | (a) The TimeResolver constructor takes the role span: `TimeResolver(const TimeParser&, std::span<const TimeRole> roles)`, no default. `collect_roles` reads the member. `time.cpp` drops the plan_routing include. Callers pass `PlanRoutingTable::builtin().time_roles()`; the extractor passes `rt_->time_roles()`, the same table. Call sites: `extract.hpp:629`, `extract_site.cpp:245`, about 25 in `time_test.cpp`. (Q3) (b) Move `TzSpec` and `RepairRule` from `site.hpp:249-264` to `time.hpp`. Change the constructor to `explicit TimeParser(const TzSpec& tz)`. `time.hpp` drops site.hpp; `site.hpp` includes time.hpp; `Site::tz` is unchanged. This keeps behaviour: `has_tz` is set only by `Loader::tz` (`site.cpp:140`), and a default `TzSpec` (empty zone, not fixed) already takes the UTC path at `time.cpp:67`. Callers write `TimeParser(site.tz)`: `c_api.cpp:108`, `extract_site.cpp` (`tp_`), `eval/benches/c/src/eq.cpp:60`, `eval/benches/runners/hl7core/records.hpp:22`, `hl7core_runner.cpp:676`, `micro/{time,dispatch,simd}_bench.cpp`, tests in `session_test`, `e2e_test`, `engine_test`, `time_test`. (Q8) |
| 5 | V11, V12 | New `core/parse/include/hl7core/parse/site_types.hpp`, owned by the extractor. It takes everything in session.hpp except `class Session`: `HL7CORE_SESSION_ERRORS`/`SessionErr`, `WarnKind`, `P2bSource`, `SessionOptions`, `SessionReport`, `WarnSnap`, `clamp_source_length`, `for_each_counter(SessionReport, Site)`, `SessionFixedOutput`, `SessionOutputs`, `record_id_for_name`, and `Outcome`, renamed `SessionOutcome` at namespace scope. It must take all of these, not only the three named types, because extract.hpp also uses `SessionReport` and `SessionErr`. It includes records/batch, sites/site, parsers/report, parsers/time. `session.hpp` keeps `class Session` with `using Outcome = SessionOutcome;` and includes only site_types.hpp. `extract.hpp` includes site_types.hpp; `friend class Session;` needs no include. In `extract_site.cpp:225,1262` and `extract_named.cpp:89` the spelling becomes `SessionOutcome`, and extract_named drops session.hpp. Definitions stay in `session.cpp` (Q6). C ABI: c_api.cpp keeps `Session::Outcome` through the alias, so `hl7c_*` and ABI 7 do not change. Bindings use only the C ABI (`core_nb.cpp`, `bindings/python`): no change. Tests that use `Session` through extract.hpp alone add session.hpp; the compiler reports them. (Q4) |
| 6 | V9 | Move `refill` and `take_outputs` (declarations `batch_pool.hpp:36-42`, definitions `batch_pool.cpp:125-146`) into `session.cpp`, their only caller (session.cpp:32,43), in an anonymous namespace. `batch_pool.hpp` drops session.hpp. (Q7) |
| 7 | V10 | `git mv` `core/parse/text_memo.hpp` to `core/parse/sites/text_memo.hpp`. In `core/CMakeLists.txt:26` the PRIVATE dir changes from `parse` to `parse/sites`. The spelling `"text_memo.hpp"` stays in recipe.cpp and extract_site.cpp. Only declarations move. |
| 8 | keeps the layers fixed | The test (section 4), `.frugal/impact.json` (core surface: new report path, `site_types.hpp`, `batch_report.hpp`; the test goes in the `core` tests list; update entries at :144,:147), docs (section 6). |

**Data flow after the change.**
- `Site.tz` (`TzSpec`) goes to `TimeParser`.
- The routing role table goes to `TimeResolver`, passed by its owner: the extractor or the test.
- The extractor fills `BatchReport` (extract layer), `SessionReport` and `SessionOutcome` (site_types).
- Session only forwards these types under its aliases.

## 4. Include-direction test

- **File:** `eval/tests/python/unit/test_include_layers.py` (`# frugal: verifies ISS-402`), added to the `core` component in `.frugal/impact.json` so any core edit selects it.
- **Layer table:** a Python list of (rank, module, path prefixes) equal to section 1. It is the single source; `docs/ARCHITECTURE.md` points to it.
- **Scan:** every `*.h`, `*.hpp`, `*.cpp` under `core/` and `cabi/`. Every `#include "..."` or `<...>` line counts, including ones inside `#if`.
  - A spelling starting `hl7core/<path>` maps to the module whose prefix matches longest. `hl7core/parse/session.hpp` maps to session; any other `hl7core/parse/X.hpp` maps to extract.
  - A bare name (a private header) resolves first in the includer's directory, then by its unique basename under `core/`. Two candidates is a failure.
  - System headers (no repo match) are ignored.
- **Generated headers:** scanned as rank 0, so they may include only generated. An upward include is fixed in the generator under `tools/codegen`, never by hand in the output.
- **Failures:**
  - an edge to a higher or same-rank foreign module: prints `file:line includer-module -> target-module`;
  - a file under core/ or cabi/ that maps to no module: "add to the layer table" (this catches new modules and the framing removal);
  - fewer than a floor count of edges scanned, which guards against an empty scan.
- **Checker self-test:** one case runs the check function on an in-memory two-file map with an upward edge and expects it to be flagged.
- **Output:** terse, one line per violation.

## 5. Gates, commits, edit scope

Per commit:

| commit (subject ends "(ISS-402)") | code changes? | gate |
|---|---|---|
| 1 Move report.hpp into parsers | declarations only | build; `gate.py reg --base-sha PREV` stops at symhash identical; `frugal test` (selected) |
| 2 Move BatchReport and parse_batch to batch_report.hpp | declarations only | same |
| 3 Move TimeRole types into time.hpp | declarations only | same |
| 4 TimeParser takes TzSpec; TimeResolver takes the roles | yes (constructor, `collect_roles`) | instruction screen (`eval/perf/pstat.py`, inside `gate.py reg`), then cycles if needed |
| 5 site_types.hpp; Session aliases SessionOutcome | symbol names change (`Session::Outcome` to `SessionOutcome`) | `gate.py reg`; expect a name-only symhash diff, screen 1.000 |
| 6 Move take_outputs and refill into session.cpp | yes, session.cpp TU | `gate.py reg` (session rows) |
| 7 Move text_memo.hpp into sites | declarations only, CMake | symhash identical |
| 8 Include-layer test, impact policy, docs | no | `frugal test` (selected) |

End of item:
- `frugal test --all`.
- Packaging: `frugal test --cmd-file eval/perf/packaging_test.cmd`. Needed because the installed header set changes (report path, two new headers) and `core/CMakeLists.txt` changes. The install glob at `core/CMakeLists.txt:120` picks the headers up with no rule change.
- `abi_surface_test` unchanged (part of --all).
- `frugal index` and `frugal status`, then `frugal req baseline` on the items that moved code makes suspect (likely REQ-015/036/053/066/068, ISS-222/223/225/237/242/264/267/268/269/284/294/358).
- If this closes the stage, `eval/perf/test_matrix.sh stage`.

Timing runs exclusive, one heavy job at a time.

Edit scope:
- **Core:**
  - `core/parse/include/hl7core/parse/report.hpp` (moved), `core/parse/parsers/include/hl7core/parse/parsers/report.hpp`
  - `core/parse/include/hl7core/parse/batch_report.hpp`, `core/parse/include/hl7core/parse/site_types.hpp`
  - `core/parse/include/hl7core/parse/session.hpp`, `core/parse/include/hl7core/parse/extract.hpp`
  - `core/parse/parsers/include/hl7core/parse/parsers/message.hpp`, `core/parse/parsers/include/hl7core/parse/parsers/text.hpp`, `core/parse/parsers/include/hl7core/parse/parsers/time.hpp`
  - `core/parse/parsers/include/hl7core/parse/parsers/decoders/f32.hpp`, `core/parse/parsers/include/hl7core/parse/parsers/decoders/f64.hpp`, `core/parse/parsers/include/hl7core/parse/parsers/decoders/ints.hpp`
  - `core/parse/parsers/time.cpp`
  - `core/parse/dispatch/include/hl7core/parse/dispatch/plan_routing.hpp`, `core/parse/dispatch/engines/include/hl7core/parse/dispatch/engines/engine.hpp`
  - `core/parse/sites/include/hl7core/parse/sites/site.hpp`
  - `core/parse/records/batch_pool.hpp`, `core/parse/records/batch_pool.cpp`
  - `core/parse/session.cpp`, `core/parse/extract_site.cpp`, `core/parse/extract_named.cpp`
  - `core/parse/text_memo.hpp` (moved), `core/parse/sites/text_memo.hpp`
  - `core/CMakeLists.txt`
- **C ABI:** `cabi/src/c_api.cpp`
- **Tests:** `eval/tests/core/time_test.cpp`, `eval/tests/core/session_test.cpp`, `eval/tests/core/engine_test.cpp`, `eval/tests/core/e2e_test.cpp`, `eval/tests/core/message_test.cpp`, `eval/tests/core/fuzz_test.cpp`, `eval/tests/core/extract_test.cpp`, `eval/tests/core/conformance/conformance_test.cpp`, and possibly `eval/tests/core/time_ref.hpp`, `eval/tests/core/tod_test.cpp`, `eval/tests/core/capi_test.cpp` (the compiler decides).
- **Benches:** `eval/benches/c/src/eq.cpp`, `eval/benches/runners/hl7core/records.hpp`, `eval/benches/runners/hl7core/hl7core_runner.cpp`, `eval/benches/micro/time_bench.cpp`, `eval/benches/micro/dispatch_bench.cpp`, `eval/benches/micro/simd_bench.cpp`
- **New test, policy:** `eval/tests/python/unit/test_include_layers.py`, `.frugal/impact.json`
- **Docs:** `docs/ARCHITECTURE.md` (a layer bullet), `docs/HL7CORE_PY.md` (4b path), `docs/PROFILES.md` (:125 `TimeParser(const Site&)`), `docs/DESIGN.md` (:84 report.hpp path), `docs/ABI_CHANGES.md` (C++-only note: header paths, TimeParser/TimeResolver constructors, SessionOutcome; C snapshot unchanged)

No hardware-dependent constants are introduced. The only new regression test is the layer test. The behaviour moves are covered by the existing time, session and extract tests.

## 6. Risks

- **GCC inlining shift (ISS-238 S5).** Steps 4 and 6 change code in inlining-sensitive TUs: `session.cpp`, and `collect_roles` per message. Fallback for step 6: give refill/take_outputs their own TU, so session.cpp's codegen stays identical.
- **Transitive-include breaks.** Leaner session.hpp and message.hpp, and time.hpp without site.hpp, break eval, benches, the profile tool and `gate_base` builds in other presets. All seven presets run at phase close-out (`test_matrix.sh`).
- **C++ source break** for out-of-tree users (paths, two constructors). The C++ API is not ABI-stable; it is logged in ABI_CHANGES.md. The `Session::Outcome` alias keeps the most-used name working.
- **site.hpp now pulls in time.hpp and message.hpp.** Small compile-time cost for site.hpp includers (recipe.hpp already includes message.hpp).
- **Conflicts with the other batch items** (S1, I5, S5, ISS-409, D3/D4/D7/D8/D10). Mitigation: runs last, and the inventory is redone first.
- **Suspect churn** in frugal items after the moves.

## 7. Open questions for the owner

| Q | question | options | recommendation |
|---|---|---|---|
| Q1 | V1-V6: `report.hpp` is parser data but sits at the parse top | A move it into parsers, keep the name; B keep it, layer table exempts it as a leaf; C split | A (no exceptions in the table) |
| Q2 | New home for BatchReport and parse_batch | A one `parse/batch_report.hpp` with Quarantine and parse_batch; B two headers; C name it `parse_batch.hpp` | A |
| Q3 | V8 (parsers -> dispatch, time roles) is not covered by the decision | A TimeRole types into time.hpp, TimeResolver constructor takes the roles, no default; B same with an empty default (fewer test edits, but turns the fold role rules off silently); C allow `time.cpp` -> dispatch as a listed .cpp exception | A |
| Q4 | Namespace name of Outcome | A `SessionOutcome` (matches SessionOptions/Outputs/Report) plus the Session alias; B `hl7core::Outcome` | A |
| Q5 | Header name | A `site_types.hpp` (your wording); B `session_types.hpp` | A |
| Q6 | Definitions of `session_err_name`, `record_id_for_name`, `SessionOutputs::fixed`, `clamp_source_length` | A stay in session.cpp (symhash identical); B move to extract_site.cpp ("Session is a thin wrapper"), gated, as a separate commit | A now; B as an offer |
| Q7 | Where refill/take_outputs go | A session.cpp; B their own TU | A, fall back to B if the screen moves |
| Q8 | Where TzSpec goes | A time.hpp; B a new leaf `parsers/time_zone.hpp` (site.hpp avoids message.hpp) | A |
| Q9 | Test scope | A core + cabi; B also tools/codegen/profile and eval | A |
| Q10 | Rule inside core/parse that extract files must not include session.hpp | yes / no | yes (it is the point of D2) |

## Other findings

- **F1. Wrong paths in AGENTS.md.** What: the hl7lite rules section names `tools/test_matrix.sh`, `tools/slow_tests.cmd`, `tools/bench_tests.cmd`, `tools/packaging_test.cmd`. Where: `/home/tpan/src/hl7lite/AGENTS.md`. Impact: the close-out commands point to files that are not there. Cause: the files are in `eval/perf/`; `tools/` now holds only build.sh, codegen, io, pipeline and similar. Fix: change the four paths in your section of AGENTS.md.
- **F2. Gate may time too few rows for session.hpp edits.** What: `eval/perf/rowmap.py:17` marks `session.hpp` as "session" only, but `extract.hpp:42` includes it. Impact: today a session.hpp edit gets only the session rows timed, though it reaches every extractor row. Fix: step 5 makes the "session" label correct, because session.hpp then holds only class Session. Possible regression test, your call: a `test_tools_gate.py` case that `site_types.hpp` maps to "all".
- **F3. Stale path in the review doc.** What: D1 and D2 in `docs/reviews/2026-11-19-code-review.md` cite `profile.hpp`, which ISS-361 renamed to `site.hpp`. Impact: the review sends readers to a file that no longer exists. Fix: leave the dated review as is, or add a note.

I can record this plan as items (requirements, design decisions, tasks) with the `frugal-capture` skill if you want.

## Owner answers 2026-11-19
Q1 move report.hpp into parsers (name and content kept).
Q2 two headers: parse/batch_report.hpp (Quarantine, kNoOffset, BatchReport, for_each_counter) and parse/parse_batch.hpp (parse_batch). Q3 TimeRole types into time.hpp; TimeResolver takes the role span, no default. Q4 SessionOutcome at namespace scope + `using Outcome = SessionOutcome` in Session. Q5 site_types.hpp.
Q6 move the definitions (session_err_name, record_id_for_name, SessionOutputs::fixed, clamp_source_length) to the extractor now, as a separate gated commit; prefer a non-hot TU (e.g. extract_named.cpp or a new site_types.cpp) over extract_site.cpp, which shifted GCC inlining in ISS-238 S5. Q7 refill/take_outputs into session.cpp, own TU if the screen moves. Q8 TzSpec/RepairRule into a new leaf parsers/time_zone.hpp. Q9/Q10 layer test scans core/ + cabi/ and enforces that extract-layer files never include session.hpp.
