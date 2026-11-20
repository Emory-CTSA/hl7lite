# Plan ISS-410 (D10): core literals spec/profile-driven

Read-only. Nothing was built or run. Line numbers are from the current tree. Several review paths have moved:
- `sites/recipe.hpp` is now `core/parse/sites/include/hl7core/parse/sites/recipe.hpp:64`.
- `profile.hpp:321` is now `core/parse/sites/include/hl7core/parse/sites/site.hpp:321`.
- `router.cpp:232` is now `core/parse/dispatch/plan_routing.cpp:230-245` (`PlanRoutingTable::version_index`).
- `framing.cpp` is `core/parse/framing/framing.cpp:23`.

Trace: ISS-410 is part_of ISS-391. `.frugal/items/` exists, but I did not run `trace-req`. The lead should run `frugal trace-req` for REQ-033 and DES-021 (recipe memo), ISS-146 (error cap), REQ-055 and ISS-099 (partition key), and DES-032 (framing).

## Sequencing (conflicts)
- `core/parse/extract_site.cpp` is being edited by security batch B. L1 (memo, lines 266 and 1119) and L4 (units, ~819) must wait until B lands.
- `core/parse/sites/*` is being edited by the S1 matcher work (ISS-392). L2 (error cap, `site.hpp` and `site.cpp`) and L1 (`recipe.hpp`) must wait until S1 lands.
- L3 (kJump) waits for ISS-409, because the framing move changes its path.
- L5 (version fallback) and L6 (code tables) touch only `plan_routing.*`, `extract.cpp` and the generators. They are free of both conflicts, so they can go first.
- Each literal is one commit with its test. Suggested order is L6, L5, L2, L1, L4, then L3 (documentation only).
- Stage-end ASan runs once (`tools/test_matrix.sh stage`).

## Per-literal plan

### L6. Code tables {76, 3} (`extract.cpp:252`, inside `store_special` for `partition_key`)
- **Controls:** the code dictionaries for MSH-9.1 and MSH-9.2.
- **Source:** generated spec table.
  - `kCodeFields` (via `code_table_for_field`) maps only (segment, field) to a table. It has no component level, so MSH-9 components 1 and 2 are not in it.
  - Extend `tools/codegen/gen_code_tables.py` to emit a component-level map. That is a new `kCodeComponents {tag, field, comp, table, versions}`, or a `comp` column on `CodeFieldRec`.
  - Check whether the spec input already carries component tables. MSG/CM components are typed HL7 table 0076 and table 0003 in the spec.
  - Add an accessor `code_table_for_component(version, tag, field, comp)` next to `code_table_for_field` in `engines/code.hpp`.
  - `extract.cpp` then calls it with `segment_tag("MSH")`, 9 and the component, instead of `{76, 3}`.
- **Default derivation:** none needed; the value comes from the spec.
- **Risk:**
  - Zero if the generated mapping yields 76 and 3 in every version. v22 and v23 may differ; check them.
  - It changes the generated header, so goldens and generated-file checks regenerate.
  - Row-mode `partition_key` output must stay byte-identical.
- **Tests:**
  - Generator test: MSH-9.1 maps to 76 and MSH-9.2 to 3 for all 14 versions (in the codegen tests, with the goldens).
  - A C++ test in the existing `store_special` or partition-key test that exercises one non-v251 version.
- **Commit scope:** `tools/codegen/gen_code_tables.py`, `core/generated/hl7/include/hl7core/generated/hl7/code_tables.hpp`, `core/parse/dispatch/engines/include/hl7core/parse/dispatch/engines/code.hpp`, `core/parse/extract.cpp`, and the matching test files.

### L5. v251 version fallback (`plan_routing.cpp:242`)
- **Controls:** the version table used for an empty or unknown MSH-12. Also relevant: the same `version_index` is called at `recipe.cpp:393` and `extract.hpp:125`.
- **Current logic:** it prefers a table named "v251", else the last table.
- **Source:** the spec has no default version. MSH-12 is required, and nothing in the spec says which version to assume.
  - Option A, site profile: `options.default_version` in the profile JSON/YAML (e.g. `"2.5.1"`). Add it to `Loader::options` in `site.cpp:130`, the `Site` field and `docs/PROFILES.md`.
  - The `options` block is optional, so adding a key probably does not need a `profile_format` bump. Check `kProfileFormat` handling for unknown keys.
  - Option B, generated: the generator emits a `default_version` header field. Its value is a generator input in the routing-table builder `tools/codegen/gen_routing_tables.py`, not a literal in core.
- **Default derivation:**
  - With the profile key, an absent key falls back to the generated default, which is the latest version in the table (derived, with no name literal).
  - That changes behaviour for empty or unknown MSH-12 from v251 to v291.
  - To keep v251 behaviour, the generator input must name it.
- **Risk:**
  - Medium: canons and goldens for messages with empty or odd MSH-12.
  - Check the corpus and test fixtures for such messages.
  - A new `PlanRoutingTable::version_index(msh12, fallback)` overload or setter is needed, because the builtin table is shared and the Site is per-session.
- **Tests:**
  - Unit: an empty MSH-12 resolves to the profile version.
  - Unit: with no profile key, it resolves to the generated default.
  - Unit: an unknown profile version is rejected at load with a SiteErr.
- **Commit scope:** `core/parse/dispatch/plan_routing.cpp`, `core/parse/dispatch/include/hl7core/parse/dispatch/plan_routing.hpp`, `core/parse/sites/site.cpp`, `core/parse/sites/include/hl7core/parse/sites/site.hpp`, `core/parse/sites/recipe.cpp`, `core/parse/include/hl7core/parse/extract.hpp`, `tools/codegen/gen_routing_tables.py` (if B), `docs/PROFILES.md`, and tests.

### L2. Error-text cap 1 MiB (`site.hpp:321`)
- **Controls:** the `message_error` and `message_unrouted` `text` cap, in bytes. The option `options.error_text_max_bytes` already exists (`site.cpp:130-132`), so only its default is a literal.
- **Source:** a documented policy constant, or "no cap" as the default.
  - The cap bounds report and output memory. It is not a perf tune and not defined by the HL7 spec.
  - Name it `kDefaultErrorTextMaxBytes` with a comment giving the reason.
  - Alternative: default -1 meaning the whole message (no literal). The upper bound `0x7fffffff` in `site.cpp:132` stays a format bound.
  - Do not add a Session option; the site option is enough (the owner said "site/Session", and the site already has it).
- **Risk:** low if the value stays 1 MiB. Switching to "no cap" changes the `truncated` flag and `text` size for large messages in tests.
- **Tests:**
  - Extend the existing ISS-146 test: the default applies when the key is absent.
  - Extend the existing ISS-146 test: a profile value overrides the default.
  - Extend the existing ISS-146 test: the cut falls on a UTF-8 boundary.
  - Check whether the existing test pins the 1 MiB number.
- **Commit scope:** `core/parse/sites/include/hl7core/parse/sites/site.hpp`, `core/parse/sites/site.cpp` (only if the default's type changes), `docs/PROFILES.md`, and the test.

### L1. OBX-3 / dispatch memo size 4096 (`recipe.hpp:64`)
- **Controls:** the `Resolver` per-recipe-set LRU capacity (`recipe.hpp:70`). It also sizes the `disp_` memo (`extract_site.cpp:266`) and is the OBX-3 memo clear threshold (`extract_site.cpp:1119`). There are three uses of one constant.
- **Source:** a Session option `SessionOptions::memo_entries` (`session.hpp:115`) and a site option `options.memo_entries`.
  - Pass it to `Resolver(profile, n)`, which already takes the size as an argument. Pass it to the two `extract_site.cpp` uses too.
  - Wiring runs Session, `ParsePlanExtractor`, then `Resolver` and the memos (`extract.hpp:142`).
  - Precedence: Session, then site, then derived.
- **Default derivation:** the memo is workload-sized (distinct inputs), so no hardware value is right.
  - Candidate: the number of distinct OBX-3 keys the profile can resolve. That is the sum of rows across the recipe set's lookup tables, plus the vendor and dispatch rules, bounded by the 255-plan routing limit.
  - Candidate: a byte budget from the detected L2 cache size.
  - Both need a minimum of 2, since the `memo_entries - 1` eviction contract in `recipe.hpp:10-11` requires it. Neither candidate is clearly right (see owner question Q1).
- **Risk:** medium for speed (benchmark rows), none for correctness. Memo size only affects hits. Reported output must be identical for any size, including 0 and 2.
- **Tests:**
  - Add a tiny-capacity test (2 and 3) on the existing Resolver and Session test: output identical to the default.
  - Test option precedence.
  - Add a bench-harness check that is not part of the core change.
- **Commit scope:** `core/parse/sites/include/hl7core/parse/sites/recipe.hpp`, `core/parse/sites/recipe.cpp`, `core/parse/sites/site.cpp`, `core/parse/sites/include/hl7core/parse/sites/site.hpp`, `core/parse/include/hl7core/parse/session.hpp`, `core/parse/include/hl7core/parse/extract.hpp`, `core/parse/extract_site.cpp`, `docs/PROFILES.md`, and tests. Cabi and Python options exposure is only needed if the owner wants the option public; flag it.

### L4. Period unit list (`extract_site.cpp:819-822`)
- **Controls:** the conversion of the waveform period OBX value to `sample_period_ms`. Recognised today: `ms`, `msec`, `s`, `sec`, `us`, `µs`, `hz`, `/s`, and empty (taken as `ms`).
- **Spec fact:** HL7 OBX-6 holds UCUM or ISO+ units, but neither the HL7 spec tables nor the generated tables contain unit conversions.
- **Source:** UCUM is the spec here. Options:
  - Profile: extend `sample_period.unit` (`site.cpp:454-461`, now restricted to "ms") into a unit table mapping name to factor and kind (period or frequency). Key spelling: `sample_period: {"name_contains": S, "unit": "ms", "units": {"s": 1000, "us": 0.001, "hz": "freq"}}`, or a `unit_table` under `options`.
  - Derive from UCUM, with no table in the profile: a small parser (SI prefix, then base `s`, `Hz` or `/s`). The prefix table is the spec; the case folding the code does today (lowercasing) is not UCUM-correct.
  - Neither source exists in the spec tables. Recommend a profile-driven table whose defaults are generated from UCUM, so nothing is a literal.
- **Default derivation:** the default table is generated from UCUM data (a generator under `tools/codegen`, e.g. alongside `hl7_conversions.py`; check what `docs/CONVERSIONS.md` already covers before adding a new one). The profile can add synonyms (`msec`, `sec`, `µs`).
- **Risk:** medium. Any unit that parses today and drops out of the default table becomes a `period_unit` error. Keep every current spelling in the default table to start with.
- **profile_format impact:** a new optional key. `site.cpp:461` currently rejects any unit other than `ms`, and the docs say it "must be ms" (`PROFILES.md:320`). Relaxing that is a documented behaviour change; check whether it needs a `kProfileFormat` bump.
- **Tests:**
  - Table-driven unit test per spelling, with the same outputs as today (including 0 and negative Hz, and the NaN and inf guards).
  - A profile test for a custom unit.
  - A load rejection test for a bad factor.
- **Commit scope:** `core/parse/extract_site.cpp`, `core/parse/sites/site.cpp`, `core/parse/sites/include/hl7core/parse/sites/site.hpp`, a generator or generated header (if a UCUM table is generated), `docs/PROFILES.md`, `profiles/vendors/ihe_pcd.yaml` (if its `unit` key changes), and tests.

### L3. framing `kJump` 8 (`framing.cpp:23`)
- **Verdict:** a tuned literal, in an AVX2-only kernel. It is a data-density crossover (when to hand the rest of a long LF-free run to memchr). It does not belong in the profile or a Session option, and the spec does not define it.
- **Needs:** nothing from the owner's decided approach except a documented kernel constant. The comment (`framing.cpp:19-22`) already records the reason (a tier that calls inside the loop was 2x slower), but not the measurement.
- **At ISS-409:** it moves with the file. It needs no code change, only the same comment. Note one risk for a hardware-diverse design: the value was measured on this machine's CPU. If it should be derived, the only honest way is a one-time calibration, which I do not recommend.
- **Test:** none (documentation only). The existing framing parity tests keep covering behaviour.
- **Commit scope:** `core/parse/framing/framing.cpp` (or its post-ISS-409 path), comment only.

## Other tuned or fixed literals in `core/parse`
These come from a grep of `constexpr` numeric constants, excluding `generated/`. I did not read every use.

| Literal | Location | Verdict |
|---|---|---|
| `kLinearMax = 4` ("measured crossover") | `engines/code_engine.hpp:113` | Tuned literal missed by the review: measured on this machine, and the comment says so. Same class as kJump; document it, and decide with Q3 |
| `kMaxW = 1440 * 60` | `parsers/time.cpp:645` | A 24 h bound on time-fold neighbour distance; policy tied to the 24 h day, not tuned. Document the reason |
| `kScratchRows = 256` | `extract_named.cpp:27` | Tuned (scratch batch replacement threshold). It only bounds memory; could be a documented constant |
| `kSpare = 16` | `extract_put.cpp:355` | Kernel constant tied to the 16-slot window and lock kernels (a width); keep and cross-reference the kernels |
| `kMax = 8` | `extract_put.cpp:176` | Entries per general plan; format/limit constant. Not read in detail |
| `kTagSlots = 32`, `kSlots = 16` | `extract.hpp:480`, `extract.hpp:599` | Fixed table sizes with fallback scan (ISS-234); tuned but harmless; document |
| `kMaxPlans = 255` | `plan_routing.cpp:23` | Format constant (plan id fits u8; ISS-418) |
| `kPlanRoutingMaxField = 96` | `plan_routing.hpp:31` | Format constant of the routing table, but it should match the spec's widest field; check the generator |
| `kMaxComponents = 64`, `kMaxDepth = 64` | `site.hpp:26`, `json.hpp:18` | Documented limits; policy constants |
| `kDecMaxDigits = 18`, `kDecMaxScale = 127` | `dec.hpp:113-114` | Format constants (int64 and encoding) |
| `kMaxSecs`, `kNs`, `kMinNs` | `time.cpp:139,390` | Spec or format values (int64 range, unit conversions) |
| `kW = 32`, `kMask`, `kM` hash multiplier | `framing.cpp`, `message.cpp`, `text_memo.hpp` | ISA width or hash constants, not tuned |
| `kObx3Unset`, `kUnbuiltEngine`, `kNone`, `kCodeAbsent`, `kCodeUnknown` | various | Sentinel values (format) |
| `kHeaderSlots = 4`, `kHeaderOutputs = 3`, `kRejects*` | `site.hpp` | Format constants |
| `kMaxIndex = 65535` | `extract.hpp:56` | Format (u16 index) |

## Owner questions

Each lists options, then a recommendation.

- **Q1, memo size (L1):** where does the default come from?
  - A. Derive from the profile (distinct keys the recipe sets can resolve), with a minimum of 2.
  - B. Derive a byte budget from the detected cache size.
  - C. A documented policy constant.
  - Recommend A, plus the `memo_entries` Session and site options. If you want the old speed on the benchmark, the benchmark sets the option explicitly.
- **Q2, error-text cap (L2):** the site option already exists.
  - A. Keep 1 MiB as a named, documented policy constant.
  - B. Default to no cap (whole message).
  - Recommend A: the cap protects report memory and is not a perf tune. Say so in the comment.
- **Q3, kJump and kLinearMax (L3):**
  - A. Keep as documented measured kernel constants.
  - B. Calibrate at startup.
  - Recommend A. AGENTS rule 2 applies to runtime defaults a user sets, and these are internal crossovers; the owner should confirm that reading, because it also decides kLinearMax.
- **Q4, units (L4):**
  - A. A profile `units` table with generated UCUM defaults.
  - B. A UCUM parser in core, no table.
  - C. Keep the list and document it as a UCUM subset.
  - Recommend A. It matches the profile-driven rule and keeps current spellings working.
- **Q5, version fallback (L5):**
  - A. The profile key `options.default_version`, with the latest generated version as the fallback.
  - B. Keep v251 as a generator input.
  - Recommend A with B's v251 set explicitly in the repository's own site profiles, so the canons do not change. Confirm that the shipped default for a profile with no key moves to the latest version, and that this is acceptable.
- **Q6, code tables (L6):** no real choice. Generated component-level mapping; confirm the generator extension is acceptable.
- **Q7 (cross-cutting):** should `memo_entries` and `default_version` be exposed through cabi and Python, or stay in the C++ Session and site options for now?

Items needing new `needs:` coverage: ISS-410 itself (per-literal tests above), and REQ-033 and DES-021 if the memo becomes a public option. Markers to add: `frugal: ISS-410` on the new accessor, option fields and tests (`frugal: verifies ISS-410`).

Offer: if the repo's `.frugal/` should hold this plan as items, I can have the lead record it with the `frugal-capture` skill (one task per literal under ISS-410).

## Owner answers 2026-11-19
- Q1 memo size: derived from the profile (distinct keys its recipe sets can resolve, minimum 2); Session + site option memo_entries.
- Q2 error-text cap: 1 MiB as a named, documented policy constant (kDefaultErrorTextMaxBytes).
- Q3 kJump and kLinearMax: build-time calibration (measured at configure/build time on the build host, compiled in; documented that the value is tied to the build host; outputs identical for any value, tested). kJump moves with framing (ISS-409) first.
- Q4 units: profile unit table with UCUM-generated defaults; every current spelling kept; the "unit must be ms" rule relaxed (documented).
- Q5 version fallback: options.default_version in the site profile, latest generated version when absent; the repo profiles set "2.5.1" explicitly so canons do not change.
- Q6 code tables: generate a component-level map in gen_code_tables.py; partition_key byte-identical.
- Q7 memo_entries/default_version: C++ and site profile only (not in ABI 8 unless needed).
Order: L6, L5 first (no conflicts); L2, L1 after S1; L1, L4 after batch B; L3 after ISS-409.
