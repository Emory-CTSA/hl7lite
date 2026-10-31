# P3 plan: declarative profiles (ISS-007), per institution, YAML authored and compiled

## Context
P0-P2 are committed: the tokenizer and message core are fast (hl7core extract 518-1348 MB/s synthetic, 22-44x hl7lite), but
every vendor and site rule still lives in the legacy Python: PV1.3 location extraction and Emory canonicalization
(`hl7_extractor_common.py`, 370 lines of shape-dispatched code plus `emory/bed_location_mappings.json`: 42 wildcard rules,
198 unit rows, 20 hospital rows), PID.3/5/18 shapes, OBX.3/6 shapes, vendor patient-info OBX code tables selected by the first
9 characters of OBR.21 (`_pid_codes`), `channel_to_type` (about 60 codes), OBR.4 kind dispatch (`hl7_data_factory`), and
timezone handling through a process-global `TZ` (`parse_time_tz.pyx`, `fix_time`). P3 moves all of it into profiles that
an institution can own, so that handlers (P4) contain no site or vendor literal (REQ-018) and parity with today's Emory
output is provable (REQ-021). Profiles are defined per hospital or institution, layered on shared base and vendor profiles.

## Decisions (agreed in discussion, 2026-10-21) and mine
- YAML stays the authoring format (user). Profiles are authored in YAML, validated and compiled offline to one canonical
  JSON file; the core loads only that file with a small strict JSON reader. rapids has no yaml-cpp (the DES-007 and CON-008
  rationale citing rapids is wrong, see Items), so no runtime YAML dependency is added; the compile tool reuses the
  yaml-cpp dependency `schemagen` already has (optional build, off by default).
- Updated by the user on approval: **REQ-038 (immutable, versioned, content-pinned coding tables) is NOT deferred**: P3
  implements the mechanism (CSV source, compile to an immutable lookup file, id/version/SHA-256 pin in the profile, loader
  rejects a mismatch, overlay-only changes) and ships the HL7 value-coding table **empty** (no MDC, LOINC or local codes are
  loaded now; `channel_to_type` is therefore not ported in P3). Tests use small fixture tables. The location tables that
  REQ-021 parity needs (Emory wildcard, unit and hospital maps) stay inline in `emory.yaml`; they are location data, not
  the HL7 value-coding table. Parquet export of a coding table stays out of P3.
- Still **deferred**: REQ-037 (Avro and Arrow schema outputs from `schemagen`), requirement only.
- Confirmed by the user: compile YAML to JSON offline (no runtime YAML dependency).
- Confirmed by the user: one recipe engine. Shape dispatch is the same pattern for PV1.3, PID.3/5/18, OBX.3 and OBX.6, so
  one `when`/`take`/transform engine serves them all, plus tables, named hooks and layer `match` conditions.
- Confirmed by the user: parity by synthetic goldens generated from the current Python plus a user-run check on a list of
  real PV1.3 strings, numbers and positions only by default.

## Profile model (data only; one immutable `Profile` object per institution, shareable across threads, REQ-033)
```yaml
# profiles/site/emory.yaml (sketch)
profile: emory
extends: [base, vendor/ge_carescape, vendor/philips_iic]   # layer order, later wins
tz: { zone: America/New_York, repair: [{ snap_offset_minutes: 1 }] }
location:                                  # recipes for PV1.3
  - { id: epic_depid, when: { components: 11, c11: DEPID }, take: { hospital: $4, unit: $9, bed: $3 } }
  - { id: sjjc_hospital, when: { components: [4,5], c4: { ends_with: Hospital } }, take: { hospital: $4, unit: $1, bed: $3 },
      then: [{ when: { unit: PACU, hospital: "Emory Johns Creek Hospital" }, set: { bed: "JC{bed}" } }] }
canonical: { unit_table: units, hospital_table: hospitals, wildcard: [ ...rewrite rules... ] }
tables: { units: { "4G": [EUH, EUH-4G], ... } }       # inline small tables in P3
examples:                                  # executable tests carried with the profile
  - { in: "10001021^EUH B462^B462-01^10001", out: { hospital: ..., unit: ..., bed: ... } }
```
- Layers: base, vendor, site, runtime overlay. Tables merge by key; rule lists carry stable `id`s so an overlay can replace,
  disable or insert before a rule. A layer may have `match` (for example an OBR.21 prefix) so one bundle selects the vendor
  layer per message, replacing `_pid_codes.get(source[:9])`.
- Recipe pieces: predicates (component count, equality, starts/ends-with, a regex subset), outputs from templates
  (`$n` component, `{name}` earlier output, regex group), transforms (trim, upper, prefix, regex rewrite, zero-pad, table
  lookup). Regexes are limited to an RE2-compatible subset (no backreferences or lookaround), checked at compile time, run
  with `std::regex`, and results are memoized per thread by the raw input string (bed strings repeat by the million).
- Named hooks: anything not expressible calls a C++ function registered by name; an unknown hook fails validation. Python
  hooks wait for a parse binding (P4+); P3 defines the C++ interface only.
- Errors are values (code and position), consistent with REQ-036; the resolver never throws.

## Components (all new; the legacy Python is untouched until M6)
| path | content |
|---|---|
| `core/include/hl7core/json.hpp`, `core/src/json.cpp` | strict JSON reader (about 250 lines, no deps), also used for the compiled profile |
| `core/include/hl7core/profile.hpp`, `core/src/profile.cpp` | compiled `Profile` data model, loader, `kind_for(Message)` (OBR.4 dispatch predicates), channel and code maps |
| `core/include/hl7core/recipe.hpp`, `core/src/recipe.cpp` | recipe engine, transforms, memoized `Resolver` (one per thread), hook registry |
| `core/include/hl7core/time.hpp`, `core/src/time.cpp` | HL7 timestamp parser to int64 UTC ns plus offset minutes; zone from the profile via `std::chrono::locate_zone` (libstdc++ 13 has it; tzdata present); no process-global TZ |
| `core/tools/profile/` | `hl7core-profile`: `check` (validate), `compile` (YAML to JSON, layering), `examples` (run a profile's examples), `resolve FILE` (PV1.3 list to results, counts and positions by default) |
| `profiles/base.yaml`, `profiles/vendor/*.yaml`, `profiles/site/emory.yaml` | the ported rules |
| `tools/convert_emory.py` (one-off) and `tests/fixtures/profile/*.json` | converter from the legacy JSON, and goldens from the legacy Python |

## Parity and validation
- Goldens: a Python script runs the legacy `extract_bed_id`, `extract_pid`, `extract_signal_*`, `channel_to_type`,
  `parse_time_python` and `fix_time` over synthetic cases derived from the repo's own mapping keys and code comments
  (5 PV1.3 shapes per key, plus mutations; location strings only, no patient data), recording outputs and error cases.
  A C++ test replays them against the compiled Emory profile and requires exact equality (REQ-021).
- Validator classes, one failing fixture each (REQ-019): unknown code or table reference, shadowed or overlapping rule,
  invalid or non-subset regex, unknown hook, unquoted code that YAML would coerce (`NO`, `0123`, `1e3`), duplicate ids.
- Timezone (REQ-020): two zones in one process give correct times; offset repair (`-0359` to `-0400`) is profile data.
- Concurrency (REQ-033): a TSan preset and a multithreaded resolver stress test (TSan and ASan are separate builds).
- User-run: `hl7core-profile resolve PV13_LIST.txt` against a PV1.3 list from your data, compared with the legacy output by
  a small script; mismatch counts and positions only unless the owner asks for text.

## Steps (one agent each, sequential; each ends with ctest on scalar/SSE2/AVX2 builds plus ASan/UBSan and `frugal index`)
1. **S1** JSON reader, `Profile` model and compiled format spec, loader, hand-written compiled fixtures, tests.
2. **S2** recipe engine, transforms, hooks, memoized resolver, tests (shapes, regex subset, memo equals unmemoized).
3. **S3** `hl7core-profile` (yaml-cpp, optional build): check, compile with layering and ids, examples, resolve; validator
   fixtures.
3b. **S3b** coding tables (REQ-038): `hl7core-profile table compile TABLE.csv` (sorted, validated, header with column roles) to
   an immutable lookup file with a header (format version, row count, SHA-256 of the body), `table verify`, a dependency-free
   mmap reader in the core (binary search on sorted keys, no allocation), profile `coding:` references pinned by id, version
   and hash, overlay tables that add or override but never modify a base; an empty shipped table; tests with fixture tables
   (hash mismatch rejected, byte-identical base after overlay, empty table, large synthetic table lookup timing).
4. **S4** Emory port: converter, goldens, `emory.yaml` with examples, parity test; PID, OBX.3/6 recipes and vendor code
   tables (`_pid_codes`, `channel_to_type`); `kind_for`.
5. **S5** time parser and zone policy with parity against the legacy parser, two-zone test, TSan stress test.
6. **S6** frugal markers, docs (ARCHITECTURE, DESIGN, TESTING, a profile authoring guide), `frugal verify`, item amendments.
Measurement: resolver cost per message with and without the memo (expect well under 100 ns on a hit); no regression to the
parse benchmarks (the profile is outside the parse loop).

## Items (register after approval; proposed, `--by claude-code:sonnet-5-5`, you approve at the prompt)
Reused: ISS-007, REQ-018, REQ-019, REQ-020, REQ-021, REQ-033, DES-007, CON-006, CON-007, CON-009.
New (each `part_of` one parent):
- DES "Profile model: YAML authored, compiled to canonical JSON, loaded dependency-free; layers with rule ids and match
  conditions" (implements REQ-018, part_of CAP-002).
- DES "Recipe engine: when/take/transform, RE2-subset regex, per-thread memoized resolver, named hooks" (implements
  REQ-018 and REQ-021, part_of CAP-002).
- DES "Timezone from the profile via std::chrono tzdb; offset repair as data" (implements REQ-020, part_of CAP-002).
- REQ "Profiles carry executable examples that the validator runs" (part_of CAP-002, needs impl and test).
- **Deferred, status `deferred`, no implementation scheduled:**
  - REQ-037 "Schema generator also emits Avro and Arrow schema descriptors": `schemagen` additionally writes an Avro schema
    (`.avsc`, nullable unions, timestamp logical types) and an Arrow schema descriptor from the same YAML; acceptance:
    fastavro and pyarrow build an empty table and read the P1 fixtures with them (part_of CAP-003).
- **Not deferred (user decision on approval)** REQ-038 "Coding tables are versioned, content-pinned and immutable": large
  coding tables (LOINC-scale) come from sorted CSV sources, compile to immutable lookup files (mmap-able sorted keys), are
  pinned in a profile by id, version and SHA-256, never edited in place (a new release is a new file; institutions add or
  override only through a separate overlay table); acceptance: loader rejects a hash mismatch, base table bytes unchanged
  after an overlay build, an empty table loads and resolves to "not found" (part_of CAP-002). Added step S3b below.
- Amendments to propose (your decision): DES-007 and CON-008 cite yaml-cpp as a rapids dependency; rapids does not use it
  (it appears only as a Seastar dependency). Reword to "YAML is the authoring format, compiled to a dependency-free file"
  and drop yaml-cpp from CON-008's rapids-aligned list. After P3, DES-001 and DES-002 (proposed, JSON data file loaded via
  importlib.resources) are superseded by the Emory profile: propose retiring them.

## Verification
- `cmake --preset dev && cmake --build build && ctest --test-dir build -j 8` and the same for scalar, SSE2 and AVX2 (Release)
  builds, then ASan/UBSan and TSan runs (testing only).
- `hl7core-profile check profiles/site/emory.yaml` passes; each defect fixture fails with its own code; `examples` passes.
- Parity test passes against the generated goldens; two-zone and concurrency tests pass; `frugal verify`,
  `frugal annotate check`, `frugal tree OBJ-001`.
- Grep check (REQ-018 acceptance): no Emory or vendor literal in `core/` (profiles and tests only).

## Risks
- Fully reproducing the Emory quirks declaratively may leave a few rules that need a hook; the plan allows named C++ hooks
  for those and reports them, rather than stretching the rule language.
- `std::regex` is slow and ECMAScript-only; mitigated by memoization and the restricted subset. A hand-written matcher is a
  later option if cold-path latency matters.
- `std::chrono` tz needs system tzdata at runtime (container images may lack it); a profile can name a fixed offset instead.
- Timestamps shorter than 14 digits raise in the legacy parser; the new parser returns null with an error code, a documented
  difference covered by the parity cases.
