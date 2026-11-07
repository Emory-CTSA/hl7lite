# Step 4: R4 reports, R5 generated tables (docs/API_REVIEW.md 5.2)

Goal: one value-count type and enum-indexed counters behind every report, one named-counter call per C handle, and the
hand-mirrored tables (bed fields, target ladders, error/type/kind/option names, take() order) generated or spelled once.
Land the work in code step 5 keeps (report types, generated tables, C ABI, binding, PlanExtractor); keep bed_rows edits thin.

## Trace map
- Serves: REQ-024 (one schema source), REQ-027 (C ABI), REQ-060 (engine ids from one file), REQ-062 (target columns),
  REQ-066 (too_wide count + position), REQ-067 (extractor report in C/Python), REQ-068 (Session); ISS-207 (API_REVIEW pass),
  ISS-208 (ABI 6 snapshot/compat). Related, not closed here: ISS-212 (orphan u32/date32/b64), ISS-213 (stale
  field_engines.hpp), ISS-101 (regeneration against current hl7spec).
- New items (r4-r5-reports-tables-items.json): $1 report types (part_of ISS-207), $2 Session too_wide position bug
  (part_of REQ-066; the "unregistered Session too_wide finding", TODO.md:32), $3 extractor counter ABI (part_of REQ-067),
  $4 enum names (part_of REQ-027), $5 schemagen column indexes (part_of REQ-024), $6 generated target tables (part_of REQ-060).

## Current state (re-located after 4b8ba2e)
- ABI 6 done: `hl7c_enum_name` (groups RECORD, BED_ERROR); one Session counter enumeration `hl7c_session_counter`
  (c_api.cpp:218-242 build_counters, 631). Not done: the extractor still reports through the `hl7c_report` struct
  (hl7core_c.h:117-126, c_api.cpp:424); Session report has `numbers.too_wide` but no index/position.
- Counters: `BedReport` (bed_rows.hpp:91-104) keeps rows/errors/time as `std::map<std::string,u64>`; hot writes:
  `count()` bed_rows.hpp:221 (`errors[bed_err_name(e)]`), `rep_.time[...]` bed_rows.cpp:505-510, `rep_.rows[name]`
  bed_rows.cpp:1293,1316. Value counts are spelled 5 ways: `ValueCount` (engine.hpp:53), `SnCount` (cmp.hpp:90),
  `BatchReport` (message.hpp:321), `BedReport::Numbers`, `hl7c_report`.
- Tables: `HL7CORE_BED_FIELDS` + runtime `logic_error` layout (bed_rows.cpp:23-71); `Tgt` enum + `supported()` ladder
  (extract.cpp:13, 34-51); `target_columns()` ladder (batch.hpp:53-69); type names (bindings.cpp:76-79, session.py:29-32);
  item kinds / dict options (bindings.cpp:363-378); split names (bindings.cpp:230-234); take() order (hl7core_c.h:160,241;
  c_api.cpp:615-620; bindings.cpp:533; session.py:531-534; conformance printers).

## Sub-steps (each separately verified; order matters for 1-4, 6 and 7 are independent)
1. Error names from one X-macro ($4). `HL7CORE_BED_ERRORS(X)` in bed_rows.hpp -> `BedErr`, `kBedErrCount`,
   `bed_err_name`; `HL7CORE_PROFILE_ERRORS(X)` in profile.hpp -> `ProfileErr`, `profile_err_name`, count; TimeErr gets a
   name table with explicit retired slots 7, 8. `static_assert` the `HL7C_BED_*` defines against the enum. Files:
   bed_rows.hpp/.cpp, profile.hpp/.cpp, time.hpp/.cpp. Tests: capi_test (names), session/profile ctest; no digest change.
2. Shared report types ($1). New `core/include/hl7core/report.hpp`: `NumberCounts{parsed,bad,too_wide,rounded}` with
   `add(const ValueCount&)` / `add(const SnCount&)`, `FirstTooWide{index,pos}` (the add_values rule of message.hpp:331),
   and a counter visitor `for_each_counter(report, fn(group,key,value))`. `BatchReport` holds `NumberCounts values` +
   `FirstTooWide` (its own `parsed` = messages stays; the name clash is why it is a member, not a base). Callers:
   extract.cpp, c_api.cpp, hl7core_runner.cpp, dispatch_bench.cpp, extract/e2e/engine/capi tests. ValueCount and SnCount
   stay decode results (engine hot path, bench comparisons) - see Q4.
3. Enum-indexed Session counters ($1, $2). `BedReport.errors` -> `std::array<u64,kBedErrCount>`, `.time` ->
   `std::array` by a `TimeCounter` enum (TimeErr values + gap_shifted, fold_second), `.rows` -> `std::vector<u64>` by
   profile kind index (sized at construction) plus a touched bit (the map today keeps a key added with 0 rows,
   bed_rows.cpp:1316), `.numbers` -> `NumberCounts` + `empty` + `FirstTooWide`. Names only in the visitor; c_api
   build_counters and conformance_test.cpp:102-111 use it. bed_rows edits: `count()`, time(), rows sites become index
   increments (1-liners); the 4 numeric sites (bed_rows.cpp:953-958, 1107-1146) also record the first too_wide
   (index = message ordinal since reset_report, pos = field byte offset in the message; Q2). Enumeration keeps the
   sparse rule (only touched keys) so expected outputs do not change (Q3).
4. One named-counter call per handle ($3). Add `hl7c_extractor_counter(e, i, &name, &value)` with the Session call's
   shape and names (`records`, `rows`, `typed`, `extras`, `undecoded`, `escaped_names`, `numbers.{bad,rounded,too_wide}`,
   `numbers.first_too_wide_index`, `numbers.first_too_wide_pos`), built by the step-2 visitor. Session enumeration gains
   `numbers.first_too_wide_index` / `_pos` ($2). Add enum groups `HL7C_ENUM_PROFILE_ERROR`, `HL7C_ENUM_TYPE`
   (hl7c_type names, from schemagen), `HL7C_ENUM_ITEM_KIND` (0 "none", 1.. dict_obx3..partition_key),
   `HL7C_ENUM_SPLIT`, `HL7C_ENUM_TAKE` (the take() fixed outputs in order; `static_assert` count ==
   `HL7C_SESSION_TAKE_FIXED`, c_api take loop driven by a `BedOutputs::fixed()` table). `hl7c_report` /
   `hl7c_extractor_report` kept, documented as superseded (Q1). Files: hl7core_c.h, c_api.cpp, abi_surface.txt
   (abi_surface_update), docs/ABI_CHANGES.md, conformance_client.c (group loop to the last group), c_abi_test.c, capi_test.
5. Binding ($3, $4). `_core`: `type_names()`, `item_kind_names()`, `split_names()`, `profile_error_names()`,
   `take_names()` via `hl7c_enum_name`; `Extractor.report()` from `hl7c_extractor_counter` (same dict keys, `error` =
   too_wide > 0). session.py: `_T_*`, `TYPE_NAMES` derived from `_core.type_names()`; take() labels from
   `_core.take_names()` instead of `raws[-4..-1]`; bindings.cpp drops its literal tables. Tests: test_extract, test_e2e,
   test_abi, test_conformance (Python), test_session*.
6. Schemagen column indexes ($5). schemagen.cpp `emit_records`: (a) per record `namespace col::<record>` constants
   (survive into step 5 as PlanExtractor bind targets); (b) the union field enum `f_<name>` + `field_names[]` + a
   constexpr `field_pos[record][field]` (kNoCol absent) and its inverse. bed_rows.cpp drops `HL7CORE_BED_FIELDS`,
   `layout()` and the logic_error (the same `f_` spelling: no call-site churn); a column the builder does not know becomes
   a compile error. schema.json unchanged -> `hl7c_schema_json` and fixture digests unchanged. Files: schemagen.cpp,
   schema/generated/records.hpp, bed_rows.cpp. Tests: schema generated-current check, bed_rows/session ctest, conformance.
7. Generated target tables ($6). Add a `targets:` block to tools/data/engine_ids.yaml ({name, engine, columns, elem};
   append-only like ids). gen_engine_ids.py emits `Tgt`, `kTargetColumns[]`, `kTargetEngine[]` into engine_ids.hpp
   (no hl7spec input, so ISS-101/ISS-213 regeneration drift is not pulled in). `target_columns(name)` = table lookup;
   `supported()` = `kTargetEngine[t] == e.engine` plus the two kept rules (float_list comp 0; code index u8/u16 in
   group_ok). test_engine_ids.py: targets order == engine_policy.yaml `targets` and == `kRoutingTargets`; replaces the
   static_assert at extract.cpp:14-16. Tests: batch_test:228-232, router_test:448, extract_test, test_engine_ids.

## Deferred to step 5 (would be thrown away)
- Session `numbers.parsed` (needs a count at every bed_rows numeric site; PlanExtractor's BatchReport gives it free).
- Replacing bed_rows' own numeric decode/counting with `NumberCounts::add` beyond the first-too_wide capture of step 3.
- Using `col::<record>` constants in Row/Layout; step 5 binds by them. Step 4 only swaps the macro for the generated table.
- TimeCounter feed from the dt engine's `err_class` when time resolution moves into the extractor.
Step 5 must keep the step-3 fixture lines (too_wide position) and counter names passing: they are its regression guard.

## ABI impact
ABI 6 additive, no bump: one new function (`hl7c_extractor_counter`), new `hl7c_enum_group` enumerators, new counter
names in an existing enumeration (behavior-additive; old clients ignore unknown names). No struct change, no removal:
`abi_compat_abi6` and `_surface` must pass unchanged (they list ADDITIVE). Removing `hl7c_report` /
`hl7c_extractor_report` would be a compat break -> ABI 7 (Q1). C++ API changes (BatchReport, BedReport fields) are outside
the C snapshot (ISS-208 note); list them in docs/ABI_CHANGES.md and docs/HL7CORE_PY.md section 2.

## Tests and digests
`frugal select --policy .frugal/impact.json` per sub-step; full ctest for steps 4 and 7 (abi_surface, abi_compat_abi6*,
c abi, conformance). R26 conformance (tests/fixtures/conformance, core/tests/conformance, core/tests/c,
bindings/python/tests/test_conformance.py): the only planned expected-output change is step 3/4 adding the Session
first too_wide position to the `# report` line in all three printers and the expected file (explained in the commit);
everything else must be byte-identical. core/tests/digests.txt unchanged (schema.json unchanged).
Regression tests proposed: Session too_wide index/pos (conformance line + capi_test case); extractor counter equals
`hl7c_report` field by field; enum groups contiguous and non-empty (conformance_client loop); rows key with 0 rows kept.

## Risks
- Map -> array changes the zero/touched semantics; the touched bit keeps today's output (rows += 0 key).
- TimeErr has gaps (7, 8): array slots exist but never print; `hl7c_enum_name` needs no TIME group (Q5).
- `BatchReport.parsed` (messages) vs `NumberCounts.parsed` (values): member, not base, to avoid the clash.
- Field renames reach bench/runners/hl7core/hl7core_runner.cpp and core/bench; build all targets, not only tests.
- Hot path: array index replaces string hashing; optional check with session_vs_extractor (ISS-218), no gate.

## Owner decisions (2026-11-07)
Q1 keep, superseded, remove at ABI 7. Q2 message ordinal. Q3 sparse. Q6 now. Q4 changed: derive `ValueCount`/`SnCount` from
`NumberCounts` (one counting type; the engines return `NumberCounts`-shaped results), a generalization sub-step 2b; keep
bench comparisons equal. Q5 enum groups; TIME group added (HL7C_ENUM_TIME, values 0..9, retired 7 and 8 return NULL; `_core.time_error_names()`). Step 5 coordination: `NumberCounts` gains `empty`.

## Open questions (as asked)
Q1 Remove `hl7c_report` + `hl7c_extractor_report` now (breaking update while stability is undeclared), at ABI 7, or keep?
   Default: keep, mark superseded, remove at ABI 7.
Q2 Session too_wide index: message ordinal since reset_report (default) or the caller's source_offset?
Q3 Counter enumeration: keep sparse (touched keys only, no fixture change; default) or always list every key?
Q4 ValueCount/SnCount: keep as decode results with `NumberCounts::add` (default) or derive them from NumberCounts?
Q5 Names via new `hl7c_enum_name` groups (ABI 6 additive; default) or binding-only `_core` tables? TIME group wanted?
Q6 Do the Session too_wide capture now in bed_rows (thin, pins the fixture before step 5; default) or fold into step 5?
