# Glossary and rename ledger

Terms the project uses, with the old name each one replaces. Renames are applied across documentation, frugal items and indices,
code comments and identifiers only after the owner reviews them (ISS-191, ISS-200). Every rename commit lists its pairs in
the message body as `Renamed: OLD -> NEW`, so `git log --grep "Renamed: OLD"` finds the history of a name.

Status: `decided` (owner, 2026-10-31), `proposed` (from docs/API_REVIEW.md, awaiting owner review).

## Terms
| old | new | meaning | status |
|---|---|---|---|
| plan (field plan, extract plan, `engine_plan`) | parse_plan | the schema-derived table that says, per (version, segment, field), which parser/engine and stored target type a field uses | done (ISS-362) |
| plan routing, router dispatch | parse_plan_routing | choosing the engine for a field from the parse_plan | done (ISS-363) |
| profile (performance sense: perf, callgrind, per-stage timing) | profiling | performance measurement of the code; "profiling tool" = a tool that does it | decided |
| profile (site sense: YAML institution/vendor rules, `Profile`, profile loader) | site | the site-specific rule set (bed names, codes, zone policy); section and component name `site` | done (ISS-361) |
| the plan's static choice for waveform OBX-5 with OBX-2 = NA | (rule) float32 always | the majority of values are float32 and one output column cannot mix data types | decided |
| record kind, schema kind, output layout (`bed_numeric_sample`, `bed_alarm`, `bed_waveform_segment`, `patient_adt_event`) | record (`numeric_sample`, `alarm`, `waveform_segment`, `adt_event`; `patient_to_bed`, `message_error`, `message_unrouted` unchanged) | a named output table layout from profiles/records/*.yaml; the five legacy records of the old names (ids 0..4) were removed at ABI 6 and the survivors renumbered from 0 (R18) | decided (owner, 2026-11-07; ABI 6, ISS-208) |
| `hl7c_kind`, `HL7C_KIND_*`, `kind_names`, `KindBatch`, `KindBatch.schema_kind`, `hl7c_kind_info.output` / `.schema_kind`, YAML `kinds.<k>.output` | `hl7c_record`, `HL7C_RECORD_*`, `record_names`, `Records`, `Records.record`, `hl7c_kind_info.record` / `.record_id`, YAML `kinds.<k>.record` | "kind" means the site's message kind only (`vitals`, `alarm`, `waveform`, `adt`: `kinds:`, `KindSpec`, `hl7c_site_kind*` in ABI 7 keep it); the layouts are records (R22) | decided (owner, 2026-11-07; ABI 6, ISS-208) |
| `hl7c_code` | `hl7c_result` | the enum of `hl7c_status.code` (R9) | decided (owner, 2026-11-07; ABI 6, ISS-208) |
| extras_table (Batch method) | segment_field_table | returns the selected (segment, field) raw-text entries of the `extras` column as one row per set_id and one column per field | done (ISS-241: `hl7core_bench.segment_field_table`; not product API) |
| `KindSpec::output`, `kKindOutputKey`, `bed_schema_kind` | `KindSpec::record`, `kKindRecordKey`, `record_id_for_name` | the record a kind writes; the generated record id of a record name (-1 if none) | decided (owner, 2026-11-17; ISS-360) |
| (new) | pair | one PID of an ADT message with the MRG and PV1 that follow it (before the next PID); one adt_event row each (ISS-474) | decided (owner, 2026-11-22; ISS-470) |
| (new) | ADT state | a Session's current visit-to-bed map (placements) and the name tables of merged identifiers, kept across messages (ISS-476, ISS-501); identities hash the ID text only, one assigning authority per deployment (owner 2026-11-28, HL7CORE_PY.md) | decided (owner, 2026-11-22; ISS-470) |
| patient_to_bed observation (as a row) | change row | one visit_to_bed row: a start, move, end, merge or inferred end of the visit-to-bed mapping (ISS-476, ISS-508); "observation" stays the input counted `visit_to_bed.obs` | decided (owner, 2026-11-22; ISS-470) |
| `patient_to_bed` (record, take output, counter group, `HL7C_SESSION_NO_PATIENT_TO_BED`, `hl7c_outcome.patient_to_bed`) | `visit_to_bed` (`HL7C_SESSION_NO_VISIT_TO_BED`, `hl7c_outcome.visit_to_bed`) | placements are keyed by visit (ISS-502): one row per change of the visit-to-bed mapping | decided (owner, 2026-11-24; ABI 9, ISS-506) |
| (new) | closing row | a `visit_to_bed` row with change 2 (end) or 4 (end, inferred); every stay that ends gets exactly one, with its start row's `visit_id` (ISS-514) | decided (owner, 2026-11-24; ISS-508) |
| (new) | stay | one visit's time in one bed: opened by a start (0) or move (1) row, ended by its closing row; a merge row (3) renames it and opens none (ISS-517) | decided (owner, 2026-11-24; adt-state-redesign) |
| (new) | ADT snapshot, checkpoint | `AdtSnapshot`: the persisted part of the ADT state (merge groups, open placements, stale-rule times) plus the resume position; a checkpoint is one saved snapshot (on request or every `checkpoint_every` messages); after a restart the caller loads it and re-feeds messages after the position (ISS-496, REQ-084). Closed stays are not in the snapshot: the ADT store holds them per feed (written at close, looked up once by an A13, pruned to the session's closed window at each checkpoint; owner 2026-11-29), as rows versioned by the feed's commit sequence that a load rolls back to the checkpoint's | decided (owner, 2026-11-28, 2026-11-29; DES-059) |
| (new) | ADT store, merge writer, reader | the shared store a session saves checkpoints to and reads merge groups from (`hl7c_adt_store` callback table; `hl7store` DuckDB and SQLite adapters); the one writer session sends merge groups at commit, reader sessions look an unknown ID up once (ISS-496, docs/ADT_IDENTIFIERS.md) | decided (owner, 2026-11-28; DES-059) |
| (new) | visit_to_bed join key | the stay's `visit_id` (it follows `options.visit_id_sources`); after a merge, a row's earlier IDs are in `prior_visit_id` (ISS-517) | decided (owner, 2026-11-24; adt-state-redesign) |

## Identifier forms (owner, 2026-11-17; ISS-200, ISS-359)
- parse_plan: C++ and Python identifiers spell `ParsePlan*` / `parse_plan_*` (`PlanEntry` -> `ParsePlanEntry`, `PlanRef` ->
  `ParsePlanRef`, `PlanExtractor` -> `ParsePlanExtractor`, Python `Extractor` -> `ParsePlanExtractor`; ISS-362, after step 10).
  C: `hl7c_extractor_*` -> `hl7c_parse_plan_extractor_*` in ABI 7 (ISS-368).
- parse_plan_routing: `PlanRouting*` / `plan_routing_*` (`RoutingTable` -> `PlanRoutingTable`, `router.hpp` renamed; ISS-363).
- site: C++ `Profile`, `ProfileError`, `load_profile`, `profile_err_name`, `full_profile` -> `Site`, `SiteError`, `load_site`,
  `site_err_name`, `full_site`; Python the same, no alias (ISS-361). C: `hl7c_profile*` -> `hl7c_site*`, `HL7C_E_PROFILE` ->
  `HL7C_E_SITE`, `HL7C_ENUM_PROFILE_ERROR` -> `HL7C_ENUM_SITE_ERROR` in ABI 7 (ISS-368). C and C++ both say site (ISS-361).
- "profile" stays as the file and data term: the `profiles/` directory, `*.profile.json` files and the `hl7core-profile` tool.
- Item text: open items and all titles use the new terms; closed item bodies stay as history (ISS-364).

## Names proposed in docs/API_REVIEW.md (not yet decided)
See the naming table of docs/API_REVIEW.md (parse_double, for_each_number_f64, decode_numbers_f64, decode_floats, the scan modes,
the runner process_* functions and others). Entries move into the Terms table when the owner approves them.
