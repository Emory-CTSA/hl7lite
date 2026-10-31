# Glossary and rename ledger

Terms the project uses, with the old name each one replaces. Renames are applied across documentation, frugal items and indices,
code comments and identifiers only after the owner reviews them (ISS-191, ISS-200). Every rename commit lists its pairs in
the message body as `Renamed: OLD -> NEW`, so `git log --grep "Renamed: OLD"` finds the history of a name.

Status: `decided` (owner, 2026-10-31), `proposed` (from docs/API_REVIEW.md, awaiting owner review).

## Terms
| old | new | meaning | status |
|---|---|---|---|
| plan (field plan, extract plan, `engine_plan`) | parse_plan | the schema-derived table that says, per (version, segment, field), which parser/engine and stored target type a field uses | decided |
| plan routing, router dispatch | parse_plan_routing | choosing the engine for a field from the parse_plan | decided |
| profile (performance sense: perf, callgrind, per-stage timing) | profiling | performance measurement of the code; "profiling tool" = a tool that does it | decided |
| profile (site sense: YAML institution/vendor rules, `Profile`, profile loader) | site | the site-specific rule set (bed names, codes, zone policy); section and component name `site` | decided |
| the plan's static choice for waveform OBX-5 with OBX-2 = NA | (rule) float32 always | the majority of values are float32 and one output column cannot mix data types | decided |
| extras_table (Batch method) | segment_field_table | returns the selected (segment, field) raw-text entries of the `extras` column as one row per set_id and one column per field | decided |

## Names proposed in docs/API_REVIEW.md (not yet decided)
See the naming table of docs/API_REVIEW.md (parse_double, for_each_number_f64, decode_numbers_f64, decode_floats, the scan modes,
extras_table, the runner process_* functions and others). Entries move into the Terms table when the owner approves them.
