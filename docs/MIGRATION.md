# Migrating from hl7lite to hl7core

hl7lite (the pure-Python package with `hl7lite/`, `io_utils/`, `emory/`) left `main` in ISS-129. Its successor is the
`hl7core` Python package (`pip install bindings/python`; C++ core, numpy views, no pandas dependency). There is no
`hl7lite` package or shim in the hl7core wheel (owner decision 2026-11-17, ISS-010).

- **Unchanged behaviour**: pin hl7lite v0.2.0, the git tag `hl7lite-v0.2.0` (`tools/hl7lite_ref.sh 0.2.0` checks it out).
- **Behaviour differences** (rejected vs kept messages, times, null handling, rows): `docs/HL7LITE_HL7CORE_DIVERGENCES.md`,
  one row per difference with the owner's decision.
- **Full API and column reference**: `docs/HL7CORE_PY.md` (sections 2 and 3).

Below, `import hl7core as hc`; `prof = hc.load_site("profiles/sites/emory.profile.json")`. The site replaces
`emory/bed_location_mappings.json`, `hl7_waveform.channel_to_type` and the hard-coded OBR-4 dispatch.

## Renames inside hl7core (ISS-361, ISS-362; no alias)

For code written against an earlier hl7core Python API (`docs/GLOSSARY.md`):

| old | new |
|---|---|
| `Profile` | `Site` |
| `ProfileError` | `SiteError` |
| `load_profile` | `load_site` |
| `hl7core.profile` (module) | `hl7core.site` |
| `Session.profile`, `Outputs.profile` | `Session.site`, `Outputs.site` |
| `Session(prof=...)` keyword | `Session(site=...)` |
| `Extractor` | `ParsePlanExtractor` |
| `ParsePlanExtractor(profile_json=...)` keyword | `ParsePlanExtractor(site_json=...)` |
| `hc.format_time(..., zone="profile")` | `zone="site"` |
| `_core.profile_load`, `_core.profile_error_names` | `_core.site_load`, `_core.site_error_names` |

## Profile regexes (ISS-392; C++ headers only, the C ABI and Python are unchanged)

Profile regexes run on the library's own linear-time matcher instead of `std::regex`; results are the same on every pattern
it accepts. A profile can now fail to load with `bad_regex` where it loaded before, if a pattern uses a form outside the
grammar (docs/PROFILES.md, Regular expressions): e.g. `\0`, `[[:alpha:]]`, a bare `]` or `}`, `a**`, counts over 1000, or
`*`/`+`/`{n,}` on a body that can match empty (`(a*)*`). None of the shipped profiles does.

C++ code that includes `hl7core/parse/sites/site.hpp` or `recipe.hpp`:

| old | new |
|---|---|
| `Matcher::re`, `Step::re` (`std::regex`) | `Matcher::rx`, `Step::rx`: index into `Site::regexes` (opaque compiled patterns); match through `Resolver` |
| `<regex>` (and `<map>`, `<locale>`) included through these headers | include them yourself |

## Calls

| hl7lite call (module) | hl7core call | note |
|---|---|---|
| `read_hl7_file(file, history_fn, current_fn)` (hl7_io) | `hc.Session` (one per file and thread), `hc.Session.add_list` with the file's messages (split by your file reader), then `hc.Session.take` | returns `Outputs`: bed kinds, `adt_events`, `visit_to_bed`, `message_error`, `message_unrouted`; no history/current parquet, no stays |
| `hl7_data_factory(HierarchicalMessage(...), stream)` (hl7_ds) | `hc.parse_message` (prof, text, stream) | a rejected or unknown message is a value (`hc.MessageRecords` `.error`, `.kind`), not `ValueError`; `strict=True` raises `hc.MessageError` |
| `.to_row_dicts(time_as_epoch)` | `hc.MessageRecords.to_row_dicts` (`time="ns"`, `"datetime64"` or `"iso"`) | bed rows carry no patient columns (see Columns) |
| `.to_row_json`, `convert_msg_to_json(msg)` (hl7_io) | `json.dumps(hc.parse_message(prof, msg).to_row_dicts(time="ns"))` | |
| `.get_pid_loc_mapping()` | `hc.MessageRecords.visit_to_bed` (ABI 9; `patient_to_bed` before) | one row per change of the visit-to-bed mapping (start, move, end, merge, inferred end); a closing row carries its stay's `start_time_ns` |
| `update_patient_info(history, current, ids)` (hl7_io) | none | visit-to-bed stays are the caller's join of `visit_to_bed` with the bed rows (`docs/HL7CORE_PY.md` section 4) |
| `TimeStream` (hl7_time) | `hc.Session` (its DST fold stream); `hc.Session.reset_stream` for a new file | |
| `parse_time`, `c_parse_time` (hl7_datatypes, parse_time_tz) | none | times arrive as int64 UTC epoch ns columns (`*_ns`); `hc.format_time` formats them |
| `extract_bed_id` (hl7_extractor_common) | none | `hospital`, `bed_unit`, `bed_id` columns of every bed record (profile recipe `pv1_3`) |
| `missing_values` (hl7_datatypes) | `hc.Records.validity` | null is a validity mask, not a sentinel; `hc.Records.column` gives `hc.INT64_MIN` for a null time |
| rows -> `pd.DataFrame` | `hc.Records.to_pandas`, `hc.Records.to_arrow`, `hc.Outputs.to_arrow`, `hc.Session.take_arrow` | pandas / pyarrow when importable |
| `write_hl7data_parquet`, `hl7_to_parquet_bed`, `hl7_to_parquet_direct`, `load_*parquet*` (io_utils.parquet_io) | none | write `hc.Records.to_arrow` tables with `pyarrow.parquet` |
| `tokenize_hl7_message`, `HierarchicalMessage` (hl7_tokenizer, hl7_ds) | none | no token lists |
| `read_hl7_file_for_segment` (hl7_io), `get_file_list` (emory.fs_utils) | none | |
| `hl7_core_path`, `HL7LITE_ENGINE` | `hc.Session` | |

Many messages per call: `hc.Session.add_many`, `hc.Session.add_list`; counts: `hc.Session.report`. Per-message problems
are values (`hc.Outcome`, `hc.Report`) and at most one `hc.Hl7CoreWarning` per call, never exceptions.

## ABI 8 (Python)

Python changes at ABI 8 (`docs/HL7CORE_PY.md` section 2). C users: the C changes are in `docs/ABI_CHANGES.md` "## ABI 8".

| before ABI 8 | ABI 8 | note |
|---|---|---|
| `Session.add_buffer`, `_core.split_buffer`, `_core.split_names` | `hl7core_testing.split_buffer`, `hl7core_testing.add_buffer` | buffer splitting left the library; C: `hl7io_split_buffer` (`hl7core/io/split.h`, not installed) |
| `ParsePlanExtractor.set_extras(col)` (int only) | `set_extras(None)` | no extras column (`HL7C_NO_EXTRAS`); every batch column must be covered by an item (else `ValueError`); undecoded parts are counted, not stored |
| none | `hc.Message(data, *, escape_scan=True)` | one parsed message: `len`, `segment_name`, `segment_names`, `find_segment`, `field_count`, `get`, `span`, `parse` (re-parse on the same handle) |
| none | `hc.MessageError(code)` | raised by `Message` on an unparsable message; `code`: `empty`, `not_msh`, `msh_too_short`, `bad_separators`, `too_large` |
| none | `hc.Validator().validate(message, max_issues=0)` -> `hc.ValidationReport` | `errors`, `warnings`, `truncated`, `counts` (`{code name: n}`), `issues` as `(segment, field, code_name, offset)`; `max_issues` reserves that many slots |

## Columns

hl7lite v0.2.0 row column -> hl7core column. Same name and meaning: `control_id`, `hospital`, `bed_unit`, `bed_id`, `src`,
`channel`, `channel_type`, `value_type`, `ref_range`.

| hl7lite | hl7core |
|---|---|
| `msh_time` | `msg_time_ns` (+ `msg_tz_offset_min`) |
| `start_t`, `end_t` | `obr_start_ns`, `obr_end_ns` |
| `obx_start_t` | `obx_time_ns` |
| `deployment` | `processing_id` |
| `profile` (MSH-21 first character) | `msg_profile` (MSH-21 whole); the site name is `Outputs.site` |
| `hl7_type` (shaped str or list) | `hl7_type` (raw text) |
| `msg_type` (OBR-4 c2) | `service` (OBR-4 whole) + `service_code` (c1) |
| `channel_id` | `obx_subid`, `obx_instance_id` |
| `UoM` | `unit` |
| `values` | numeric: `value` (+ `value_text`); alarm: `value_text`; waveform: `samples` (+ `samples_text`) |
| `pd_samp_ms` | waveform `sample_period_ms` |
| `pid`, `visit_id`, `first_name`, `last_name`, `middle_initial` (`pat_fn`, `pat_ln` in `read_hl7_file`) | moved to `visit_to_bed`: `patient_id`, `visit_id`, `given_name`, `family_name`, `middle_initial`. `visit_id` follows the site's `options.visit_id_sources` (default PV1-19, then PID-18; hl7lite: PID-18, then PV1-19: set `["PID-18", "PV1-19"]` for its rule; DV-15) |
| `pat_infos` `start_t` / `end_t` | `visit_to_bed` `time_ns` of the start or move row; the end is the stay's closing row (change 2 or 4), whose `start_time_ns` repeats the start |
| `nsamp`, `values_nested`, `seg_id`, `dir`, `file` | dropped (`nsamp` = `len(samples)`; position: `source_offset`, `source_length`) |

New columns and the full schema: `docs/HL7CORE_PY.md` section 3.
