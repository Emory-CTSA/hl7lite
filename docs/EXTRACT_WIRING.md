# Extract wiring (P6b; REQ-055, REQ-064, REQ-066, ISS-084, DES-041)

## Scope
- `parse()`, the tokenizer and the index never decode numbers; extraction is the opt-in `ParsePlanExtractor` below. The bench runner's `--router`
  task (`process_plan_routing`) sums only (no batch, no extras); router off is the pre-router code path. Other parse_plan_routing users: `Resolver::plan_for`
  (value_rules, then OBX.2, then table), `digit_stats_mode`, the site loader (a target without a column is a load error, `site.cpp`).
- Python: the `hl7lite.hl7_core_path` router was removed from main (Group C, ISS-129); use `hl7core.Session`. See "C ABI and Python" below.

## Wiring (opt-in; `core/parse/include/hl7core/parse/extract.hpp`, `core/parse/extract.cpp`)
- `ParsePlanExtractor(EngineContext)`: `begin(msg)` selects the version table once per message (MSH-12 text compared with the previous
  message's); `plan(msg, seg, field)` = OBX.5 by OBX.2 (`obx5(type)`) else `engine_parse_plan`; both cached per version in small direct-mapped
  tables so the perfect-hash modulos run once per distinct type/segment. A `Resolver::plan_for` parse_plan (value_rules) goes to `put` unchanged.
- `put(plan, field, msg, batch, col, ncols, record, pos, report)`: slices by the parse_plan (`slice_field`, message separators, escape
  fallback), decodes each entry with its own engine (`engine_ops`; dt/tod keep precision and zone), appends with the typed appenders
  (`append_f32/f64/i16/i32/u16/dt/tod/cmp`, `list_push_f32`), and feeds `BatchReport::add_values` (rounded, too_wide + first position, bad).
- `slice_field` dispatches by `ParsePlanRef` shape (`parse_plan_shape`: C1 / stream-only / mixed / A, plus `maxc`, set at table build; ISS-085, DES-038);
  an empty field yields no record. Measurements: docs/SIMD_BASELINE.md "P7 slicer dispatch".
- Value rules: a rule names a whole parse_plan (`nm_f64`, `cq_f32`, ...); the caller passes `Resolver::plan_for(...)` to `put`.

## Behavior when the plan has no place to go (P6c, user rule: everything is stored; undecoded as text, decoded in its typed form)
- A binding is `ncols` consecutive batch columns; plan entries take column groups in order, each group must match `target_columns()` types.
- Opt-in: pass an `ExtraCtx{extras column, segment, set_id, field}` to `put()`, or call `store_message(msg, batch, binding)`. Without it
  `put()` keeps the P6b behavior (undecoded values only counted, nothing stored). parse(), tokenizer and index never call either.
- Undecoded values are appended to the batch's `extras` column (no new column, no schema/digest change) as
  `{segment, set_id, field, repetition, component, subcomponent, raw}` with the raw slice text, byte-identical. Decoded values are not duplicated.
  Positions: field = 1-based HL7 field number (MSH-aware; MSH-1 is the separator); set_id = 1-based occurrence of the segment name in the
  message; repetition, component and subcomponent are 0-BASED (`~` index, `^` index, `&` index). -1 means "the whole": subcomponent -1 = the
  whole component, component -1 = the whole field, repetition -1 = the field spans all repetitions. A whole field is (-1, -1, -1); the second
  repetition of CQ.2 is (1, 1, -1); CQ.2's first subcomponent in the first repetition is (0, 1, 0).
- What goes to text: an entry whose target group is missing or mismatched, or whose target has no decoder here (`date32`, `b64`: target names only, no engine; `code`/`tristate`
  when the field has no dictionary); a token the engine rejects (`bad` is still counted, `undecoded` is not); further repetitions of a scalar
  target; parts of a planned field the plan names no entry for (CQ units, SN separator, TS.2, ...); every field with no parse_plan (ST/TX/FT/CWE,
  names, ids, Z-segments, segments outside the kinds), whole. Escapes are stored raw (not unescaped). Empty fields store nothing.
- `BatchReport::undecoded` counts the values appended to extras (decoded-in-full and rejected tokens excluded).
- `store_message`: walks every segment and non-empty field once (MSH-1 and MSH-2 included). The first non-empty occurrence of a bound field
  with a plan goes through `put()` into its binding; any other field (unbound, no plan, a repeat of a used binding) is one whole extra. Bindings
  with no occurrence get null (empty list). It closes the extras list; the caller fills its other columns and ends the row. One binding is
  one value per row: a message with several OBX needs a row per OBX (see `store_rows`), or the later ones go whole to extras.
- `store_rows(msg, batch, binding, row_tag, report, record, fill)`: per-segment row mode, one row per occurrence of `row_tag` (e.g. OBX); the
  function ends each row (`end_row`), `fill(row, segment_index)` is called just before it for the caller's other columns. Items bound to
  `row_tag` are filled from that row's segment (typed value; its undecoded parts go to that row's extras). Items of the row's parent
  segment (ISS-440, HL7 grouping: OBR for OBX rows; C ABI and Python store with a row segment alike) are parent-level: each row takes
  them from its nearest preceding OBR (decoded once per OBR, repeated for its rows; a row before any OBR gets null). Items of other
  segments are message-level: their typed value is repeated in every row; the extras of the other segments (and unbound fields) are
  stored once, in the first row. No `row_tag` segment: one row (its parent: the first OBR). Counters count each value once (repeats are not recounted). Default `store_message` is unchanged.
  Child segments (ISS-442, HL7 grouping: the NTE segments right after an OBX; C ABI and Python store with a row segment alike) belong to
  that OBX's row: their unbound fields and undecoded parts go to that row's extras, and an NTE item of default scope is row-level (the
  row's first NTE fills it; a later NTE's field goes whole to that row's extras). Other segments after an OBX are not attached to it.
  Where an NTE goes (ISS-459; the rule follows the segment just before the NTE run):

  | NTE right after | belongs to | NTE item of default scope | NTE item of scope `parent` | its unbound fields / undecoded parts |
  |---|---|---|---|---|
  | a row segment (OBX) | that row | row level: the row's first NTE | not filled | that row's extras |
  | the row's parent (OBR) with rows | that parent | not filled (kept whole) | the parent's first NTE | the parent's first row's extras |
  | anything else (PID, an OBR with no OBX, ...) | the message | not filled (kept whole) | not filled | row 0's extras |

  The parent rule applies with an extras column or an NTE item of scope `parent`; the OBR's own unbound fields stay in row 0's extras.
  An NTE item of scope `message` takes the message's first NTE wherever it is. The explicit row list (`store_rows(..., rows)`, Session)
  has no children. Session's numeric_sample `notes` column holds the row OBX's NTE-3 texts (docs/HL7CORE_PY.md 3.3).
- An item of scope `message` bound to the row tag (e.g. OBX-14 with OBX rows, ISS-466) takes the first row segment's field, repeated in
  every row; the later rows' field goes whole to their extras.
- Row metadata (ISS-275; C ABI and Python ISS-283): items of kind row_ordinal, row_segment, record_offset, record_length (ncols 1) get
  the `RowMeta` of the store call on every row, in store_message and store_rows alike: row_ordinal = `RowMeta::ordinal` + the row's index
  (int32), row_segment = the row's segment index or -1 (int32), record_offset = `RowMeta::offset` (int64 column in the C ABI),
  record_length = `RowMeta::length` (int32). C ABI: `HL7C_ITEM_ROW_ORDINAL` 8 .. `HL7C_ITEM_RECORD_LENGTH` 11 with
  `hl7c_parse_plan_extractor_bind_kind`, values from `hl7c_parse_plan_extractor_store(e, b, msg, len, row_segment, source_offset)` (ordinal from 0, offset =
  source_offset, length = len; len > INT32_MAX with record_length bound: `HL7C_E_RANGE` position 3); a wrong column type is
  `HL7C_E_BINDING` at the column. Python: `bind_kind("row_ordinal", col)` etc., `store_message(..., source_offset=)` /
  `store_rows(..., source_offset=)`. Session's seq, obx_seg, source_offset, source_length are these kinds (Session clamps a length above
  INT32_MAX to INT32_MAX and counts it `numbers.too_wide`, ISS-284).
- Invalid-UTF-8 segment names: the extras `segment` child stays a UTF-8-validated string column (no schema/digest change), so each byte of a
  name that starts no valid UTF-8 sequence is stored as `\xNN` (uppercase hex) and `BatchReport::escaped_names` counts the segment (per store
  call; row mode may count a segment once per call). A literal backslash is not escaped, so a valid name spelling `\xFF` is indistinguishable.
- Money (PV1-47 etc., `nm_dec`, target dec; ISS-098, docs/BATCH_TARGETS.md): typed when the binding has an (int64, int8) nullable group;
  more than 18 digits are rounded, counted `too_wide`, and the exact text is also an extra. With any other column it is stored as text.
  int64 (`nm_i64`) through a value rule is exact. NM(20) quantities keep `nm_f64` (double). No column is added to any kind.
- SN (`sn_cmp`): a cmp group (u8, f32, u8, f32) takes SN.1/2/3/4 (SN.3 a separator code, ISS-232); with only a float32 column, SN.2 fills
  it, the comparator, SN.3 and SN.4 are text.
- CQ -> CQ.1 as float32 (units are text). TS -> TS.1 (`ts_c1`) into the dt group (UTC ns, digits given, zone applied; no zone = site zone).
- Scalar groups must be nullable (missing/bad -> null).
- The runner's `process_plan_routing` keeps summing only (no batch, no extras).
- `too_wide`: stored as the nearest float, counted, `BatchReport::error` set with record index and field offset (REQ-066).
- Shipped kinds (numeric_sample.value, waveform_segment.samples) already fit `nm_f32`/`na_f32`; dt/tod/code/cmp columns are added to a kind
  only when a kind needs them. See ISS-099 below for code/tri-state, the MSH.9 key and the dictionaries.

## Code, tri-state, MSH.9 key, dictionaries (ISS-099, REQ-055)
- `code` / `tristate` plans decode now: the dictionary is the field's closed table (`code_table_for_field(version, segment, field)`; `put` takes it
  as an optional last argument, `store_*` derives it; else `EngineContext::code`). No table = no decoder = text. Code group = (uint8 or uint16
  index, nullable string raw): index 1 = token not in the table, raw kept in the string column; a table of 255+ codes needs a uint16 index
  column (a uint8 one makes the field text). Tri-state = one nullable uint8 (0 N, 1 Y, 2 unknown); a token outside {N, Y} is 2 and its exact
  text is also an extra. One engine (hash) per generated table is cached in the extractor.
- `StoreBinding::Item::kind` (default 0 = parse_plan binding): `partition_key` (MSH-9: 4 columns = code group for MSH-9.1 (0076) + code group for
  MSH-9.2 (0003); 9.3.. are text extras; a repeated MSH-9 leaves the group null and the field whole in extras); `dict_obx3/obx6/msh3/msh4`
  (one nullable uint16 column = per-extractor TextDictionary index of the whole field text; 0 absent/null, 1 full -> text, 2+ position).
- Dictionaries are a profile option **OFF by default** (`set_dictionaries({obx3, obx6, msh3, msh4})`); off, the field is whole text in extras and
  the item's columns are null. They persist across messages until `clear_dictionaries()` (one per batch/file); `dictionary(kind).text(i)` gives
  the text back. dec, code and tri-state groups reach the C ABI / Python extractor through its generic (segment, field, col, ncols) bindings; the item kinds are ABI 3 (ISS-108, below).

## C ABI and Python (ISS-092, ISS-093, ISS-094; REQ-067, REQ-068)
- `HL7C_ABI_VERSION` 3 (`hl7core_c.h`; 3 = ISS-108: `hl7c_extractor_bind_kind(kind, col, ncols)`, `set_dictionaries(flags)`, `clear_dictionaries`, `dictionary_text`; Python `ParsePlanExtractor.bind_kind/set_dictionaries/clear_dictionaries/dictionary_text`): `hl7c_extractor_create/free/bind(segment, field, col, ncols)/set_extras/store_message/store_rows/report/reset_report`,
  `hl7c_batch_create_columns`. The Python binding has `ParsePlanExtractor` and `new_batch`; the wheel checks the ABI version at import.
- ABI 7 (ISS-358, ISS-368): the C calls are `hl7c_parse_plan_extractor_*` (the list above under its ABI 3 names). The site extractor
  (`ParsePlanExtractor::open_site` / `store_outputs`, the engine of `Session`) is public in C and Python: `hl7c_parse_plan_extractor_open(site,
  outputs, n, &e)` names the outputs (site bed kinds, `adt_event`, `patient_to_bed`, `message_unrouted`, `message_error`; none: all in
  `hl7c_session_take` order), `_store_outputs(e, msg, len, source_offset, batches, &outcome)` appends one message to the caller's
  batches (one per output, each of its record; rejects and the outcome as `hl7c_session_add`), `_output_count`, `_output_name`,
  `_reset_stream`; `_counter` / `_reset_report` / `_set_debug_log` / `_free` are shared. An output left out is not emitted: a bed kind, `adt_event` or
  `patient_to_bed` named by no output is not derived (its rows and the rows of the messages that need it are not made), while a reject
  or unrouted row with no output is dropped but counted. A parse_plan-mode call on a site extractor, and the reverse, return `HL7C_E_ARG`.
  Python: `ParsePlanExtractor.open(site, outputs=None)`, `.outputs()`, `.store_outputs(message, batches, source_offset=0)`, `.reset_stream()`,
  `new_batch("<record>")` for an output batch; `report()` has the `Session.report` shape. docs/ABI_CHANGES.md.
- Removed from main (ISS-129; history and baselines via tags): `hl7lite.hl7_core_path` (`HL7LITE_ENGINE`, `extract_obx_numbers`, `CoreRows`).
- Legacy rows: REMOVED at ABI 6 (R3, ISS-208; docs/ABI_CHANGES.md); the text below describes ABI 4/5 for the history. (ABI 4; ISS-107, REQ-068; `hl7core/legacy_rows.hpp`, design `.frugal/plans/iss107-design.md`): `LegacyRowBuilder` gives the
  pure-Python `HL7*Data.to_row_dicts()` rows and `get_pid_loc_mapping()` entries from one message: kinds adt/vitals/alarm/waveform by the
  profile's `kind_for` plus the legacy MSH-9/OBR-4 shape guards, header via the recipes `pv1_3`/`pid_3`/`pid_5`/`pid_18` and the legacy time
  rules, OBR/OBX rows via `obx_3`/`obx_6` (attributes by name, R-22), waveform NA/sample-period selection, vendor OBX patient codes. Values are
  the legacy strings (no OBX-5 decoding). Where the legacy code raised, the message is an error code and stores nothing. Site content
  (signal types, channel_to_type, sample-period marker) is set by the caller (`hl7c_rows_option`), never in core (REQ-018). C ABI:
  `hl7c_rows_create/free/option/kind_name/error_name/batch_create`, `hl7c_extract_message` (one batch per kind + `HL7C_ROWS_PAT`); Python
  `hl7core.Rows` (deprecated, ISS-135: DeprecationWarning on construction; use `hl7core.Session`). The `hl7_io.read_hl7_file(engine=...)` switch is gone from main.
  Parity: `eval/tests/python/differential/test_core_rows.py` (fixtures, corpus slices, full corpus `-m slow`: 46987 messages, 183184 rows equal, 432 R-04 errors on
  both sides).
- Packaging: CMake install/export (`hl7core::hl7core`, `hl7core::hl7core_c`), opt-in clean-install ctest (docs/TESTING.md).

## Gate (M)
Quiet-machine numbers (2026-10-28, ISS-091, ISS-100) are in docs/SIMD_BASELINE.md "Quiet-machine remeasure": router on/off 0.949-1.0 against a 0.98
gate (vitals, lab, mixed, adt below it; later P7 dispatch run: on-router 1.01-1.04 against its previous build). Checksums were identical on all classes.

## Open
- Router off/on gate (0.98) not met on 4 of 6 classes in the last full quiet run; no run after P7 against the gate itself.
- REQ-068: legacy rows done (ISS-107); open: schema-kind mapping, typed OBX-5 values/samples, convert_msg_to_json, read_hl7_file error policy (D8), throughput.
- Online packaging path untested; a consumer must enable CXX; the plain sdist from `bindings/python` is incomplete (overnight log item 10).
