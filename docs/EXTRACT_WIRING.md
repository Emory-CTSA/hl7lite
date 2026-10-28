# Extract wiring (P6b; REQ-055, REQ-064, REQ-066, ISS-084, DES-041)

## Survey: the extract flow today (before this step)
- C++ has no message -> batch converter. `RecordBatch` is filled only by `fixtures.cpp` and tests; the Python package (`hl7lite/`) does the
  real extraction (not touched). The C++ "extract" is the bench runner task (`bench/runners/hl7core/hl7core_runner.cpp`, `process()`):
  `parse()`, then per OBX `OBX.2 == NM|NA` -> `decode_numbers(float*)` summed; PID/PV1/OBR fields only summed by size.
- Numbers: OBX.5 NM and NA (waveform samples) are decoded by the same bulk call; the type test is a string compare, not the router.
- Timestamps: `TimeParser` / `decode_times` (time.hpp) are called only by profile recipes/hooks (`Resolver::resolve`, text outputs) and tests.
- MSH.9 partition key: `Resolver::kind_for(msg)` evaluates dispatch rules on the MSH.9 text; nothing is decoded into a code column.
- Router users before this step: `Resolver::plan_for/engine_for` (value_rules, then OBX.2, then table), `digit_stats_mode` (`obx5_plan`,
  `engine_plan`), profile loader (`value_rules` plan names; a target without a column is a load error, `profile.cpp`).
- Counters: `BatchReport::add_values` existed but nothing in the library called it; callers did.

## Wiring (opt-in; `core/include/hl7core/extract.hpp`, `core/src/extract.cpp`)
- `PlanExtractor(EngineContext)`: `begin(msg)` selects the version table once per message (MSH-12 text compared with the previous
  message's); `plan(msg, seg, field)` = OBX.5 by OBX.2 (`obx5(type)`) else `engine_plan`; both cached per version in small direct-mapped
  tables so the perfect-hash modulos run once per distinct type/segment. A `Resolver::plan_for` plan (value_rules) goes to `put` unchanged.
- `put(plan, field, msg, batch, col, ncols, record, pos, report)`: slices by the plan (`slice_field`, message separators, escape
  fallback), decodes each entry with its own engine (`engine_ops`; dt/tod keep precision and zone), appends with the typed appenders
  (`append_f32/f64/i16/i32/u16/dt/tod/cmp`, `list_push_f32`), and feeds `BatchReport::add_values` (rounded, too_wide + first position, bad).
- parse(), tokenizer and index never include it. The runner has `--router` (own function `process_router`); router off is the old code.
- Value rules: a rule names a whole plan (`nm_f64`, `cq_f32`, ...); the caller passes `Resolver::plan_for(...)` to `put`.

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
- What goes to text: an entry whose target group is missing or mismatched, or whose target has no decoder here (`date32`, `b64`; `code`/`tristate`
  when the field has no dictionary); a token the engine rejects (`bad` is still counted, `undecoded` is not); further repetitions of a scalar
  target; parts of a planned field the plan names no entry for (CQ units, SN separator, TS.2, ...); every field with no plan (ST/TX/FT/CWE,
  names, ids, Z-segments, segments outside the kinds), whole. Escapes are stored raw (not unescaped). Empty fields store nothing.
- `BatchReport::undecoded` counts the values appended to extras (decoded-in-full and rejected tokens excluded).
- `store_message`: walks every segment and non-empty field once (MSH-1 and MSH-2 included). The first non-empty occurrence of a bound field
  with a plan goes through `put()` into its binding; any other field (unbound, no plan, a repeat of a used binding) is one whole extra. Bindings
  with no occurrence get null (empty list). It closes the extras list; the caller fills its other columns and ends the row. One binding is
  one value per row: a message with several OBX needs a row per OBX (see `store_rows`), or the later ones go whole to extras.
- `store_rows(msg, batch, binding, row_tag, report, record, fill)`: per-segment row mode, one row per occurrence of `row_tag` (e.g. OBX); the
  function ends each row (`end_row`), `fill(row, segment_index)` is called just before it for the caller's other columns. Items bound to
  `row_tag` are filled from that row's segment (typed value; its undecoded parts go to that row's extras). Items of other segments are
  message-level: their typed value is repeated in every row; the extras of the other segments (and unbound fields) are stored once, in the
  first row. No `row_tag` segment: one row. Counters count each value once (repeats are not recounted). Default `store_message` is unchanged.
  Segments after an OBX (NTE, ...) are not attached to that OBX's row; they sit in row 0.
- Invalid-UTF-8 segment names: the extras `segment` child stays a UTF-8-validated string column (no schema/digest change), so each byte of a
  name that starts no valid UTF-8 sequence is stored as `\xNN` (uppercase hex) and `BatchReport::escaped_names` counts the segment (per store
  call; row mode may count a segment once per call). A literal backslash is not escaped, so a valid name spelling `\xFF` is indistinguishable.
- Money (PV1-47 etc., `nm_dec`, target dec; ISS-098, docs/BATCH_TARGETS.md): typed when the binding has an (int64, int8) nullable group;
  more than 18 digits are rounded, counted `too_wide`, and the exact text is also an extra. With any other column it is stored as text.
  int64 (`nm_i64`) through a value rule is exact. NM(20) quantities keep `nm_f64` (double). No column is added to any kind.
- SN (`sn_cmp`): a cmp group (u8, f32, f32) takes SN.1/2/4; with only a float32 column, SN.2 fills it, the comparator and SN.4 are text.
- CQ -> CQ.1 as float32 (units are text). TS -> TS.1 (`ts_c1`) into the dt group (UTC ns, digits given, zone applied; no zone = profile zone).
- Scalar groups must be nullable (missing/bad -> null).
- The runner's `process_router` keeps summing only (no batch, no extras).
- `too_wide`: stored as the nearest float, counted, `BatchReport::error` set with record index and field offset (REQ-066).
- Shipped kinds (numeric_sample.value, waveform_segment.samples) already fit `nm_f32`/`na_f32`; dt/tod/code/cmp columns are added to a kind
  only when a kind needs them. See ISS-099 below for code/tri-state, the MSH.9 key and the dictionaries.

## Code, tri-state, MSH.9 key, dictionaries (ISS-099, REQ-055)
- `code` / `tristate` plans decode now: the dictionary is the field's closed table (`code_table_for_field(version, segment, field)`; `put` takes it
  as an optional last argument, `store_*` derives it; else `EngineContext::code`). No table = no decoder = text. Code group = (uint8 or uint16
  index, nullable string raw): index 1 = token not in the table, raw kept in the string column; a table of 255+ codes needs a uint16 index
  column (a uint8 one makes the field text). Tri-state = one nullable uint8 (0 N, 1 Y, 2 unknown); a token outside {N, Y} is 2 and its exact
  text is also an extra. One engine (hash) per generated table is cached in the extractor.
- `StoreBinding::Item::kind` (default 0 = plan binding): `partition_key` (MSH-9: 4 columns = code group for MSH-9.1 (0076) + code group for
  MSH-9.2 (0003); 9.3.. are text extras; a repeated MSH-9 leaves the group null and the field whole in extras); `dict_obx3/obx6/msh3/msh4`
  (one nullable uint16 column = per-extractor TextDictionary index of the whole field text; 0 absent/null, 1 full -> text, 2+ position).
- Dictionaries are a profile option **OFF by default** (`set_dictionaries({obx3, obx6, msh3, msh4})`); off, the field is whole text in extras and
  the item's columns are null. They persist across messages until `clear_dictionaries()` (one per batch/file); `dictionary(kind).text(i)` gives
  the text back. dec, code and tri-state groups reach the C ABI / Python extractor through its generic (segment, field, col, ncols) bindings; the item kinds (partition key, dictionaries, DictOptions) are not in the ABI yet (follow-up in the overnight log).

## Gate (M): not measured (machine was not quiet). Needs a quiet machine pinned to core 5.
Run `--task extract` per synthetic class with and without `--router`, against the build of the commit before P6b; checksums
(`--checksum`, with and without `--router`) were identical on all six classes.
