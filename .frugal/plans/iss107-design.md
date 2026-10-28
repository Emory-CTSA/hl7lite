# ISS-107 / REQ-068 design: hl7core produces the Python extractor's kinds and columns

Trace: OBJ/CAP-001 > REQ-068 (accepted) > ISS-093 (accepted, implements) > ISS-107 (accepted, part_of REQ-068,
depends_on ISS-093). Related: REQ-018 (no site literal in core), REQ-021 (Emory profile parity), R-04, R-21, R-22,
ISS-021/022/023/024 (bed quirks; not decided here).

## Oracle and scope

The oracle is the legacy Python per message, exactly as `read_hl7_file` uses it:
`hl7_data_factory(HierarchicalMessage(*tokenize_hl7_message(msg)))`, then `.to_row_dicts()` (time_as_epoch=False) and
`.get_pid_loc_mapping()`. Any exception anywhere in that chain = "message error". hl7core parity means, per message:
both error, or neither errors and the row dicts are equal key by key (NaT == NaT, NaN == NaN, np.datetime64 equal).

hl7core does NOT reproduce the schema kinds here (numeric_sample etc. lack `src`, `msg_type`, the alarm channel columns,
and give `profile` another meaning; adding schema columns changes digests/DDL = owner decision, see "Open"). Instead a
**legacy row layout** (C++ `legacy_rows.hpp`, not the generated schema) holds exactly the Python columns, typed. The
schema-kind mapping stays a later step.

Kinds (profile `kind_for` names): `adt` (HL7ADTData), `vitals` (HL7VitalsData), `alarm` (HL7AlarmData),
`waveform` (HL7WaveformData). `unknown` / no dispatch = Python ValueError (message skipped).

## Columns per kind (Python name -> legacy batch column / type; source)

Common to all kinds (HL7Data._to_row_dicts, for_serialization=False):

| Python | column / type | source (Python index -> HL7) |
|---|---|---|
| msh_time | msh_time / timestamp_ns, nullable (null = NaT) | msh[6] = MSH-7, DATETIME, parse_time (c_parse_time) |
| profile | profile / string | msh[20][0] = first char or first component of MSH-21; '' when MSH-21 absent |
| hl7_type | hl7_type / string nullable (raw MSH-9 text) | msh[8] STR_OR_LIST; Python side re-shapes raw text to str/list with the tokenizer's own shaping |
| control_id | control_id / string nullable | MSH-10 STR |
| deployment | deployment / string nullable | MSH-11 STR |
| hospital, bed_unit, bed_id | same / string | PV1-3 -> Emory profile recipe `pv1_3` (outputs hospital, unit, bed) = extract_bed_id |
| pid | pid / string | PID-3 -> recipe `pid_3` (mrn) |
| visit_id | visit_id / string nullable | PID-18 -> recipe `pid_18` (visit); '' -> PV1-19 STR fallback |
| first_name, last_name | same / string | PID-5 -> recipe `pid_5` |
| middle_initial | middle_initial / string | always '' |

ORU kinds (vitals, alarm: HL7ORUData._to_row_dicts; one row per OBR x distinct OBX.3 name, see below):

| Python | column / type | source |
|---|---|---|
| src | src / string nullable | OBR-21 STR |
| msg_type | msg_type / string | OBR-4 component 2 (must be one of the signal types, else Python AttributeError) |
| start_t, end_t | same / timestamp_ns nullable | OBR-7, OBR-8 DATETIME (parsed only when a row is emitted) |
| channel | channel / string | OBX-3 -> recipe `obx_3` name; '' rows skipped |
| channel_id | channel_id / string | OBX-4 + ':' + OBX-21 (STR each) |
| channel_type | channel_type / string | channel_to_type[channel], default `other` (option, see below) |
| obx_start_t | obx_start_t / timestamp_ns nullable | OBX-14 DATETIME |
| values | values / list<string>; values_nested / uint8 | OBX-5 raw tokens: '^'-split, or [raw]; nested (`~`/`&`) -> [raw] + flag, Python re-shapes |
| value_type | value_type / string nullable | OBX-2 STR |
| UoM | uom / string | OBX-6 -> recipe `obx_6` |
| ref_range | ref_range / string nullable | OBX-7 STR |
| pd_samp_ms | pd_samp_ms / string nullable (null = NaN) | always NaN for ORU |
| nsamp | nsamp / int32 | 1 |

Waveform (HL7WaveformData._to_row_dicts; one row per OBR): same columns as ORU; channel/channel_id/values/
value_type/uom/ref_range/obx_start_t from the LAST distinct-name OBX with OBX-2 `NA` (defaults '' / [] / NaT);
`pd_samp_ms` = OBX-5 raw of the last distinct-name non-NA OBX whose name contains the sample-period marker
(`TIME_PD_SAMP`), NaN if absent or ''; `nsamp` = number of top-level OBX-5 tokens (1 for a plain string, 0 when no NA
OBX); `channel_type` default `other_waveform`.

`get_pid_loc_mapping` (pat_infos): header hospital/bed/pid/visit/names + msh_time epoch; vitals add a second entry from
OBX patient codes (`extract_pid_from_obx`, vendor table by OBR-21[:9]) - slice 6.

## Python semantics the builder must reproduce (from hl7_tokenizer / hl7_datatypes / hl7_ds)

- Tokenizer uses the DEFAULT separators always (the MSH-2 locals are never used). Builder: message with non-default
  MSH-2 -> error `separators` (Python mis-parses; corpus: 0 of 47008).
- Field shape (`_segment_to_fields`): `^~\&` literal stays a string; with `~` or `&` -> nested repetitions/subcomponents;
  else `^` -> list of strings; else string. STR fields: list of strings -> '^'.join; nested with a list first -> None;
  nested with a string first and a list later -> TypeError (error). DATETIME: '' -> NaT, list with a string first ->
  ValueError (error), list first -> None -> NaT. Missing field -> the type's missing value.
- HierarchicalMessage: needs MSH, PID, PV1 (else ValueError, uncaught by read_hl7_file); the LAST MSH/PID/PV1 win;
  OBX before any OBR -> IndexError. Builder: error; more than one MSH -> error (divergence: Python merges).
- Dispatch (`hl7_data_factory`): MSH-9 `[0]` (first char of a plain string!) == ORU -> OBR-4 `[0]` of the first OBR;
  == ADT -> adt. The profile dispatch reads c1, so the builder additionally requires: MSH-9 has a component, c1 == ORU
  for the OBR kinds; OBR-4 has a component.
- Signal: every OBR's OBR-4[1] must be a signal type (else attributes never set -> AttributeError). OBX-3 must be a list
  of 2 or 3 tokens (a plain string or >3 -> ValueError; the profile accepts 1 -> builder rejects 1 component). OBX-6 per
  `obx_6`; OBX-5 must exist (index 5). Attributes are a dict by name: first-insertion order, last value wins (R-22).
- Vitals: `extract_pid_from_obx` over the first OBR's OBX raises KeyError for an absent or empty OBX-5 (R-04) -> error.
- Times: c_parse_time needs >= 14 chars; offset taken as is (fix_time snaps only -0359/-0401/-0459/-0501); no offset ->
  America/New_York via mktime. hl7core: TimeParser with the Emory profile (zone America/New_York, snap 1) plus a
  >= 14-char check.
- `profile` (MSH-21): absent -> ''; '' -> IndexError (error); plain -> first code point; list -> first component;
  nested -> TypeError/None (builder: error).

## What exists in C++ vs what is missing

Exists: `parse()`/Message (field access, MSH numbering), Emory profile (`profiles/site/emory.profile.json`) with
`pv1_3` (= extract_bed_id incl. `_canonicalize_location_id`), `pid_3`, `pid_5`, `pid_18`, `obx_3`, `obx_6`, `dispatch`
(`kind_for`), vendors (`vendor_for`, R-21 fixes), `TimeParser` (zone, snap), RecordBatch (string, timestamp, list<string>),
C ABI + pybind batch views.
Missing (this work): legacy row layout + builder (shape emulation, dispatch guards, OBR/OBX assembly, dedup, waveform
selection), hl7lite options (signal types, channel_to_type, defaults, sample-period marker: passed by the caller so no
site/vendor literal enters core, REQ-018; Python passes `hl7_waveform.channel_to_type`), C ABI 4
(`hl7c_rows_*`, `hl7c_extract_message`), Python `hl7core.Rows`, hl7lite mapping to row dicts, pat_infos.

## Slices (each lands and tests alone)

1. C++ `LegacyRowBuilder` (core/include/hl7core/legacy_rows.hpp, core/src/legacy_rows.cpp): header columns + adt
   kind; C ABI 4 (`hl7c_rows_create/free/add_option/batch_create/kind_name`, `hl7c_extract_message`); Python
   `hl7core.Rows`; hl7lite `hl7_core_path.extract_rows_core` -> row dicts. Tests: Catch2 structural test (errors,
   layout); Python parity `tests/unit/test_core_rows.py` ADT on tests/fixtures + bench/corpus adt/mixed slices vs oracle.
2. ORU rows (vitals, alarm): OBR/OBX assembly, dedup, channel_type, R-04 guard. Parity: vitals/alarm/lab/mixed slices.
3. Waveform rows: NA selection, sample period, nsamp. Parity: waveform + mixed slices.
4. hl7lite switch: `read_hl7_file` / `convert_msg_to_json` rows via hl7core behind HL7LITE_ENGINE (python path =
   oracle). Parity: read_hl7_file outputs (data list) equal on fixtures/corpus slices, both engines.
5. Full-corpus parity (slow-marked) with a listed, counted difference set.
6. pat_infos (`get_pid_loc_mapping`) incl. vitals OBX patient codes. Divergence: R-21 vendor fixes (approved) change
   vitals second entry for GE CARESCAPE / Philips IIC sources; parity test lists them.

Status (as landed; order adjusted so each step is file-separable): A builder + Catch2 (all four kinds), B ABI 4 + binding
+ `CoreRows` + oracle parity (fixtures, corpus slices, full corpus slow), C pat_infos (vendor codes; R-21 cases listed
in the test), D `read_hl7_file(engine=)` switch + engine parity. Open: schema-kind mapping, typed values, convert_msg_to_json,
D8 policy, throughput gate (vitals 2602 msgs 4.33 s Python vs 0.41 s hl7core+mapping; waveform 0.26 s vs 0.24 s).

## Divergence notes (reproduced as errors or listed; nothing decided here)

- D1 ISS-022 (GE Unity name codes swapped) / ISS-023 (PACU beds) / ISS-021 / ISS-024: profile reproduces Python; untouched.
- D2 R-21 vendor lookup fixes (decided in docs/PROFILES.md) affect only pat_infos of vitals (slice 6), not rows.
- D3 Times: off-grid offsets other than the four fix_time values (Python uses them, hl7core `bad_offset`), ambiguous or
  nonexistent local times without offset (mktime picks, hl7core errors), > 9 fraction digits (Python mis-scales),
  `-05`-style short offsets (Python ignores them). hl7core gives a message error.
- D4 Shapes: `~`/`&` in PID-3/5/18, PV1-3, OBX-3/6, OBR-4: builder error (Python gives shape-dependent values).
- D5 Non-default separators, more than one MSH: builder error.
- D6 R-22 (repeated OBX name collapsed) and R-04 (empty OBX-5 in vitals raises) are reproduced, not fixed.
- D7 The legacy layout keeps values as strings (Python never converts OBX-5 here); typed float32 values/samples are a
  follow-up column, not part of parity.
- D8 Uncaught Python exceptions (IndexError, KeyError, AttributeError, TypeError) abort read_hl7_file for the whole file;
  hl7core reports a per-message error code instead. Callers of the hl7core path keep going.

## Open (owner)

- Schema kinds vs legacy layout: whether numeric_sample/alarm/waveform_segment get `src`, `msg_type`, alarm channel
  columns (schema digest/DDL change), and whether `profile` (MSH-21 first char) keeps its legacy meaning.
- Whether the hl7core path should keep going where read_hl7_file aborts the file (D8).
