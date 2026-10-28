# hl7core Python binding (independent of hl7lite)

Status: H1 design draft (ISS-130), for owner review before any code. Trace: REQ-068 > ISS-130 (this doc), ISS-131 (H2,
C++), ISS-132 (H3, ABI 5 + Python), ISS-133 (H4, differential + `docs/HL7LITE_HL7CORE_DIVERGENCES.md`), ISS-135 (H6,
retire `hl7_core_path` / ABI 4 `Rows`), ISS-136 (leap second). Related: REQ-018 (no site literal in core), REQ-020 /
ISS-119 (time), REQ-021 (Emory profile parity), REQ-069 (ABI check). Plan: `.frugal/plans/rustling-forging-torvalds.md`
Part 3. Legacy columns and divergences D1-D8: `.frugal/plans/iss107-design.md`. Baseline interface: tag `hl7lite-v0.2.0`.

## 1. Goals and non-goals

Goals
- G1 Same shape of interface as hl7lite (message in -> typed records -> `to_row_dicts`; a file-level `read_hl7_file`
  for tests) but columnar first: numpy views over hl7core `RecordBatch`, row dicts only on request.
- G2 No hl7lite limitations: message kinds come from the profile (`dispatch` + `kinds`), so any ORU service type
  (not only OBR-4 `182777000`/`196616`/`69121`) and ADT are handled with no code change; no site literal in the binding.
- G3 Three kinds of data, never merged inside the binding: bed-centric batches (vitals/numeric, alarm, waveform and
  profile-defined kinds; bed identity, no patient columns), the patient-to-bed map, patient-centric batches (lab, orders,
  diagnoses: API slot reserved, delayed). ADT yields `adt_event` rows and map observations.
- G4 Times: profile zone and DST rules (docs/PROFILES.md: gap forward, fold first occurrence then stateful walk-back,
  `tz` required for site profiles); int64 UTC epoch ns in memory and output; strings only on explicit formatting.
- G5 Threading per docs/DESIGN.md: `Profile` shared and immutable; `Session` (message, resolver, time stream, builders,
  batches) per thread. The binding holds the GIL (open question Q27).
Non-goals
- Parquet writers, HL7 file reading, `convert_msg_to_json`, legacy parquet layouts: only in `hl7core.testing`.
- Bit-for-bit hl7lite output. Every difference is listed (section 7, then the divergence register) for the owner.
- Patient-centric kinds (lab/orders/diagnoses) beyond the reserved slot; persistence of the map (caller's job).
- Replacing ABI 4 `Rows` before the new interface is accepted (H6 deprecates it).

## 2. Python API

```python
import hl7core as hc

prof = hc.load_profile(path_or_json)          # str path, PathLike, JSON text or dict -> Profile (immutable, shareable)
prof.name; prof.zone; prof.kinds()             # [KindInfo(name, output, family)], family in bed|adt|patient
prof.recipe(name, text) -> dict[str, str]      # run one recipe (pv1_3, pid_3, ...); for tests of bed ids

s = hc.Session(prof, *, kinds=None, map=True, adt=True, keep_text=False)   # per thread; kinds=None -> all bed kinds
s.add(message: str | bytes) -> Outcome         # Outcome(kind: str, error: str | None, rows: int, control_id: str)
s.add_many(messages: Iterable[str | bytes]) -> Report
s.add_buffer(buf: bytes | str, *, split="auto") -> Report   # whole-file text; split in C++: blank line | MLLP | MSH
s.reset_stream()                               # new DST fold stream (a new file); a Session starts with none
out = s.take()                                 # Outputs; the Session starts new batches
s.report() -> Report; s.reset_report()

out.bed: dict[str, Batch]                      # by profile kind name: "vitals", "alarm", "waveform", site kinds
out.adt_events: Batch                          # adt_event
out.patient_bed_obs: Batch                     # map observations, one or two per message (section 3.6)
out.patient: dict[str, Batch]                  # reserved, always {} until patient-centric kinds land

hc.consolidate(obs: Batch, prior: Batch | None = None) -> MapResult   # pure; MapResult(stays, current) = map
hc.assign_patients(bed: Batch, stays: Batch, *, at="obr_start_ns", own=None) -> Batch   # pure, section 4
hc.format_time(ns: np.ndarray | int, prof, style="iso" | "hl7", zone="profile" | "utc") -> np.ndarray[str]

# one-message convenience mirroring hl7_data_factory(...).to_row_dicts(); built on a throwaway Session
rec = hc.parse_message(prof, text, stream: hc.Session | None = None)   # MessageRecords(kind, error, batches)
rec.to_row_dicts(time="ns" | "datetime64" | "iso") -> list[dict]; rec.patient_bed_obs() -> list[dict]
```

Batch (extends the current `_core.Batch`): `.kind`, `.rows`, `.columns` (names), `.schema` (name, type, nullable),
`column(name) -> np.ndarray` (zero-copy view tied to the batch's lifetime; timestamps int64 ns, nulls masked by
`validity(name) -> np.ndarray[bool]`), `strings(name) -> np.ndarray[object]`, `list_column(name) -> (offsets, values)`,
`to_row_dicts(time="ns")` (None for null), `to_pandas()` / `to_arrow()` when pandas / pyarrow are importable.

Report (dict-like, cumulative until `reset_report`): `messages`, `rows[kind]`, `errors[code]` (`parse`, `utf8`,
`missing_segment`, `unknown_kind`, `delayed_kind`, `recipe`, `shape`, ...), `time[err]` (`bad_time`, `bad_offset`,
`too_short`, `gap_shifted`, `fold_second`), `numbers` (`rounded`, `too_wide`, `bad`), `map` (`obs`, `skipped_no_pid`,
`skipped_no_time`). Per-message problems are values (Outcome/Report), never exceptions.
Errors: `hc.Error(ValueError)`; `hc.ProfileError(Error)` with `.code` / `.path` (load and validation, incl. a
profile without `kinds` for a dispatched kind); `hc.MessageError(Error)` only from `parse_message(..., strict=True)`;
ABI mismatch is `ImportError` at import (REQ-069).

Profile: `dispatch` keeps its rule form; three additions replace hl7lite's hard-coded factory and `Signal` names.

```yaml
dispatch:                                    # per OBR for OBR.* rules (Q19), per message for MSH.* rules
  - {id: adt,      field: MSH.9, when: {c1: ADT},         kind: adt}
  - {id: vitals,   field: OBR.4, when: {c1: "182777000"}, kind: vitals,   requires: {field: MSH.9, when: {c1: ORU}}}
  - {id: alarm,    field: OBR.4, when: {c1: "196616"},    kind: alarm,    requires: {field: MSH.9, when: {c1: ORU}}}
  - {id: waveform, field: OBR.4, when: {c1: "69121"},     kind: waveform, requires: {field: MSH.9, when: {c1: ORU}}}
  - {id: unknown,  field: MSH.9, kind: unknown}
kinds:                                       # new top-level key: kind name -> output layout and its options
  adt:      {output: adt_event, map: header}
  vitals:   {output: numeric_sample, rows: per_obx, map: [header, obx_codes],
             channel_type: {table: channel_to_type, default: other}}
  alarm:    {output: alarm, rows: per_obx, map: header, channel_type: {table: channel_to_type, default: other}}
  waveform: {output: waveform_segment, rows: per_sample_obx, map: header, sample_value_type: NA,
             sample_period: {name_contains: TIME_PD_SAMP, unit: ms}, channel_type: {table: channel_to_type, default: other_waveform}}
  lab:      {output: lab_result, family: patient}     # reserved: counted delayed_kind, no rows
```
- `requires` (optional): a second predicate on another field (restores hl7lite's MSH-9 ORU guard, Q20).
- `kinds.<k>.output` names a schema kind; `rows`, `map` (`header`: PID/PV1 at MSH-7; `obx_codes`: vendor OBX patient
  codes at OBR-7), `channel_type` (a profile table), `sample_*` replace `LegacyOptions` and `hl7_waveform.channel_to_type`.
  A site adds a service type with one `dispatch` rule (+ a `kinds` entry if it needs new options); no code change.
- Where the codes move: the three OBR-4 codes are IHE PCD-01 / IEEE 11073 / SNOMED standard codes, not Emory literals:
  rules + `kinds` go to a new layer `profiles/vendor/ihe_pcd.yaml` that `profiles/site/emory.yaml` extends (its own
  `dispatch` block is removed); `channel_to_type` becomes a table in `profiles/site/emory_tables.yaml`, generated by
  `tools/convert_emory.py` from `hl7lite-v0.2.0:hl7lite/hl7_waveform.py`; the sample-period marker stays in `kinds`.
  `emory.profile.json` is recompiled; recipe goldens unchanged (REQ-021).

## 3. Columns

Types: `ts` = timestamp_ns int64 UTC (nullable via validity), `str` = string, `?` = nullable.

3.1 `bed_common` (replaces `common` for bed kinds and adt_event): `msg_time_ns ts?` MSH-7; `msg_tz_offset_min int16?`;
`control_id str` MSH-10; `seq int32` row ordinal in message; `hl7_type str` MSH-9 raw; `profile str?` profile name (Q11);
`msg_profile str?` MSH-21 c1 (Q11); `deployment str?` MSH-11; `source_app str?` MSH-3; `hospital str?`, `bed_unit str?`,
`bed_id str?` PV1-3 via recipe `pv1_3` (Q12); `bed_raw str?` PV1-3 text; `source_offset int64`, `source_length int32`;
trailer `extras` (DES-010).
3.2 `patient_common` (map and future patient kinds): `patient_id str` PID-3 recipe `pid_3`; `visit_id str?` PID-18
recipe, else PV1-19 (Q13); `given_name str?`, `family_name str?`, `middle_initial str?` PID-5 recipe (Q29);
`patient_class str?` PV1-2.
3.3 `numeric_sample` (vitals; one row per OBX, Q15): bed_common + `src str?` OBR-21; `service_code str?` OBR-4 c1;
`service_name str?` OBR-4 c2; `obr_start_ns ts?` OBR-7; `obr_end_ns ts?` OBR-8; `obx_time_ns ts?` OBX-14;
`channel str?` OBX-3 recipe `obx_3`; `channel_id str?` OBX-4 `:` OBX-21 (Q14); `channel_type str?` profile table;
`value_type str?` OBX-2; `value float32?` OBX-5 first number; `value_text str?` OBX-5 raw; `unit str?` OBX-6 recipe;
`ref_range str?` OBX-7; `abnormal_flag str?` OBX-8.
3.4 `alarm`: same columns as numeric_sample minus `value` (schema `code` renamed `channel`, Q14/Q15).
3.5 `waveform_segment` (one row per sample OBX, Q16): bed_common + `src`, `service_code`, `service_name`,
`obr_start_ns`, `obr_end_ns`, `obx_time_ns`, `channel`, `channel_id`, `channel_type`, `value_type`, `unit`, `ref_range`
(as 3.3); `sample_period_ms float32?` (OBX-5 of the period OBX); `nsamp int32`; `samples list<float32>`;
`samples_text str?` only with `keep_text=True`.
3.6 `adt_event`: bed_common + `event_code str` MSH-9 c2, else EVN-1 (Q22); `event_time_ns ts?` EVN-2;
`event_tz_offset_min int16?`; `patient_id str?`, `visit_id str?` (event keys); `prior_hospital`, `prior_bed_unit`,
`prior_bed_id str?` PV1-6 via `pv1_3` (Q23).
3.7 `patient_bed_obs` (one per message from PID/PV1, plus one per vitals message from OBX codes): `hospital`,
`bed_unit`, `bed_id str`; patient_common; `at_ns int64` (MSH-7, or OBR-7 for OBX codes); `source uint8` (0 header,
1 OBX codes); `control_id str`. Rows with empty `patient_id` or null time are skipped and counted (Q10, Q34).
3.8 `patient_bed_map` (`consolidate` output `stays`, `current` = last stay per bed): `hospital`, `bed_unit`, `bed_id str`;
patient_common; `start_ns int64`; `end_ns int64` (INT64_MIN = open-ended); `source uint8`; `first_control_id str`.

hl7lite v0.2.0 column -> hl7core (rows of `to_row_dicts` / `read_hl7_file`; pat_infos last)

| hl7lite | hl7core | reason |
|---|---|---|
| msh_time | msg_time_ns (+ msg_tz_offset_min) | epoch ns; offset kept separately |
| profile (MSH-21 first char) | msg_profile (MSH-21 c1); `profile` = profile name | Q11 |
| hl7_type (shaped str/list) | hl7_type raw text | Q30 |
| control_id, deployment | same | |
| hospital, bed_unit, bed_id | same (bed_common) | bed identity stays |
| pid, visit_id | moved: map patient_id, visit_id | bed rows carry no patient columns (G3) |
| first_name, last_name (pat_fn, pat_ln in read_hl7_file) | moved: map given_name, family_name | G3 |
| middle_initial (always '') | moved: map middle_initial (PID-5 read) | G3, Q29 |
| src | src | |
| msg_type (OBR-4 c2) | service_name (+ service_code) | kind is the profile's, not the name |
| start_t, end_t | obr_start_ns, obr_end_ns | |
| channel, channel_id, channel_type | same | channel_type from a profile table |
| obx_start_t | obx_time_ns | |
| values (list of raw tokens) | numeric: value + value_text; waveform: samples (+ samples_text) | typed (D7, Q17) |
| values_nested | dropped | legacy re-shaping flag |
| value_type, ref_range | same | |
| UoM | unit | schema name |
| pd_samp_ms | waveform sample_period_ms float32; dropped elsewhere (always NaN) | |
| nsamp | waveform nsamp; dropped elsewhere (always 1) | |
| seg_id, dir, file | dropped; source_offset/source_length; compat adds them | file layout is test-only |
| pat_infos (get_pid_loc_mapping) | patient_bed_obs; update_patient_info -> consolidate | map is separate |
| pat_infos start_t / end_t | at_ns; stays start_ns / end_ns | INT64_MIN open end kept |

## 4. assign_patients(bed, stays, *, at="obr_start_ns", own=None)

Pure, vectorized, returns a new batch = `bed` + patient_common columns (null where unmatched); inputs unchanged.
- Key equality on (hospital, bed_unit, bed_id), all three non-null; interval `start_ns <= t < end_ns`, `end_ns ==
  INT64_MIN` = +inf; `t` = column `at` (hl7lite uses OBR-7 `start_t`); null `t` -> no match.
- Implementation: sort stays by (key, start_ns), factorize keys of both sides, `np.searchsorted` on start within each
  key block (O((n+m) log m)); overlapping stays (impossible after `consolidate`) -> latest start wins.
- `own` (optional `patient_bed_obs` of the same messages): hl7lite semantics, i.e. the message's own header patient
  first (join by control_id, source 0), the map only fills fields still empty. Without `own`: map only.
- A,B,A: `consolidate` in hl7lite form keeps only each patient's first stay (A[t0,t1), B[t1,open)), so rows after A
  returns go to B; proposed run-length form gives A[t0,t1), B[t1,t2), A[t2,open). Owner decides (Q7);
  `consolidate(..., mode="legacy" | "runs")` carries both until then.

## 5. Compat layer for B6 (`hl7core.testing.compat`)

Test files using hl7lite API: tests/differential/{test_core_rows,test_engine_parity_app,test_time_engines}.py,
tests/hl7lite/{test_golden,test_hl7_parsing,test_legacy_app,test_parquet_roundtrip,test_smoke,test_time_dst}.py.

| hl7lite function (module) | built on |
|---|---|
| tokenize_hl7_message, HierarchicalMessage (hl7_tokenizer, hl7_ds) | opaque holders of the raw text (no token lists); tests that inspect tokens stay hl7lite-only |
| hl7_data_factory(omsg, stream=None) (hl7_ds) | parse_message(prof, text, stream); ValueError on unknown_kind / error as hl7lite |
| TimeStream (hl7_time) | a Session used only for its time stream |
| .to_row_dicts(time_as_epoch) / .to_row_json | assign_patients(own=obs) + legacy names, values = value_text split on `^`, datetime64 or ns |
| .get_pid_loc_mapping() | patient_bed_obs of that message renamed (pid, first_name, start_t, end_t=INT64_MIN) |
| read_hl7_file(file, history_fn, current_fn, verify_message=False) (hl7_io) | Session.add_buffer, consolidate(prior=parquet), assign_patients(own=obs), seg_id/dir/file, pat_fn/pat_ln; returns (data, pat_infos); `verify_message=True` -> NotImplementedError (Q31) |
| read_hl7_file_for_segment(file, fields, verify_message) (hl7_io) | new testing helper `message_fields(text, [(seg, field)])` over C++ `Message` field access |
| update_patient_info(history, current, patient_ids) (hl7_io) | consolidate(obs from dicts, prior=current) -> (history, bed_to_pat dict, next) |
| extract_bed_channel_data(msg, dirname, filename, seg_id) (hl7_io) | to_row_dicts(time="ns") + file columns |
| convert_msg_to_json(msg) (hl7_io) | json.dumps(parse_message(...).to_row_dicts(time="ns")) |
| get_file_list(dir, ext) (emory.fs_utils) | copied, pure path code |
| write_hl7data_parquet, hl7_to_parquet_bed, hl7_to_parquet_direct, finalize_parquet, load_direct_parquets, load_bed_parquets, load_bed_parquet, load_bed_parquets2 (io_utils.parquet_io) | `hl7core.testing.parquet`, same layouts (fastparquet/pyarrow), no HL7 logic |
| extract_bed_id (hl7_extractor_common) | prof.recipe("pv1_3", text) |
| missing_values (hl7_datatypes) | constants dict (str '', int INT64_MIN, float NaN) |
| parse_time / c_parse_time / parse_time_ns (hl7_datatypes, parse_time_tz) | `hc.parse_time(prof, text, stream=None) -> (ns, offset_min, err)` |
| hl7lite.hl7_core_path (CoreRows, extract_obx_numbers, ...) | not in compat: Group C, retired by H6 |

## 6. Work breakdown and sequence

H2 (C++, ISS-131), each step lands with its tests:
1. Schema review (owner): `common.yaml` -> `bed_common.yaml` + `patient_common.yaml`; numeric_sample (+src,
   service_code/name), alarm (code -> channel, + channel_type, value_type), waveform_segment (+value_type, unit,
   ref_range, samples_text), adt_event (+offset, keys, prior location), new patient_bed_obs / patient_bed_map;
   record_version bumps, regenerated `schema/generated/`, digests, DDL.
2. Profile: `kinds` and `requires` in the loader/validator (`profile.cpp`) and the `hl7core-profile` compiler;
   `profiles/vendor/ihe_pcd.yaml`, Emory `channel_to_type` table, recompiled `emory.profile.json`; PROFILES.md update.
3. `BedRowBuilder` (new `bed_rows.{hpp,cpp}`, beside legacy_rows): header + adt_event + patient_bed_obs. Reuses from
   legacy_rows.cpp: MSH/PV1/PID header extraction through recipes, the time path (TimeParser + per-builder TimeResolver,
   rejected message leaves the stream unchanged), vendor OBX patient codes (`ObxPat`, R-21), error-code style.
   New: honours MSH-2 separators, first repetition instead of `shape` errors (Q18), writes generated schema columns.
4. ORU kinds: per-OBR dispatch, OBR/OBX loop (reused from legacy_rows minus R-22 dedup), `decode_floats` for value.
5. Waveform: sample-OBX selection and period (reused selection logic), samples via `decode_numbers(float*)`.
6. `consolidate` (pure, both modes) in C++; Catch2 tests incl. A,B,A, same patient, empty pid.
H3 (ISS-132): C ABI 5 (`hl7c_profile_load/free` shared handle, `hl7c_session_create/add/add_buffer/take/report/reset`,
kinds by name, `hl7c_consolidate`; ABI 4 symbols kept); pybind `Profile`, `Session`, `Batch` name access + numpy views,
`to_row_dicts`, `parse_message`, `format_time`, `parse_time`; `assign_patients` in numpy; `hl7core.testing`
(parquet, file reading/splitting, convert_msg_to_json, compat). Tests in `tests/hl7core_py/`.
Order: H2.1 -> H2.2 -> H2.3 -> H3 ABI/Session skeleton (adt + map usable) -> H2.4 -> H2.5 -> H2.6 -> H3 assign/testing/compat
-> H4 differential (ISS-133) -> H5 bench (ISS-134) -> H6 retire ABI 4 (ISS-135).

## 7. Open questions for the owner

Each: hl7lite v0.2.0 / proposed hl7core / recommendation.
1. Empty or absent OBX-5 (ISS-122, R-04): hl7lite vitals KeyError drops the message (file abort, D8); hl7core: row with
   `value` null, `value_text` ''. Rec: emit the row.
2. OBR-4 c2 not one of the three `Signal` names: hl7lite logs "Unknown signal", no rows; hl7core dispatches on c1 only.
   Rec: ignore c2 (keep it as service_name).
3. OBX-3 name empty or not in `channel_to_type`: hl7lite skips '' rows, default `other`/`other_waveform`; hl7core same
   defaults from `kinds`. Rec: keep rows with null channel (counted), same defaults.
4. Bad time in a message (D3, D8): hl7lite raises (file abort) or uses mktime picks; hl7core legacy builder drops the
   message. Rec: null that column, count in `report.time`, keep the message; bad MSH-7 -> no map observation.
5. Off-grid / short offsets, > 9 fraction digits (D3): Rec: TimeParser rules (bad_offset -> null + count).
6. Leap second 23:59:60 on 06-30/12-31: hl7lite v0.2.0 next-day 00:00:00; committed hl7core `bad_time`; ISS-136
   (accepted) aligns them and is in the working tree, uncommitted. Rec: land ISS-136; no difference remains.
7. A,B,A bounce: hl7lite first stay per patient (A's return lost); Rec: run-length stays (`mode="runs"`), legacy mode
   for the differential only.
8. Same patient, new visit_id: hl7lite one stay (nunique on pid). Rec: (patient_id, visit_id) change opens a stay.
9. Two sources in one vitals message (PID header and OBX vendor codes) disagree: hl7lite adds both, seen as a bounce.
   Rec: keep both observations with `source`; consolidate prefers source 0 at equal time.
10. Empty pid observations: hl7lite counts '' as a patient. Rec: skip and count (`skipped_no_pid`).
11. `profile`: hl7lite MSH-21 first character (first code point of a plain string); schema: profile that parsed it.
    Rec: `profile` = profile name, `msg_profile` = MSH-21 c1 whole.
12. `hospital`: hl7lite from PV1-3 recipe; schema `common` says MSH-4. Rec: PV1-3 recipe; MSH-4 only in extras.
13. `visit_id`: hl7lite PID-18 recipe then PV1-19; schema says PV1-19. Rec: hl7lite order, map only.
14. `channel_id`: hl7lite OBX-4 ':' OBX-21; schema says "OBX-3 channel id"; alarm schema has `code`. Rec: hl7lite
    composite in all ORU kinds, alarm `code` -> `channel`.
15. Row granularity, R-22: hl7lite one row per OBR x distinct OBX-3 name (last wins). Rec: one row per OBX, `seq`
    ordered; compat dedups for parity.
16. Waveform rows: hl7lite one per OBR (last NA OBX), period from the last period OBX. Rec: one per sample OBX,
    period from the period OBX of the same OBR.
17. Values typing (D7): hl7lite raw strings. Rec: float32 value/samples + `value_text`; `samples_text` opt-in.
18. Shapes and separators (D4/D5): non-default MSH-2, `~`/`&` in PID/PV1/OBX, several MSH: hl7lite mis-parses or
    raises. Rec: honour MSH-2, first repetition, count `shape`; several MSH -> error `multiple_msh`.
19. Dispatch scope: hl7lite first OBR decides the whole message. Rec: per OBR (mixed messages split by kind).
20. MSH-9 ORU guard for OBR kinds: hl7lite requires it, profile dispatch does not. Rec: `requires` in the IHE layer.
21. Missing PID or PV1: hl7lite ValueError outside the try (file abort). Rec: no PV1 -> rows with null bed (counted);
    no PID -> rows kept, no map observation.
22. ADT `event_code`: MSH-9 c2 vs EVN-1 when they differ or EVN is missing; `event_time` without EVN-2. Rec: MSH-9 c2,
    else EVN-1; EVN-2 else null (no MSH-7 fallback).
23. ADT semantics for the map: hl7lite treats every ADT as an observation at MSH-7 (A03 discharge does not close a
    stay; A02 prior bed unused). Rec v1: observation as hl7lite; event-driven close/transfer is a later profile option.
24. Map time base: hl7lite MSH-7 for header entries, OBR-7 for OBX codes, rows matched on OBR-7. Rec: keep.
25. Map persistence: hl7lite read_hl7_file reads/writes history/current parquet. Rec: caller passes `prior` to
    `consolidate`; parquet only in `hl7core.testing`.
26. `bed_raw`, `patient_class` placement. Rec: bed_raw in bed_common, patient_class in patient_common.
27. GIL: bindings hold it (docs/DESIGN.md). Rec: keep for H3; releasing it in `add_buffer` (Session is per thread,
    Profile immutable) is a follow-up with a per-Session busy guard in the binding.
28. Patient-centric kinds dispatched (lab OBR codes): hl7lite ValueError skip. Rec: `delayed_kind` count, no rows.
29. `middle_initial`: hl7lite always ''. Rec: PID-5 c3 via the recipe.
30. `hl7_type`: hl7lite tokenizer-shaped str/list. Rec: raw MSH-9 text.
31. `verify_message=True` (hl7_aecg_test): Rec: not ported, compat raises NotImplementedError.
32. Time stream content: hl7lite feeds only emitted rows' OBX-14 (after dedup) into TimeStream; per-OBX rows feed all,
    so fold resolution can differ near a fall-back. Rec: accept, list in the register.
33. Stream scope: hl7lite one TimeStream per read_hl7_file; hl7core per Session until `reset_stream`. Rec: compat
    resets per file; native callers choose.
34. Observation with null time: hl7lite enters INT64_MIN/NaT and sorts it first. Rec: skip and count.
35. `seg_id` from the file name (`-N.hl7`): Rec: compat only; core has source_offset/length.
