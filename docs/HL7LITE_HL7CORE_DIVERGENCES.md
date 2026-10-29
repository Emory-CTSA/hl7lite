# hl7lite / hl7core divergence register (ISS-133)

hl7lite (baselines v0.1.0, v0.1.5, v0.2.0) and hl7core may behave differently. Every difference needs the owner's
decision. Status: `pending` (undecided) | `accepted` (intended difference) | `fix` (one side changes). Source of the
seed rows: `docs/HL7CORE_PY.md` section 7 (owner decisions 2026-10-29, Q = question number) and `.frugal/plans/overnight-log.md`.

| id | area | hl7lite behavior (by version) | hl7core behavior | status | decision date | test |
|----|------|-------------------------------|------------------|--------|---------------|------|
| DV-01 | Empty/absent OBX-5 | empty NM OBX-5: v0.1.0 rejects (KeyError), v0.1.5/v0.2.0 keep the row with values `['']`; absent OBX-5 field: IndexError rejects in all; empty ST kept in all (actual runs; seeded cell said v0.1.5 rejects) | row emitted, `value` null, nothing in extras, counted `numbers.empty` (Q1/Q17) | accepted | 2026-10-29 | tests/differential/test_core_rows.py; tests/differential/test_baseline_dv.py |
| DV-02 | OBR-4 c2 not a Signal name | unknown Signal name in OBR-4 c2: v0.1.0 AttributeError, v0.1.5/v0.2.0 accept the message with 0 rows; unknown OBR-4 code: ValueError in all (see DV-37) | dispatch on c1, c2 kept as service_name (Q2) | fix in hl7core - keep entire field as string | 2026-10-29 | tests/differential/test_core_rows.py; tests/differential/test_baseline_dv.py |
| DV-03 | Empty/unknown OBX-3 | empty OBX-3: ValueError rejects the message in all; unknown non-empty code: row kept, channel from c2 and default type, same as core | rows kept, null channel counted, same defaults (Q3) | fix in hl7core - keep entire field as string | 2026-10-29 | tests/differential/test_baseline_dv.py |
| DV-04 | Bad time | bad MSH-7, OBR-7 or OBX-14: all three reject the message (ValueError) | null column, counted `time.bad_char`, message kept; bad MSH-7 keeps the other times (Q4/Q34) | accepted | 2026-10-29 | tests/differential/test_baseline_dv.py |
| DV-05 | Off-grid/short offsets, long fractions | short offset (-05) and off-grid offset (-0437): all accept and repair to an instant; fraction over 9 digits: v0.1.0/v0.1.5 garbled instant, v0.2.0 rejects (DV-40) | short or off-grid offset: null time, counted `time.bad_char` / `time.bad_offset`, message kept (Q5) | accept short and off-grid offsets, fix long fraction truncate to 9 fraction digits. | 2026-10-29 | tests/differential/test_time_engines.py; tests/differential/test_baseline_dv.py |
| DV-06 | Leap second 23:59:60 with offset | 23:59:60 with offset: v0.1.0/v0.1.5 accept (rolled to next-day 00:00 local), v0.2.0 rejects (ValueError); without offset: v0.1.0 accepts, v0.1.5/v0.2.0 reject | 12-31/06-30 23:59:60: next-day 00:00 local (all backends agree; case leap_second_real_dec31); other dates: null time, counted `time.bad_time`, message kept | accept | 2026-10-29 | tests/hl7lite/test_leap_second_refs.py; tests/differential/test_baseline_dv.py |
| DV-07 | Seconds :60/:61 elsewhere | v0.1.0 and v0.1.5 roll :60/:61 into the next minute (v0.1.5 does not reject, unlike the seeded cell); v0.2.0 rejects (ValueError) | null time, counted `time.bad_time`, message kept | pending | 2026-10-28 | tests/hl7lite/test_leap_second_refs.py; tests/differential/test_baseline_dv.py |
| DV-08 | Rejected message handling (D8) | Python crashes the file (auto engine skips) | logs and skips the message | accepted | 2026-10-28 | tests/differential/test_engine_parity_app.py; tests/differential/test_baseline_dv.py |
| DV-09 | A,B,A bed bounce | update_patient_info keeps the first stay per patient per bed: P1,P2,P1 adds no third stay (v0.1.0 open end is '' not INT64_MIN) | no stays in binding; first-stay logic in compat only (Q7) | accepted | 2026-10-29 | tests/differential/test_baseline_dv.py |
| DV-10 | New visit_id | update_patient_info: a new visit_id for the same patient and bed adds no stay | each observation carries its visit_id (Q8) | accepted | 2026-10-29 | tests/differential/test_baseline_dv.py |
| DV-11 | Two patient sources disagree | OBX-derived patient (e.g. CAPSULE:3426) is a second get_pid_loc_mapping observation; the row `pid` is PID-3 (P1 vs OBXMRN: both observations, row pid P1) | both observations with `source`; `patient_id_pid`/`patient_id_obx` columns (Q9) | pending | 2026-10-29 | tests/differential/test_baseline_dv.py |
| DV-12 | Empty pid observation | vitals always append the OBX-derived observation, pid '' when none (empty PID-3: pids ['', '']); whether update_patient_info skips them downstream is not covered here | recorded with null patient_id, counted `patient_to_bed.null_pid` (Q10) | pending | 2026-10-29 | tests/differential/test_baseline_dv.py |
| DV-13 | `profile` / `msg_profile` | profile meaning differs per kind | profile name; `msg_profile` = MSH-21 c1 (Q11) | accepted | 2026-10-29 | tests/differential/test_baseline_dv.py |
| DV-14 | `hospital` | single value | PV1-3 primary; `hospital_pv1`, `hospital_msh4` columns (Q12) | accepted | 2026-10-29 | tests/differential/test_baseline_dv.py |
| DV-15 | `visit_id` | single value | PID-18 then PV1-19 primary; `visit_id_pid18`, `visit_id_pv119` columns (Q13) | accepted | 2026-10-29 | tests/differential/test_baseline_dv.py |
| DV-16 | `channel_id` | composite OBX-4:OBX-21 | per-kind (waveform `channel_id`, alarm `code`); `channel_id_obx4_21`, `channel_id_obx3` in every ORU kind (Q14, R1) | accepted | 2026-10-29 | tests/differential/test_baseline_dv.py |
| DV-17 | Row granularity | deduped rows: the LAST OBX of a channel wins (two same-code OBX give one row, value of the second) | one row per OBX, compat dedups (Q15) | accepted | 2026-10-29 | tests/differential/test_baseline_dv.py |
| DV-18 | Waveform rows | segment rows; with several NA channels in one OBR only the LAST channel is kept (DV-39) | one per sample OBX, period from same OBR (Q16) | accepted | 2026-10-29 | tests/differential/test_baseline_dv.py |
| DV-19 | Values typing | text values | float32 `value`/`samples`; exact text of inexact/non-numeric tokens in extras (Q17, R4) | accepted | 2026-10-29 | tests/differential/test_baseline_dv.py |
| DV-20 | Shapes/separators | assumes default separators: `#` separators raise AttributeError; two MSH in one text: one message, control id of the last MSH | honours MSH-2, first repetition, counts `shape`, `multiple_msh` error (Q18) | accepted | 2026-10-29 | tests/differential/test_baseline_dv.py |
| DV-21 | Dispatch scope | per message | per OBR (Q19) | accepted | 2026-10-29 | tests/differential/test_baseline_dv.py |
| DV-22 | MSH-9 ORU guard | none: MSH-9 ORM with an OBR-4 vitals code raises ValueError (unknown message type); no guard needed | `requires` in the IHE layer: kind `unknown`, no rows, counted `errors.unknown_kind` (Q20) | pending | 2026-10-29 | tests/differential/test_baseline_dv.py |
| DV-23 | Missing PID/PV1 | missing PID or PV1: ValueError rejects the message (ADT too) | PV1 missing: null bed, counted; no PID (Q36, ISS-137): ADT rejected, Outcome.error `missing_pid`, counted `errors.missing_pid`; bed message keeps its rows, adds no patient_to_bed row | pending | - | tests/differential/test_baseline_dv.py |
| DV-24 | ADT event code | `hl7_type` from MSH-9 only; EVN not used (MSH A01 + EVN A08 gives A01) | primary MSH-9 c2 else EVN-1; EVN-2 else null; `event_code_msh`, `event_code_evn` columns (Q22) | accepted | 2026-10-29 | tests/differential/test_baseline_dv.py |
| DV-25 | ADT map semantics/time base/persistence | patient-bed map with stays | no stays: one patient_to_bed row per ADT, `time_ns` per observation, persistence is the caller's (Q23-25) | accepted | 2026-10-29 | tests/differential/test_baseline_dv.py |
| DV-26 | `bed_raw`, `patient_class` | not exposed | bed_common / patient_common (Q26) | accepted | 2026-10-29 | tests/differential/test_baseline_dv.py |
| DV-27 | GIL | held | held in H3, release later with busy guard (Q27) | accepted | 2026-10-29 | tests/differential/test_threading.py |
| DV-28 | Patient-centric kinds | rows or ignored | `delayed_kind` count, no rows (Q28) | accepted | 2026-10-29 | pending |
| DV-29 | `middle_initial` | PID-5 with 3 components: ValueError rejects (only 1, 2 or 7 elements accepted); 7 components: middle_initial ''  | PID-5 c3 via recipe; 3 components kept (`middle_initial` Q, `given_name` null, counted `errors.recipe`) (Q29) | pending | 2026-10-29 | tests/differential/test_baseline_dv.py |
| DV-30 | `hl7_type` | derived | raw MSH-9 (Q30) | accepted | 2026-10-29 | tests/differential/test_baseline_dv.py |
| DV-31 | `verify_message=True` | verifies; v0.1.0 raises TypeError (len(NaT)) on a vitals message with empty OBR-8 (DV-41) | NotImplementedError (Q31) | accepted | 2026-10-29 | tests/differential/test_baseline_dv.py |
| DV-32 | Time stream content / scope | per hl7lite stream | list in the register; compat resets per file (Q32/Q33) | accepted | 2026-10-29 | tests/differential/test_time_engines.py |
| DV-33 | `seg_id` | present (added in extract_bed_channel_data) | compat only (Q35) | accepted | 2026-10-29 | tests/differential/test_baseline_dv.py |

## Differences found by the differential harness

Found by the harness (tests/differential/test_baseline_dv.py); all `pending`, no decision yet. Cells are from actual runs.

| id | area | hl7lite behavior (by version) | hl7core behavior | status | decision date | test |
|----|------|-------------------------------|------------------|--------|---------------|------|
| DV-34 | Empty/absent value representation | `''` strings, INT64_MIN open-end times, `['']` lists, NaN/None (all versions; v0.1.0 stay end `''`) | null with a validity mask (`None` in row dicts) | pending | - | tests/differential/test_baseline_dv.py |
| DV-35 | Column set per kind | every row has `values`, `pd_samp_ms`, `nsamp` (vitals/alarm: None and 1) | vitals/alarm have no `pd_samp_ms`/`nsamp`; waveform `sample_period_ms`, `samples` | pending | - | tests/differential/test_baseline_dv.py |
| DV-36 | Empty second patient observation on vitals | `get_pid_loc_mapping` appends an OBX-derived observation even when empty (pid `''`), all versions | one observation per present source; none for an absent OBX source | pending | - | tests/differential/test_baseline_dv.py |
| DV-37 | Unknown dispatch / unusable text | unknown OBR-4 code, ORM, empty or garbage text: ValueError | unknown OBR-4 code or ORM: Outcome kind `unknown`, no rows, counted `errors.unknown_kind`; empty/garbage: Outcome.error `parse` | pending | - | tests/differential/test_baseline_dv.py |
| DV-38 | Unparseable bed (PV1-3) | IndexError rejects the message | row kept, `bed_id` null, `bed_raw` kept, counted `errors.recipe` | pending | - | tests/differential/test_baseline_dv.py |
| DV-39 | Waveform with several NA channels (baseline defect) | only the last NA channel per OBR is kept, the others silently lost (all versions) | one row per channel OBX | pending | - | tests/differential/test_baseline_dv.py |
| DV-40 | Time fraction over 9 digits (baseline defect) | v0.1.0/v0.1.5 accept with a garbled instant (`.123456789012` gave a 2027 date); v0.2.0 rejects (ValueError) | null time, counted `time.bad_char` | pending | - | tests/differential/test_baseline_dv.py |
| DV-41 | `verify_message=True` crash (baseline defect) | v0.1.0 TypeError on a vitals message with empty OBR-8; v0.1.5/v0.2.0 run | NotImplementedError (DV-31) | pending | - | tests/differential/test_baseline_dv.py |

## Compat-layer rows (B6, ISS-128)

Found while running tests/hl7lite on hl7core (`--backend=hl7core`); expected differences in `tests/hl7lite/versions.py`.

| id | area | hl7lite behavior (by version) | hl7core behavior | status | decision date | test |
|----|------|-------------------------------|------------------|--------|---------------|------|
| DV-B6-01 | hl7lite-internal API | `hl7lite.*` modules/functions used directly (hl7_datatypes types, hl7_time, hl7_time_fast, string_utils, Cython extensions, `_bed_id_to_wildcard`, `__version__`) | no counterpart; compat skips them (modules: test_bed_id, test_datatypes, test_leap_second_refs, test_string_utils, test_time_dst, test_time_fast, test_tokenizer) | pending | - | tests/hl7lite/versions.py |
| DV-B6-02 | Tokenizer token lists, `HierarchicalMessage` segment attributes | `tokenize_hl7_message` returns token lists; `HierarchicalMessage` exposes `msh`, `pid`, `pv1`, `obrs`, `evn`, ... | opaque holder of the raw text; no token lists (docs/HL7CORE_PY.md section 5) | pending | - | tests/hl7lite/versions.py |
