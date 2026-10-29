# hl7lite / hl7core divergence register (ISS-133)

hl7lite (baselines v0.1.0, v0.1.5, v0.2.0) and hl7core may behave differently. Every difference needs the owner's
decision. Status: `pending` (undecided) | `accepted` (intended difference) | `fix` (one side changes). Source of the
seed rows: `docs/HL7CORE_PY.md` section 7 (owner decisions 2026-10-29, Q = question number) and `.frugal/plans/overnight-log.md`.

| id | area | hl7lite behavior (by version) | hl7core behavior | status | decision date | test |
|----|------|-------------------------------|------------------|--------|---------------|------|
| DV-01 | Empty/absent OBX-5 | rows kept for ST only; non-ST empty rejected (v0.1.0/v0.1.5 defect register; ISS-122) | row emitted, `value` null, nothing in extras, counted `numbers.empty` (Q1/Q17) | accepted | 2026-10-29 | tests/differential/test_core_rows.py |
| DV-02 | OBR-4 c2 not a Signal name | dispatch on name; unknown signal rejected/no row | dispatch on c1, c2 kept as service_name (Q2) | accepted | 2026-10-29 | tests/differential/test_core_rows.py |
| DV-03 | Empty/unknown OBX-3 | message rejected or rows dropped | rows kept, null channel counted, same defaults (Q3) | accepted | 2026-10-29 | pending |
| DV-04 | Bad time | v0.1.0/v0.1.5/v0.2.0 reject the message (D8: Python crashes the file) | null column, counted, message kept; bad MSH-7 observation kept with null time (Q4/Q34) | accepted | 2026-10-29 | pending |
| DV-05 | Off-grid/short offsets, long fractions | fix_time repair rules | TimeParser rules (Q5) | accepted | 2026-10-29 | tests/differential/test_time_engines.py |
| DV-06 | Leap second 23:59:60 with offset | v0.1.5 rejects offset-less, accepts explicit offsets inconsistently; v0.2.0 next-day midnight | next-day midnight (Q6, ISS-136) | accepted | 2026-10-29 | tests/hl7lite/test_leap_second_refs.py |
| DV-07 | Seconds :60/:61 elsewhere | v0.1.0 rolls into next minute (ISS-021); v0.1.5/v0.2.0 reject | rejects | accepted | 2026-10-28 | tests/hl7lite/test_leap_second_refs.py |
| DV-08 | Rejected message handling (D8) | Python crashes the file (auto engine skips) | logs and skips the message | accepted | 2026-10-28 | tests/differential/test_engine_parity_app.py |
| DV-09 | A,B,A bed bounce | update_patient_info first-stay behavior (xfail) | no stays in binding; first-stay logic in compat only (Q7) | accepted | 2026-10-29 | pending |
| DV-10 | New visit_id | stay logic splits stays | each observation carries its visit_id (Q8) | accepted | 2026-10-29 | pending |
| DV-11 | Two patient sources disagree | one patient_id | both observations with `source`; `patient_id_pid`/`patient_id_obx` columns (Q9) | accepted | 2026-10-29 | pending |
| DV-12 | Empty pid observation | skipped | recorded with null patient_id, counted `patient_to_bed.null_pid` (Q10) | accepted | 2026-10-29 | pending |
| DV-13 | `profile` / `msg_profile` | profile meaning differs per kind | profile name; `msg_profile` = MSH-21 c1 (Q11) | accepted | 2026-10-29 | pending |
| DV-14 | `hospital` | single value | PV1-3 primary; `hospital_pv1`, `hospital_msh4` columns (Q12) | accepted | 2026-10-29 | pending |
| DV-15 | `visit_id` | single value | PID-18 then PV1-19 primary; `visit_id_pid18`, `visit_id_pv119` columns (Q13) | accepted | 2026-10-29 | pending |
| DV-16 | `channel_id` | composite OBX-4:OBX-21 | per-kind (waveform `channel_id`, alarm `code`); `channel_id_obx4_21`, `channel_id_obx3` in every ORU kind (Q14, R1) | accepted | 2026-10-29 | pending |
| DV-17 | Row granularity | deduped rows | one row per OBX, compat dedups (Q15) | accepted | 2026-10-29 | pending |
| DV-18 | Waveform rows | segment rows | one per sample OBX, period from same OBR (Q16) | accepted | 2026-10-29 | pending |
| DV-19 | Values typing | text values | float32 `value`/`samples`; exact text of inexact/non-numeric tokens in extras (Q17, R4) | accepted | 2026-10-29 | pending |
| DV-20 | Shapes/separators | assumes default separators | honours MSH-2, first repetition, counts `shape`, `multiple_msh` error (Q18) | accepted | 2026-10-29 | pending |
| DV-21 | Dispatch scope | per message | per OBR (Q19) | accepted | 2026-10-29 | pending |
| DV-22 | MSH-9 ORU guard | none | `requires` in the IHE layer (Q20) | accepted | 2026-10-29 | pending |
| DV-23 | Missing PID/PV1 | message rejected | PV1 missing: null bed, counted; no PID: rows and patient_to_bed row kept, patient_id null (Q21) | accepted | 2026-10-29 | pending |
| DV-24 | ADT event code | EVN-based | primary MSH-9 c2 else EVN-1; EVN-2 else null; `event_code_msh`, `event_code_evn` columns (Q22) | accepted | 2026-10-29 | pending |
| DV-25 | ADT map semantics/time base/persistence | patient-bed map with stays | no stays: one patient_to_bed row per ADT, `time_ns` per observation, persistence is the caller's (Q23-25) | accepted | 2026-10-29 | pending |
| DV-26 | `bed_raw`, `patient_class` | not exposed | bed_common / patient_common (Q26) | accepted | 2026-10-29 | pending |
| DV-27 | GIL | held | held in H3, release later with busy guard (Q27) | accepted | 2026-10-29 | tests/differential/test_threading.py |
| DV-28 | Patient-centric kinds | rows or ignored | `delayed_kind` count, no rows (Q28) | accepted | 2026-10-29 | pending |
| DV-29 | `middle_initial` | per hl7lite | PID-5 c3 via recipe (Q29) | accepted | 2026-10-29 | pending |
| DV-30 | `hl7_type` | derived | raw MSH-9 (Q30) | accepted | 2026-10-29 | pending |
| DV-31 | `verify_message=True` | verifies | NotImplementedError (Q31) | accepted | 2026-10-29 | pending |
| DV-32 | Time stream content / scope | per hl7lite stream | list in the register; compat resets per file (Q32/Q33) | accepted | 2026-10-29 | tests/differential/test_time_engines.py |
| DV-33 | `seg_id` | present | compat only (Q35) | accepted | 2026-10-29 | pending |

## Differences found by the differential harness

(Empty: filled by H4.)
