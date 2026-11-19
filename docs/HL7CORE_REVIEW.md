# hl7core data parsing and output columns: review (2026-10-29)

> status 2026-10-29: W1-W13 implemented; this document is the pre-implementation review. For the implemented schema see
> schema/*.yaml, core/generated/records and docs/HL7CORE_PY.md; for decisions see docs/HL7LITE_HL7CORE_DIVERGENCES.md.

Scope: bed kinds `bed_numeric_sample`, `bed_alarm`, `bed_waveform_segment`, `patient_adt_event`, `patient_to_bed` (legacy kinds
for context). Sources read: schema/*.yaml, profiles/base.yaml (recipes pid_3/pid_5/pid_18/obx_3/obx_6), profiles/vendor/ihe_pcd.yaml,
profiles/site/emory.yaml (pv1_3), core/src/bed_rows.cpp, core/parse/sites/recipe.cpp (`kind_for`), core/parse/parsers/time.cpp,
bindings/python/hl7core/session.py, eval/tests/support/python/hl7core_testing/compat.py, docs/HL7CORE_PY.md, docs/HL7LITE_HL7CORE_DIVERGENCES.md.
Read-only review: no code changed. Principle applied (owner): extract the minimal set for databasing; a field not parsed to a native
type is stored as one string, the whole field (or whole segment); no component-level strings in `extras`.

Notation: `rep1` = first repetition (extra repetitions counted `errors.shape`); `cN` = component N of rep1; `recipe X` = profile
recipe (fails -> null + `errors.recipe`); "" -> null applies to every nullable string column (`Row::str`).

## (a) Current columns per kind

### bed_common (all bed kinds and patient_adt_event)

| column | source | HL7 type | native | null rule | fallback / note | flag |
|---|---|---|---|---|---|---|
| msg_time_ns | MSH-7 rep1 c1 | TS/DTM | int64 ns UTC | empty/bad -> null, `time.*` | profile zone when no offset | ok |
| msg_tz_offset_min | MSH-7 offset or zone | - | int16 | null with time | | ok |
| control_id | MSH-10 rep1 | ST | string, non-null | "" kept as "" | | ok |
| seq | builder | - | int32 | never | message-wide counter across ALL bed kinds of the message (not dense per kind) | note |
| hl7_type | MSH-9 whole field (all reps) | MSG | string, non-null | | dispatch uses MSH-9 c1 | ok (DV-22 wants it named message type) |
| profile | hl7core profile name | - | string | | constant per Session | excess (F16) |
| msg_profile | MSH-21 rep1 c1 (+ extras raw if multi) | EI (rep) | string | | | DV-13 fix pending |
| deployment | MSH-11 rep1 c1 | PT | string | | name means "site tag" in legacy `common` | rename (F7) |
| source_app | MSH-3 rep1 c1 (+ extras raw) | HD | string | | | DV-13 fix pending |
| hospital | PV1-3 rep1, recipe pv1_3 `hospital` | PL | string | recipe fail -> null | site-derived; legacy `common.hospital` = MSH-4 | mixed name (F7) |
| bed_unit / bed_id | PV1-3 rep1, recipe pv1_3 | PL | string | recipe fail -> null | | ok |
| hospital_pv1 | written from the same value as `hospital` | PL | string | | always identical to `hospital` | duplicate (F6) |
| hospital_msh4 | MSH-4 rep1 c1 (+ extras raw) | HD | string | | | DV-13 fix pending |
| bed_raw | PV1-3 rep1 whole | PL | string | | | ok |
| source_offset / source_length | framing | - | int64 / int32 | never | message key in the input | ok |
| extras | MSH-3/4/11/21 raw when multi-comp/rep; OBX-5 text (per kind) | - | list<extra> | empty | positional `{seg,set,field,0,comp,0,raw}` | drop (owner) |

### bed_numeric_sample (one row per OBX of an OBR dispatched to `vitals`)

| column | source | HL7 type | native | null rule | fallback / note | flag |
|---|---|---|---|---|---|---|
| src | OBR-21 rep1 | ST | string | | legacy name | ok |
| service_code | OBR-4 rep1 c1 | CE/CWE | string | | dispatch key | ok |
| service_name | OBR-4 rep1 c2 | CE/CWE | string | | | DV-02: whole OBR-4 wanted |
| obr_start_ns | OBR-7 c1 | TS | ns | null | | ok |
| obr_end_ns | OBR-8 c1 | TS | ns | null | empty is NOT replaced by OBR-7 | DV-41 fix pending |
| obx_time_ns | OBX-14 c1 | TS | ns | null | | ok |
| channel | OBX-3 rep1, recipe obx_3 `name` | CE/CWE | string | empty -> null + `empty_channel`; 4+ comps -> null (F4) | 3 comps with empty c2 -> synthesized code | mixed |
| channel_id | OBX-4 rep1 `:` OBX-21 rep1 | ST + EI | string | never null: both empty -> ":" (F8) | composite of two fields | DV-16 fix pending |
| channel_type | profile table `channel_to_type` by `channel` | - | string | default `other` | not HL7 | ok (routing) |
| value_type | OBX-2 rep1 | ID | string | | | ok |
| value | OBX-5 first token (split on rep and comp) | NM (or any) | float32 | empty/bad -> null, `numbers.*` | inexact / multi-token / non-numeric -> whole OBX-5 in extras `(OBX, ordinal, 5, 0)` | extras (owner: drop) |
| unit | OBX-6 rep1, recipe obx_6 | CE/CWE | string | 2 or 4+ comps -> null (F4) | 1 comp -> c1 (code), 3 comps -> c2 (text) | mixed semantics |
| ref_range | OBX-7 rep1 | ST | string | | | ok |
| abnormal_flag | OBX-8 rep1 | IS (repeating) | string | | further flags dropped, `shape` | whole field wanted |
| channel_id_obx4_21 | same as `channel_id` | ST + EI | string | ":" sentinel | identical to `channel_id` | duplicate (F6) |
| channel_id_obx3 | recipe obx_3 `code` = `scheme:id` or `NO_SCHEME:id` | CE/CWE | string | | synthesized, not an HL7 value | replace (DV-16) |
| (missing) | OBX-11 status, OBX-1/segment position, OBX-18 equipment, OBR-3 filler id | ID / SI / EI / EI | - | | | F9 |

### bed_alarm (one row per OBX of `alarm`)
As bed_numeric_sample minus `value`, `channel`, `channel_id`, plus `code` = OBX-3 rep1 whole (the alarm identity); `channel_type`
looked up by the recipe name; OBX-5 (alarm text, ST/CWE) only in extras `(OBX, ordinal, 5, 0)`; `channel_id_obx4_21` and
`channel_id_obx3` as above. Flags: alarm text (the payload) has no column; `code` vs numeric `channel` = same field, two names.

### bed_waveform_segment (one row per OBX-2 == `NA` OBX of `waveform`)
As bed_numeric_sample minus `value`, `abnormal_flag`, plus:

| column | source | HL7 type | native | null rule | note | flag |
|---|---|---|---|---|---|---|
| sample_period_ms | OBX-5 c1 of the OBX whose obx_3 name contains `TIME_PD_SAMP` | NM | float32 | no period OBX -> null | ONE value per OBR (the last period OBX seen) applied to every sample row; period OBX-6 ignored, unit assumed ms | F1, F10 |
| nsamp | count of OBX-5 tokens | - | int32 non-null | 0 for empty | equals len(samples) | could drop |
| samples | OBX-5 tokens split on rep and comp | NA | list<float32> | bad -> NaN | inexact/bad token text in extras `(OBX, ordinal, 5, 0, i+1)` = `samples_text.<i>` | component-level extras (owner: drop) |
OBX that are neither NA nor period are skipped silently (F18).

### patient_adt_event (one row per ADT message; dispatch MSH-9 c1 = ADT; no PID -> rejected `missing_pid`)

| column | source | HL7 type | native | null rule | fallback | flag |
|---|---|---|---|---|---|---|
| bed_common | as above (PV1-3 = current/new location) | | | | | |
| event_code | MSH-9 rep1 c2, else EVN-1 c1 | MSG.2 / ID | string non-null | | priority fallback (EVN-1 deprecated since v2.5) | ok (Q22) |
| event_code_msh / event_code_evn | MSH-9 c2 / EVN-1 c1 | | string | | inspection | DV-24: remove |
| event_time_ns / event_tz_offset_min | EVN-2 c1 | TS | ns / int16 | null | EVN-2 = recorded time (EVN-6 = event occurred, unused) | note F19 |
| patient_id | PID-3 rep1, recipe pid_3 (c1 if 1-5 comps; `I` -> "") | CX | string | 6+ comps -> null (F4) | | F4, F12 |
| visit_id | PID-18 recipe pid_18 (c1 if 1-5 comps else ""), else PV1-19 rep1 c1 | CX | string | | priority fallback, two sources | accepted DV-15 |
| visit_id_pid18 / visit_id_pv119 | the two candidates | CX | string | | | accepted DV-15 |
| prior_hospital / prior_bed_unit / prior_bed_id | PV1-6 rep1, recipe pv1_3 | PL | string | recipe fail -> null | no raw column | add prior_bed_raw |

### patient_to_bed (one row per observation: source 0 ADT, 1 PID in a bed message, 2 OBX vendor patient codes)

| column | source | HL7 type | native | null rule | fallback / note | flag |
|---|---|---|---|---|---|---|
| hospital / bed_unit / bed_id | PV1-3 recipe pv1_3 | PL | string | | no bed_raw | ok |
| time_ns | MSH-7 (src 0/1); OBR-7 of the first `obx_codes` OBR (src 2) | TS | ns | null kept, `null_time` | | ok |
| source | builder | - | uint8 | | | ok |
| control_id / seq | MSH-10 / own ordinal | | | | `seq` independent of bed rows | ok |
| patient_id | src 0/1: PID-3 recipe; src 2: OBX-5 rep1 of the vendor `mrn` code (whole value incl. components) | CX / OBX | string | empty -> null row KEPT, `null_pid` | two sources, one column | F2 (DV-12) |
| visit_id | src 0/1: PID-18 else PV1-19; src 2: OBX `visit` code | CX | string | | | ok |
| visit_id_pid18 / visit_id_pv119 | header candidates | | | null on src 2 rows even when the header has them | inconsistent with patient_id_pid (every row) | F17 |
| given_name / family_name | PID-5 rep1 recipe pid_5 (1, 2 or 7 comps only) or OBX name codes | XPN | string | 3-6 comps -> both null (F3) | other repetitions dropped | F3 (DV-29) |
| middle_initial | PID-5 rep1 c3 raw (not via recipe) or OBX | XPN | string | | filled even when the recipe failed | F3 |
| patient_class | PV1-2 rep1 c1 | IS | string | | | ok |
| patient_id_pid / patient_id_obx | PID-3 recipe / OBX mrn of the message | | string | | no warning when they disagree | DV-11 fix pending |
| extras | MSH raw only | | | | irrelevant here | drop |
| (missing) | ADT event code, message offset | | | | discharge rows indistinguishable from admits (F11) | add |

### Legacy kinds (context only)
`common` (numeric_sample, alarm, waveform_segment, lab_result): `hospital` = MSH-4, `deployment` = "deployment or site tag",
`profile` = parsing profile, `channel_id` = "OBX-3 channel id", lab `code` = OBX-3 code: the same names carry different sources in
the bed kinds (F7). Retire with H6.

## (b) Findings, ranked (what / where / impact -> fix, files)

F1 high. Waveform period: `oru()` scans all OBX of the OBR first, keeping only the LAST period value, then writes every sample row
with it (bed_rows.cpp L465-491, L552). Owner rule: a period OBX applies to the waveform OBXes since the previous period (wave, period,
wave, wave, period). Impact: wrong `sample_period_ms` (time axis) when an OBR has channels at different rates. Fix: keep a pending
list of sample rows; on a period OBX assign its value to the pending rows; rows after the last period: null + count
`numbers.no_period` (owner confirm, O-6). Files: core/src/bed_rows.cpp, core/tests/bed_rows_test.cpp, eval/tests/python/differential/test_baseline_dv.py (DV-18).

F2 high. Empty PID-3 (PID present) writes a patient_to_bed row with null `patient_id` (bed_rows.cpp L410-438, L710-713; HL7CORE_PY.md
3.7 and section 4 "a null patient_id row can win"). DV-12 decision: no pid -> no patient_to_bed update. Impact: a null-patient row
wins the join and blanks a valid earlier mapping. Fix: skip the observation when the resolved `patient_id` is empty (any source),
count `patient_to_bed.dropped_no_pid` and warn (O-5 confirms "no pid" covers empty/unparsable PID-3). Files: bed_rows.cpp,
bed_rows.hpp (report), session.py (Report doc), testing/join.py doc, HL7CORE_PY.md 3.7/4, tests.

F3 high. PID-5 recipe pid_5 (profiles/base.yaml L26-31) accepts only 1, 2 or 7 components: a standard XPN `DOE^JANE^Q` or
`DOE^JANE^Q^JR` gives null given/family (counted `recipe`) while `middle_initial` (raw c3, bed_rows.cpp L359) is filled. Only
rep1 is read; owner wants all repetitions (L legal, A alias). Fix: pid_5 total over 1..14 comps (family c1, given c2, middle c3);
pick the repetition with XPN.7 = `L`, else the first; store PID-5 whole field (all reps) as `patient_name`. Files: profiles/base.yaml,
bed_rows.cpp header(), profile goldens (tools/gen_profile_goldens.py output, REQ-021 check), emory.profile.json recompile.

F4 high. Recipes are not total over standard component counts (profiles/base.yaml): pid_3 fails for 6+ comps (CX `123^^^HOSP^MR^FAC`
-> null patient id); obx_3 fails for 4+ comps (CWE with alternate coding -> null channel, default channel_type, a period OBX not
recognised, vendor patient codes missed); obx_6 fails for 2 or 4+ comps and returns c1 (code) for 1 comp but c2 (text) for 3 comps.
Fix: pid_3 c1 for any comp count (and select the rep by CX.5 type, F12); obx_3 rules for >= 3 comps use c1..c3; unit = OBX-6
whole field (O-3) or obx_6 = c2 if non-empty else c1 for any count. Files: profiles/base.yaml, goldens, emory.profile.json.

F5 high. Owner decisions of 2026-10-29 not yet implemented (checked in code): MSH-3/4/21 whole field (c1 + extras now, bed_rows.cpp
L333-340); OBR-4 / OBX-3 whole field (c1/c2 and recipe name now; alarm `code` is already whole); obx_id/obx_subid/obx_instance_id
(composite channel_id now); event_code_msh/_evn still emitted; OBR-8 empty -> OBR-7 (not applied, L452); fraction > 9 digits ->
round to 9 (time.cpp L152 rejects `bad_char`); PID-5 repetitions; unknown kind -> warning + table, unusable -> errors table (only
counters exist; Outcome/Report carry no rows); missing PID in a bed message -> warn + count (no counter); DV-11 disagreement
warning; verify_message warns (compat raises NotImplementedError, compat.py L319-320, L450-451); compat dedup (DV-17, compat.py
L110-121) and first-stay logic (DV-09, L400-430) still present; compat `seg_id` (DV-33, L271) still added. Work items in (d).

F6 medium. Duplicate columns: `hospital_pv1` is written from `h.hospital` (bed_rows.cpp L315, L318), always equal to `hospital`;
`channel_id_obx4_21` equals `channel_id` in numeric/waveform (L520-521). Fix: drop both (W2, W4).

F7 medium. Same name, different source or semantics: `hospital` (legacy common MSH-4, bed PV1-3 recipe); `deployment` (legacy "site
tag", bed MSH-11 processing id); `profile` (hl7lite MSH-21 char vs hl7core profile name); `channel_id` (legacy OBX-3 id, bed OBX-4:OBX-21);
`code` (alarm OBX-3 whole, lab OBX-3 c1); OBX-3 is `channel` in numeric/waveform but `code` in alarm. common.yaml bed_common doc still
says `msg_profile` = "MSH-21 component 1". Fix: one name per field across kinds (target spec (c)): `processing_id`, `obx_id`, `channel`
everywhere; legacy names stay only in legacy kinds and compat.

F8 medium. `channel_id` is ":" (a non-empty sentinel) when OBX-4 and OBX-21 are both empty (bed_rows.cpp L517-522), against "nulls,
never sentinels" (common.yaml header). Removed by W4 (obx_subid/obx_instance_id as separate nullable columns).

F9 medium. Missing minimal columns: OBX-11 observation result status (F/C/X/R...: needed to apply corrections and drop cannot-obtain
rows) in all OBX kinds; the OBX position in the message (today only the extras ordinal; lost when extras go); optional OBX-18
equipment instance (IHE PCD device identity), OBR-3 filler order number, MSH-12 version id. Fix: W5.

F10 medium. Waveform period unit is fixed by the profile (`sample_period: {unit: ms}`); the period OBX's OBX-6 is not read.
A period in s or us (MDC_DIM_SEC, MDC_DIM_MICRO_SEC) is mis-scaled by 1000x. Fix: read OBX-6 of the period OBX; convert ms/s/us;
unknown unit -> null + count. Files: bed_rows.cpp, ihe_pcd.yaml (unit becomes default), tests.

F11 medium. Every ADT trigger emits a patient_to_bed source-0 row at PV1-3 (bed_rows.cpp L689), including A03 discharge, A11 cancel
admit, A13 cancel discharge; the row carries no event code, so a discharge looks like presence in the bed it leaves. A17 (swap,
two PID/PV1 pairs) uses only the first pair; A34/A40 MRG ignored. Fix: add `event_code` to patient_to_bed (null for ORU) so the query
filters; optional profile list of p2b-emitting events (O-7). Files: schema/patient_to_bed.yaml, bed_rows.cpp put_p2b, join.py.

F12 low. PID-3 is a repeating CX list: rep1 only, and every repeated PID-3 counts `errors.shape` (noise); the MRN may be a later
repetition (CX.5 = MR). Fix: profile option `pid_3.id_type` picks the repetition, else first; whole PID-3 in `patient_id_raw` (W7).

F13 low. HL7 explicit null `""` is mapped to null only for OBX patient names (`name_or_empty`, L157); other string columns keep the
two-quote text (e.g. PID-18 `""`, PV1-3 `""` -> recipe input). Fix (O-8): `Row::str` maps `""` to null for nullable columns.

F14 low. A bed message without PID drops its patient observations with no counter or warning (L710; ISS-137 counts only the ADT
reject). DV-12 wants warn + count. Fix: count `patient_to_bed.dropped_no_pid` (shared with F2). O-5: should OBX-code patient
observations (source 2) survive a missing PID segment? Today they are dropped too.

F15 low. DV-11 (patient_id_pid != patient_id_obx -> warning) not implemented. Fix: count `patient_to_bed.pid_conflict` + warning.

F16 low. Excess per row: `profile` (constant per Session -> batch/Outputs metadata); `extras` on patient_to_bed (MSH raw only);
`nsamp` (= len(samples)); `event_tz_offset_min` (keep only if consumers need local event time). `msg_tz_offset_min` is the only
offset kept for OBR/OBX times (they have none): acceptable, documented.

F17 low. Inconsistent fill in patient_to_bed: on source-2 rows `visit_id_pid18`/`visit_id_pv119` are null while `patient_id_pid`
is filled on every row (L410-417 vs L434). The OBX patient value is OBX-5 rep1 whole (components included) and only the first
`obx_codes` OBR is scanned (L698). Fix: fill all candidate columns from the header on every row; mrn/visit = OBX-5 c1.

F18 low. Waveform OBR: OBX that are neither OBX-2 = NA nor the period are skipped with no count (L490). Fix: count `rows.skipped_obx`.

F19 note. EVN-2 is the recorded time; EVN-6 (event occurred) is the clinical time when present. Owner chose EVN-2 (DV-24); no change.

F20 low (docs). The register cites missing test files: eval/tests/python/differential/test_core_rows.py, test_time_engines.py,
test_engine_parity_app.py (DV-01, 02, 05, 08, 32) and eval/tests/python/differential/test_threading.py (DV-27; the file is
eval/tests/python/hl7core_py/test_threading.py). HL7CORE_PY.md section 5 lists the same missing files; sections 3.1, 3.3-3.7, 7 (items 11, 14,
16, 17, 21, 22, 31, 36) are superseded by the register decisions. Fix: W12.

## (c) Target column spec (proposal)

Names keep current spelling where the meaning is unchanged. `W` = whole field, all repetitions, escapes untouched, one string.

msg_header group (all bed kinds, patient_adt_event; = bed_common renamed in place): control_id str (MSH-10 rep1), seq int32,
msg_time_ns ts?, msg_tz_offset_min int16?, hl7_type str (MSH-9 W; dispatch reads c1/c2), source_app str? (MSH-3 W),
hospital_msh4 str? (MSH-4 W; O-1: rename `sending_facility`), processing_id str? (MSH-11 c1; was `deployment`), msg_profile str?
(MSH-21 W), version_id str? (MSH-12 c1, optional), hospital/bed_unit/bed_id str? (PV1-3 recipe pv1_3), bed_raw str? (PV1-3 W),
source_offset int64, source_length int32. Dropped: profile (-> Outputs/Batch metadata), hospital_pv1, extras.

obx group (bed_numeric_sample, bed_alarm, bed_waveform_segment): src str? (OBR-21), service str? (OBR-4 W), service_code str?
(OBR-4 c1; dispatch key), obr_start_ns ts? (OBR-7), obr_end_ns ts? (OBR-8, empty -> OBR-7), obx_time_ns ts? (OBX-14),
obx_id str? (OBX-3 W), obx_subid str? (OBX-4 W), obx_instance_id str? (OBX-21 W), channel str? (OBX-3 recipe name; all three kinds),
channel_type str?, value_type str? (OBX-2), unit str? (OBX-6 W, O-3), ref_range str? (OBX-7 W), abnormal_flag str? (OBX-8 W),
status str? (OBX-11, new), obx_seg int32 (0-based segment index of the OBX in the message, new). Dropped: service_name
(derivable from `service`; O-2), channel_id, channel_id_obx4_21, channel_id_obx3, alarm `code`.
- bed_numeric_sample: + value float32? (OBX-5 first number; fraction rule unchanged), value_text str? (OBX-5 W, set only when
  OBX-5 is non-empty and value is null, inexact or has more than one token).
- bed_alarm: + value_text str? (OBX-5 W, always when non-empty).
- bed_waveform_segment: + sample_period_ms float32? (per F1/F10), samples list<float32> (bad -> NaN), samples_text str? (OBX-5 W,
  set only when a token is bad or inexact; O-4: or drop); nsamp kept or dropped (O-4).

patient_adt_event: msg_header + event_code str (MSH-9 c2 else EVN-1), event_time_ns ts? (EVN-2; owner name `event_time`, `_ns`
suffix kept by convention), event_tz_offset_min int16? (O-4), patient_id str?, visit_id str? + visit_id_pid18, visit_id_pv119
(DV-15), prior_hospital/prior_bed_unit/prior_bed_id str?, prior_bed_raw str? (PV1-6 W, new). Dropped: event_code_msh, event_code_evn.

patient_to_bed: hospital, bed_unit, bed_id str?, bed_raw str? (new), time_ns ts?, source uint8, control_id str, seq int32,
source_offset int64 (new; message key, joins to the other tables), event_code str? (new, ADT only, F11), patient_id str (non-empty
by construction after F2), patient_id_raw str? (PID-3 W, new), visit_id str?, visit_id_pid18, visit_id_pv119 (every row),
patient_id_pid, patient_id_obx str? (every row), patient_name str? (PID-5 W, new), given_name, family_name, middle_initial str?
(from the XPN.7 = L repetition, else first), patient_class str?. Dropped: extras.

New tables (DV-22/DV-37): message_unrouted (unknown kind, warning) and message_error (rejected: utf8, parse, multiple_msh,
missing_pid): control_id str?, msg_time_ns ts?, hl7_type str?, code str (unknown_kind / reject code), source_offset int64,
source_length int32, text str (whole message; O-9 caps size). Report counters stay; Python logs one warning per take with counts.

## (d) Implementation work items

| # | item | files | test impact |
|---|---|---|---|
| W1 | MSH whole fields: source_app, hospital_msh4, msg_profile = W; deployment -> processing_id (c1); drop msh_full/put_msh_extras | schema/common.yaml, bed_rows.cpp header()/put_bed_common/put_p2b | schema regen (core/tools/schemagen -> core/generated/records/*), record_version bump x5, ABI column layout (HL7C_ABI_VERSION stays 5 unless layout is pinned; decide), bed_rows_test, test_session, test_baseline_dv DV-13 pin, compat `deployment` mapping, divergence DV-13 -> done |
| W2 | drop `profile` column (-> Outputs.profile), `hospital_pv1`, `extras` from bed kinds and patient_to_bed | schema/common.yaml, bed_*.yaml, patient_to_bed.yaml, bed_rows.cpp Row::end/extra, session.py (Outputs) | regen, test_threading digests, test_session, _harness column lists, compat `_alarm_text` (needs W3) |
| W3 | value_text (numeric when inexact/multi, alarm always), samples_text W (waveform); remove positional OBX extras | bed_rows.cpp oru(), schema bed_*.yaml | regen, bed_rows_test, DV-19 row reworded, compat `_alarm_text` -> `value_text` |
| W4 | obx_id/obx_subid/obx_instance_id (W of OBX-3/4/21); service (OBR-4 W); drop channel_id, channel_id_obx4_21, channel_id_obx3, alarm code, (O-2) service_name; channel on alarm | schema bed_*.yaml, bed_rows.cpp oru() | regen, DV-02/03/16 pins, compat rebuilds legacy channel_id = obx_subid:obx_instance_id and msg_type = service c2 |
| W5 | add status (OBX-11), obx_seg; optional version_id (MSH-12), equipment (OBX-18) | schema, bed_rows.cpp | regen, new Catch2 cases |
| W6 | waveform period per preceding waves (F1) + period unit from OBX-6 (F10) + skipped-OBX count (F18) | bed_rows.cpp oru(), profiles/vendor/ihe_pcd.yaml, emory.profile.json | bed_rows_test, DV-18 pin + regression test, compat `pd_samp_ms` unchanged |
| W7 | recipes total (F4): pid_3 any comps + CX.5 rep select (F12); obx_3 >= 3 comps; obx_6 / unit per O-3; pid_5 1..14 comps + L-rep select (F3) | profiles/base.yaml, recipe/profile option for id_type, bed_rows.cpp header() | profile goldens regen (tools/gen_profile_goldens.py), REQ-021 parity check, emory.profile.json, base examples, DV-29 row |
| W8 | patient_to_bed: patient_name, patient_id_raw, event_code, source_offset, bed_raw; candidates on every row (F17); OBX mrn/visit = OBX-5 c1 | schema/patient_to_bed.yaml, common.yaml patient_common, bed_rows.cpp put_p2b/obx_codes | regen, join.py PATIENT_COLUMNS, compat get_pid_loc_mapping, compat _split_rows can use source_offset |
| W9 | no-pid policy (F2/F14): skip empty-pid observations, count dropped_no_pid, warn; pid_conflict count (F15) | bed_rows.cpp/.hpp report, session.py Report doc, testing/join.py doc | DV-11/DV-12 pins, test_session, app parity expected diffs (eval/tests/python/hl7lite/versions.py) |
| W10 | ADT: drop event_code_msh/_evn; prior_bed_raw | schema/patient_adt_event.yaml, bed_rows.cpp add() | regen, DV-24 pin |
| W11 | time: OBR-8 empty -> OBR-7; fraction > 9 digits rounded to 9 (carry into seconds) | bed_rows.cpp oru(), core/parse/parsers/time.cpp | time tests (Catch2), DV-05/DV-40/DV-41 pins, digests if fixtures change |
| W12 | message_unrouted / message_error outputs + warnings | new schema kinds, bed_rows.cpp add() reject/unknown paths, c_api, session.py Outputs | new kinds (ABI kind ids append-only: 10, 11), regen, test_session, DV-22/37 |
| W13 | compat minimal: remove _dedup (DV-17), update_patient_info first-stay (DV-09; keep a pass-through or skip), seg_id (DV-33); verify_message -> warnings.warn + continue (DV-31) | testing/compat.py, eval/tests/python/hl7lite/versions.py | eval/tests/python/hl7lite --backend=hl7core expected-diff entries, test_baseline_dv L578-582 (expects raise), test_app_parity |
| W14 | docs: HL7CORE_PY.md 3.x/5/7 to the target spec; common.yaml docs; register test paths (F20); register rows -> done | docs/HL7CORE_PY.md, docs/HL7LITE_HL7CORE_DIVERGENCES.md, schema docs | none |

Order: W7 (recipes, no schema change) -> W6, W11 (behaviour, no schema) -> W1-W5, W8, W10 in one schema bump -> W9 -> W12 -> W13 -> W14.
One schema bump for W1-W5/W8/W10 keeps regen, digest and differential-pin churn to one pass.

Owner questions: O-1 rename hospital_msh4 -> sending_facility, source_app -> sending_app? O-2 drop service_name? O-3 unit = OBX-6
whole, or parsed (c2 else c1)? O-4 keep nsamp, samples_text, event_tz_offset_min? O-5 "no pid" includes empty/unparsable PID-3, and
do OBX-code observations survive a missing PID? O-6 waves after the last period OBX: null period or the last one? O-7 which ADT
events emit patient_to_bed? O-8 map HL7 `""` to null everywhere? O-9 raw text size cap in error tables.

## (e) Compat layer (eval/tests/support/python/hl7core_testing/compat.py): what it must keep

| function | used by | status | DV |
|---|---|---|---|
| install() + module shims / _Finder skip loader | eval/tests/python/conftest.py --backend=hl7core | needed | DV-B6-01 |
| set_profile / get_profile | conftest, test_app_parity, test_baseline_dv | needed | - |
| hl7_data_factory + HL7ORUData/HL7WaveformData/HL7ADTData (_Rec) | test_hl7_parsing, test_golden, test_smoke, test_legacy_app | needed | DV-30, DV-34 |
| _Rec.to_row_dicts / to_row_json (legacy names, values as float32 repr) | test_hl7_parsing, test_golden, convert_msg_to_json | needed | DV-19, DV-35 |
| _Rec header-first own-patient fill (pid/first/last on bed rows) | test_hl7_parsing, test_legacy_app | needed | DV-11 |
| _Rec.get_pid_loc_mapping | read_hl7_file, test_legacy_app | needed | DV-25 |
| _dedup (last OBX of a channel wins) | test_golden/test_hl7_parsing row counts | could drop (owner: remove) | DV-17 |
| _alarm_channel / _alarm_text (alarm channel from code, text from extras) | to_row_dicts alarm rows | needed, rebased on channel/value_text after W3/W4 | DV-16 |
| tokenize_hl7_message / HierarchicalMessage (raw-text holders, skip on token access) | test_hl7_parsing, test_golden, test_smoke, test_legacy_app | needed | DV-B6-02 |
| convert_msg_to_json | test_hl7_parsing, test_golden, test_smoke, test_legacy_app | needed | - |
| extract_bed_channel_data (pat_fn/pat_ln rename) | test_legacy_app, read_hl7_file | needed | - |
| extract_bed_channel_data seg_id/dir/file columns | test_legacy_app parquet layouts | could drop seg_id (owner: no compat impl) | DV-33 |
| read_hl7_file (add_list batching, _split_rows, stay join) | test_smoke, test_legacy_app, test_app_parity, test_baseline_dv | needed | DV-08, DV-32 |
| read_hl7_file verify_message -> NotImplementedError | test_baseline_dv DV-31 | needed, change to warn + continue | DV-31 |
| update_patient_info (A,B,A first-stay) | test_legacy_app, read_hl7_file, test_app_parity | could drop (owner: remove first-stay; tests then pin expected diffs) | DV-09, DV-10 |
| read_hl7_file_for_segment (raw-text field picker) | test_legacy_app (19 uses) | needed (pure text, no hl7core logic) | - |
| missing_values | test_legacy_app (2), test_datatypes (skipped) | needed | DV-34 |
| extract_bed_id (prof.recipe pv1_3) | test_bed_id (skipped module) | could drop | DV-B6-01, DV-38 |
| get_file_list / file_sort_key | test_smoke, test_legacy_app | needed | - |
| parquet writers/loaders (write_hl7data_parquet, hl7_to_parquet_bed/_direct, finalize_parquet, load_direct_parquets, load_bed_parquet(s)(2), _drop_duplicates) | test_parquet_roundtrip, test_legacy_app, test_smoke | needed | - |
| parse_message_outcome | no test caller found | could drop | - |
