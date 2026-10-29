# Plan: hl7core minimal, consistent extraction (owner decisions 2026-10-29), compat shrink

## Context
Owner review of the divergence register (docs/HL7LITE_HL7CORE_DIVERGENCES.md, 21 accepted / 18 fix / 4 merged) and a
read-only review of hl7core output columns (docs/HL7CORE_REVIEW.md, findings F1-F20, work items W1-W14, target spec (c),
compat table (e)). Goal: hl7core extracts the minimal data a database needs, with HL7-standard field semantics and
native types; anything not parsed to a native type is stored as a whole-field (or whole-segment) string; no
component-level `extras`. The hl7lite compat layer stays minimal. Supersedes the previous plan (B0-H6, done).

Owner resolutions: MSH-3/4/21 whole field, MSH-11 as code; DV-05/40 round to 9 fraction digits; verify_message warns
"unsupported" (QC is a later step); renamed ADT columns replace the *_msh/*_evn ones; DV-12/36: bed observations kept,
patient-centric observations dropped when pid missing (warn + count, never skip the message), OBR messages with no pid do
not update patient_to_bed.
Defaults taken for the review's open questions (owner may override): O-1 rename hospital_msh4 -> sending_facility and
source_app -> sending_app; O-2 drop service_name; O-3 unit = OBX-6 whole string; O-4 drop nsamp, keep samples_text (whole
OBX-5, only when a token is bad) and event_tz_offset_min; O-5 "no pid" = empty/unparsable PID-3, an observation survives
if its own source gives a non-empty patient id; O-6 waves after the last period OBX get a null period, counted; O-7 every
ADT event writes a patient_to_bed row with event_code; O-8 HL7 `""` maps to null; O-9 error tables keep the whole text with
a profile cap (default 1 MiB) and a truncated flag.

## Items to register (frugal-capture, dry run -> confirm -> --apply -> approve; each part_of REQ-068)
One issue per work item, ordered by depends_on (details and file lists: docs/HL7CORE_REVIEW.md section (d)):
- W7 recipes total (pid_3/pid_5/obx_3/obx_6 shapes) - no schema change - first
- W6 waveform period per preceding waves + OBX-6 unit + skipped-OBX count; W11 OBR-8 empty -> OBR-7 and fraction rounding
- W1-W5, W8, W10 ONE schema bump (msg header whole fields; drop profile/hospital_pv1/extras/channel_id*/service_name/nsamp/
  event_code_msh/_evn; add obx_id/obx_subid/obx_instance_id/service/status/obx_seg/value_text; patient_to_bed gains
  patient_name, patient_id_raw, event_code, source_offset, bed_raw)
- W9 no-pid policy + dropped_no_pid / pid_conflict counters + warnings (Python logs one warning per take)
- W12 message_unrouted and message_error outputs (kind ids append-only 10, 11) + ABI 5 additive
- W13 compat shrink: drop _dedup, first-stay in update_patient_info (keep get_pid_loc_mapping), seg_id, extract_bed_id,
  parse_message_outcome; verify_message -> warnings.warn("unsupported") and continue; rebase _alarm_channel/_alarm_text on
  obx_*/value_text; per-backend expected diffs in tests/hl7lite/versions.py
- W14 docs: HL7CORE_PY.md to the target spec; fix register test paths (F20: test_core_rows.py, test_time_engines.py,
  test_engine_parity_app.py, differential/test_threading.py do not exist); register rows -> `done` as each lands
- Re-run the real benchmark after the schema bump (idle machine) and import to the ledger

## Execution order and method
W7 -> W6+W11 -> schema bump (W1-W5, W8, W10) -> W9 -> W12 -> W13 -> W14 -> benchmark. One agent per step, at most two in
flight, only when files are disjoint (W13/W14 can overlap W12). Commit per step on p0-hl7core-plan; nothing pushed.
Each step: Catch2 tests next to the code, binding tests in tests/hl7core_py, differential pins updated to the new
behavior and labelled by DV id (never weakened), schema regen via core/tools/schemagen, digests regen (core/tests/digests.txt),
register rows moved to `done`. Compat: the minimum that keeps tests/hl7lite and tests/differential runnable; every
expected difference carries a DV id.

## Verification
cmake build + ctest (new Catch2 cases), `tools/test_matrix.sh asan`, full `.venv/bin/python -m pytest -q` (also `-m slow`
once at the end), `--backend=hl7core` and `--hl7lite-ref=0.2.0` runs for tests/hl7lite, `frugal index`, `frugal annotate
check`, profile parity (core/tests/profile_parity.cmake). No behavior change to hl7lite baselines.

## Risks
Schema bump changes record_version and digests (one pass); unit/period semantics (W6) need golden fixtures with
`wave, period, wave, wave, period` and an OBX-6 other than ms; recipe totality (W7) must not change existing parity goldens
without a DV row.
