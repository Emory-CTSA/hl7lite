# Plan: hl7lite as a backward-compatible wrapper over hl7core (REQ-068 completion)

## Context
Owner ruling (2026-10-28): the hl7lite Python package exists for backward compatibility, including the parquet write.
It may be aligned more closely with hl7core (schema kinds, one time/sentinel convention). The updated wrapper is the
verification vehicle: if the old application's entry points run unchanged on the hl7core engine and produce equivalent
output, the old application is "mostly supported". Skip-and-log on a rejected message is accepted (D8).

State after ISS-107 (committed 4577cb5..62a859e): hl7core builds the adt/vitals/alarm/waveform rows and pat_infos, equal to
the Python oracle on the full corpus (46,987 messages, 0 differences). Still pure Python whatever the engine:
update_patient_info + the patient-to-bed merge in read_hl7_file, the history/current parquet I/O, convert_msg_to_json,
read_hl7_file_for_segment, io_utils/parquet_io.py (whole), hl7_ds/hl7_tokenizer/hl7_extractor_* .

## Untested old-application surface (no test today)
update_patient_info, hl7_to_parquet_bed, hl7_to_parquet_direct, load_bed_parquets (generator, ISS-011), load_direct_parquets,
finalize_parquet, read_hl7_file_for_segment, extract_bed_channel_data, read_hl7_file with real history/current parquet I/O,
verify_message=True, emory.fs_utils.get_file_list. Existing: golden JSON (tests/integration), parquet roundtrip on a
synthetic frame, test_core_rows (read_hl7_file with update_patient_info monkeypatched out).

## Decisions (made, from the owner's answers)
1. Keep skip-and-log for rejected messages on the hl7core path.
2. Python output columns stay the contract of the wrapper's public functions; alignment with the schema kinds happens
   in a mapping layer (see step 5), so existing consumers and parquet readers keep working.
3. One time/sentinel convention for patient info: epoch-ns int64 with INT64_MIN = open-ended (missing_values[int]).
   No '' in an int column; no split parquet files.
4. A blank (whitespace-only) chunk is record-separator noise (REQ-016): skip silently, count at debug level. A chunk
   with text that does not start with MSH is still rejected and logged.
5. Package profiles/site/emory.profile.json as package data (HL7LITE_PROFILE still overrides).

## Steps (each ends green: cmake --build build; frugal test; .venv/bin/python -m pytest -q; frugal index; annotate check)
Facts the plan rests on: the repo has no Parquet writer in C++ or the bindings (ISS-009 partial); all parquet goes through
fastparquet in io_utils/parquet_io.py (object_encoding keys use legacy names) and hl7_io.py:130-144 (patient info, no
dtype cast). The schema kinds (schema/*.yaml) differ from the legacy columns as below.

Legacy -> schema mapping (S5 implements it as a rename/derive table in one Python module, tested both ways):
- renames: msh_time->msh_time_ns, pid->patient_id, first_name/last_name->given_name/family_name, start_t/end_t->
  obr_start_ns/obr_end_ns, obx_start_t->obx_time_ns, UoM->unit, pd_samp_ms (string?)->sample_period_ms (float32?, waveform).
- type changes: values list<string> (+ values_nested) -> value float32 / value_text (numeric_sample), samples list<float32>
  (waveform); timestamps datetime64 -> int64 ns.
- legacy-only (kept in legacy layout, dropped or put in extras in schema layout): src, msg_type, values_nested.
- schema-only (derive or null in schema layout): seq, msg_tz_offset_min, source_app (MSH-3), bed_raw, patient_class,
  abnormal_flag, alarm code, source_offset/length, extras.
- semantic differences to settle by test, not by guess: profile (legacy = MSH-21 first component; schema = parsing
  profile), hospital (legacy PV1-3; schema MSH-4), visit_id (legacy PID-18 then PV1-19; schema PV1-19), channel_id source
  (OBX-4:OBX-21 vs OBX-3 id). Legacy behavior stays the default; schema layout is opt-in (`layout="schema"`).
- no legacy equivalents for adt event_code/event_time_ns and the whole lab_result kind: out of scope for the wrapper.

S1 Characterize the old application on real entry points (tests first, against the Python engine = oracle):
   end-to-end test of read_hl7_file with real history/current parquet I/O and update_patient_info on fixtures + corpus
   slices; tests for hl7_to_parquet_bed/direct, load_bed_parquets (the ISS-011 generator bug), load_direct_parquets,
   get_file_list, read_hl7_file_for_segment, verify_message=True. Defects found become strict xfail regression tests.
S2 Fix the known defects with the tests from S1 (ISS-012 R-02 a-c, whitespace chunk, ISS-011, ISS-014..016 where they
   reproduce): key names first_name/last_name vs pat_fn/pat_ln, one epoch-ns representation, INT64_MIN open-ended
   sentinel in update_patient_info shift fill and in the matcher.
S3 Package emory.profile.json as package data; test from an installed wheel in a temp venv (reuse tests/packaging).
S4 Engine parity for the whole wrapper: run S1's end-to-end suite under HL7LITE_ENGINE=python and =hl7core and require
   equal row dicts, pat_infos and equal parquet files (compare via pandas read, dtypes included).
S5 Align with the hl7core schema kinds: add the mapping module above; `read_hl7_file(..., layout="legacy"|"schema")` and
   the parquet writers accept the layout (default legacy, so existing parquet readers keep working); schema layout gets its
   own object_encoding/dtype table and a parquet roundtrip test; legacy and schema layouts must hold the same data
   (round-trip legacy -> schema -> legacy on the corpus except the documented legacy-only columns). The hl7core canonical
   form stays the cross-language contract; a native parquet writer in hl7core (ISS-009) is NOT part of this plan.
S6 Move the remaining pure-Python pieces that have a hl7core equivalent behind the engine switch (typed OBX.5 values,
   convert_msg_to_json), keeping the Python implementation as the oracle.
S7 Formal throughput gate for the hl7core extract path vs Python (corpus, 5 passes, core 5) and a short migration note
   (also closes ISS-010 partly).

## Verification
cmake --build build; ctest --test-dir build; .venv/bin/python -m pytest -q (both must be green, frugal test alone skips
pytest); the S4 engine-equality suite is the acceptance test for "old application mostly supported".
