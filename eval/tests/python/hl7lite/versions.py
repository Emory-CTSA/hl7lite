"""Per-version expectations. Keys are node ids relative to eval/tests/python/hl7lite/ (parametrized variants match too).

XFAIL: strict, behavior known to differ in that baseline. SKIP: the ref lacks the module (those modules also use
pytest.importorskip, since they fail at import: test_time_dst.py, test_time_fast.py need hl7_time/hl7_time_fast/TimeStream).
"""
GROUP_A = "Group A defect register"

XFAIL = {
    "0.1.0": {
        "test_golden.py::test_vitals_empty_obx5": GROUP_A,
        "test_legacy_app.py::test_read_empty_file_returns_nothing": GROUP_A,
        "test_legacy_app.py::test_read_whitespace_chunk_is_skipped": GROUP_A,
        "test_legacy_app.py::test_segment_scan_whitespace_chunk_is_skipped": GROUP_A,
        "test_legacy_app.py::test_read_patient_change_across_files": GROUP_A,
        "test_legacy_app.py::test_read_vitals_fixture": GROUP_A,
        "test_legacy_app.py::test_read_single_patient_oru_fixture": GROUP_A,
        "test_legacy_app.py::test_read_merge_fills_missing_patient_fields_from_bed": GROUP_A,
        "test_legacy_app.py::test_row_dicts_have_pat_fn_and_pat_ln": GROUP_A,
        "test_legacy_app.py::test_read_unknown_obr_type_is_skipped": GROUP_A,
        "test_legacy_app.py::test_empty_obx5_value_converts": GROUP_A,
        "test_legacy_app.py::test_update_open_ended_stay_uses_int_sentinel": GROUP_A,
        "test_legacy_app.py::test_extract_bed_channel_data_vitals": GROUP_A,
        "test_legacy_app.py::test_segment_repeated_segments_are_distinct": GROUP_A,
        "test_legacy_app.py::test_segment_repeating_field": GROUP_A,
        "test_legacy_app.py::test_segment_verify_message_clean": GROUP_A,
        "test_legacy_app.py::test_segment_verify_message_logs_bed_mismatch": GROUP_A,
        "test_legacy_app.py::test_segment_verify_missing_pd_samp_raises_value_error": GROUP_A,
        "test_legacy_app.py::test_segment_verify_message_waveform": GROUP_A,
        "test_legacy_app.py::test_read_oru_verify_message": GROUP_A,
        "test_legacy_app.py::test_bed_writer_groups_names_and_appends": GROUP_A,
        "test_legacy_app.py::test_direct_writer_names_by_dir_and_index_and_appends": GROUP_A,
        "test_legacy_app.py::test_finalize_parquet_is_a_noop": GROUP_A,
        "test_legacy_app.py::test_writer_accepts_rows_from_extract": GROUP_A,
        "test_legacy_app.py::test_loaders_handle_hl7_type_list_column": GROUP_A,
        "test_legacy_app.py::test_load_direct_parquets_dedups_and_windows": GROUP_A,
        "test_legacy_app.py::test_load_direct_parquets_orders_by_numeric_suffix": GROUP_A,
        "test_legacy_app.py::test_load_bed_parquet_single_bed_and_errors": GROUP_A,
        "test_legacy_app.py::test_load_bed_parquets2_merges_files_per_bed_and_dedups": GROUP_A,
        "test_legacy_app.py::test_load_bed_parquets_batched_yields_dicts": GROUP_A,
        "test_legacy_app.py::test_load_bed_parquets_window_over_beds": GROUP_A,
        "test_legacy_app.py::test_load_bed_parquets_unbatched_returns_dict": GROUP_A,
        "test_legacy_app.py::test_load_bed_parquets_no_files_is_none": GROUP_A,
        "test_legacy_app.py::test_load_bed_parquets_reads_bed_writer_output": GROUP_A,
        "test_legacy_app.py::test_corpus_slice_read_hl7_file": GROUP_A,
        "test_legacy_app.py::test_bed_writer_ids_cannot_escape_output_dir": GROUP_A,
    },
    "0.1.5": {},  # the stateful-fold tests (test_time_dst.py) are n/a here: module skipped
}
SKIP = {
    "0.1.0": {},
    "0.1.5": {},
}

# --backend=hl7core (eval/tests/python/hl7core_py/compat.py, B6): where hl7core intentionally differs. Every reason names a row of
# docs/HL7LITE_HL7CORE_DIVERGENCES.md (status pending until the owner decides). Never weaken an assertion to clear one.
# Modules that skip at import (compat raises a skip naming DV-B6-01): test_bed_id, test_datatypes, test_leap_second_refs,
# test_string_utils, test_time_dst, test_time_fast, test_tokenizer (hl7lite internals with no hl7core counterpart).
_TOK = "DV-B6-02: tokenizer token lists / HierarchicalMessage segment attributes are not exposed"
_VER = "DV-31: verify_message warns unsupported on hl7core"
_API = "DV-B6-01: hl7lite package/module internals have no hl7core counterpart"
XFAIL["hl7core"] = {
    "test_hl7_parsing.py::TestHierarchicalMessage::test_missing_pid_raises": "DV-23: missing PID is accepted (patient_id null)",
    "test_hl7_parsing.py::TestHierarchicalMessage::test_missing_pv1_raises": "DV-23: missing PV1 is accepted (null bed)",
    "test_hl7_parsing.py::TestHL7DataFactory::test_to_row_dicts_has_required_keys":
        "DV-18: a waveform OBR without a sample (NA) OBX yields no row",
    "test_hl7_parsing.py::TestConvertMsgToJson::test_result_is_valid_json":
        "DV-18: a waveform OBR without a sample (NA) OBX yields no row (empty JSON)",
    "test_legacy_app.py::test_read_unknown_obr_type_is_skipped": "DV-02: dispatch on OBR-4 c1, an unknown c2 is not rejected",
    # frugal: ISS-147  compat has no first-stay logic (DV-09) and no seg_id (DV-33)
    "test_legacy_app.py::test_read_same_patient_again_keeps_oldest_row": "DV-09: no first-stay logic, every observation is kept",
    "test_legacy_app.py::test_read_patient_change_across_files": "DV-09: no first-stay logic, stays are not closed",
    "test_legacy_app.py::test_update_single_patient_keeps_oldest_and_dedups_history": "DV-09: no first-stay logic",
    "test_legacy_app.py::test_update_patient_change_closes_previous_stay": "DV-09: stays are not closed by the next patient",
    "test_legacy_app.py::test_extract_bed_channel_data_vitals": "DV-33: no seg_id column",
    "test_legacy_app.py::test_extract_bed_channel_data_waveform_and_default_seg": "DV-33: no seg_id column",
}
# In-file strict xfails (hl7lite defects) that hl7core passes: the marker is dropped for the hl7core backend.
XPASS = {"hl7core": {
    "test_legacy_app.py::test_update_patient_bounce_a_b_a": "DV-09: A,B,A keeps every observation (ISS-113)","test_golden.py::test_lab_keeps_repeated_analytes": "DV-17: one row per OBX, no dedup (R-22)"}}
SKIP["hl7core"] = {
    "test_golden.py::test_adt_hierarchy": _TOK,
    "test_hl7_parsing.py::TestTokenizeORU::test_segment_count": _TOK,
    "test_hl7_parsing.py::TestTokenizeORU::test_msh_message_type_parsed": _TOK,
    "test_hl7_parsing.py::TestTokenizeORU::test_obr4_waveform_code": _TOK,
    "test_hl7_parsing.py::TestTokenizeADT::test_segment_count": _TOK,
    "test_hl7_parsing.py::TestTokenizeADT::test_msh_message_type_parsed": _TOK,
    "test_hl7_parsing.py::TestHierarchicalMessage::test_msh_attribute_set": _TOK,
    "test_hl7_parsing.py::TestHierarchicalMessage::test_pid_attribute_set": _TOK,
    "test_hl7_parsing.py::TestHierarchicalMessage::test_pv1_attribute_set": _TOK,
    "test_hl7_parsing.py::TestHierarchicalMessage::test_obrs_list_populated": _TOK,
    "test_hl7_parsing.py::TestHierarchicalMessage::test_obx_nested_under_obr": _TOK,
    "test_hl7_parsing.py::TestHierarchicalMessage::test_evn_stored_for_adt": _TOK,
    "test_legacy_app.py::test_read_adt_only_verify_message_skips_adt": _VER,
    "test_legacy_app.py::test_read_oru_verify_message": _VER,
    "test_legacy_app.py::test_segment_verify_message_clean": _VER,
    "test_legacy_app.py::test_segment_verify_message_logs_bed_mismatch": _VER,
    "test_legacy_app.py::test_segment_verify_message_skips_adt": _VER,
    "test_legacy_app.py::test_segment_verify_missing_pd_samp_raises_value_error": _VER,
    "test_legacy_app.py::test_segment_verify_message_waveform": _VER,
    "test_smoke.py::test_import_hl7lite": _API,
    "test_smoke.py::test_version_is_semver": _API,
    "test_smoke.py::test_import_datatypes": _API,
    "test_smoke.py::test_import_string_utils": _API,
    "test_smoke.py::test_cython_parse_time": _API,
    "test_smoke.py::test_cython_sanitize_unicode": _API,
}
