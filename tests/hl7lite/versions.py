"""Per-version expectations. Keys are node ids relative to tests/hl7lite/ (parametrized variants match too).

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
