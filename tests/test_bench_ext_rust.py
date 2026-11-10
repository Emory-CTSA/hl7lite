"""Rust hl7-parser bench runner (bench/runners/rust/*): equal-work extract/records/tokenize rows, conformance forms and batched modes
for this one contestant. Thin: bodies are the `check_*` functions of tests/bench_support.py.
frugal: verifies ISS-169, verifies ISS-168, verifies ISS-173, verifies ISS-189, verifies ISS-187
"""
import re

import pytest

from tests import bench_support as S
from tests.bench_support import canon, forms_dir  # noqa: F401  fixtures

RUST = ["rust"]
CONTESTANT = ["rust-hl7-parser"]


@pytest.mark.parametrize("name", RUST)
def test_native_runner_matches_oracle_on_fixtures(name):
    S.check_native_runner_matches_oracle_on_fixtures(name)


@pytest.mark.parametrize("name", RUST)
def test_native_runner_matches_oracle_on_corpus_heads(name):
    S.check_native_runner_matches_oracle_on_corpus_heads(name)


@pytest.mark.parametrize("name", RUST)
def test_native_extract_row_counts_and_errors(name, tmp_path):
    S.check_native_extract_row_counts_and_errors(name, tmp_path)


@pytest.mark.parametrize("name", RUST)
def test_fraction_seconds_up_to_6_digits_agree_with_python(name, tmp_path):
    """frugal: verifies ISS-194  native timestamp reading equals the Python datetime value for fractions of 0..6 digits."""
    S.check_fraction_seconds_up_to_6_digits_agree_with_python(name, tmp_path)


@pytest.mark.parametrize("name", RUST)
def test_checksum_equals_python_reference_on_fixtures(name, tmp_path):
    """frugal: verifies ISS-168  checksum = python-hl7 reference on the committed fixtures."""
    S.check_checksum_equals_python_reference_on_fixtures(name)


@pytest.mark.parametrize("name", RUST)
def test_checksum_equals_python_reference_on_corpus_heads(name, tmp_path):
    """frugal: verifies ISS-168  checksum = python-hl7 reference on bench/corpus heads."""
    S.check_checksum_equals_python_reference_on_corpus_heads(name)


@pytest.mark.parametrize("name", RUST)
def test_records_row_carries_the_checksum(name, tmp_path):
    """frugal: verifies ISS-168  smoke `--task records`."""
    S.check_records_row_carries_the_checksum(name, tmp_path)


# frugal: verifies ISS-173
def test_rust_tokenize_counts_values_after_the_clock():
    s = S._text("rust", "src", "main.rs")
    body = s[s.index("fn process(rec: &str"):s.index("fn raw_values(")]
    assert "raw_values(" not in body and "bytes().filter" not in body
    # ISS-189: the untimed loop over the call's records follows the clock stop
    assert re.search(r"let d_rec = t0\.elapsed\(\)[\s\S]{0,600}?if !records && !extract && ok \{ raw_values\(r, &mut w\.c\); \}", s)
    assert "let d = d_rec;" in s


# frugal: verifies ISS-173
@pytest.mark.parametrize("name", RUST)
@pytest.mark.parametrize("fixture", ["extract_edge", "vitals"])
def test_native_tokenize_row_counts_are_the_lexical_counts(name, fixture, tmp_path):
    S.check_native_tokenize_row_counts_are_the_lexical_counts(name, fixture, tmp_path)


@pytest.mark.parametrize("task", S.CONF_TASKS)
@pytest.mark.parametrize("contestant", CONTESTANT)
# frugal: verifies REQ-032
def test_forms_matrix(forms_dir, contestant, task):
    """frugal: verifies ISS-004."""
    S.check_forms_matrix(forms_dir, contestant, task)


@pytest.mark.parametrize("task", S.CONF_TASKS)
@pytest.mark.parametrize("contestant", CONTESTANT)
# frugal: verifies REQ-032
def test_error_field_format_invariants(forms_dir, contestant, task):
    """frugal: verifies ISS-004."""
    S.check_error_field_format_invariants(forms_dir, contestant, task)


@pytest.mark.parametrize("threads", [1, 4])
@pytest.mark.parametrize("contestant", CONTESTANT)
@pytest.mark.parametrize("canon", list(S.STREAMS), indirect=True)
# frugal: verifies REQ-032
def test_canonical_messages_bytes_and_positions(canon, contestant, threads):
    """frugal: verifies ISS-004."""
    S.check_canonical_messages_bytes_and_positions(canon, contestant, threads)


@pytest.mark.parametrize("name,tasks", [pytest.param("rust-hl7-parser", ("tokenize", "extract", "records"), id="rust-hl7-parser-tasks1")])
def test_external_runners_batched_equal_per_message(tmp_path, name, tasks):  # frugal: verifies ISS-189
    S.check_external_runners_batched_equal_per_message(tmp_path, name, tasks)


@pytest.mark.parametrize("name", CONTESTANT)
def test_external_runners_budget_zero_processes_all_records(tmp_path, name):  # frugal: verifies ISS-187
    S.check_external_runners_budget_zero_processes_all_records(tmp_path, name)
