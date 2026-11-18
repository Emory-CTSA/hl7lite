"""Go esequiel378 bench runner (eval/benches/runners/go/*): equal-work extract/records/tokenize rows, conformance forms and batched modes for
this one contestant. Thin: bodies are the `check_*` functions of eval/benches/tests/bench_support.py.
frugal: verifies ISS-169, verifies ISS-168, verifies ISS-173, verifies ISS-189, verifies ISS-187
"""
import re

import pytest

import bench_support as S
from bench_support import canon, forms_dir  # noqa: F401  fixtures

GO = ["go"]
CONTESTANT = ["go-esequiel378-hl7"]


@pytest.mark.parametrize("name", GO)
def test_native_runner_matches_oracle_on_fixtures(name):
    S.check_native_runner_matches_oracle_on_fixtures(name)


@pytest.mark.parametrize("name", GO)
def test_native_runner_matches_oracle_on_corpus_heads(name):
    S.check_native_runner_matches_oracle_on_corpus_heads(name)


@pytest.mark.parametrize("name", GO)
def test_native_extract_row_counts_and_errors(name, tmp_path):
    S.check_native_extract_row_counts_and_errors(name, tmp_path)


@pytest.mark.parametrize("name", GO)
def test_fraction_seconds_up_to_6_digits_agree_with_python(name, tmp_path):
    """frugal: verifies ISS-194  native timestamp reading equals the Python datetime value for fractions of 0..6 digits."""
    S.check_fraction_seconds_up_to_6_digits_agree_with_python(name, tmp_path)


@pytest.mark.parametrize("name", GO)
def test_checksum_equals_python_reference_on_fixtures(name, tmp_path):
    """frugal: verifies ISS-168  checksum = python-hl7 reference on the committed fixtures."""
    S.check_checksum_equals_python_reference_on_fixtures(name)


@pytest.mark.parametrize("name", GO)
def test_checksum_equals_python_reference_on_corpus_heads(name, tmp_path):
    """frugal: verifies ISS-168  checksum = python-hl7 reference on eval/benches/corpus heads."""
    S.check_checksum_equals_python_reference_on_corpus_heads(name)


@pytest.mark.parametrize("name", GO)
def test_records_row_carries_the_checksum(name, tmp_path):
    """frugal: verifies ISS-168  smoke `--task records`."""
    S.check_records_row_carries_the_checksum(name, tmp_path)


# frugal: verifies ISS-173
def test_go_tokenize_counts_values_after_the_clock():
    s = S._text("go", "main.go")
    body = s[s.index("func process(rec []byte"):]
    body = body[:body.index("\nfunc ", 10)]
    assert "rawValues" not in body
    # ISS-189: the untimed loop over the call's records follows the clock stop
    assert re.search(r"d := time\.Since\(t0\)[\s\S]{0,500}?if oks\[k\] \{[\s\S]{0,200}?rawValues\(r, &cs\)", s)
    assert re.search(r"if processFn\(r, extract, &pre, &pex\) \{\s*\n\s*rawValues\(r, &pre\)", s)


# frugal: verifies ISS-173
@pytest.mark.parametrize("name", GO)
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


@pytest.mark.parametrize("name,tasks", [("go-esequiel378-hl7", ("tokenize", "extract", "records"))])
def test_external_runners_batched_equal_per_message(tmp_path, name, tasks):  # frugal: verifies ISS-189
    S.check_external_runners_batched_equal_per_message(tmp_path, name, tasks)


@pytest.mark.parametrize("name", [pytest.param(n, marks=pytest.mark.slow) for n in CONTESTANT])  # ~4 s; the go budget-0 min-passes test stays (ISS-350)
def test_external_runners_budget_zero_processes_all_records(tmp_path, name):  # frugal: verifies ISS-187
    S.check_external_runners_budget_zero_processes_all_records(tmp_path, name)


# frugal: verifies ISS-314, verifies ISS-320  go-bugs5382-hl7 (--lib in the same module, ISS-317)
globals().update(S.new_contestant_tests(S.NEW_GO, legacy=True))


@pytest.mark.parametrize("name", S.first_per_language(CONTESTANT + S.NEW_GO))  # ISS-380: first per language in the default set
def test_budget_zero_min_passes_two_gives_two_passes(name, tmp_path):
    """frugal: verifies ISS-187  --budget 0 has no time stop: exactly --min-passes whole passes."""
    out = tmp_path / "o.json"
    lst = S.run_bench.write_list("g", [S.EDGE], tmp_path)
    cmd = S.runner_cmd(name, "extract", lst, out, budget="0")
    if cmd is None:
        pytest.skip(f"{name} not built")
    S.subprocess.run(cmd + ["--min-passes", "2"], check=True, capture_output=True, cwd=S.ROOT)
    assert S.json.loads(out.read_text())[0]["passes"] == 2
