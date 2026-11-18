"""Java HAPI bench runner (eval/benches/runners/java/*): equal-work extract/records/tokenize rows, conformance forms and batched modes for this
one contestant. Thin: bodies are the `check_*` functions of eval/benches/tests/bench_support.py.
frugal: verifies ISS-169, verifies ISS-168, verifies ISS-173, verifies ISS-189, verifies ISS-187
"""
import re

import pytest

import bench_support as S
from bench_support import canon, forms_dir  # noqa: F401  fixtures

JAVA = ["java"]
CONTESTANT = ["java-hapi-hl7v2"]


@pytest.mark.parametrize("name", JAVA)
def test_native_runner_matches_oracle_on_fixtures(name):
    S.check_native_runner_matches_oracle_on_fixtures(name)


@pytest.mark.parametrize("name", [pytest.param("java", marks=pytest.mark.slow)])  # ~42 s (JVM per file)
def test_native_runner_matches_oracle_on_corpus_heads(name):
    S.check_native_runner_matches_oracle_on_corpus_heads(name)


@pytest.mark.parametrize("name", JAVA)
def test_native_extract_row_counts_and_errors(name, tmp_path):
    S.check_native_extract_row_counts_and_errors(name, tmp_path)


@pytest.mark.parametrize("name", JAVA)
def test_fraction_seconds_up_to_6_digits_agree_with_python(name, tmp_path):
    """frugal: verifies ISS-194  native timestamp reading equals the Python datetime value for fractions of 0..6 digits."""
    S.check_fraction_seconds_up_to_6_digits_agree_with_python(name, tmp_path)


@pytest.mark.parametrize("name", JAVA)
def test_checksum_equals_python_reference_on_fixtures(name, tmp_path):
    """frugal: verifies ISS-168  checksum = python-hl7 reference on the committed fixtures."""
    S.check_checksum_equals_python_reference_on_fixtures(name)


def test_java_documented_limit(tmp_path):
    """frugal: verifies ISS-168  HAPI drops trailing empty components/repetitions (RESULTS_NOTES.md): only str_len differs in repeats.hl7."""
    S.check_java_documented_limit()


@pytest.mark.parametrize("name", [pytest.param("java", marks=pytest.mark.slow)])  # ~15 s
def test_checksum_equals_python_reference_on_corpus_heads(name, tmp_path):
    """frugal: verifies ISS-168  checksum = python-hl7 reference on eval/benches/corpus heads."""
    S.check_checksum_equals_python_reference_on_corpus_heads(name)


@pytest.mark.parametrize("name", JAVA)
def test_records_row_carries_the_checksum(name, tmp_path):
    """frugal: verifies ISS-168  smoke `--task records`."""
    S.check_records_row_carries_the_checksum(name, tmp_path)


# frugal: verifies ISS-173
def test_java_tokenize_counts_values_after_the_clock():
    s = S._text("java", "Runner.java")
    # ISS-189: the timed region is one clock pair around a loop over the G records of a call.
    timed = re.search(r"long t0 = System\.nanoTime\(\);\s*(for \([^\n]*\{\s*)?boolean accepted = true;.*?long d = System\.nanoTime\(\) - t0;", s, re.S)
    assert timed and "rawValues" not in timed.group(0)
    assert re.search(r"else rawValues\(recs\[k\], p\.c\);", s[timed.end():timed.end() + 700])
    walk = s[s.index("static void walk(Structure s"):s.index("static void rawValues(")]
    assert "rawValues" not in walk.replace("// Lexical OBX.5 value count", "")


# frugal: verifies ISS-173
@pytest.mark.parametrize("name", JAVA)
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


@pytest.mark.parametrize("name,tasks", [pytest.param("java-hapi-hl7v2", ("tokenize", "extract", "records"), id="java-hapi-hl7v2-tasks2")])
def test_external_runners_batched_equal_per_message(tmp_path, name, tasks):  # frugal: verifies ISS-189
    S.check_external_runners_batched_equal_per_message(tmp_path, name, tasks)


@pytest.mark.parametrize("name", CONTESTANT)
def test_external_runners_budget_zero_processes_all_records(tmp_path, name):  # frugal: verifies ISS-187
    S.check_external_runners_budget_zero_processes_all_records(tmp_path, name)


@pytest.mark.parametrize("name", CONTESTANT)
def test_budget_zero_min_passes_two_gives_two_passes(name, tmp_path):
    """frugal: verifies ISS-187  --budget 0 has no time stop: exactly --min-passes whole passes."""
    out = tmp_path / "o.json"
    lst = S.run_bench.write_list("g", [S.EDGE], tmp_path)
    cmd = S.runner_cmd(name, "extract", lst, out, budget="0")
    if cmd is None:
        pytest.skip(f"{name} not built")
    S.subprocess.run(cmd + ["--min-passes", "2"], check=True, capture_output=True, cwd=S.ROOT)
    assert S.json.loads(out.read_text())[0]["passes"] == 2
