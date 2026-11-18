"""Python library contestants of the bench (python-hl7, hl7apy, hl7lite and its pinned checkouts): equal-work extract and records,
conformance forms, batched rows, each contestant against the oracle / eval/benches/records.py reference. Thin: bodies are the `check_*`
functions of eval/benches/tests/bench_support.py. frugal: verifies ISS-169, verifies ISS-167, verifies ISS-004, verifies ISS-189
"""
import struct

import pytest

import bench_support as S
from bench_support import canon, forms_dir  # noqa: F401  fixtures

PY3 = ["python-hl7", "hl7apy", "hl7lite"]
RECORDS = ["python-hl7", "hl7apy"]
REFS = ["hl7lite-0.1.0", "hl7lite-0.1.5", "hl7lite-0.2.0"]


# ---------------------------------------------------------------- extract
@pytest.mark.parametrize("name", PY3)
@pytest.mark.parametrize("fix", S.FIXTURES)
def test_python_contestant_matches_oracle(name, fix):
    S.check_python_contestant_matches_oracle(name, fix)


@pytest.mark.parametrize("name", PY3)
def test_no_error_on_non_numeric_text_or_short_obx(name):
    """Gap (extract/2): float() on NM text that is not a number raised and a short OBX raised IndexError."""
    S.check_no_error_on_non_numeric_text_or_short_obx(name)


@pytest.mark.parametrize("name", PY3)
def test_commit_only_for_completed_messages(name):
    """A message that raises leaves the accumulators untouched (the `records` rule)."""
    S.check_commit_only_for_completed_messages(name)


def test_extract_np_counts_like_extract():
    if "hl7lite" not in S._inproc():
        pytest.skip("hl7lite not installed")
    np = pytest.importorskip("numpy")  # noqa: F841
    recs = S.run_bench.load_records(str(S.EDGE))
    a, ea = S.run_bench.extract_checksum(S._fn("hl7lite"), recs)
    b, eb = S.run_bench.extract_checksum(S._fn("hl7lite", "extract-np"), recs)
    assert (ea, eb) == (0, 0) and a.split(":")[:2] == b.split(":")[:2]
    assert float(struct.unpack(">d", bytes.fromhex(a.split(":")[2]))[0]) == pytest.approx(
        struct.unpack(">d", bytes.fromhex(b.split(":")[2]))[0])


@pytest.mark.parametrize("version,name", [("0.1.0", "hl7lite"), ("0.1.5", "hl7lite-0.1.5"), ("0.2.0", "hl7lite-0.2.0")])
def test_pinned_hl7lite_matches_oracle(version, name):
    S.check_pinned_hl7lite_matches_oracle(version, name)


@pytest.mark.parametrize("name", [pytest.param(n, marks=pytest.mark.slow) if n == "hl7apy" else n for n in PY3])  # hl7apy ~5 s (ISS-350)
def test_python_contestant_matches_native_on_corpus_heads(name):
    S.check_python_contestant_matches_native_on_corpus_heads(name)


@pytest.mark.parametrize("name", PY3)
def test_python_extract_row_counts_agree_with_native(name):
    S.check_python_extract_row_counts_agree_with_native(name)


# ---------------------------------------------------------------- records, against eval/benches/records.py (owner A6)
@pytest.mark.parametrize("name", RECORDS)
def test_accepts_and_rejects_per_the_definition(name):
    S.check_records_accepts_and_rejects_per_the_definition(name)


@pytest.mark.parametrize("label", RECORDS + REFS)
def test_contestant_agrees_with_reference_on_fixtures(label):
    S.check_records_agree_with_reference_on_fixtures(label)


_SLOW_HEADS = ("hl7apy", "python-hl7", "hl7lite-0.1.0", "hl7lite-0.1.5", "hl7lite-0.2.0")  # >10 s each (hl7apy ~30 s)


@pytest.mark.parametrize("label", [pytest.param(x, marks=pytest.mark.slow) if x in _SLOW_HEADS else x for x in RECORDS + REFS])
def test_contestant_agrees_with_reference_on_corpus_heads(label):
    S.check_records_agree_with_reference_on_corpus_heads(label)


@pytest.mark.parametrize("label", RECORDS + ["hl7lite-0.2.0"])
def test_documented_library_limits(label, tmp_path):
    S.check_records_documented_library_limits(label, tmp_path)


@pytest.mark.parametrize("name", RECORDS)
def test_msh12_is_required_for_every_contestant(name):
    """frugal: verifies ISS-167  owner decision: MSH-7, MSH-10 and MSH-12 are required; a message missing MSH-12 is one error."""
    S.check_msh12_is_required(name)


def test_hl7apy_rep_handles_an_unnamed_component():
    """frugal: verifies REQ-034  hl7apy_text.rep used to raise AttributeError on a component whose name is None (the third
    component of MSH-9 `ORU^R01^ORU_R01`); it must return the field text unchanged."""
    pytest.importorskip("hl7apy")
    from hl7apy.parser import parse_message

    txt = "MSH|^~\\&|A|B|C|D|20200101000000+0000||ORU^R01^ORU_R01|1|P|2.5\rPID|1\r"
    m = parse_message(txt, find_groups=False)
    _, rep, er7 = S.G.hl7apy_text()
    field = next(c for c in m.msh.children if c.name == "MSH_9")
    assert rep(field) == "ORU^R01^ORU_R01" == er7(field)


# ---------------------------------------------------------------- conformance of malformed forms
@pytest.mark.parametrize("task", S.CONF_TASKS)
@pytest.mark.parametrize("contestant", S.CONF_PY)
# frugal: verifies REQ-032
def test_forms_matrix(forms_dir, contestant, task):
    """frugal: verifies ISS-004."""
    S.check_forms_matrix(forms_dir, contestant, task)


@pytest.mark.parametrize("task", S.CONF_TASKS)
@pytest.mark.parametrize("contestant", S.CONF_PY)
# frugal: verifies REQ-032
def test_error_field_format_invariants(forms_dir, contestant, task):
    """frugal: verifies ISS-004."""
    S.check_error_field_format_invariants(forms_dir, contestant, task)


@pytest.mark.parametrize("threads", [1, 4])
@pytest.mark.parametrize("contestant", S.CONF_PY)
@pytest.mark.parametrize("canon", list(S.STREAMS), indirect=True)
# frugal: verifies REQ-032
def test_canonical_messages_bytes_and_positions(canon, contestant, threads):
    """frugal: verifies ISS-004."""
    S.check_canonical_messages_bytes_and_positions(canon, contestant, threads)


# ---------------------------------------------------------------- batched mode
@pytest.mark.parametrize("contestant", PY3)
@pytest.mark.parametrize("task", ["tokenize", "extract", "records"])
def test_batched_row_equals_per_message_row(tmp_path, contestant, task):  # frugal: verifies ISS-189
    S.check_batched_row_equals_per_message_row(tmp_path, contestant, task)
