"""Engine parity across the November DST change (ISS-120, REQ-020): HL7LITE_ENGINE=python and hl7core resolve the same
ordered stream of offset-less local times to equal epoch ns."""
import pytest

from hl7lite import hl7_core_path as cp
from hl7lite.hl7_io import read_hl7_file
from hl7lite.hl7_time import ZoneRules, parse_legacy
from tests.integration.test_legacy_app import _adt, _alarm, _file, _paths, _wave

TIMES = ["20241103004500", "20241103011000", "20241103014000", "20241103013700", "20241103010500.5",
         "20241103013000", "20241103013000-0400", "20241103014500", "20241103021000", "20241103012000",
         "20240310023000"]
# the instant of each, per the ORACLE RULES (ISS-119): DST until the walk back (01:37 is within 5 min), then standard
# (sticky; an explicit offset is kept), cleared after the window; the March gap time shifts forward
WANT = ["20241103004500-0400", "20241103011000-0400", "20241103014000-0400", "20241103013700-0400",
        "20241103010500.5-0500", "20241103013000-0500", "20241103013000-0400", "20241103014500-0500",
        "20241103021000-0500", "20241103012000-0400", "20240310033000-0400"]
TIME_COLS = ("msh_time", "start_t", "end_t", "obx_start_t")


def _messages():
    out = []
    for i, t in enumerate(TIMES):
        make = (_alarm, _wave, _adt)[i % 3]
        out.append(make(f"C{i}", t) if make is not _wave else _wave(f"C{i}", t, end=t))
    return out


def _run(tmp_path, engine, sub):
    d = tmp_path / sub
    d.mkdir()
    path = _file(d, "dst-3.hl7", *_messages())
    h, c = _paths(d)
    return read_hl7_file(path, h, c, engine=engine)


# frugal: verifies REQ-020
@pytest.mark.skipif(cp.hl7core is None, reason="hl7core not importable")
def test_engines_agree_on_epoch_across_the_november_change(tmp_path, monkeypatch):
    py_rows, py_pats = _run(tmp_path, "python", "py")
    core_rows, core_pats = _run(tmp_path, "hl7core", "core")
    assert len(py_rows) == len(core_rows) > 0 and len(py_pats) == len(core_pats) == len(TIMES)
    for a, b in zip(py_rows, core_rows):
        for c in TIME_COLS:
            assert type(a[c]) is int and a[c] == b[c], (a["control_id"], c, a[c], b[c])
    assert [p["start_t"] for p in py_pats] == [p["start_t"] for p in core_pats]
    ny = ZoneRules("America/New_York")
    want = [parse_legacy(w, ny)[0] for w in WANT]
    assert [p["start_t"] for p in py_pats] == want  # MSH-7 of each message


# frugal: verifies REQ-020
def test_python_stream_state_is_per_read_call(tmp_path):
    """A second file starts a fresh stream: its first fold value is the first occurrence again."""
    rows1, _ = _run(tmp_path, "python", "a")
    d = tmp_path / "b"
    d.mkdir()
    path = _file(d, "dst-4.hl7", _alarm("X1", "20241103010500"))
    h, c = _paths(d)
    rows2, _ = read_hl7_file(path, h, c, engine="python")
    assert rows2[0]["start_t"] == parse_legacy("20241103010500-0400", ZoneRules("America/New_York"))[0]
