"""bench/debug_records.py: failure reproduction on a records file, synthetic data only (ISS-004, REQ-030)."""
import sys
from pathlib import Path

import pytest

BENCH = Path(__file__).resolve().parent.parent / "bench"
sys.path.insert(0, str(BENCH))
import debug_records  # noqa: E402
import run_bench  # noqa: E402

CANARY = "CANARYZZ"


def _fail_on_odd(m):
    if int(m.split("|")[1]) % 2:
        raise ValueError(f"secret {CANARY} {m}")
    return 1, 0, 0


@pytest.fixture
def recs_file(tmp_path, monkeypatch):
    f = tmp_path / "r.hl7"
    f.write_text("\n\n".join(f"MSH|{k}|{CANARY}" for k in range(5)) + "\n\n")
    monkeypatch.setitem(run_bench.MAKERS, "hl7lite", lambda task: _fail_on_odd if task != "full" else None)
    return f


# frugal: verifies REQ-030
def test_failures_are_grouped_and_redact_prints_nothing_from_records_or_messages(recs_file, capsys):
    assert debug_records.main(["--file", str(recs_file), "--contestants", "hl7lite", "--task", "tokenize", "full",
                               "--redact"]) == 0
    out = capsys.readouterr()
    assert "records: 5" in out.out and "hl7lite tokenize: 2 of 5 records fail" in out.out
    assert "ValueError x2 records [1, 3]" in out.out and "at test_bench_debug.py:" in out.out
    assert "hl7lite full: unsupported" in out.out
    assert CANARY not in out.out + out.err and "message:" not in out.out


# frugal: verifies REQ-030
def test_exception_message_is_printed_by_default_with_a_notice(recs_file, capsys):
    debug_records.main(["--file", str(recs_file), "--contestants", "hl7lite", "--task", "tokenize"])
    o = capsys.readouterr().out
    assert f"message: secret {CANARY}" in o and "NOTE: this output contains record content" in o


# frugal: verifies REQ-030
def test_many_failures_list_first_ten_and_count_the_rest(tmp_path, monkeypatch, capsys):
    f = tmp_path / "r.hl7"
    f.write_text("\n\n".join(f"MSH|{k}|x" for k in range(25)) + "\n\n")
    monkeypatch.setitem(run_bench.MAKERS, "hl7lite", lambda task: lambda m: 1 / 0)
    debug_records.main(["--file", str(f), "--contestants", "hl7lite", "--task", "tokenize"])
    o = capsys.readouterr().out
    assert "ZeroDivisionError x25 records [0, 1, 2, 3, 4, 5, 6, 7, 8, 9] (+15 more)" in o


REC = "\r".join(["MSH|^~\\&|A|B|C|D|20200101||ORU^R01|1|P|2.3", "PID|1", "PV1|1", "OBX|1|NM|X||1^2~3^BAD^5", "OBR|1"])


def _bad(m):
    if "BAD" in m:
        raise ValueError("x")


# frugal: verifies REQ-030
def test_localize_names_segment_field_repetition_component():
    loc = debug_records.localize(REC, _bad)
    assert loc["segments"] == 5 and loc["culprits"] == [(4, "OBX")]
    assert loc["detail"][0]["path"] == [("segment", 4, 6, 23), ("field", 5, 11, 0), ("repetition", 2, 2, 7),
                                         ("component", 2, 3, 3)]
    assert loc["detail"][0]["leaf_classes"]["letters"] == 3


# frugal: verifies REQ-030
def test_localize_prints_offending_text_by_default_and_redact_hides_it(tmp_path, monkeypatch, capsys):
    f = tmp_path / "r.hl7"
    f.write_text(REC + "\n\n")
    monkeypatch.setitem(run_bench.MAKERS, "hl7lite", lambda task: _bad)
    args = ["--file", str(f), "--contestants", "hl7lite", "--task", "tokenize"]
    debug_records.main(args + ["--redact"])
    o = capsys.readouterr().out
    assert "segments whose removal makes it pass: 4 OBX" in o and "repetition 2 of 2: 7 chars" in o
    assert "component 2 of 3: 3 chars" in o and "letters 3" in o
    assert "BAD" not in o and "text:" not in o and "shape" not in o
    debug_records.main(args)
    o = capsys.readouterr().out
    assert "segment text: OBX|1|NM|X||1^2~3^BAD^5" in o and "leaf text: BAD" in o and "leaf shape: AAA" in o


# frugal: verifies REQ-030
def test_printed_text_is_escaped_and_cut_at_max_chars(tmp_path, monkeypatch, capsys):
    f = tmp_path / "r.hl7"
    f.write_text("\r".join(["MSH|^~\\&|A", "OBX|1|ST|X||BAD" + "x" * 50]) + "\n\n")
    monkeypatch.setitem(run_bench.MAKERS, "hl7lite", lambda task: _bad)
    debug_records.main(["--file", str(f), "--contestants", "hl7lite", "--task", "tokenize", "--max-chars", "12"])
    o = capsys.readouterr().out
    assert "segment text: OBX|1|ST|X|| ... (+" in o and "\r" not in o


# frugal: verifies REQ-030
def test_localize_reports_when_no_single_segment_fixes_it():
    both = "\r".join(["MSH|^~\\&|A", "ZZ1|x", "ZZ2|y"])

    def needs_both(m):
        if "ZZ1" in m and "ZZ2" in m:
            raise ValueError("x")

    loc = debug_records.localize(both, needs_both)
    assert loc["culprits"] == [(2, "ZZ1"), (3, "ZZ2")]          # either removal fixes it: both reported
    def needs_msh_only(m):
        raise ValueError("always")
    assert debug_records.localize(both, needs_msh_only)["culprits"] == []
