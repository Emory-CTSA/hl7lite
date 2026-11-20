"""hl7core_testing (ISS-132): file reading/splitting, convert_msg_to_json, parquet writers, reference assign_patients."""
import json

import numpy as np
import pytest

import hl7core as hc
import hl7core_testing as ht

from ._msgs import FIXTURES, adt, fixture_bytes, oru

N = hc.INT64_MIN


# frugal: verifies ISS-132
def test_split_messages_str_and_bytes():
    text = (FIXTURES / "corpus_crlf.hl7").read_bytes().decode()
    msgs = ht.split_messages(text)
    assert len(msgs) == 5 and all(m.startswith("MSH|") for m in msgs)
    assert ht.split_messages(text.encode()) == [m.encode() for m in msgs]
    assert ht.split_messages("") == []


# frugal: verifies ISS-132
def test_read_hl7_file_and_convert_msg_to_json(prof):
    out, rep = ht.read_hl7_file(FIXTURES / "corpus_lf.hl7", prof)
    assert rep.messages == 5 and out.adt_events.rows == 1
    assert sum(b.rows for b in out.bed.values()) == sum(v for k, v in rep.rows.items() if k != "adt")
    j = json.loads(ht.convert_msg_to_json(fixture_bytes("vitals.hl7"), prof))
    assert j["kind"] == "vitals" and j["error"] is None and len(j["rows"]) == 2
    assert j["rows"][0]["msg_time_ns"] == 946746000000000000
    assert j["patient_to_bed"][0]["patient_id"] == "MRN0000001"


# frugal: verifies ISS-132
def test_parquet_writers_round_trip(prof, tmp_path):
    pytest.importorskip("pyarrow")
    out, _ = ht.read_hl7_file(FIXTURES / "corpus_lf.hl7", prof)
    paths = ht.write_outputs_parquet(out, tmp_path, stem="corpus")
    assert set(paths) >= {"bed.vitals", "adt_events", "patient_to_bed"}
    for name, p in paths.items():
        t = ht.read_parquet(p)
        b = out.bed[name[4:]] if name.startswith("bed.") else getattr(out, name)
        assert t.num_rows == b.rows and t.column_names == b.columns
    v = ht.read_parquet(paths["bed.vitals"])
    assert v.column("value").to_pylist() == out.bed["vitals"].column("value").tolist()
    assert v.column("msg_time_ns").cast("int64").to_pylist() == out.bed["vitals"].column("msg_time_ns").tolist()
    assert len(ht.write_outputs_parquet(out, tmp_path / "all", empty=True)) == len(out.bed) + 4


# frugal: verifies ISS-430
@pytest.mark.parametrize("name", ["corpus_lf.hl7", "corpus_crlf.hl7"])
def test_parquet_round_trip_matches_to_arrow(prof, tmp_path, name):
    pa = pytest.importorskip("pyarrow")
    out, _ = ht.read_hl7_file(FIXTURES / name, prof)
    paths = ht.write_outputs_parquet(out, tmp_path, stem="corpus")
    lists = 0
    for pname, p in paths.items():
        b = out.bed[pname[4:]] if pname.startswith("bed.") else getattr(out, pname)
        want, got = b.to_arrow(), ht.read_parquet(p)
        assert got.column_names == want.column_names
        for c in want.column_names:
            assert got.column(c).null_count == want.column(c).null_count, (pname, c)
            assert got.column(c).equals(want.column(c)), (pname, c)
            lists += pa.types.is_large_list(want.schema.field(c).type)
    assert lists >= 1  # the waveform `samples` column


# frugal: verifies ISS-146
def test_parquet_writes_message_tables(prof, tmp_path):
    pytest.importorskip("pyarrow")
    s = hc.Session(prof)
    s.add_list(["garbage", oru(msh9="ORM^O01")])
    out = s.take()
    paths = ht.write_outputs_parquet(out, tmp_path)
    assert {"message_unrouted", "message_error"} <= set(paths)
    e = ht.read_parquet(paths["message_error"])
    assert e.column("text").to_pylist() == ["garbage"] and e.column("truncated").to_pylist() == [False]
    assert ht.read_parquet(paths["message_unrouted"]).column("code").to_pylist() == ["unknown_kind"]


def _bed(times, keys):
    return {"obr_start_ns": np.array(times, dtype=np.int64), "hospital": np.array([k[0] for k in keys], dtype=object),
            "bed_unit": np.array([k[1] for k in keys], dtype=object), "bed_id": np.array([k[2] for k in keys], dtype=object)}


def _p2b(rows):
    """rows: (time, key, patient_id)"""
    d = _bed([r[0] for r in rows], [r[1] for r in rows])
    d["time_ns"] = d.pop("obr_start_ns")
    d["patient_id"] = np.array([r[2] for r in rows], dtype=object)
    return d


# frugal: verifies ISS-132
def test_assign_patients_rule():
    A, B, X = ("H", "U", "1"), ("H", "U", "2"), ("H", None, "1")
    p = _p2b([(100, A, "p1"), (200, A, "p2"), (200, A, "p3"), (300, A, None), (50, B, "q1"), (N, B, "qnull"),
              (10, X, "nokey")])
    bed = _bed([99, 100, 150, 200, 250, 10**18, N, 60, 60], [A, A, A, A, A, A, A, B, X])
    r = ht.assign_patients(bed, p)
    # before any row: none; at-or-before; equal time ties -> the later input row; a null-patient row wins (null);
    # no expiry; null t, null key never match
    assert r["patient_id"].tolist() == [None, "p1", "p1", "p3", "p3", None, None, "q1", None]
    assert r["patient_to_bed_row"].tolist() == [-1, 0, 0, 2, 2, 3, -1, 4, -1]
    assert set(ht.PATIENT_COLUMNS) <= set(r) and r["given_name"].tolist() == [None] * 9
    assert bed["obr_start_ns"].tolist()[0] == 99 and "patient_id" not in bed  # inputs unchanged


# frugal: verifies ISS-132
def test_assign_patients_on_session_outputs(prof):
    s = hc.Session(prof)
    s.add(adt(mrn="P1", ts="20240101000000-0500", cid="A1"))
    s.add(oru(pid=False, ts="20240101010000-0500", cid="V1"))      # P1 (from the ADT)
    s.add(adt("A02", mrn="P2", ts="20240101020000-0500", cid="A2"))
    s.add(oru(pid=False, ts="20240101030000-0500", cid="V2"))      # P2
    s.add(oru(pid=False, ts="20240101030000-0500", bed="EUH-4TN-T999", cid="V3"))  # other bed: none
    out = s.take()
    # frugal: ISS-137 (Q36): the no-PID vitals messages add no patient_to_bed row, so the ADT mapping stands
    assert out.patient_to_bed.rows == 2
    r = ht.assign_patients(out.bed["vitals"], out.patient_to_bed)
    ids = dict(zip(r["control_id"].tolist(), r["patient_id"].tolist()))
    assert ids == {"V1": "P1", "V2": "P2", "V3": None}
    assert r["family_name"].tolist()[:2] == ["DOE", "DOE"]
