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
    assert j["visit_to_bed"][0]["patient_id"] == "MRN0000001"


# frugal: verifies ISS-132
def test_parquet_writers_round_trip(prof, tmp_path):
    pytest.importorskip("pyarrow")
    out, _ = ht.read_hl7_file(FIXTURES / "corpus_lf.hl7", prof)
    paths = ht.write_outputs_parquet(out, tmp_path, stem="corpus")
    assert set(paths) >= {"bed.vitals", "adt_events", "visit_to_bed"}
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


def _v2b(rows):
    """rows: (time, key, patient_id)"""
    d = _bed([r[0] for r in rows], [r[1] for r in rows])
    d["time_ns"] = d.pop("obr_start_ns")
    d["patient_id"] = np.array([r[2] for r in rows], dtype=object)
    return d


# frugal: verifies ISS-132
def test_assign_patients_rule():
    A, B, X = ("H", "U", "1"), ("H", "U", "2"), ("H", None, "1")
    p = _v2b([(100, A, "p1"), (200, A, "p2"), (200, A, "p3"), (300, A, None), (50, B, "q1"), (N, B, "qnull"),
              (10, X, "nokey")])
    bed = _bed([99, 100, 150, 200, 250, 10**18, N, 60, 60], [A, A, A, A, A, A, A, B, X])
    r = ht.assign_patients(bed, p)
    # before any row: none; at-or-before; equal time ties -> the later input row; a null-patient row wins (null);
    # no expiry; null t, null key never match
    assert r["patient_id"].tolist() == [None, "p1", "p1", "p3", "p3", None, None, "q1", None]
    assert r["visit_to_bed_row"].tolist() == [-1, 0, 0, 2, 2, 3, -1, 4, -1]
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
    # frugal: ISS-137 (Q36): the no-PID vitals messages add no visit_to_bed row, so the ADT mapping stands
    # ISS-476: P2 in P1's bed ends P1's stay (an end row at the same time, before P2's start row)
    assert out.visit_to_bed.rows == 3
    r = ht.assign_patients(out.bed["vitals"], out.visit_to_bed)
    ids = dict(zip(r["control_id"].tolist(), r["patient_id"].tolist()))
    assert ids == {"V1": "P1", "V2": "P2", "V3": None}
    assert r["family_name"].tolist()[:2] == ["DOE", "DOE"]


# frugal: verifies ISS-476
def test_assign_patients_an_end_row_means_no_patient(prof):
    """A01 bed X, A03, then a vitals row on bed X: no patient (the stay ended)."""
    s = hc.Session(prof)
    s.add(adt(mrn="P1", ts="20240101000000-0500", cid="A1"))
    s.add(adt("A03", mrn="P1", ts="20240101010000-0500", cid="A2"))
    s.add(oru(pid=False, ts="20240101020000-0500", cid="V1"))
    out = s.take()
    assert out.visit_to_bed.to_columns()["change"].tolist() == [0, 2]
    r = ht.assign_patients(out.bed["vitals"], out.visit_to_bed)
    assert r["patient_id"].tolist() == [None] and r["visit_to_bed_row"].tolist() == [-1]


def _changes(rows):
    """rows: (time, bed_id, patient_id, visit_id, change[, prior_visit_id])"""
    d = _v2b([(r[0], ("H", "U", r[1]), r[2]) for r in rows])
    d["visit_id"] = np.array([r[3] for r in rows], dtype=object)
    d["change"] = np.array([r[4] for r in rows], dtype=np.uint8)
    d["prior_visit_id"] = np.array([r[5] if len(r) > 5 else None for r in rows], dtype=object)
    return d


def _at(times, bed):
    return _bed(times, [("H", "U", bed)] * len(times))


# frugal: verifies ISS-516
def test_assign_patients_a_moved_visit_leaves_its_old_bed():
    p = _changes([(100, "X", "p1", "v1", 0), (200, "Y", "p1", "v1", 1)])
    assert ht.assign_patients(_at([150, 250], "X"), p)["patient_id"].tolist() == ["p1", None]
    assert ht.assign_patients(_at([150, 250], "Y"), p)["patient_id"].tolist() == [None, "p1"]


# frugal: verifies ISS-516
def test_assign_patients_an_inferred_end_clears_the_bed():
    p = _changes([(100, "X", "p1", "v1", 0), (200, "X", "p1", "v1", 4)])
    assert ht.assign_patients(_at([150, 250], "X"), p)["patient_id"].tolist() == ["p1", None]


# frugal: verifies ISS-516
def test_assign_patients_a_displacement_then_a_bed_row_gives_no_patient():
    p = _changes([(100, "X", "p1", "v1", 0), (200, "X", "p1", "v1", 4)])  # p1 displaced, nobody placed after
    assert ht.assign_patients(_at([300], "X"), p)["patient_id"].tolist() == [None]
    q = _changes([(100, "X", "p1", "v1", 0), (200, "X", "p1", "v1", 4), (200, "X", "p2", "v2", 0)])
    assert ht.assign_patients(_at([150, 300], "X"), q)["patient_id"].tolist() == ["p1", "p2"]


# frugal: verifies ISS-516
def test_assign_patients_a_merge_row_keeps_the_stay_under_the_surviving_id():
    p = _changes([(100, "X", "p1", "v1", 0), (150, "X", "p1", "v2", 3, "v1"), (300, "Y", "p1", "v2", 1)])
    r = ht.assign_patients(_at([120, 200, 400], "X"), p)
    assert r["patient_id"].tolist() == ["p1", "p1", None]  # the move (new ID v2) closes the stay that began as v1


# frugal: verifies ISS-516
def test_assign_patients_displacement_on_session_outputs(prof):
    s = hc.Session(prof)
    s.add(adt(mrn="P1", ts="20240101000000-0500", cid="A1"))
    s.add(adt(mrn="P2", ts="20240101010000-0500", cid="A2"))   # displaces P1 from the bed
    s.add(adt("A03", mrn="P2", ts="20240101020000-0500", cid="A3"))
    s.add(oru(pid=False, ts="20240101030000-0500", cid="V1"))
    out = s.take()
    assert out.visit_to_bed.to_columns()["change"].tolist() == [0, 4, 0, 2]
    r = ht.assign_patients(out.bed["vitals"], out.visit_to_bed)
    assert r["patient_id"].tolist() == [None]


# frugal: verifies ISS-520
def test_build_stays_from_change_rows():
    from tests.python.hl7core_py.compat import build_stays
    z = {"hospital": "H", "bed_unit": "U", "given_name": None, "family_name": None, "middle_initial": None,
         "prior_patient_id": None, "prior_visit_id": None, "start_time_ns": None}

    def row(t, bed, pid, vid, ch, **kw):
        return {**z, "time_ns": t, "bed_id": bed, "patient_id": pid, "visit_id": vid, "change": ch, **kw}

    rows = [row(100, "X", "p1", "v1", 0), row(200, "Y", "p1", "v1", 1), row(250, "Y", "p1", "v2", 3, prior_visit_id="v1"),
            row(300, "Y", "p1", "v2", 2, start_time_ns=200), row(400, "Z", "p2", None, 0),
            row(500, "Z", "p2", None, 4, start_time_ns=400), row(600, "Z", "p3", None, 0)]
    st = build_stays(rows)
    assert [(s["bed_id"], s["pid"], s["start_t"], s["end_t"]) for s in st] == [
        ("X", "p1", 100, 200), ("Y", "p1", 200, 300), ("Z", "p2", 400, 500), ("Z", "p3", 600, hc.INT64_MIN)]


# frugal: verifies ISS-409
def test_split_buffer_spans_and_stats_per_mode():
    """hl7core_testing.split_buffer (hl7io_split_buffer): the records of eval/tests/core/corpus_test.cpp, with the mllp stats."""
    a, b = b"MSH|^~\\&|A\rPID|1\r", b"MSH|^~\\&|B\rOBX|1\r"
    two = [a[:-1], b[:-1]]
    mllp = b"\x0b" + a + b"\x1c\r" + b"junk\x0b" + b + b"\x1c\r"
    no_end = b"\x0b" + a + b"\x0b" + b + b"\x1c\r"
    cases = [  # mode, buffer, records, ignored_bytes, unterminated_frames
        ("msh", a + b, two, 0, 0),
        ("auto", a + b"\n\n  \n" + b, two, 0, 0),
        ("blank", a + b"\n\n" + b + b"\n\n", two, 0, 0),
        ("blank", a + b, [(a + b)[:-1]], 0, 0),
        ("mllp", mllp, two, 4, 0),  # "junk" is outside every frame
        ("auto", mllp, two, 4, 0),
        ("mllp", no_end, two, 0, 1),  # the next start block ends the first frame
        ("mllp", b"\x0b" + a + b, [(a + b)[:-1]], 0, 1),  # one frame to the end of the buffer
        ("auto", a + b + b"\x0b", [a[:-1], b + b"\x0b"], 0, 0),  # a stray 0x0B after the first byte does not select mllp
        ("msh", b"MSH|x \r\n\r\n", [b"MSH|x "], 0, 0),  # space before the last terminator stays
        ("auto", b"", [], 0, 0),
    ]
    for mode, buf, want, ignored, unterminated in cases:
        off, ln, stats = ht.split_buffer(buf, mode)
        assert off.dtype == ln.dtype == np.int64
        assert [buf[o:o + n] for o, n in zip(off, ln)] == want, (mode, buf)
        assert stats == {"ignored_bytes": ignored, "unterminated_frames": unterminated}, (mode, buf)
    assert ht.split_buffer(a.decode(), "msh")[0].tolist() == [0]  # str is split as UTF-8
    with pytest.raises(ValueError, match="split: auto | blank | mllp | msh"):
        ht.split_buffer(a, "nope")
    with pytest.raises(TypeError):
        ht.split_buffer(12, "msh")


# frugal: verifies ISS-409
@pytest.mark.parametrize("framing,split", [("msh", "msh"), ("blank", "blank"), ("mllp", "mllp"), ("msh", "auto"), ("mllp", "auto")])
def test_split_buffer_count_then_fill_and_add_buffer_equal_session(prof, framing, split):
    """More spans than the first call's room (len/256 + 1): the spans equal those of each chunk split alone, and
    hl7core_testing.add_buffer gives the rows of Session.add_list over the known messages at the same offsets."""
    tiny = [f"MSH|^~\\&|T|F|R|F|20240102||ZZZ^Z01|T{i}|P|2.3".encode() for i in range(400)]
    msgs = [fixture_bytes("vitals.hl7").strip(), oru().encode(), *tiny[:200], adt().encode(), *tiny[200:]]
    chunks = {"msh": [m + b"\r" for m in msgs], "blank": [m + b"\n\n" for m in msgs],
              "mllp": [b"\x0b" + m + b"\x1c\r" for m in msgs]}[framing]
    data = b"".join(chunks)
    want_off, want_len, base = [], [], 0
    for c in chunks:
        o, n, _ = ht.split_buffer(c, split)
        want_off += [base + x for x in o.tolist()]
        want_len += n.tolist()
        base += len(c)
    off, ln, _ = ht.split_buffer(data, split)
    assert len(off) == len(chunks) > len(data) // 256 + 1
    assert off.tolist() == want_off and ln.tolist() == want_len
    s, ref = hc.Session(prof), hc.Session(prof)
    assert ht.add_buffer(s, data, split=split).messages == len(chunks)
    ref.add_list(msgs, want_off)
    assert ref.report().messages == len(chunks)
    got, exp = s.take(), ref.take()
    assert set(got.bed) == set(exp.bed) and got.adt_events.rows == exp.adt_events.rows
    assert got.message_unrouted.rows == exp.message_unrouted.rows == 400
    for k in exp.bed:
        assert got.bed[k].rows == exp.bed[k].rows
        assert got.bed[k].column("source_offset").tolist() == exp.bed[k].column("source_offset").tolist()


# frugal: verifies ISS-132, ISS-409
def test_add_buffer_splits_and_records_offsets(prof):
    """hl7core_testing.add_buffer (was Session.add_buffer until ABI 8): source_offset = the message's byte offset."""
    data = fixture_bytes("corpus_lf.hl7")
    s = hc.Session(prof)
    assert ht.add_buffer(s, data).messages == 5
    out = s.take()
    offs = sorted({o for b in out.bed.values() for o in b.column("source_offset").tolist()} |
                  set(out.adt_events.column("source_offset").tolist()))
    assert offs[0] == 0 and all(data[o:o + 3] == b"MSH" for o in offs)
    s2 = hc.Session(prof)
    mllp = b"".join(b"\x0b" + m + b"\x1c\r" for m in (fixture_bytes("vitals.hl7"), fixture_bytes("adt.hl7")))
    assert ht.add_buffer(s2, mllp, split="mllp").messages == 2
    with pytest.raises(ValueError):
        ht.add_buffer(s2, mllp, split="nope")
