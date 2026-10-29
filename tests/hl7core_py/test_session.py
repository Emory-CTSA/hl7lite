"""hl7core bed-centric binding (ABI 5, ISS-132): profile, Session, per-kind columnar batches, row dicts, report."""
import json

import numpy as np
import pytest

import hl7core as hc

from ._msgs import EMORY, adt, fixture_bytes, oru


# frugal: verifies ISS-132
# frugal: verifies REQ-069
def test_abi_version_is_5_and_abi4_rows_stay():
    assert hc.ABI_VERSION == 5
    assert hc._core.abi_version() == 5
    assert hasattr(hc, "Rows") and hc.Rows.kind_names() == ["adt", "vitals", "alarm", "waveform"]
    for k in ("bed_alarm", "bed_numeric_sample", "bed_waveform_segment", "patient_adt_event", "patient_to_bed"):
        assert k in hc.kind_names()


# frugal: verifies ISS-135
def test_rows_construction_is_deprecated(emory_json):
    with pytest.warns(DeprecationWarning, match="hl7core.Session"):
        r = hc.Rows(emory_json)
    assert isinstance(r.new_batches(), list)


# frugal: verifies ISS-132
def test_load_profile_sources_and_errors(emory_json):
    for src in (EMORY, str(EMORY), emory_json, emory_json.encode(), json.loads(emory_json)):
        p = hc.load_profile(src)
        assert (p.name, p.zone) == ("emory", "America/New_York")
    kinds = {k.name: k for k in p.kinds()}
    assert kinds["adt"] == hc.KindInfo("adt", "adt_event", "adt")
    assert kinds["vitals"].family == "bed" and kinds["vitals"].output == "numeric_sample"
    with pytest.raises(hc.ProfileError) as e:
        hc.load_profile({"profile_format": 1, "name": "t"})
    assert (e.value.code, e.value.path) == ("missing_key", "/kinds")
    assert isinstance(e.value, hc.Error) and isinstance(e.value, ValueError)
    with pytest.raises(hc.ProfileError) as e:
        hc.load_profile("{")
    assert e.value.code == "json_syntax"
    with pytest.raises(hc.ProfileError) as e:
        hc.load_profile(EMORY.with_name("no_such.json"))
    assert e.value.code == "io"


# frugal: verifies ISS-132
# frugal: verifies REQ-068
def test_fixtures_give_one_batch_per_profile_kind_with_typed_columns(prof):
    s = hc.Session(prof)
    assert s.bed_kinds == ["alarm", "vitals", "waveform"]
    outs = [s.add(fixture_bytes(f"{k}.hl7")) for k in ("vitals", "alarm", "waveform", "adt")]
    assert [(o.kind, o.error, o.rows) for o in outs] == [("vitals", None, 2), ("alarm", None, 1), ("waveform", None, 1),
                                                         ("adt", None, 1)]
    out = s.take()
    assert out.bed_to_observation is out.bed and out.patient_to_segment == {}
    assert {k: (b.schema_kind, b.rows) for k, b in out.bed.items()} == {
        "alarm": ("bed_alarm", 1), "vitals": ("bed_numeric_sample", 2), "waveform": ("bed_waveform_segment", 1)}
    assert (out.adt_events.schema_kind, out.adt_events.rows) == ("patient_adt_event", 1)
    v = out.bed["vitals"]
    # bed kinds carry no patient columns (G3)
    for b in out.bed.values():
        assert not any(c.startswith(("patient", "given", "family")) for c in b.columns)
    t = v.column("msg_time_ns")
    assert t.dtype == np.int64 and not t.flags.writeable
    assert t[0] == 946746000000000000  # 2000-01-01 12:00 -0500 as UTC epoch ns
    assert v.column("value").dtype == np.float32 and v.column("value").tolist() == [72.0, 120.0]
    assert v.strings("channel").tolist() == ["MDC_ECG_HEART_RATE", "MDC_PRESS_BLD_NONINV_SYS"]
    assert v.column("seq").tolist() == [0, 1]
    assert ("value", "float32", True) in v.schema
    w = out.bed["waveform"]
    off, vals = w.list_column("samples")
    assert vals.dtype == np.float32 and off[-1] == len(vals) == w.column("nsamp").sum()
    row = v.to_row_dicts()[0]
    assert (row["hospital"], row["bed_unit"], row["bed_id"]) == ("EUH", "EUH 4T NORTH ICU", "T434-01")
    assert row["profile"] == "emory" and row["msg_profile"] is None and row["extras"] == []
    assert isinstance(row["value"], float) and isinstance(row["msg_time_ns"], int)
    a = out.adt_events.to_row_dicts()[0]
    assert (a["event_code"], a["patient_id"]) == ("A01", "MRN0000001")
    p2b = out.patient_to_bed.to_row_dicts()
    assert [r["source"] for r in p2b] == [1, 1, 1, 0]
    assert p2b[-1]["control_id"] == "SYNADT1"


# frugal: verifies ISS-132
def test_null_time_is_int64_min_with_validity_and_counted(prof):
    s = hc.Session(prof)
    o = s.add(oru(ts="2024XX", obr_ts="20240102030405-0500"))
    assert o.error is None and o.rows == 1
    out = s.take()
    v = out.bed["vitals"]
    assert v.column("msg_time_ns")[0] == hc.INT64_MIN
    assert v.validity("msg_time_ns").tolist() == [False]
    assert v.raw.data(v.columns.index("msg_time_ns"))[0] == 0  # the ABI keeps no sentinel; the binding maps nulls
    assert v.to_row_dicts()[0]["msg_time_ns"] is None
    assert v.column("obr_start_ns")[0] != hc.INT64_MIN
    p = out.patient_to_bed
    assert p.rows == 1 and p.column("time_ns")[0] == hc.INT64_MIN
    r = s.report()
    assert r.patient_to_bed["null_time"] == 1 and r.patient_to_bed["obs"] == 1
    assert sum(r.time.values()) >= 1
    assert np.isnat(v.to_columns(time="datetime64")["msg_time_ns"][0])


# frugal: verifies ISS-132
def test_null_pid_observation_is_kept_and_counted(prof):
    s = hc.Session(prof)
    s.add(oru(mrn="", cid="C2"))
    out = s.take()
    p = out.patient_to_bed.to_row_dicts()
    assert [r["patient_id"] for r in p] == [None]
    assert p[0]["bed_id"] == "T434-01"
    assert s.report().patient_to_bed["null_pid"] == 1


# frugal: verifies ISS-137
def test_missing_pid_adt_rejected_bed_message_adds_no_observation(prof):
    s = hc.Session(prof)
    o = s.add(adt().replace("PID|", "XID|"))
    assert o.error == "missing_pid" and o.rows == 0
    assert s.report().errors["missing_pid"] == 1
    o = s.add(oru(pid=False))
    assert o.error is None and o.rows == 1
    out = s.take()
    assert out.bed["vitals"].rows == 1
    assert out.patient_to_bed.rows == 0 and out.adt_events.rows == 0
    assert s.report().errors["missing_pid"] == 1


# frugal: verifies ISS-132
def test_rejects_are_values_not_exceptions(prof):
    s = hc.Session(prof)
    assert s.add("XYZ|nope").error == "parse"
    assert s.add(b"MSH|^~\\&|A\xff\xfe").error == "utf8"
    assert s.add(oru() + "\r" + oru(cid="C2")).error == "multiple_msh"
    o = s.add(oru(code="12345"))  # no dispatch rule: counted unknown_kind, no rows
    assert (o.error, o.rows) == (None, 0)
    r = s.report()
    assert r.messages == 4
    assert r.errors["parse"] == r.errors["utf8"] == r.errors["multiple_msh"] == r.errors["unknown_kind"] == 1
    assert all(b.rows == 0 for b in s.take().bed.values())
    s.reset_report()
    assert s.report().messages == 0 and s.report().errors == {}
    with pytest.raises(TypeError):
        s.add(12)


# frugal: verifies ISS-132
# frugal: verifies REQ-068
def test_kinds_come_from_the_profile_any_oru_service_type(neuro_prof, prof):
    s = hc.Session(neuro_prof)
    assert "neuro" in s.bed_kinds
    o = s.add(oru(code="99999"))
    assert (o.kind, o.rows) == ("neuro", 1)
    out = s.take()
    assert out.bed["neuro"].schema_kind == "bed_numeric_sample"
    assert out.bed["neuro"].strings("service_code").tolist() == ["99999"]
    # the same message on the plain profile is not a bed kind
    assert hc.Session(prof).add(oru(code="99999")).rows == 0
    # the MSH-9 ORU guard (`requires`)
    assert hc.Session(neuro_prof).add(oru(code="99999", msh9="ORM^O01")).rows == 0


# frugal: verifies ISS-132
def test_session_options_filter_kinds_and_outputs(prof):
    s = hc.Session(prof, kinds=["vitals"], patient_to_bed=False, adt=False)
    assert s.bed_kinds == ["vitals"]
    s.add(oru())
    s.add(adt())
    s.add(fixture_bytes("alarm.hl7"))
    out = s.take()
    assert list(out.bed) == ["vitals"] and out.bed["vitals"].rows == 1
    assert out.adt_events.rows == 0 and out.patient_to_bed.rows == 0
    with pytest.raises(hc.Error, match="adt"):
        hc.Session(prof, kinds=["adt"])
    with pytest.raises(TypeError):
        hc.Session(prof._raw)


# frugal: verifies ISS-132
def test_add_buffer_splits_and_records_offsets(prof):
    data = fixture_bytes("corpus_lf.hl7")
    s = hc.Session(prof)
    r = s.add_buffer(data)
    assert r.messages == 5
    out = s.take()
    offs = sorted({o for b in out.bed.values() for o in b.column("source_offset").tolist()} |
                  set(out.adt_events.column("source_offset").tolist()))
    assert offs[0] == 0 and all(data[o:o + 3] == b"MSH" for o in offs)
    s2 = hc.Session(prof)
    mllp = b"".join(b"\x0b" + m + b"\x1c\r" for m in (fixture_bytes("vitals.hl7"), fixture_bytes("adt.hl7")))
    assert s2.add_buffer(mllp, split="mllp").messages == 2
    with pytest.raises(ValueError):
        s2.add_buffer(mllp, split="nope")
    # add_many and str input
    s3 = hc.Session(prof)
    assert s3.add_many([oru(), adt()]).messages == 2


# frugal: verifies ISS-132
def test_take_starts_new_batches_and_batches_outlive_the_session(prof):
    s = hc.Session(prof)
    s.add(oru())
    out = s.take()
    v = out.bed["vitals"].column("value")
    assert s.take().bed["vitals"].rows == 0
    del s
    assert v.tolist() == [72.0]


# frugal: verifies ISS-132
def test_parse_message_and_to_row_dicts(prof):
    rec = hc.parse_message(prof, fixture_bytes("vitals.hl7"))
    assert (rec.kind, rec.error) == ("vitals", None)
    rows = rec.to_row_dicts()
    assert [r["kind"] for r in rows] == ["vitals", "vitals"]
    iso = rec.to_row_dicts(time="iso")[0]
    assert iso["msg_time_ns"] == "2000-01-01T17:00:00Z"
    assert rec.patient_to_bed()[0]["patient_id"] == "MRN0000001"
    assert hc.parse_message(prof, "garbage").error == "parse"
    with pytest.raises(hc.MessageError) as e:
        hc.parse_message(prof, "garbage", strict=True)
    assert e.value.code == "parse"
    stream = hc.Session(prof)
    assert hc.parse_message(prof, adt(), stream=stream).kind == "adt"


# frugal: verifies ISS-132
def test_format_time(prof):
    ns = np.array([946746000000000000, hc.INT64_MIN, 946746000123456789], dtype=np.int64)
    assert hc.format_time(ns, prof).tolist() == ["2000-01-01T12:00:00-05:00", None, "2000-01-01T12:00:00.123456789-05:00"]
    assert hc.format_time(ns[0], prof, style="hl7") == "20000101120000-0500"
    assert hc.format_time(ns[0], prof, zone="utc") == "2000-01-01T17:00:00Z"
    with pytest.raises(ValueError):
        hc.format_time(ns, prof, style="x")


# frugal: verifies ISS-132
def test_arrow_and_pandas_views(prof):
    pa = pytest.importorskip("pyarrow")
    s = hc.Session(prof)
    s.add(fixture_bytes("waveform.hl7"))
    s.add(oru(ts="bad"))
    out = s.take()
    w = out.bed["waveform"].to_arrow()
    assert w.schema.field("msg_time_ns").type == pa.timestamp("ns", tz="UTC")
    assert w.column("samples").to_pylist()[0] == out.bed["waveform"].to_row_dicts()[0]["samples"]
    v = out.bed["vitals"].to_arrow()
    assert v.column("msg_time_ns").null_count == 1
    df = out.bed["vitals"].to_pandas()
    assert len(df) == 1
