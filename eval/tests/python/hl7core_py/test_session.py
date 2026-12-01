"""hl7core bed-centric binding (ABI 5, ISS-132): profile, Session, per-kind columnar batches, row dicts, report."""
import json

import numpy as np
import pytest

import hl7core as hc

from ._msgs import EMORY, adt, fixture_bytes, oru


# frugal: verifies ISS-132
# frugal: verifies REQ-069
# frugal: verifies ISS-208
def test_abi_version_is_10_legacy_rows_and_records_are_gone():
    assert hc.ABI_VERSION == 10   # 10: the ADT store (REQ-084); 9: patient_to_bed -> visit_to_bed (ISS-506)
    assert hc._core.abi_version() == 10
    assert not hasattr(hc, "Rows") and not hasattr(hc._core, "Rows")  # R3: removed with LegacyRowBuilder
    assert not hasattr(hc, "kind_names") and not hasattr(hc._core, "kind_names")  # R22: record_names
    assert hc.record_names() == ["adt_event", "alarm", "numeric_sample", "waveform_segment", "visit_to_bed",
                                 "message_error", "message_unrouted"]  # R18: the five legacy records are gone
    assert not hasattr(hc, "KindBatch")  # R22 alias removed (ISS-243)


# frugal: verifies ISS-361
def test_public_names_are_pinned_and_the_old_names_are_gone():
    assert sorted(hc.__all__) == sorted([
        "Batch", "ParsePlanExtractor", "new_batch", "record_names", "schema_json", "INT64_MIN", "Error", "Hl7CoreWarning",
        "KindInfo", "MessageError", "MessageRecords", "Outcome", "Records", "Outputs", "Site", "SiteError", "Report",
        "Session", "format_time", "load_site", "parse_message", "Message", "ValidationReport", "Validator",
        "AdtPosition", "StoreError"])  # REQ-084
    for old in ("Profile", "ProfileError", "load_profile", "Extractor"):
        assert not hasattr(hc, old) and not hasattr(hc._core, old)
    with pytest.raises(ModuleNotFoundError):
        import hl7core.profile  # noqa: F401


# frugal: verifies ISS-132
def test_load_profile_sources_and_errors(emory_json):
    for src in (EMORY, str(EMORY), emory_json, emory_json.encode(), json.loads(emory_json)):
        p = hc.load_site(src)
        assert (p.name, p.zone) == ("emory", "America/New_York")
    kinds = {k.name: k for k in p.kinds()}
    assert kinds["adt"] == hc.KindInfo("adt", "adt_event", "adt")
    assert kinds["vitals"].family == "bed" and kinds["vitals"].record == "numeric_sample"
    with pytest.raises(hc.SiteError) as e:
        hc.load_site({"profile_format": 1, "name": "t"})
    assert (e.value.code, e.value.path) == ("missing_key", "/kinds")
    assert isinstance(e.value, hc.Error) and isinstance(e.value, ValueError)
    with pytest.raises(hc.SiteError) as e:
        hc.load_site("{")
    assert e.value.code == "json_syntax"
    with pytest.raises(hc.SiteError) as e:
        hc.load_site(EMORY.with_name("no_such.json"))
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
    assert out.bed_to_observation is out.bed and not hasattr(out, "patient_to_segment")
    assert {k: (b.record, b.rows) for k, b in out.bed.items()} == {
        "alarm": ("alarm", 1), "vitals": ("numeric_sample", 2), "waveform": ("waveform_segment", 1)}
    assert (out.adt_events.record, out.adt_events.rows) == ("adt_event", 1)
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
    assert vals.dtype == np.float32 and off[-1] == len(vals) == 8
    row = v.to_row_dicts()[0]
    assert (row["hospital"], row["bed_unit"], row["bed_id"]) == ("EUH", "EUH 4T NORTH ICU", "T434-01")
    # ISS-144: profile is batch metadata; MSH-3/4 whole; no extras/nsamp/channel_id columns
    assert out.site == "emory" and row["msg_profile"] is None and "extras" not in row and "profile" not in row
    assert (row["sending_app"], row["sending_facility"], row["processing_id"]) == ("SYNTH", "TESTHOSP", "P")
    assert row["obx_id"] == "147842^MDC_ECG_HEART_RATE^MDC" and row["status"] == "F" and row["obx_seg"] == 4
    assert row["service"] == "182777000^monitoring of patient^SCT" and row["unit"] == "bpm"
    assert not {"nsamp", "channel_id", "service_name"} & (set(w.columns) | set(row))
    assert isinstance(row["value"], float) and isinstance(row["msg_time_ns"], int)
    a = out.adt_events.to_row_dicts()[0]
    assert (a["event_code"], a["patient_id"]) == ("A01", "MRN0000001")
    v2b = out.visit_to_bed.to_row_dicts()
    # frugal: verifies ISS-476  one patient in one bed: the first observation starts the stay, the other three are unchanged
    assert [(r["source"], r["change"], r["prior_bed_raw"]) for r in v2b] == [(1, 0, None)]
    p = s.report().visit_to_bed
    assert (p["obs"], p["rows"], p["unchanged"]) == (4, 1, 3)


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
    p = out.visit_to_bed
    assert p.rows == 1 and p.column("time_ns")[0] == hc.INT64_MIN
    r = s.report()
    assert r.visit_to_bed["null_time"] == 1 and r.visit_to_bed["obs"] == 1
    assert sum(r.time.values()) >= 1
    assert np.isnat(v.to_columns(time="datetime64")["msg_time_ns"][0])


# frugal: verifies ISS-145
def test_empty_pid_drops_the_observation_keeps_bed_rows_counts_and_warns(prof):
    s = hc.Session(prof)
    with pytest.warns(hc.Hl7CoreWarning, match=r"^hl7core add: dropped_no_pid=1$"):
        s.add(oru(mrn="", cid="C2"))
    with pytest.warns(hc.Hl7CoreWarning, match=r"^hl7core add: dropped_no_pid=1$"):
        s.add(oru(mrn='""', cid="C3"))
    out = s.take()
    assert out.visit_to_bed.rows == 0
    assert out.bed["vitals"].rows == 2  # bed observations are kept, the messages are never skipped
    p = s.report().visit_to_bed
    assert (p["dropped_no_pid"], p["null_pid"], p["obs"], p["pid_conflict"]) == (2, 0, 0, 0)


# frugal: verifies ISS-145
# frugal: verifies ISS-513
def test_pid_conflict_counts_and_warns_one_placement(prof):
    s = hc.Session(prof)
    codes = ("3426^MRN^CAPSULE||OBXMRN|", "147842^MDC_ECG_HEART_RATE^MDC||72|bpm")
    with pytest.warns(hc.Hl7CoreWarning, match=r"pid_conflict=1"):
        s.add(oru(obx=codes))
    out = s.take()
    p = out.visit_to_bed.to_row_dicts()
    # ISS-513: one placement, the PID observation's row carries both ids
    assert [(r["source"], r["patient_id"], r["patient_id_obx"]) for r in p] == [(1, "MRN7", "OBXMRN")]
    # no PID segment: the OBX-code observation stands on its own id (a new session: in this one it is unchanged, ISS-476)
    s = hc.Session(prof)
    with pytest.warns(hc.Hl7CoreWarning, match=r"^hl7core add: dropped_no_pid=1$"):
        s.add(oru(obx=codes, pid=False))
    out = s.take()
    assert [(r["source"], r["patient_id"]) for r in out.visit_to_bed.to_row_dicts()] == [(2, "OBXMRN")]


# frugal: verifies ISS-294
def test_add_list_and_add_many_warn_once_for_a_batch_with_rejects(prof, recwarn):
    msgs = ["garbage", oru(), "garbage", oru(mrn=""), "XYZ"]
    for call in ("add_list", "add_many"):
        recwarn.clear()
        getattr(hc.Session(prof), call)(msgs)
        w = [x for x in recwarn if issubclass(x.category, hc.Hl7CoreWarning)]
        assert len(w) == 1 and f"hl7core {call}: dropped_no_pid=1, errors=3" in str(w[0].message)


# frugal: verifies ISS-294
def test_add_all_zero_counts_no_warning_and_reject_outcome_warnings(prof, recwarn):
    s = hc.Session(prof)
    o = s.add(oru())
    assert o.warnings == (0, 0, 0, 0, 0, 0, 0) and isinstance(o, hc.Outcome) and o._fields[-1] == "warnings"
    assert not [x for x in recwarn if issubclass(x.category, hc.Hl7CoreWarning)]
    o = s.add("garbage")
    assert o.error and o.warnings == (0, 0, 0, 0, 1, 0, 0)
    assert [str(x.message) for x in recwarn if issubclass(x.category, hc.Hl7CoreWarning)] == ["hl7core add: errors=1"]


# frugal: verifies ISS-570
def test_ed_and_rp_values_warn_once_per_call_and_are_stored_as_text(prof, recwarn):
    def warned():
        w = [str(x.message) for x in recwarn if issubclass(x.category, hc.Hl7CoreWarning)]
        recwarn.clear()
        return w

    def typed(msg, i, t):
        return msg.replace(f"OBX|{i}|NM|", f"OBX|{i}|{t}|")

    obx = ("1^A^MDC||^AP^octet-stream^Base64^QUJD|", "1^B^MDC||http://img/1^IMG|", "1^C^MDC||^TEXT^^Base64^REVG|",
           "1^D^MDC||72|bpm")
    m = typed(typed(typed(oru(obx=obx), 1, "ED"), 2, "RP"), 3, "ED")
    s = hc.Session(prof)
    o = s.add(oru())
    assert warned() == [] and o.warnings == (0,) * 7
    o = s.add(m)
    assert warned() == ["hl7core add: ed_value=2, rp_value=1"]
    assert o.error is None and o.warnings[5:] == (2, 1)
    r = s.report()
    assert r.errors["ed_value"] == 2 and r.errors["rp_value"] == 1
    rows = [x for x in s.take().bed["vitals"].to_row_dicts()]
    assert [x["value_text"] for x in rows[1:4]] == ["^AP^octet-stream^Base64^QUJD", "http://img/1^IMG", "^TEXT^^Base64^REVG"]
    assert [x["value"] for x in rows[1:4]] == [None, None, None] and rows[4]["value"] == 72.0
    for call in ("add_list", "add_many"):
        getattr(hc.Session(prof), call)([m, oru(), m])
        assert warned() == [f"hl7core {call}: ed_value=4, rp_value=2"]  # one warning per call, the call's counts


# frugal: verifies ISS-145
# frugal: verifies ISS-242
def test_one_warning_per_call_with_the_calls_counts_none_at_take(prof, recwarn):
    def warned():
        w = [str(x.message) for x in recwarn if issubclass(x.category, hc.Hl7CoreWarning)]
        recwarn.clear()
        return w

    msgs = [oru(mrn=""), "garbage", oru(msh9="ORM^O01")]
    s = hc.Session(prof)
    o = s.add_list(msgs)
    assert warned() == ["hl7core add_list: dropped_no_pid=1, unknown=1, errors=1"]
    assert o.warnings.shape == (3, 7) and o.warnings.sum(axis=0).tolist() == [1, 0, 0, 1, 1, 0, 0]
    assert o.outcome(1).warnings == (0, 0, 0, 0, 1, 0, 0)
    s.take()
    assert warned() == []  # take counts nothing
    s.add_list([oru()])
    assert warned() == []
    assert issubclass(hc.Hl7CoreWarning, UserWarning)
    o = s.add(oru(mrn=""))
    assert warned() == ["hl7core add: dropped_no_pid=1"] and o.warnings == (1, 0, 0, 0, 0, 0, 0)
    s.reset_report()
    s.add(oru(mrn=""))
    assert warned() == ["hl7core add: dropped_no_pid=1"]  # per message, not since the last warning
    s.add_many(msgs)
    assert warned() == ["hl7core add_many: dropped_no_pid=1, unknown=1, errors=1"]
    s.take()
    assert warned() == []


# frugal: verifies ISS-146
def test_message_unrouted_and_message_error_tables(prof):
    s = hc.Session(prof)
    orm = oru(msh9="ORM^O01^ORM_O01", cid="U1")
    bad_adt = adt(cid="A9").replace("PID|", "XID|")
    s.add_list([orm, "garbage", b"\xffMSH|", bad_adt], [10, 20, 30, 40])
    out = s.take()
    assert ("message_unrouted", "message_error") == (out.message_unrouted.record, out.message_error.record)
    cols = ["control_id", "msg_time_ns", "hl7_type", "code", "source_offset", "source_length", "text", "truncated"]
    assert out.message_unrouted.columns == cols and out.message_error.columns == cols
    assert out.message_unrouted.type("truncated") == "bool"
    u = out.message_unrouted.to_row_dicts()
    assert [(r["code"], r["control_id"], r["hl7_type"], r["source_offset"], r["text"], r["truncated"]) for r in u] == [
        ("unknown_kind", "U1", "ORM^O01^ORM_O01", 10, orm, False)]
    assert u[0]["msg_time_ns"] == 1704182645000000000 and u[0]["source_length"] == len(orm)
    e = out.message_error.to_row_dicts()
    assert [(r["code"], r["control_id"], r["source_offset"]) for r in e] == [
        ("parse", None, 20), ("utf8", None, 30), ("missing_pid", "A9", 40)]
    assert e[0]["text"] == "garbage" and e[1]["text"] == "�MSH|" and e[2]["text"] == bad_adt
    assert e[2]["hl7_type"] == "ADT^A01" and not any(r["truncated"] for r in e)
    assert "message_error=3" in repr(out)
    again = s.take()
    assert again.message_unrouted.rows == 0 and again.message_error.rows == 0


# frugal: verifies ISS-146
def test_error_text_cap_sets_truncated(emory_json):
    d = json.loads(emory_json)
    d["options"] = {"error_text_max_bytes": 4}
    s = hc.Session(hc.load_site(d))
    s.add_list(["garbage", "garéxx", "abc"])
    e = s.take().message_error.to_row_dicts()
    assert [(r["text"], r["truncated"], r["source_length"]) for r in e] == [
        ("garb", True, 7), ("gar", True, 7), ("abc", False, 3)]
    with pytest.raises(hc.SiteError) as x:
        hc.load_site({**d, "options": {"error_text_max_bytes": -1}})
    assert (x.value.code, x.value.path) == ("bad_value", "/options/error_text_max_bytes")


# frugal: verifies ISS-137
def test_missing_pid_adt_rejected_bed_message_adds_no_observation(prof):
    s = hc.Session(prof)
    with pytest.warns(hc.Hl7CoreWarning, match=r"^hl7core add: errors=1$"):
        o = s.add(adt().replace("PID|", "XID|"))
    assert o.error == "missing_pid" and o.rows == 0
    assert s.report().errors["missing_pid"] == 1
    with pytest.warns(hc.Hl7CoreWarning, match=r"^hl7core add: dropped_no_pid=1$"):
        o = s.add(oru(pid=False))
    assert o.error is None and o.rows == 1
    out = s.take()
    assert out.bed["vitals"].rows == 1
    assert out.visit_to_bed.rows == 0 and out.adt_events.rows == 0
    assert out.message_error.rows == 1  # ISS-146: the rejected ADT is kept whole
    assert s.report().errors["missing_pid"] == 1
    assert s.report().visit_to_bed["dropped_no_pid"] == 1  # ISS-145 (F14)


# frugal: verifies ISS-439
def test_adt_a17_swap_rows_per_pair_and_ignored_segments_counted(prof):
    s = hc.Session(prof)
    second = adt("A17", mrn="MRN8", bed="EUH-4TN-T435").split("\r")[2:]   # its PID and PV1
    o = s.add("\r".join([adt("A17"), *second]))
    assert o.error is None and o.rows == 2
    out = s.take()
    assert [r["patient_id"] for r in out.adt_events.to_row_dicts()] == ["MRN7", "MRN8"]
    assert [r["bed_id"] for r in out.visit_to_bed.to_row_dicts()] == ["T434-01", "T435-01"]
    o = s.add("\r".join([adt("A01"), *second]))   # frugal: verifies ISS-478  not an A17: the repeat is a pair of its own (REQ-082)
    assert o.rows == 2
    s.add(adt("A40") + "\rMRG|OLD9")   # frugal: verifies ISS-477  a merge event: the MRG is applied, not counted
    s.add(adt("A39") + "\rMRG|OLD8")   # not applied (Q5): counted
    e = s.report().errors
    assert (e.get("duplicate_segment", 0), e["mrg_ignored"]) == (0, 1)


# frugal: verifies ISS-476
# frugal: verifies ISS-477
# frugal: verifies ISS-479
def test_visit_to_bed_changes_merges_and_reset_adt_state(prof):
    s = hc.Session(prof)

    def rows(m):   # the visit_to_bed rows the message stores
        before = s.report().visit_to_bed["rows"]
        assert s.add(m).error is None
        return s.report().visit_to_bed["rows"] - before

    assert rows(adt("A01")) == 1   # start
    assert rows(adt("A08")) == 0   # the same bed: no row
    assert rows(adt("A02", bed="EUH-4TN-T435", ts="20240102040405-0500")) == 1   # move
    merge = adt("A40", mrn="MRN9", ts="20240102050405-0500").replace("PV1|1|I|EUH-4TN-T434", "MRG|MRN7")
    assert rows(merge) == 1   # MRN7's stay is MRN9's now
    out = s.take()
    p = out.visit_to_bed.to_row_dicts()
    assert [(r["change"], r["patient_id"], r["prior_patient_id"], r["prior_bed_raw"]) for r in p] == [
        (0, "MRN7", None, None), (1, "MRN7", None, "EUH-4TN-T434"), (3, "MRN9", "MRN7", None)]
    a = out.adt_events.to_row_dicts()
    assert (a[-1]["mrg_patient_id"], a[-1]["mrg_patient_id_raw"], a[-1]["evn_seq"]) == ("MRN7", "MRN7", 0)
    r = s.report()
    assert (r.visit_to_bed["rows"], r.visit_to_bed["unchanged"]) == (3, 2)   # the A40's own PV1-less pair: no bed
    assert (r["adt_state"]["placements"], r["adt_state"]["aliases"]) == (1, 1)   # frugal: verifies ISS-531  open placements
    assert r["adt_state"]["beds"] >= 1   # frugal: verifies ISS-524  the bed gauge (T435 is held; the sweep may drop T434)
    assert "patients" not in r["adt_state"]
    assert rows(adt("A08", mrn="MRN7", bed="EUH-4TN-T435", ts="20240102060405-0500")) == 0   # MRN7 is MRN9: unchanged
    s.reset_adt_state()
    assert (s.report()["adt_state"]["placements"], s.report()["adt_state"]["beds"]) == (0, 0)
    assert rows(adt("A08", mrn="MRN7", bed="EUH-4TN-T435", ts="20240102070405-0500")) == 1


# frugal: verifies ISS-508
# frugal: verifies ISS-512
def test_visit_to_bed_inferred_end_start_time_and_counters_by_name(prof):
    s = hc.Session(prof)
    s.add(adt("A01", mrn="MRN7", ts="20240102030405-0500"))
    s.add(adt("A01", mrn="MRN8", ts="20240102040405-0500"))   # MRN7 displaced: an inferred end (change 4)
    p = s.take().visit_to_bed.to_row_dicts("ns")
    assert [(r["change"], r["patient_id"]) for r in p] == [(0, "MRN7"), (4, "MRN7"), (0, "MRN8")]
    assert p[1]["start_time_ns"] == p[0]["time_ns"] and p[0]["start_time_ns"] is None and p[2]["start_time_ns"] is None
    assert all(r["prior_visit_id"] is None for r in p)
    c = s.report().visit_to_bed
    assert (c["displaced"], c["unit_displaced"], c["end_by_bed"]) == (1, 0, 0)


# frugal: verifies ISS-507
@pytest.mark.parametrize("sources,want", [(None, "V1"), (["PID-18", "PV1-19"], "ACC1"), (["PV1-19"], "V1"), (["PID-18"], "ACC1")])
def test_visit_id_follows_visit_id_sources_on_a_bed_message(emory_json, sources, want):
    d = json.loads(emory_json)
    if sources is not None:
        d.setdefault("options", {})["visit_id_sources"] = sources
    s = hc.Session(hc.load_site(json.dumps(d)))
    m = oru().replace("PID|1||MRN7||DOE^JANE^Q||19800101|F", "PID|1||MRN7||DOE^JANE^Q||19800101|F" + "|" * 10 + "ACC1")
    m = m.replace("PV1|1|I|EUH-4TN-T434", "PV1|1|I|EUH-4TN-T434" + "|" * 16 + "V1")
    s.add(m)
    r = s.take().visit_to_bed.to_row_dicts()
    assert [(x["visit_id"], x["visit_id_pid18"], x["visit_id_pv119"]) for x in r] == [(want, "ACC1", "V1")]


# frugal: verifies ISS-453
def test_adt_a17_pv1_pairs_with_the_pid_before_it(prof):
    s = hc.Session(prof)
    msh, evn, pid, pv1 = adt("A17").split("\r")
    pid2 = adt("A17", mrn="MRN8").split("\r")[2]
    assert s.add("\r".join([msh, evn, pid, pid2, pv1])).error is None   # the first pair has no PV1
    out = s.take()
    assert [(r["patient_id"], r["bed_id"]) for r in out.adt_events.to_row_dicts()] == [("MRN7", None), ("MRN8", "T434-01")]
    e = s.report().errors
    assert (e["missing_segment"], e.get("duplicate_segment", 0)) == (1, 0)


# frugal: verifies ISS-450
def test_max_message_bytes_from_the_site_and_the_session_keyword(emory_json, prof):
    m = adt("A01")
    big = m + "\rZZZ|1"

    def check(s, limit_hit):
        assert s.add(m).error is None   # at the limit
        assert s.add(big).error == ("too_large" if limit_hit else None)
        out = s.take()
        assert out.message_error.rows == int(limit_hit)
        assert s.report().errors.get("too_large", 0) == int(limit_hit)

    check(hc.Session(prof, max_message_bytes=len(m)), True)
    check(hc.Session(prof), False)   # neither set: no limit
    d = json.loads(emory_json)
    d.setdefault("options", {})["max_message_bytes"] = len(m)
    site = hc.load_site(d)
    check(hc.Session(site), True)
    check(hc.Session(site, max_message_bytes=len(big)), False)   # the session's own limit wins
    for bad in (0, -1, 1.5, True):
        with pytest.raises(ValueError):
            hc.Session(prof, max_message_bytes=bad)
    for bad, code in ((0, "bad_value"), ("1k", "wrong_type")):
        d["options"]["max_message_bytes"] = bad
        with pytest.raises(hc.SiteError) as e:
            hc.load_site(d)
        assert (e.value.code, e.value.path) == (code, "/options/max_message_bytes")


# frugal: verifies REQ-084  the ADT closed window keyword (ns of message time; None: 24 h): any non-negative int64 is taken (with no
# store attached it changes no row), anything else is a ValueError before a session is made
def test_adt_closed_window_keyword(prof):
    rows = []
    for w in (None, 0, 3600 * 10**9, 2**63 - 1):
        s = hc.Session(prof, adt_closed_window_ns=w)
        s.add_many([adt("A01"), adt("A03")])
        rows.append(s.take().visit_to_bed.to_row_dicts())
    assert all(r == rows[0] for r in rows)
    for bad in (-1, 1.5, True, "1", 2**63):
        with pytest.raises(ValueError, match="adt_closed_window_ns"):
            hc.Session(prof, adt_closed_window_ns=bad)


# frugal: verifies ISS-552  the merge-group cap keyword (None or 0: no limit): any non-negative int64 is taken; with no store attached
# nothing is evicted (the gauges adt_state.evictions and adt_state.reloads stay 0) and no row changes; anything else is a ValueError
def test_adt_max_groups_keyword(prof):
    rows = []
    merge = adt("A40", mrn="MRN9", ts="20240102050405-0500").replace("PV1|1|I|EUH-4TN-T434", "MRG|MRN7")
    merge2 = adt("A40", mrn="MRN5", ts="20240102060405-0500").replace("PV1|1|I|EUH-4TN-T434", "MRG|MRN4")
    for cap in (None, 0, 1, 2**63 - 1):
        s = hc.Session(prof, adt_max_groups=cap)
        s.add_many([adt("A01"), merge, merge2, adt("A08", mrn="MRN7", ts="20240102070405-0500")])
        rows.append(s.take().visit_to_bed.to_row_dicts())
        r = s.report()["adt_state"]
        assert (r["evictions"], r["reloads"], r["aliases"]) == (0, 0, 2)
    assert all(r == rows[0] for r in rows)
    for bad in (-1, 1.5, True, "1", 2**63):
        with pytest.raises(ValueError, match="adt_max_groups"):
            hc.Session(prof, adt_max_groups=bad)


# frugal: verifies ISS-445
def test_adt_event_rows_carry_their_own_kind(emory_json, prof):
    d = json.loads(emory_json)   # a second adt-family kind: adt_upd (ADT^A08)
    d["dispatch"].insert(0, {"id": "adt_upd", "field": "MSH.9", "when": {"c1": "ADT", "c2": "A08"}, "kind": "adt_upd"})
    d["kinds"]["adt_upd"] = {"record": "adt_event", "map": "header"}
    s = hc.Session(hc.load_site(d))
    assert [s.add(adt(ev, cid=ev)).kind for ev in ("A01", "A08", "A03")] == ["adt", "adt_upd", "adt"]
    out = s.take()
    assert out.adt_events.kind == "adt_event"
    assert out.adt_events.strings("kind").tolist() == ["adt", "adt_upd", "adt"]
    assert [r["kind"] for r in out.adt_events.to_row_dicts()] == ["adt", "adt_upd", "adt"]
    rec = hc.parse_message(hc.load_site(d), adt("A08"))
    assert [r["kind"] for r in rec.to_row_dicts()] == ["adt_upd"]
    one = hc.Session(prof)   # one adt kind: every row is `adt`
    one.add(adt("A01")), one.add(adt("A08"))
    assert one.take().adt_events.strings("kind").tolist() == ["adt", "adt"]
    pytest.importorskip("pyarrow")
    assert out.to_arrow()["adt_events"].column("kind").to_pylist() == ["adt", "adt_upd", "adt"]


# frugal: verifies ISS-442
def test_numeric_sample_notes_from_the_ntes_after_each_obx(prof):
    segs = oru(obx=("147842^MDC_ECG_HEART_RATE^MDC||72|bpm", "150456^MDC_PRESS_BLD_NONINV_SYS^MDC||120|mmHg")).split("\r")
    segs.insert(6, "NTE|1||second obx")   # after the second OBX (MSH PID PV1 OBR OBX OBX)
    segs[5:5] = ["NTE|1||one", "NTE|2||two"]   # after the first OBX
    s = hc.Session(prof)
    assert s.add("\r".join(segs)).rows == 2
    s.add(oru())   # no NTE: null
    v = s.take().bed["vitals"]
    assert v.columns[-1] == "notes" and ("notes", "string", True) in v.schema
    assert [r["notes"] for r in v.to_row_dicts()] == ["one\ntwo", "second obx", None]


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
    assert r.bad_utf8 == 0  # ISS-321: present (no group); a rejected message's bytes are not cells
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
    assert out.bed["neuro"].record == "numeric_sample"
    assert out.bed["neuro"].strings("service_code").tolist() == ["99999"]
    # the same message on the plain profile is not a bed kind
    assert hc.Session(prof).add(oru(code="99999")).rows == 0
    # the MSH-9 ORU guard (`requires`)
    assert hc.Session(neuro_prof).add(oru(code="99999", msh9="ORM^O01")).rows == 0


# frugal: verifies ISS-132
def test_session_options_filter_kinds_and_outputs(prof):
    s = hc.Session(prof, kinds=["vitals"], visit_to_bed=False, adt=False)
    assert s.bed_kinds == ["vitals"]
    s.add(oru())
    s.add(adt())
    s.add(fixture_bytes("alarm.hl7"))
    out = s.take()
    assert list(out.bed) == ["vitals"] and out.bed["vitals"].rows == 1
    assert out.adt_events.rows == 0 and out.visit_to_bed.rows == 0
    with pytest.raises(hc.Error, match="adt"):
        hc.Session(prof, kinds=["adt"])
    with pytest.raises(TypeError):
        hc.Session(prof._raw)


# frugal: verifies ISS-132
def test_add_many_str_input(prof):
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
    assert rec.visit_to_bed()[0]["patient_id"] == "MRN0000001"
    assert hc.parse_message(prof, "garbage").error == "parse"
    with pytest.raises(hc.MessageError) as e:
        hc.parse_message(prof, "garbage", strict=True)
    assert e.value.name == "parse"
    assert e.value.code == hc._core.session_error_names().index("parse")  # ISS-472: the session error code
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


# frugal: verifies ISS-245
def test_format_time_fixed_offset_profile(emory_json, prof):
    d = json.loads(emory_json)
    d["tz"] = {"fixed_offset_minutes": -300}
    fx = hc.load_site(d)
    assert (fx.zone, fx.fixed_offset) == ("", -300)
    assert prof.fixed_offset is None
    ns = 946746000000000000  # 2000-01-01T17:00:00Z
    assert hc.format_time(ns, fx) == "2000-01-01T12:00:00-05:00"
    assert hc.format_time(ns, fx, style="hl7") == "20000101120000-0500"
    assert hc.format_time(ns, fx, zone="utc") == "2000-01-01T17:00:00Z"


def _fmt_one_ref(ns, tz, style):  # the pre-ISS-244 per-element formatter
    import datetime as dt
    if ns == hc.INT64_MIN:
        return None
    sec, frac = divmod(int(ns), 1_000_000_000)
    d = dt.datetime.fromtimestamp(sec, tz)
    f = f".{frac:09d}".rstrip("0") if frac else ""
    m = int((d.utcoffset() or dt.timedelta(0)).total_seconds() // 60)
    sign, m = ("-" if m < 0 else "+"), abs(m)
    if style == "hl7":
        return f"{d:%Y%m%d%H%M%S}{f}{sign}{m // 60:02d}{m % 60:02d}"
    tail = "Z" if tz is dt.timezone.utc else f"{sign}{m // 60:02d}:{m % 60:02d}"
    return f"{d:%Y-%m-%dT%H:%M:%S}{f}{tail}"


def _ns(iso):
    return int(np.datetime64(iso, "ns").astype(np.int64))


# frugal: verifies ISS-244
@pytest.mark.parametrize("zone", ["America/New_York", "Africa/Monrovia", "UTC", "fixed"])
@pytest.mark.parametrize("style", ["iso", "hl7"])
def test_format_time_matches_reference(emory_json, zone, style):
    import datetime as dt
    from zoneinfo import ZoneInfo
    d = json.loads(emory_json)
    if zone == "fixed":
        d["tz"] = {"fixed_offset_minutes": -330}
        tz = dt.timezone(dt.timedelta(minutes=-330))
    else:
        d["tz"] = {"zone": zone}
        tz = ZoneInfo(zone)
    p = hc.load_site(d)
    rng = np.random.default_rng(244)
    parts = [
        rng.integers(-3 * 10**18, 4 * 10**18, 2000),
        np.array([hc.INT64_MIN, 0, 999_999_999, 1_000_000_000, -1, 1_500_000_000], dtype=np.int64),
    ]
    step = 60 * 10**9
    for iso in ("2024-03-10T06:00", "2024-11-03T05:00", "1972-01-07T00:00"):  # NY gap, NY fold, Monrovia
        t0 = _ns(iso)
        parts.append(t0 + np.arange(-120, 121, dtype=np.int64) * step + 123_000_000)
        parts.append(t0 + np.arange(-120, 121, dtype=np.int64) * 7 * 10**9)
    a = np.concatenate(parts)
    got = hc.format_time(a, p, style=style)
    assert got.tolist() == [_fmt_one_ref(int(v), tz, style) for v in a]
    assert hc.format_time(int(a[5]), p, style=style) == _fmt_one_ref(int(a[5]), tz, style)
    assert hc.format_time(hc.INT64_MIN, p, style=style) is None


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


# frugal: verifies ISS-156
# frugal: verifies ISS-243
def test_arrow_copy_casts_to_string_binary_same_values_every_kind(prof):
    pa = pytest.importorskip("pyarrow")
    s = hc.Session(prof)
    for m in _mixed_msgs():
        s.add(m)
    out = s.take()
    zc, cp = out.to_arrow(), out.to_arrow(copy=True)
    assert set(zc) == set(cp) and "vitals" in zc and "visit_to_bed" in zc
    nulls = 0
    for k in zc:
        assert zc[k].cast(cp[k].schema).equals(cp[k]), k
        for f, g in zip(zc[k].schema, cp[k].schema):
            want = {pa.large_string(): pa.string(), pa.large_binary(): pa.binary()}.get(f.type, f.type)
            assert g.type == want and g.name == f.name, (k, f.name)
        nulls += sum(c.null_count for c in zc[k].columns)
    assert nulls > 0
    assert pa.types.is_large_list(cp["waveform"].schema.field("samples").type)
    assert any(pa.types.is_string(f.type) for t in cp.values() for f in t.schema)
    # the copy owns its buffers: not the batch's
    w, wc = zc["waveform"].column("samples").chunk(0), cp["waveform"].column("samples").chunk(0)
    assert w.values.buffers()[1].address != wc.values.buffers()[1].address
    # empty batches (nothing added since the last take)
    e, ec = s.take_arrow(), s.take_arrow(copy=True)
    assert set(e) == set(zc) and all(t.num_rows == 0 for t in e.values())
    assert all(e[k].cast(ec[k].schema).schema.equals(ec[k].schema) for k in e)


# frugal: verifies ISS-243
def test_to_columns_and_to_row_dicts_share_one_decoder(prof):
    s = hc.Session(prof)
    for m in _mixed_msgs():
        s.add(m)
    out = s.take()
    for k, b in (*out.bed.items(), ("adt", out.adt_events), ("v2b", out.visit_to_bed)):
        for time in ("ns", "iso"):
            cols, rows = b.to_columns(time), b.to_row_dicts(time)
            assert list(cols) == b.columns and len(rows) == b.rows
            for name, a in cols.items():
                got = [r[name] for r in rows]
                if b.type(name) == "timestamp_ns" and time == "ns":
                    got = [hc.INT64_MIN if x is None else x for x in got]  # to_columns: INT64_MIN marks null
                want = a.tolist()
                if b.type(name) != "timestamp_ns":  # to_columns keeps the stored value under a null (validity() is authoritative)
                    want = [x if v else None for x, v in zip(want, b.validity(name))]
                assert got == want, (k, name, time)


# frugal: verifies ISS-156
def test_arrow_survives_next_take_and_session_reuse(prof):
    pytest.importorskip("pyarrow")
    import gc
    s = hc.Session(prof)
    s.add(fixture_bytes("waveform.hl7"))
    s.add(oru(ts="bad"))
    t1 = s.take_arrow()
    want = {k: v.to_pylist() for k, v in t1.items()}
    del s
    s = hc.Session(prof)
    for _ in range(3):
        for m in _mixed_msgs():
            s.add(m)
        s.take()
    gc.collect()
    assert {k: v.to_pylist() for k, v in t1.items()} == want
    s2 = hc.Session(prof)
    s2.add(fixture_bytes("vitals.hl7"))
    out = s2.take()
    t = out.bed["vitals"].to_arrow()
    del out
    gc.collect()
    s2.add(fixture_bytes("vitals.hl7"))
    s2.take()
    assert t.num_rows > 0 and all(isinstance(r, dict) for r in t.to_pylist())


def _mixed_msgs():
    return [fixture_bytes(n) for n in ("vitals.hl7", "waveform.hl7", "alarm.hl7", "adt.hl7", "lab.hl7")] + \
        [oru(ts="bad"), "garbage", oru(pid=False), adt(cid="A2")]


def _all_rows(out, **kw):
    return {k: b.to_row_dicts(**kw) for k, b in (*out.bed.items(), ("adt", out.adt_events), ("v2b", out.visit_to_bed))}


# frugal: verifies ISS-138
def test_to_row_dicts_agrees_with_to_columns_and_validity(prof):
    """The column-wise to_row_dicts (C++ string decode, tolist) equals the per-cell view of to_columns + validity."""
    s = hc.Session(prof)
    s.add_list(_mixed_msgs())
    out = s.take()
    for kb in (*out.bed.values(), out.adt_events, out.visit_to_bed):
        cols = kb.to_columns()
        for t in ("ns", "iso", "datetime64"):
            tc = kb.to_columns(t)
            want = [{n: (None if (kb.schema[c][2] and not kb.validity(n)[i]) else
                         (tc[n][i].item() if isinstance(tc[n][i], np.generic) and not isinstance(tc[n][i], np.datetime64)
                          else tc[n][i])) for c, n in enumerate(kb.columns)} for i in range(kb.rows)]
            got = kb.to_row_dicts(t)
            assert len(got) == kb.rows
            for g, w in zip(got, want):
                assert g.keys() == w.keys()
                for n in g:
                    if isinstance(w[n], np.datetime64) and np.isnat(w[n]):
                        assert g[n] is None or np.isnat(g[n])
                    else:
                        assert g[n] == w[n], (kb.kind, n)
        assert all(isinstance(v, str) or v is None for v in cols["control_id"])
        assert "extras" not in kb.columns  # ISS-144: no positional extras on the bed-centric kinds
        for n in ("value_text", "samples_text"):  # the exact text columns stay str (DV-19 pins)
            if n in kb.columns:
                assert all(isinstance(v, str) or v is None for v in cols[n])
    assert any(any(v is not None for v in out.bed[k].to_columns()[n]) for k in out.bed
               for n in ("value_text", "samples_text") if n in out.bed[k].columns)
    w = out.bed["waveform"]
    lst, arr = w.to_row_dicts()[0]["samples"], w.to_row_dicts(lists="numpy")[0]["samples"]
    assert isinstance(lst, list) and isinstance(arr, np.ndarray) and arr.tolist() == lst and not arr.flags.writeable
    with pytest.raises(ValueError):
        w.to_row_dicts(lists="tuple")


# frugal: verifies ISS-138
def test_add_list_matches_per_message_add(prof):
    """add_list = add per message (outcomes, rows); its visit_to_bed counts and source offsets split a take by message."""
    msgs = _mixed_msgs()
    one = hc.Session(prof)
    per = [hc.parse_message(prof, m, one) for m in msgs]
    s = hc.Session(prof)
    oc = s.add_list(msgs, base=100)
    assert [oc.outcome(i) for i in range(len(msgs))] == [r.outcome for r in per]
    assert oc.errors[6] == "parse" and oc.errors[0] is None
    assert oc.visit_to_bed == [len(r.visit_to_bed()) for r in per]
    rows = _all_rows(s.take())
    for i, r in enumerate(per):
        mine = [x for k in [*r.batches.bed, "adt"] for x in rows[k] if x["source_offset"] == 100 + i]
        theirs = [x for b in [*r.batches.bed.values(), r.batches.adt_events] for x in b.to_row_dicts()]
        assert [{**x, "source_offset": 0} for x in mine] == theirs
    assert len(rows["v2b"]) == sum(oc.visit_to_bed)
    with pytest.raises(ValueError):
        s.add_list(msgs, [0])
    assert s.add_list(iter([oru()]), [7]).kinds == ["vitals"] and s.take().bed["vitals"].column("source_offset").tolist() == [7]


# frugal: verifies ISS-138
def test_batch_path_per_message_overhead_guard(prof):
    """Per-message overhead guard, hardware independent: one add_list + take + row dicts over N small messages must be
    >= 5x faster per message than looping parse_message(...).to_row_dicts() on the same input (measured here, best of 3)."""
    import time
    msgs = [oru(cid=f"C{i}") if i % 2 else adt(cid=f"A{i}") for i in range(600)]

    def looped():
        s = hc.Session(prof)
        t0 = time.perf_counter()
        for m in msgs:
            hc.parse_message(prof, m, s).to_row_dicts()
        return time.perf_counter() - t0

    def batched():
        s = hc.Session(prof)
        t0 = time.perf_counter()
        s.add_list(msgs)
        _all_rows(s.take())
        return time.perf_counter() - t0

    a, b = min(looped() for _ in range(3)), min(batched() for _ in range(3))
    assert a >= 5 * b, f"batch path only {a / b:.1f}x faster per message"


# frugal: verifies ISS-142
def test_pid_recipes_are_total_and_pid5_selects_the_legal_name(prof):
    base = adt()
    r = []
    for m in (base.replace("MRN7", "123^^^HOSP^MR^FAC").replace("DOE^JANE", "DOE^JANE^Q"),  # CX 6 comps, XPN 3 comps
              base.replace("DOE^JANE", "ALIAS^A^^^^^A~LEE^ANN^Z^^^^L"),                      # L repetition wins
              base.replace("DOE^JANE", "ALIAS^A^^^^^A~LEE^ANN")):                            # no L: the first
        s = hc.Session(prof)   # a session each: in one, the same patient and bed again is no change (ISS-476)
        s.add(m)
        r += s.take().visit_to_bed.to_row_dicts()
        assert s.report().errors.get("recipe", 0) == 0
    assert [(x["patient_id"], x["family_name"], x["given_name"], x["middle_initial"]) for x in r] == [
        ("123", "DOE", "JANE", "Q"), ("MRN7", "LEE", "ANN", "Z"), ("MRN7", "ALIAS", "A", None)]


# frugal: verifies ISS-143
def test_waveform_period_applies_to_preceding_samples_and_empty_obr8_is_obr7(prof):
    s = hc.Session(prof)
    msg = oru("69121", obx=()) + "\r" + "\r".join([
        "OBX|1|NA|1^W1^MDC|1|1||||||F",
        "OBX|2|NM|0^MDC_ATTR_TIME_PD_SAMP^MDC||0.004|s",
        "OBX|3|NA|2^W2^MDC|1|2||||||F",
        "OBX|4|NA|3^W3^MDC|1|3||||||F",
        "OBX|5|NM|0^MDC_ATTR_TIME_PD_SAMP^MDC||250|Hz",
        "OBX|6|NA|4^W4^MDC|1|4||||||F",     # after the last period: null
        "OBX|7|NM|9^OTHER^MDC||1|"])        # neither sample nor period: skipped, counted
    assert s.add(msg).error is None
    rows = s.take().bed["waveform"].to_row_dicts()
    assert [None if r["sample_period_ms"] is None else round(r["sample_period_ms"], 3) for r in rows] == [4.0, 4.0, 4.0, None]
    assert all(r["obr_end_ns"] == r["obr_start_ns"] is not None for r in rows)
    e = s.report().errors
    assert (e["no_period"], e["skipped_obx"], e.get("period_unit", 0)) == (1, 1, 0)


def _fold_msg(cid, msh7):   # New_York 2020-11-01 fold window; OBR-7 and OBX-14 at 00:30 (before the fold)
    return (f"MSH|^~\\&|SYNTH|TESTHOSP|RECV|TESTHOSP|{msh7}||ORU^R01|{cid}|P|2.3\rPID|1|MRN0000001|MRN0000001||TESTPATIENT^SYNTHETIC||"
            "19000101|M\rPV1|1|I|UNIT-A-BED1\rOBR|1||OBS1|182777000^monitoring of patient^SCT|||202011010030||||UNIT-A-BED1\r"
            "OBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC||72|bpm||N|||F|||202011010030\r")


# frugal: verifies ISS-269
def test_fold_anomaly_counters_and_debug_lines_on_the_hl7core_logger(prof, caplog):
    msgs = [_fold_msg("F1", "202011010150"), _fold_msg("F2", "202011010140")]   # first seen in the window (rule 6), then rule 3b
    with caplog.at_level("INFO", logger="hl7core"):
        s = hc.Session(prof)
        for m in msgs:
            s.add(m)
    assert not [r for r in caplog.records if r.name == "hl7core"]   # nothing at INFO
    assert {k: v for k, v in s.report()["time"].items() if k.startswith("fold_") and k != "fold_second"} == {
        "fold_unresolved": 1, "fold_out_of_order": 1}
    caplog.clear()
    with caplog.at_level("DEBUG", logger="hl7core"):
        s = hc.Session(prof)
        for m in msgs:
            s.add(m)
    lines = [r.getMessage() for r in caplog.records if r.name == "hl7core"]
    assert lines == ["hl7core: fold_unresolved message 0 MSH[1]-7 (rule 6)", "hl7core: fold_out_of_order message 1 MSH[1]-7 (rule 3b)"]
    assert all(r.levelname == "DEBUG" for r in caplog.records if r.name == "hl7core")
    assert not any("2020" in x or "F1" in x or "F2" in x for x in lines)   # no time text, no MSH-10


# frugal: verifies ISS-237
def test_kept_numpy_views_and_arrow_tables_survive_batch_reuse(prof):
    """Outputs dropped after take() give their buffers back for reuse; views and zero-copy Arrow tables kept from an
    earlier take() (they keep their batch alive) stay equal to a copy made at take time."""
    pa = pytest.importorskip("pyarrow")
    msgs = [fixture_bytes(f"{k}.hl7") for k in ("vitals", "alarm", "waveform", "adt")]
    s = hc.Session(prof)
    for m in msgs:
        s.add(m)
    out = s.take()
    v = out.bed["vitals"]
    views = {c: v.column(c) for c in ("msg_time_ns", "value", "seq")}
    copies = {c: a.copy() for c, a in views.items()}
    tables = out.to_arrow()
    want = {k: t.to_pylist() for k, t in out.to_arrow(copy=True).items()}
    del out, v
    for _ in range(5):
        for m in msgs:
            s.add(m)
        s.take()  # dropped at once: its buffers go back to the session
    for c, a in views.items():
        np.testing.assert_array_equal(a, copies[c])
    assert {k: t.to_pylist() for k, t in tables.items()} == want
    assert isinstance(next(iter(tables.values())), pa.Table)


def _site_msgs():
    return [oru(cid="C1"), adt(), oru(code="999", cid="C2"), "XYZ|nope", oru(pid=False, cid="C3")]


def _records_of(prof, x, name, raw):
    rec = prof._records().get(name, name)   # a bed kind names its record, a fixed output is its own record
    return hc.session.Records(raw, name, rec)


# frugal: verifies ISS-358
def test_site_extractor_equals_session(prof):
    """ParsePlanExtractor.open(prof) with every output stores what a Session adds: batches, outcomes, report."""
    msgs = _site_msgs()
    s = hc.Session(prof)
    ref_outcomes = [s._s.add(m, 100 * i) for i, m in enumerate(msgs)]   # the raw tuples (Session.add would warn)
    ref = s.take()
    x = hc.ParsePlanExtractor.open(prof)
    names = x.outputs()
    assert names == s.bed_kinds + ["adt_event", "visit_to_bed", "message_unrouted", "message_error"]
    batches = [hc.new_batch(prof._records().get(n, n)) for n in names]
    for i, m in enumerate(msgs):
        o = x.store_outputs(m, batches, 100 * i)
        assert o == ref_outcomes[i]
    got = {n: _records_of(prof, x, n, b) for n, b in zip(names, batches)}
    want = {**ref.bed, "adt_event": ref.adt_events, "visit_to_bed": ref.visit_to_bed,
            "message_unrouted": ref.message_unrouted, "message_error": ref.message_error}
    for n in names:
        assert got[n].to_row_dicts() == want[n].to_row_dicts(), n
    assert x.report() == dict(s.report())
    x.reset_report()
    assert x.report()["messages"] == 0
    x.reset_stream()


# frugal: verifies ISS-532
def test_site_extractor_reset_adt_state(prof):
    """reset_adt_state clears a site extractor's ADT state (reset_stream keeps it): another patient in the bed is a start row only."""
    x = hc.ParsePlanExtractor.open(prof, ["visit_to_bed", "vitals"])   # a bed message's observation needs its bed kind
    b = [hc.new_batch("visit_to_bed"), hc.new_batch("numeric_sample")]
    x.store_outputs(oru(mrn="P1"), b)
    assert b[0].rows == 1
    x.reset_stream()
    x.store_outputs(oru(mrn="P2", ts="20240102040405-0500"), b)
    assert b[0].rows == 3   # P1's end, P2's start
    x.reset_adt_state()
    x.store_outputs(oru(mrn="P3", ts="20240102050405-0500"), b)
    assert b[0].rows == 4   # a start row only


# frugal: verifies ISS-358
def test_site_extractor_some_outputs_and_errors(prof):
    x = hc.ParsePlanExtractor.open(prof, ["visit_to_bed", "vitals"])
    assert x.outputs() == ["visit_to_bed", "vitals"]
    b = [hc.new_batch("visit_to_bed"), hc.new_batch("numeric_sample")]
    o = x.store_outputs(oru(), b)
    assert o[1] == 0 and o[2] == 1 and b[0].rows == 1 and b[1].rows == 1
    with pytest.raises(ValueError, match="unknown or repeated output: nope"):
        hc.ParsePlanExtractor.open(prof, ["vitals", "nope"])
    with pytest.raises(ValueError, match="repeated output: vitals"):
        hc.ParsePlanExtractor.open(prof, ["vitals", "vitals"])
    with pytest.raises(ValueError, match="one batch per output"):
        x.store_outputs(oru(), b[:1])
    with pytest.raises(ValueError, match="code 1 position 4"):   # HL7C_E_ARG: not the outputs' records
        x.store_outputs(oru(), b[::-1])
    with pytest.raises(ValueError, match="unknown record"):
        hc.new_batch("nope")
    for call in (lambda: x.bind("OBX", 5, 0), lambda: x.set_extras(0), lambda: x.set_dictionaries(obx3=True)):
        with pytest.raises(ValueError, match="code 1 position 0"):   # a plan call on a site extractor
            call()
    plan = hc.ParsePlanExtractor()
    with pytest.raises(ValueError, match="code 1 position 0"):   # and a site call on a plan extractor
        plan.store_outputs(oru(), [])
    with pytest.raises(ValueError, match="code 1 position 0"):
        plan.reset_stream()
    assert plan.outputs() == []


# frugal: verifies ISS-463
def test_logging_handler_reentering_the_session_during_add_raises_runtime_error(prof):
    import logging
    s = hc.Session(prof)
    seen = []

    class Reenter(logging.Handler):
        def emit(self, record):
            for call in (lambda: s.add(oru()), s.take, s.reset_report):
                try:
                    call()
                except RuntimeError as e:
                    seen.append(str(e))

    h = Reenter(logging.DEBUG)
    lg = logging.getLogger("hl7core")
    old = lg.level
    lg.addHandler(h)
    lg.setLevel(logging.DEBUG)
    try:
        s.add(_fold_msg("F1", "202011010150"))   # one fold_unresolved debug line during this add
    finally:
        lg.removeHandler(h)
        lg.setLevel(old)
    assert len(seen) == 3 and all("busy" in x for x in seen)
    assert s.report()["messages"] == 1   # the outer add completed; the busy flag is cleared
    s.add(oru(cid="C2"))
    assert s.take().bed   # no busy error after the failed re-entries
