"""Python oracle DST rules (ISS-120, REQ-020), mirroring eval/tests/core/time_test.cpp [fold]/[gap] and legacy_rows_test.cpp."""
import json

import pytest

pytest.importorskip("hl7lite.hl7_time", reason="not applicable to this hl7lite ref (no hl7_time)")
from hl7lite.hl7_datatypes import parse_time, parse_time_python
from hl7lite.hl7_ds import HierarchicalMessage, hl7_data_factory
from hl7lite.hl7_time import NS, TimeStream, ZoneRules, format_local, parse_legacy, profile_rules
from hl7lite.hl7_tokenizer import tokenize_hl7_message

NY = ZoneRules("America/New_York")


def _at(s, rules=NY):
    """Epoch ns of a timestamp with an explicit offset."""
    ns, fold, explicit = parse_legacy(s, rules)
    assert explicit and fold == 0
    return ns


def _expect(stream, local, off):
    assert stream.parse(local) == _at(local + off), f"{local} expected {off}"


# frugal: verifies REQ-020
def test_fold_in_order_new_york_2024_11_03():
    assert NY.walkback_ns == 5 * 60 * NS
    r = TimeStream(NY)
    _expect(r, "20241103004500", "-0400")  # before the window
    _expect(r, "20241103011000", "-0400")  # first in the window, no state: first occurrence (DST)
    _expect(r, "20241103014000", "-0400")
    _expect(r, "20241103013700", "-0400")  # 3 minutes back: within the tolerance
    assert not r.sticky
    _expect(r, "20241103010500", "-0500")  # 35 minutes back: standard
    assert r.sticky
    _expect(r, "20241103013000", "-0500")  # stays standard
    _expect(r, "20241103010100", "-0500")
    _expect(r, "20241103021000", "-0500")  # after the window: normal, state cleared
    assert not r.sticky
    _expect(r, "20241103012000", "-0400")  # a fresh window entry: first occurrence again
    o = TimeStream(NY)  # the owner's example: 01:50 then 01:00
    _expect(o, "20241103015000", "-0400")
    _expect(o, "20241103010000", "-0500")
    fr = TimeStream(NY)  # fractions take part and are kept
    assert fr.parse("20241103015000.25") == _at("20241103015000.25-0400")
    assert fr.parse("20241103010000.5") == _at("20241103010000.5-0500")
    ns, fold, _ = parse_legacy("20241103013000", NY)  # stateless: first occurrence, flagged
    assert ns == _at("20241103013000-0400") and fold == 3600
    assert parse_legacy("20241103023000", NY)[1] == 0


# frugal: verifies REQ-020
def test_fold_out_of_order_start_offsets_reset():
    r = TimeStream(NY)
    _expect(r, "20241103014000", "-0400")  # starts late in the window: first occurrence
    _expect(r, "20241103011000", "-0500")  # 30 minutes back
    early = TimeStream(NY)
    _expect(early, "20241103010500", "-0400")
    assert r.sticky
    assert r.parse("20241103013000-0400") == _at("20241103013000-0400")  # offset-bearing unaffected
    ex = TimeStream(NY)
    assert ex.parse("20241103011500-0500") == _at("20241103011500-0500")
    assert ex.sticky  # explicit standard-time instant in the window
    _expect(ex, "20241103012000", "-0500")
    assert ex.parse("20240715120000-0400") == _at("20240715120000-0400")  # outside every window: clears
    assert not ex.sticky
    _expect(ex, "20241103012000", "-0400")
    _expect(ex, "20241103010000", "-0500")
    snap = ex.snapshot()
    with pytest.raises(ValueError):
        ex.parse("2024110301300x")  # errors keep the state
    assert ex.snapshot() == snap and ex.sticky
    ex.reset()
    _expect(ex, "20241103010000", "-0400")
    yr = TimeStream(NY)  # another year's fold is another window
    _expect(yr, "20231105015000", "-0400")
    _expect(yr, "20231105010000", "-0500")
    _expect(yr, "20241103015000", "-0400")


# frugal: verifies REQ-020
def test_walkback_tolerance_is_profile_data():
    a = TimeStream(ZoneRules.from_profile({"tz": {"zone": "America/New_York", "ambiguous_walkback_minutes": 0}}))
    _expect(a, "20241103014000", "-0400")
    _expect(a, "20241103014000", "-0400")  # equal: not a walk-back
    _expect(a, "20241103013959", "-0500")
    b = TimeStream(ZoneRules.from_profile({"tz": {"zone": "America/New_York", "ambiguous_walkback_minutes": 60}}))
    _expect(b, "20241103015000", "-0400")
    _expect(b, "20241103010000", "-0400")  # 50 minutes back is within 60


# frugal: verifies REQ-020
def test_gap_shifts_forward():
    assert parse_legacy("20240310023000", NY)[:2] == (_at("20240310033000-0400"), 0)  # 03:30 EDT
    assert parse_legacy("20240310020000", NY)[0] == _at("20240310030000-0400")
    assert parse_legacy("20240310025959.5", NY)[0] == _at("20240310035959.5-0400")
    r = TimeStream(NY)
    assert r.parse("20240310023000") == _at("20240310033000-0400") and not r.sticky
    fx = TimeStream(ZoneRules.from_profile({"tz": {"fixed_offset_minutes": -300}}))  # no gaps, no folds
    assert fx.parse("20241103013000") == _at("20241103013000-0500")
    assert fx.parse("20241103010000") == _at("20241103010000-0500") and not fx.sticky


# frugal: verifies REQ-020
def test_southern_hemisphere_and_half_hour_fold():
    syd = ZoneRules("Australia/Sydney")
    assert parse_legacy("20240407023000", syd)[1] == 3600
    s = TimeStream(syd)
    for local, off in [("20240407021000", "+1100"), ("20240407025000", "+1100"), ("20240407020500", "+1000"),
                       ("20240407024000", "+1000"), ("20240407031000", "+1000")]:
        assert s.parse(local) == _at(local + off, syd), local
    assert s.parse("20241006023000") == _at("20241006033000+1100", syd)
    lh = ZoneRules("Australia/Lord_Howe")
    assert parse_legacy("20240407014500", lh)[1] == 1800
    l = TimeStream(lh)
    for local, off in [("20240407013500", "+1100"), ("20240407015500", "+1100"), ("20240407014000", "+1030"),
                       ("20240407015000", "+1030"), ("20240407021000", "+1030")]:
        assert l.parse(local) == _at(local + off, lh), local
    assert parse_legacy("20241006021500", lh)[0] == _at("20241006024500+1100", lh)


# frugal: verifies REQ-020
def test_zone_comes_from_the_profile_not_tz(monkeypatch, tmp_path):
    assert profile_rules().zone == "America/New_York"  # packaged emory profile
    monkeypatch.setenv("TZ", "Asia/Tokyo")  # ignored
    assert parse_time("20240715120000", as_epoch_ns=True) == _at("20240715120000-0400")
    p = tmp_path / "p.json"
    p.write_text(json.dumps({"profile_format": 1, "name": "t", "tz": {"zone": "Europe/Berlin"}}))
    monkeypatch.setenv("HL7LITE_PROFILE", str(p))
    assert profile_rules().zone == "Europe/Berlin"
    assert parse_time("20240715120000", as_epoch_ns=True) == _at("20240715120000+0200")


# frugal: verifies REQ-020
def test_stateless_parsers_gap_and_fold():
    assert parse_time("20240310023000", as_epoch_ns=True) == _at("20240310033000-0400")
    assert parse_time("20241103013000", as_epoch_ns=True) == _at("20241103013000-0400")
    assert parse_time_python("20240310023000", as_epoch_ns=True) == _at("20240310033000-0400")
    assert parse_time_python("20241103013000.5", as_epoch_ns=True) == _at("20241103013000.5-0400")
    assert list(parse_time(["20240310023000", "20240715120000-0400"], as_epoch_ns=True)) == [
        _at("20240310033000-0400"), _at("20240715120000-0400")]


# frugal: verifies REQ-020
def test_format_local_is_explicit_output_in_the_profile_zone():
    assert format_local(_at("20241103013000-0500")) == "20241103013000-0500"
    assert format_local(_at("20241103013000-0400")) == "20241103013000-0400"


def _msg(text, stream):
    parsed, segs = tokenize_hl7_message(text)
    return hl7_data_factory(HierarchicalMessage(parsed, segs), stream)


def _alarm(t, obx_t=None):
    return "\n".join([
        f"MSH|^~\\&|S|H|R|H|{t}||ORU^R01|1|P|2.3", "PID|1|P1|P1||LEE^ANN||19000101|M", "PV1|1|I|EUH-4TN-T434",
        f"OBR|1||OBS1|196616^MDC_EVT_ALARM^MDC|||{t}|{t}||EUH-4TN-T434||||||||||||EUHM",
        f"OBX|1|ST|196616^MDC_EVT_ALARM^MDC||ALARM TEXT||||||F|||{obx_t or t}"])


# frugal: verifies REQ-020
def test_message_times_resolve_once_in_stream_order_and_reject_rolls_back():
    s = TimeStream()
    d = _msg(_alarm("20241103015000"), s)
    assert d.to_row_dicts(time_as_epoch=True)[0]["msh_time"] == _at("20241103015000-0400")
    snap = s.snapshot()
    bad = _msg(_alarm("20241103010000", obx_t="2024110301000x"), s)  # walked back, then a bad OBX-14
    assert s.snapshot() == snap  # rejected: the stream does not advance
    with pytest.raises(ValueError):
        bad.to_row_dicts(time_as_epoch=True)
    d = _msg(_alarm("20241103010500"), s)  # walked back: standard for MSH-7, OBR-7, OBR-8, OBX-14
    r = d.to_row_dicts(time_as_epoch=True)[0]
    want = _at("20241103010500-0500")
    assert (r["msh_time"], r["start_t"], r["end_t"], r["obx_start_t"]) == (want,) * 4
    assert d.to_row_dicts(time_as_epoch=True)[0]["start_t"] == want  # reading twice does not re-resolve
    assert d.get_pid_loc_mapping()[0]["start_t"] == want
    assert _msg(_alarm("20241103010500"), None).to_row_dicts(time_as_epoch=True)[0]["start_t"] == _at(
        "20241103010500-0400")  # no stream: a fresh one per message
