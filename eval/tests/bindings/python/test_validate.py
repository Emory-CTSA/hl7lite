"""hl7core.Validator over a parsed Message (hl7c_validate_*). Same synthetic message as the C test in eval/tests/core/capi_test.cpp
(5 issues: 1 required_missing, 4 bad_nm). No PHI."""
import pytest

import hl7core

RAW = (b"MSH|^~\\&|APP|FAC|APP2|FAC2|20240101120000||ADT^A01|MSG1|P|2.5.1\rPV1|1|\rOBX|1|NM|3^N||a||||||F\rOBX|2|NM|3^N||b||||||F\r"
       b"OBX|3|NM|3^N||c||||||F\rOBX|4|NM|3^N||d||||||F")
ISSUES = [(1, 2, "required_missing", 70), (2, 5, "bad_nm", 85), (3, 5, "bad_nm", 108), (4, 5, "bad_nm", 131), (5, 5, "bad_nm", 154)]


# frugal: verifies REQ-076, ISS-433
def test_counts_issues_and_offsets():
    v = hl7core.Validator()
    r = v.validate(hl7core.Message(RAW), 8)
    assert r.counts == {"required_missing": 1, "bad_nm": 4}
    assert (r.errors, r.warnings, r.truncated) == (5, 0, False)
    assert r.issues == ISSUES
    assert [RAW[o:o + 1] for *_, o in r.issues[1:]] == [b"a", b"b", b"c", b"d"]   # offsets are into the caller's data


# frugal: verifies REQ-076
def test_max_issues_bounds_the_list_not_the_counts():
    v = hl7core.Validator()
    m = hl7core.Message(RAW)
    r0 = v.validate(m)   # counts only
    assert r0.issues == [] and r0.truncated and r0.counts == {"required_missing": 1, "bad_nm": 4}
    r2 = v.validate(m, 2)
    assert r2.issues == ISSUES[:2] and r2.truncated and r2.errors == 5
    assert not v.validate(m, 5).truncated
    with pytest.raises(ValueError):
        v.validate(m, -1)


# frugal: verifies REQ-076
def test_offsets_follow_the_data_not_the_body():
    r = hl7core.Validator().validate(hl7core.Message(b"\x0b" + RAW + b"\x1c\r"), 8)   # the MLLP frame shifts every offset by 1
    assert [(s, f, c, o - 1) for s, f, c, o in r.issues] == ISSUES


# frugal: verifies REQ-076
def test_clean_message_and_reuse():
    v = hl7core.Validator()
    m = hl7core.Message(RAW)
    m.parse(b"MSH|^~\\&|A|B|C|D|20240101120000||ADT^A01|1|P|2.5.1\rPID|1\r")
    r = v.validate(m, 4)
    assert r.errors + r.warnings == sum(r.counts.values())
    m.parse(RAW)
    assert v.validate(m, 8).issues == ISSUES   # one validator, many messages


# frugal: verifies REQ-076
def test_failed_parse_is_refused():
    m = hl7core.Message(RAW)
    with pytest.raises(hl7core.MessageError):
        m.parse(b"PID|1")
    with pytest.raises(ValueError):
        hl7core.Validator().validate(m)
    with pytest.raises(TypeError):
        hl7core.Validator().validate(RAW)


# frugal: verifies ISS-456
def test_huge_max_issues_on_a_small_message_reports_correctly():
    v = hl7core.Validator()
    m = hl7core.Message(RAW)
    for big in (1 << 20, 1 << 19):
        r = v.validate(m, big)
        assert r.issues == ISSUES and not r.truncated and r.counts == {"required_missing": 1, "bad_nm": 4}
    # a bare QRD segment (4 bytes) has 8 required_missing issues: more than body bytes / 2 + 1, so this takes the rerun at max_issues
    body = b"MSH|^~\\&|A|B|C|D|20240101120000||ADT^A01|1|P|2.5.1\r" + b"QRD\r" * 50
    assert len(body) // 2 + 1 < 8 * 50
    r = v.validate(hl7core.Message(body), 1 << 20)
    total = sum(r.counts.values())
    assert total > len(body) // 2 + 1 and len(r.issues) == total and not r.truncated
    assert r.issues == v.validate(hl7core.Message(body), total).issues   # same as a run sized to the exact count


# frugal: verifies REQ-076
def test_max_issues_cap_warns_and_still_validates():
    import warnings
    v = hl7core.Validator()
    m = hl7core.Message(RAW)
    with warnings.catch_warnings():
        warnings.simplefilter("error")   # at the cap: no warning
        assert v.validate(m, 1 << 20).issues == ISSUES
    with pytest.warns(hl7core.Hl7CoreWarning, match=rf"{(1 << 20) + 1}.*{1 << 20}"):
        r = v.validate(m, (1 << 20) + 1)
    assert r.issues == ISSUES and not r.truncated
