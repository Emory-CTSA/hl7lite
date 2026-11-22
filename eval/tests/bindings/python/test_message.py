"""hl7core.Message (message-level parse/get over hl7c_message_*) against an independent pure-Python split oracle on the conformance
fixtures. Synthetic messages, no PHI."""
import os
from pathlib import Path

import pytest

import hl7core
import hl7core_testing  # noqa: F401  (puts the build's _core on the path via the conftest)

ROOT = Path(__file__).resolve().parents[4]
FIXTURES = Path(os.environ.get("HL7CORE_CONFORMANCE_FIXTURES", ROOT / "eval" / "tests" / "fixtures" / "conformance"))


def _fixtures():
    out = []
    for p in sorted(FIXTURES.glob("*.hl7")):
        m = p.read_bytes().replace(b"\r\n", b"\r").replace(b"\n", b"\r").rstrip(b"\r")
        try:
            hl7core.Message(m)
        except hl7core.MessageError:
            continue
        out.append((p.name, m))
    return out


FIX = _fixtures()


def _nth(text, sep, n):
    """1-based n-th piece of text split on sep; 0 = text; None = absent."""
    if n == 0:
        return text
    parts = text.split(sep)
    return parts[n - 1] if n <= len(parts) else None


def oracle(seg, field, rep, comp, sub):
    """Raw text at an HL7 position of one segment (bytes), None = absent."""
    f = seg.split(b"|")
    msh = f[0] == b"MSH"
    if field == 0:
        return seg if rep == comp == sub == 0 else None
    if msh:
        if field == 1:
            t = b"|"
        else:
            t = f[field - 1] if field - 1 < len(f) else None
        if t is not None and field <= 2:   # MSH-1 and MSH-2 are never split
            return t if rep <= 1 and comp <= 1 and sub <= 1 else None
    else:
        t = f[field] if field < len(f) else None
    for sep, n in ((b"~", rep), (b"^", comp), (b"&", sub)):
        if t is None:
            return None
        t = _nth(t, sep, n)
    return t


# frugal: verifies REQ-077, ISS-433
@pytest.mark.parametrize("name,data", FIX, ids=[n for n, _ in FIX])
@pytest.mark.parametrize("kind", ["bytes", "str", "bytearray", "memoryview"])
def test_get_and_span_equal_the_split_oracle(name, data, kind):
    arg = {"bytes": data, "str": data.decode("ascii"), "bytearray": bytearray(data), "memoryview": memoryview(data)}[kind]
    m = hl7core.Message(arg)
    segs = data.split(b"\r")
    assert len(m) == len(segs)
    assert m.segment_names() == [s.split(b"|")[0].decode() for s in segs]
    for i, seg in enumerate(segs):
        assert m.segment_name(i) == seg.split(b"|")[0].decode()
        for field in range(0, m.field_count(i) + 2):
            for rep in range(3):
                for comp in range(3):
                    for sub in range(3):
                        want = oracle(seg, field, rep, comp, sub)
                        assert m.get(i, field, rep, comp, sub) == want
                        sp = m.span(i, field, rep, comp, sub)
                        if want is None:
                            assert sp is None
                        else:
                            assert bytes(data[sp[0]:sp[1]]) == want


# frugal: verifies REQ-077, ISS-433
def test_find_segment_absent_and_ranges():
    data = FIX[0][1]
    m = hl7core.Message(data)
    segs = [s.split(b"|")[0].decode() for s in data.split(b"\r")]
    assert m.find_segment("MSH") == 0
    assert m.find_segment("QQQ") == -1
    assert m.find_segment(segs[-1], len(segs) - 1) == len(segs) - 1
    assert m.get(m.find_segment("QQQ"), 1) is None   # -1 (not found) is an absent segment
    assert m.get(len(segs), 1) is None
    assert m.field_count(len(segs)) == 0
    with pytest.raises(IndexError):
        m.segment_name(len(segs))
    with pytest.raises(ValueError):
        m.get(0, -1)
    with pytest.raises(ValueError):
        m.find_segment("MSH", -1)
    with pytest.raises(ValueError):
        m.find_segment("TOOLONG")


# frugal: verifies ISS-433
def test_empty_vs_absent_and_escape_scan_off():
    raw = b"MSH|^~\\&|A||C|D\rPID|1||x~y^z\r"
    for scan in (True, False):
        m = hl7core.Message(raw, escape_scan=scan)
        assert m.get(0, 4) == b""         # present, empty
        assert m.get(0, 9) is None        # absent
        assert m.get(1, 2) == b""
        assert m.get(1, 3, 2, 1) == b"y"
        assert m.get(1, 3, 2, 2) == b"z"
        assert m.get(1, 3, 0, 2) == b"z"  # rep 0 = the unsplit field "x~y^z", whose component 2 is "z"
    assert hl7core.Message(raw, escape_scan=False).get(1, 3, 1) == b"x"


# frugal: verifies ISS-433
def test_reuse_via_parse_and_message_error_codes():
    a, b = FIX[0][1], FIX[-1][1]
    m = hl7core.Message(a)
    n_a = len(m)
    m.parse(b)
    assert len(m) == len(b.split(b"\r"))
    m.parse(a)
    assert len(m) == n_a
    for bad, code in ((b"", "empty"), (b"PID|1|2\r", "not_msh"), (b"MSH", "msh_too_short")):
        with pytest.raises(hl7core.MessageError) as ei:
            m.parse(bad)
        assert ei.value.name == code and code in str(ei.value)
        assert isinstance(ei.value, ValueError)
        assert len(m) == 0 and m.get(0, 1) is None   # a failed parse leaves the handle empty
    with pytest.raises(hl7core.MessageError):
        hl7core.Message(b"")
    m.parse(a)
    assert len(m) == n_a
    with pytest.raises(TypeError):
        m.parse(123)
    assert len(m) == n_a   # a rejected argument leaves the handle as it was


# frugal: verifies ISS-433
def test_mllp_frame_and_bom_are_stripped():
    raw = FIX[0][1]
    m = hl7core.Message(b"\x0b" + raw + b"\x1c\r")
    assert len(m) == len(hl7core.Message(raw))
    assert m.get(0, 9) == hl7core.Message(raw).get(0, 9)
    assert hl7core.Message(b"\xef\xbb\xbf" + raw).get(0, 3) == hl7core.Message(raw).get(0, 3)


# frugal: verifies ISS-433
def test_bytearray_resize_blocked_while_the_message_holds_it():
    ba = bytearray(FIX[0][1])
    m = hl7core.Message(ba)
    with pytest.raises(BufferError):
        ba.extend(b"x")
    m.parse(b"MSH|^~\\&|A|B|C|D\r")   # re-parse releases the buffer
    ba.extend(b"x")
    m2 = hl7core.Message(ba)
    del m2
    ba.extend(b"y")   # dealloc releases it too


# frugal: verifies ISS-472
def test_message_error_code_is_the_hl7c_int():
    # HL7C_ENUM_PARSE_ERROR order (hl7core_c.h): 0 ok, 1 empty, 2 not_msh, 3 msh_too_short
    for bad, name, code in ((b"", "empty", 1), (b"PID|1|2\r", "not_msh", 2), (b"MSH", "msh_too_short", 3)):
        with pytest.raises(hl7core.MessageError) as ei:
            hl7core.Message(bad)
        assert (ei.value.name, ei.value.code, ei.value.control_id) == (name, code, "")
        assert type(ei.value.code) is int


# frugal: verifies ISS-473
def test_failed_parse_holds_neither_buffer():
    old, new = bytearray(FIX[0][1]), bytearray(b"PID|1|2\r")
    m = hl7core.Message(old)
    with pytest.raises(BufferError):
        old.extend(b"x")
    with pytest.raises(hl7core.MessageError):
        m.parse(new)
    old.extend(b"x")   # the old input is released ...
    new.extend(b"x")   # ... and the rejected one is not held
    assert len(m) == 0 and m.segment_names() == [] and m.find_segment("MSH") == -1
    assert m.get(0, 0) is None and m.span(0, 0) is None
    m.parse(bytes(FIX[0][1]))   # the handle stays usable
    assert len(m) == len(FIX[0][1].split(b"\r"))
