"""hl7core_bench.scan / scan_buffer (ISS-157, ISS-184): parse-only tokenize / extract over many messages in one C++ call."""
import time

import pytest

import hl7core as hc

try:
    import hl7core_bench as hb
except ImportError:  # install without the bench extension (hl7core._bench)
    hb = None

from ._msgs import EMORY, adt, oru

pytestmark = pytest.mark.skipif(hb is None, reason="hl7core_bench (the _bench extension) is not built in this install")


def _lexical(msgs):
    """eval/benches/SPEC.md lexical counts: (segments, obx, values) summed over msgs."""
    seg = obx = val = 0
    for m in msgs:
        for s in (x for x in m.replace("\n", "\r").split("\r") if x):
            seg += 1
            if s[:4] == "OBX|":
                obx += 1
                f = s.split("|", 6)
                v = f[5] if len(f) > 5 else ""
                val += (1 + v.count("~") + v.count("^")) if v else 0
    return seg, obx, val


def _msgs(n=40):
    return [oru(cid=f"C{i}", obx=("147842^HR^MDC||72~73^74|bpm", "1^X^L||7|x")) if i % 2 else adt(cid=f"A{i}")
            for i in range(n)]


# frugal: verifies ISS-157
# frugal: verifies ISS-184
def test_scan_counts_are_the_lexical_counts_and_aggregate_over_the_call():
    msgs = _msgs()
    for mode in ("tokenize", "extract"):
        c = hb.scan(msgs, mode)
        assert isinstance(c, hb.ScanCounts)
        assert (c.messages, c.errors) == (len(msgs), 0)
        assert (c.segments, c.obx, c.values) == _lexical(msgs)
    t, e = hb.scan(msgs, "tokenize"), hb.scan(msgs, "extract")
    assert (t.numbers, t.sink) == (0, 0.0)
    assert e.numbers == 20 * 4 and e.sink > 0  # 72, 73, 74 and 7 per ORU
    assert hb.scan([], "extract") == hb.ScanCounts(0, 0, 0, 0, 0, 0, 0.0)
    assert hb.scan(iter(msgs[:3])) == hb.scan(tuple(msgs[:3]))  # any iterable; tokenize by default
    assert hb.scan([m.encode() for m in msgs], "extract") == e      # bytes as str


# frugal: verifies ISS-157
def test_scan_extract_sums_numbers_text_sizes_and_header_fields():
    base = hb.scan([oru(obx=("1^HR^MDC||72|bpm",))], "extract")
    assert hb.scan([oru(obx=("1^HR^MDC||80|bpm",))], "extract").sink - base.sink == 8  # NM: the decoded number
    st = oru(obx=("1^HR^MDC||72|bpm",)).replace("|NM|", "|ST|")
    assert hb.scan([st], "extract").sink == base.sink - 72 + 2 and hb.scan([st], "extract").numbers == 0  # text: its size
    longer = oru(obx=("1^HR^MDC||72|bpm",)).replace("MRN7", "MRN789")  # PID field sizes count
    assert hb.scan([longer], "extract").sink - base.sink == 2


# frugal: verifies ISS-157
def test_scan_counts_unparsed_messages_as_errors_only_and_buffer_equals_list():
    msgs = _msgs(9)
    c = hb.scan(msgs[:4] + ["garbage", ""] + msgs[4:], "extract")
    assert (c.messages, c.errors) == (len(msgs) + 2, 2)
    assert c[2:] == hb.scan(msgs, "extract")[2:]
    for split, sep in (("msh", "\r"), ("blank", "\r\n\r\n"), ("auto", "\n")):
        assert hb.scan_buffer(sep.join(msgs), "extract", split=split) == hb.scan(msgs, "extract"), split
    assert hb.scan_buffer(b"", "tokenize").messages == 0
    with pytest.raises(ValueError):
        hb.scan(msgs, "full")
    with pytest.raises(ValueError):
        hb.scan_buffer("x", split="lines")
    with pytest.raises(TypeError):
        hb.scan([1, 2])


# frugal: verifies ISS-157
def test_scan_per_message_overhead_guard():
    """Per-message overhead guard, hardware independent (best of 5, measured here): the list form costs at most 1.5x the
    whole-buffer form (no per-message Python object beyond the view), and it is >= 3x faster than the per-message
    Session.add loop the bench tokenize contestant ran before ISS-157."""
    msgs = _msgs(800)
    buf = "\r".join(msgs)
    sess = hc.Session(hc.load_profile(EMORY))

    def best(f):
        r = []
        for _ in range(5):
            t0 = time.perf_counter()
            f()
            r.append(time.perf_counter() - t0)
        return min(r)

    def looped():
        for m in msgs:
            sess.add(m)
        sess.take()

    t_list, t_buf = best(lambda: hb.scan(msgs, "tokenize")), best(lambda: hb.scan_buffer(buf, "tokenize", split="msh"))
    t_loop = best(looped)
    assert t_list <= 1.5 * t_buf, f"scan(list) {t_list / t_buf:.2f}x the buffer form"
    assert t_loop >= 3 * t_list, f"scan only {t_loop / t_list:.1f}x faster than the add loop"
