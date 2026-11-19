"""Pure tokenize scan mode (ISS-180): parse and count segments only, no value work. C ABI 5 additive (no version bump), so an
older ABI-5 build lacks the mode: these tests skip when "tokenize-pure" is not in hl7core_bench.SCAN_MODES. The scan hooks live in
hl7core_bench (ISS-184), not in the main module."""
import re
from pathlib import Path

import pytest

import hl7core

try:
    import hl7core_bench as hb
except ImportError:  # install without the bench extension
    hb = None

ROOT = Path(__file__).resolve().parents[4]
MODES = tuple(getattr(hb, "SCAN_MODES", ("tokenize", "extract")))
PURE = "tokenize-pure" in MODES
needs_bench = pytest.mark.skipif(hb is None, reason="hl7core_bench (the _bench extension) is not built in this install")
needs_pure = pytest.mark.skipif(hb is None or not PURE, reason="installed hl7core has no tokenize-pure scan mode (ABI 5 before ISS-180)")
A = "MSH|^~\\&|A\rPID|1||MRN7\rOBX|1|NM|HR||72~73^74|bpm\rOBX|2|ST|T||ab~c"


def _split(text):
    return [p for p in (x.strip("\r\n") for x in re.split(r"(?m)^(?=MSH\|)", text)) if p]


def _lexical_segments(m):
    return len([s for s in m.replace("\n", "\r").split("\r") if s])


def _samples():
    out = []
    for f in ("extract_edge.hl7", "records_edge.hl7"):
        out += _split((ROOT / "eval" / "tests" / "python" / "fixtures" / f).read_text(encoding="latin-1"))
    for c in ("adt", "vitals", "lab", "mixed", "alarm", "waveform"):  # bench corpus (synthetic, generated, untracked): first 300 KB
        p = ROOT / "eval" / "benches" / "corpus" / f"{c}.hl7"
        if p.exists():
            with open(p, encoding="latin-1", newline="") as fh:
                out += _split(fh.read(300_000))[:-1]  # the last piece is cut
    return out


# frugal: verifies ISS-184
@needs_bench  # an install without hl7core_bench predates the move and still has the hooks
def test_main_module_has_no_scan_hooks():
    for name in ("scan", "scan_one", "scan_buffer", "ScanCounts", "SCAN_MODES"):
        assert not hasattr(hl7core, name), name
    assert not hasattr(hl7core._core, "scan") and not hasattr(hl7core._core, "SCAN_MODES")


# frugal: verifies ISS-180
@needs_bench
def test_scan_modes_feature_detection():
    assert {"tokenize", "extract"} <= set(MODES)
    assert hl7core.ABI_VERSION >= 5  # ISS-184: the hooks left the ABI without a bump (5 not yet declared stable); 6: ISS-208
    if not PURE:
        with pytest.raises(ValueError):
            hb.scan([A], "tokenize-pure")


# frugal: verifies ISS-180
@needs_pure
def test_pure_counts_equal_lexical_segments_all_entry_points():
    msgs = _samples()
    assert len(msgs) >= 13
    ok = [m for m in msgs if hb.scan_one(m, "tokenize")[1] == 0]
    assert len(ok) >= len(msgs) - 2  # the edge fixtures hold at most a few unparsable records
    for m in ok:
        t = hb.scan_one(m, "tokenize-pure")
        assert t == (1, 0, _lexical_segments(m), 0, 0, 0, 0.0), m[:40]
        assert t[2] == hb.scan_one(m, "tokenize")[2]  # same segments as the old mode
    want = sum(_lexical_segments(m) for m in ok)
    s = hb.scan(ok, "tokenize-pure")
    assert (s.messages, s.errors, s.segments) == (len(ok), 0, want) and (s.obx, s.values, s.numbers, s.sink) == (0, 0, 0, 0.0)
    b = hb.scan_buffer("\n\n".join(ok).encode("latin-1"), "tokenize-pure", split="msh")
    assert (b.messages, b.errors, b.segments, b.obx, b.values) == (len(ok), 0, want, 0, 0)
    assert hb.scan(["garbage", A], "tokenize-pure")[:3] == (2, 1, 4)  # errors counted in nothing else


# frugal: verifies ISS-180
@needs_pure
def test_old_modes_unchanged_by_pure_mode():
    assert hb.scan_one(A, "tokenize") == (1, 0, 4, 2, 5, 0, 0.0)
    e = hb.scan_one(A, "extract")
    assert e[:5] == (1, 0, 4, 2, 5) and e[5] == 3
    with pytest.raises(ValueError):
        hb.scan_one(A, "no-such-mode")
