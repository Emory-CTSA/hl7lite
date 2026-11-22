"""hl7core_bench.EqExtract (ISS-206): thin wrapper over the core plan route of the benchmark's extract/4 (ParsePlanExtractor::plan with a
value_rules profile, the plan's f32 / f64 engine). One float64 array per message, None when no number decoded (ISS-485); an f32 value
shows as its widened float32 value. Synthetic messages, no PHI. frugal: verifies ISS-485"""
from pathlib import Path

import numpy as np
import pytest

try:
    import hl7core_bench as hb
except ImportError:  # an install without the _bench extension
    hb = None
pytestmark = pytest.mark.skipif(not getattr(hb, "HAS_EQ_EXTRACT", False), reason="hl7core_bench.EqExtract is not built in this install")

PROFILE = (Path(__file__).resolve().parents[4] / "eval" / "benches" / "profiles" / "extract4.profile.json").read_text(encoding="utf-8")
WAVE_OBR = "OBR|1|||69121^MDC_OBS_WAVE_ECG^MDC\r"
HEAD = "MSH|^~\\&|A|B|C|D|20250101120000||ORU^R01|C1|P|2.5\rPID|1||123\r"


def _run(msg):
    return hb.EqExtract(PROFILE).run(msg)


F32_01 = float(np.float32(0.1))


def test_float32_for_waveform_na_float64_otherwise():
    t, tokens, vals = _run(HEAD + WAVE_OBR + "OBX|1|NA|w||0.1~2\rOBX|2|NM|v||0.1\r")
    assert tokens == 3 and vals.dtype == np.float64 and vals.tolist() == [F32_01, 2.0, 0.1]
    _, _, vals = _run(HEAD + "OBR|1|||8867-4^HR\rOBX|1|NA|w||0.1\r")  # NA outside the waveform class is a double
    assert vals.tolist() == [0.1]


def test_obx2_gate():
    _, tokens, arrs = _run(HEAD + WAVE_OBR + "OBX|1|ST|a||12\rOBX|2|SN|b||3\rOBX|3|nm|c||4\rOBX|4|NM |d||5\rOBX|5||e||6\rOBX|6|NM|f||7\r")
    assert tokens == 6 and arrs.tolist() == [7.0]


@pytest.mark.parametrize("text,vals", [("1~2~z", [1.0, 2.0]), ("0.1^0.2^3", [0.1, 0.2, 3.0]), ("a~~4^", [4.0]), ("x", [])])
def test_multi_token_fields(text, vals):
    _, tokens, arrs = _run(HEAD + f"OBR|1|||8867-4\rOBX|1|NM|a||{text}\r")
    assert tokens == 1 + text.count("~") + text.count("^")
    got = arrs.tolist() if arrs is not None else []
    assert got == vals


def test_touched_and_empty_fields():
    t, tokens, arrs = _run(HEAD + "OBR|1|ab|c\rOBX|1|NM|a||\r")
    assert t == len("1") + len("123") + len("1") + len("ab") + len("c") and tokens == 0 and arrs is None


def test_state_does_not_leak_between_messages():
    """The extractor is reused: OBR-4 changing between messages changes the plan (the per-message rule cache must be reset)."""
    eq = hb.EqExtract(PROFILE)
    for _ in range(2):
        assert eq.run(HEAD + WAVE_OBR + "OBX|1|NA|w||0.1\r")[2].tolist() == [F32_01]
        assert eq.run(HEAD + "OBR|1|||8867-4\rOBX|1|NA|w||0.1\r")[2].tolist() == [0.1]


def test_errors():
    with pytest.raises(ValueError):
        _run("not an HL7 message")
    with pytest.raises(ValueError):
        hb.EqExtract("{")
