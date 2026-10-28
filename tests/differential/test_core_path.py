from pathlib import Path

import pytest

from hl7lite import hl7_core_path as cp

ROOT = Path(__file__).resolve().parents[2]
FILES = sorted((ROOT / "tests/fixtures").glob("*.hl7")) + sorted((ROOT / "bench/corpus").glob("*.hl7"))
needs_core = pytest.mark.skipif(cp.hl7core is None, reason="hl7core not importable")
MAX_MSGS = 150  # per corpus file: keeps the unit suite fast


def _messages(path):
    with open(path, "r", newline="") as f:
        text = f.read(2_000_000)
    msgs = cp.split_messages(text)
    return msgs[:MAX_MSGS]


# frugal: verifies REQ-068
@needs_core
@pytest.mark.parametrize("path", FILES, ids=lambda p: p.name)
def test_obx_numbers_hl7core_equals_python_oracle(path):
    n = 0
    for m in _messages(path):
        assert cp.extract_obx_numbers_core(m) == cp.extract_obx_numbers_python(m)
        n += 1
    assert n > 0


# frugal: verifies REQ-068
def test_engine_switch(monkeypatch):
    m = "MSH|^~\\&|A|B|C|D|20240102030405||ORU^R01|1|P|2.6\rOBX|1|NM|X||72.5|bpm\rOBX|2|ST|X||hi\r"
    monkeypatch.setenv(cp.ENV_VAR, "python")
    assert cp.selected_engine() == "python"
    assert cp.extract_obx_numbers(m) == [72.5, None]
    monkeypatch.setenv(cp.ENV_VAR, "bogus")
    with pytest.raises(ValueError):
        cp.selected_engine()
    if cp.hl7core is not None:
        assert cp.selected_engine("hl7core") == "hl7core"
        assert cp.extract_obx_numbers(m, engine="hl7core") == [72.5, None]
        monkeypatch.setenv(cp.ENV_VAR, "auto")
        assert cp.selected_engine() == "hl7core"
