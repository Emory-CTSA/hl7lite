"""Golden tests on synthetic fixtures (tests/fixtures). Regenerate: python tests/integration/test_golden.py --regen"""
import json
import sys
from pathlib import Path

import pytest

from hl7lite.hl7_ds import HierarchicalMessage, hl7_data_factory
from hl7lite.hl7_io import convert_msg_to_json
from hl7lite.hl7_tokenizer import tokenize_hl7_message

FIX = Path(__file__).resolve().parent.parent / "fixtures"
GOLD = FIX / "golden"
KINDS = ["adt", "vitals", "alarm", "waveform", "lab"]
# only fields verified correct; excluded ones are suspect (see report/REVIEW.md)
KEYS = ["msh_time", "hl7_type", "control_id", "hospital", "bed_unit", "bed_id", "msg_type",
        "start_t", "end_t", "channel", "channel_type", "values", "value_type", "nsamp"]


def _read(name):
    return (FIX / name).read_bytes().decode()


def _rows(msg):
    return [{k: r[k] for k in KEYS if k in r} for r in json.loads(convert_msg_to_json(msg))]


def _split(text):
    return [m for m in text.replace("\r\n", "\n").replace("\r", "\n").split("\n\n") if m]


# lab: repeated analyte (SODIUM x2) is collapsed to the last OBX -> data loss (R-22 silent overwrite)
_XF = {"lab": "R-22: repeated OBX analyte silently overwritten"}


@pytest.mark.parametrize("kind", KINDS)
def test_golden(kind):
    if kind in _XF:
        pytest.xfail(_XF[kind])
    assert _rows(_read(f"{kind}.hl7")) == json.loads((GOLD / f"{kind}.json").read_text())


def test_lab_keeps_repeated_analytes():
    rows = _rows(_read("lab.hl7"))
    assert [r["channel"] for r in rows].count("SODIUM") == 2


test_lab_keeps_repeated_analytes = pytest.mark.xfail(reason="R-22 silent overwrite", strict=True)(
    test_lab_keeps_repeated_analytes)


@pytest.mark.parametrize("fn", ["corpus_crlf.hl7", "corpus_lf.hl7"])
def test_corpus_split(fn):
    msgs = _split(_read(fn))
    assert len(msgs) == len(KINDS)
    for kind, m in zip(KINDS, msgs):
        parsed, names = tokenize_hl7_message(m)
        assert "MSH" in names
        if kind != "lab":
            assert _rows(m) == json.loads((GOLD / f"{kind}.json").read_text())


def test_adt_hierarchy():
    parsed, names = tokenize_hl7_message(_read("adt.hl7"))
    h = HierarchicalMessage(parsed, names)
    assert h.evn is not None and h.pv2 is not None and len(h.dg1) == 1


@pytest.mark.xfail(reason="R-04: empty OBX.5 raises KeyError", strict=True)
def test_vitals_empty_obx5():
    msg = _read("vitals.hl7").replace("||72|bpm", "||")
    parsed, names = tokenize_hl7_message(msg)
    hl7_data_factory(HierarchicalMessage(parsed, names))


if __name__ == "__main__" and "--regen" in sys.argv:
    for k in KINDS:
        (GOLD / f"{k}.json").write_text(json.dumps(_rows(_read(f"{k}.hl7")), indent=1) + "\n")
