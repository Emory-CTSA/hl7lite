"""hl7core legacy rows vs the pure-Python oracle (ISS-107, REQ-068; .frugal/plans/iss107-design.md).

Per message: the oracle is hl7_data_factory(...).to_row_dicts() plus get_pid_loc_mapping() (as read_hl7_file runs them);
any exception = message error. hl7core must error on the same messages and otherwise give equal rows and kind.
"""
import logging
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from hl7lite import hl7_core_path as cp
from hl7lite.hl7_ds import HL7AlarmData, HL7ADTData, HL7VitalsData, HL7WaveformData, HierarchicalMessage, hl7_data_factory
from hl7lite.hl7_tokenizer import tokenize_hl7_message

ROOT = Path(__file__).resolve().parents[2]
FILES = sorted((ROOT / "tests/fixtures").glob("*.hl7")) + sorted((ROOT / "bench/corpus").glob("*.hl7"))
needs_core = pytest.mark.skipif(cp.hl7core is None, reason="hl7core not importable")
MAX_MSGS = 150  # per file: keeps the unit suite fast; the full corpus is the slow test below
_KIND = {HL7ADTData: "adt", HL7VitalsData: "vitals", HL7AlarmData: "alarm", HL7WaveformData: "waveform"}


def _messages(path, limit=MAX_MSGS):
    with open(path, "r") as f:  # read_hl7_file's split
        text = f.read()
    msgs = [m for m in text.replace("\r\n", "\n").replace("\r", "\n").split("\n\n") if len(m) > 0]
    return msgs[:limit] if limit else msgs


def _empty(v):
    return (isinstance(v, str) and v == "") or (isinstance(v, float) and np.isnan(v)) or (isinstance(v, list) and len(v) == 0)


def _oracle(msg):
    try:
        parsed, names = tokenize_hl7_message(msg)
        d = hl7_data_factory(HierarchicalMessage(parsed, names))
        # hl7core rejects the whole message for an unknown OBR type (signal_type) or an empty OBX-5 (R-04, deliberate);
        # the Python objects now tolerate both (ISS-113), so the oracle states the rejection here.
        for sig in getattr(d, "signals", []):
            if not sig.known:
                raise ValueError("hl7core-rejected message")
        for obr in d.orig_message.obrs:
            if any(obx[2] != "ST" and _empty(obx[5]) for obx in obr["obx"]):
                raise ValueError("hl7core-rejected message")
        rows = d.to_row_dicts()
        return _KIND[type(d)], rows, d.get_pid_loc_mapping()
    except Exception:
        return None


def _same(a, b):
    if a is pd.NaT or b is pd.NaT:
        return a is b
    if isinstance(a, float) and np.isnan(a):
        return isinstance(b, float) and np.isnan(b)
    return type(a) is type(b) and a == b


def _diff(want, got):
    if len(want) != len(got):
        return f"rows {len(want)} != {len(got)}"
    for i, (w, g) in enumerate(zip(want, got)):
        if w.keys() != g.keys():
            return f"row {i} keys {sorted(set(w) ^ set(g))}"
        for k in w:
            if not _same(w[k], g[k]):
                return f"row {i} {k}: {w[k]!r} != {g[k]!r}"
    return None


def _parity(msgs, pat_override=None):
    logging.disable(logging.CRITICAL)
    try:
        got = cp.CoreRows().extract(msgs)
        bad, n_rows, n_err = [], 0, 0
        for i, (m, (kind, err, rows, pats)) in enumerate(zip(msgs, got)):
            want = _oracle(m)
            if want is None or err:
                n_err += want is None
                if (want is None) != (err is not None):
                    bad.append(f"msg {i}: oracle {'error' if want is None else 'ok'}, hl7core {err or 'ok'}")
                continue
            want_pats = pat_override(i, want[2]) if pat_override else want[2]
            d = (_diff(want[1], rows) or (None if want[0] == kind else f"kind {want[0]} != {kind}")
                 or _diff(want_pats, pats))
            if d:
                bad.append(f"msg {i}: {d}")
            n_rows += len(rows)
        return bad, n_rows, n_err
    finally:
        logging.disable(logging.NOTSET)


# frugal: verifies REQ-068
@needs_core
@pytest.mark.parametrize("path", FILES, ids=lambda p: p.name)
def test_rows_hl7core_equal_python_oracle(path):
    msgs = _messages(path)
    bad, n_rows, _ = _parity(msgs)
    assert not bad, bad[:5]
    assert msgs


# frugal: verifies REQ-068
@needs_core
def test_rows_errors_agree_on_edge_messages():
    head = "MSH|^~\\&|A|B|C|D|20240102030405-0500||ORU^R01|1|P|2.6\nPID|1||M1||L^F\nPV1|1|I|EUH-4TN-T434\n"
    obr = "OBR|1||x|182777000^monitoring of patient^SCT|||20240102030405-0500\n"
    wobr = "OBR|1||x|69121^MDC_OBS_WAVE_CTS^MDC|||20240102030405-0500|20240102030406-0500\n"
    msgs = [
        head + obr + "OBX|1|NM|1^HR^MDC||72|bpm\nOBX|2|NM|1^HR^MDC||80|bpm\n",  # R-22
        head + obr + "OBX|1|NM|1^HR^MDC||\n",  # R-04
        head + obr + "OBX|1|NM|HR||72\n",
        head + obr + "OBX|1|NM|1^HR^MDC||72~73|bpm\n",  # nested OBX-5
        head + obr + "OBX|1|ST|1^HR^MDC|a&b|72|bpm\n",
        head + "OBR|1||x|1^other^X\n",
        head + wobr + "OBX|1|NA|1^W^MDC||1^2^3|mV|||||||20240102030405-0500\nOBX|2|NM|2^MDC_ATTR_TIME_PD_SAMP^MDC||4|ms\n",
        head + wobr + "OBX|1|NM|2^MDC_ATTR_TIME_PD_SAMP^MDC||4^5|ms\n",
        head + wobr,
        "MSH|^~\\&|A|B|C|D|20000101120000||ADT^A01|1|P|2.6|||||||||IHE\nPID|1\nPV1|1|I|EUH-4TN-T434\n",
        "MSH|^~\\&|A|B|C|D|20000101120000||ADT^A01|1|P|2.6||||||||||\nPID|1\nPV1|1|I|EUH-4TN-T434\n",
        "MSH|^~\\&|A|B|C|D|202001011200||ADT^A01|1|P|2.6\nPID|1\nPV1|1|I|EUH-4TN-T434\n",
        "MSH|^~\\&|A|B|C|D|20000101120000.12-0459||ADT|1|P\nPID|1\nPV1|1|I|EUH-4TN-T434\n",
        "MSH|^~\\&|A|B|C|D|20000101120000.12-0459||ADT^A04|1&2|P\nPID|1||M~N\nPV1|1|I|EUH-4TN-T434\n",
        "MSH|^~\\&|A|B|C|D|20000101120000.12-0459||ADT^A04|1&2|P\nPID|1||M\nPV1|1|I|EUH-4TN-T434|||||||||||||||V9\n",
    ]
    bad, n_rows, n_err = _parity(msgs)
    assert not bad, bad
    assert n_rows == 7 and n_err == 8


# frugal: verifies REQ-068
@needs_core
@pytest.mark.slow
@pytest.mark.parametrize("path", sorted((ROOT / "bench/corpus").glob("*.hl7")), ids=lambda p: p.name)
def test_rows_full_corpus(path):
    bad, _, _ = _parity(_messages(path, limit=None))
    assert not bad, (len(bad), bad[:5])


def _vitals(src, obx):
    return ("MSH|^~\\&|A|B|C|D|20240102030405-0500||ORU^R01|1|P|2.6\nPID|1||M1||L^F\nPV1|1|I|EUH-4TN-T434\n"
            f"OBR|1||x|182777000^monitoring of patient^SCT|||20240102030405-0500||||||||||||||{src}\n"
            + "".join(f"OBX|{i + 1}|ST|{c}||{v}|\n" for i, (c, v) in enumerate(obx)))


# frugal: verifies REQ-068
@needs_core
def test_pat_infos_from_obx_codes_and_r21_differences():
    std = [("67933^MDC_ATTR_PT_NAME_GIVEN^MDC", '""'), ("67933^MDC_ATTR_PT_NAME_GIVEN^MDC", "ANN"),
           ("67932^MDC_ATTR_PT_NAME_FAMILY^MDC", "U"), ("3426^^CAPSULE", "M7"), ("3426^^CAPSULE", "M8^X"),
           ("9569^^CAPSULE", "V1"), ("9569^^CAPSULE", "V2")]
    unity = [("2901^^CAPSULE", "FIRST"), ("3185^^CAPSULE", "LAST"), ("1929^^CAPSULE", "M5")]
    care = [("50101^^CAPSULE", "M9"), ("50102^^CAPSULE", "DOE^JOHN^Q"), ("50113^^CAPSULE", "V5"), ("3426^^CAPSULE", "X")]
    philips = [("1930^^CAPSULE", "ROE^JANE"), ("8338^^CAPSULE", "JO"), ("6544^^CAPSULE", "V6"), ("1929^^CAPSULE", "M6")]
    msgs = [_vitals("", std), _vitals("GEUnityIS_1", unity), _vitals("DatexA_5.3_x", std),
            _vitals("GECarescapeC_5.4.0.33_Carescape Connect_GE Healthcare", care),
            _vitals("PhilipsL_5.4.1.16_IntelliVue Information Center (IIC) iX (HSOI)_Philips Medical Systems", philips)]
    # R-21 (docs/PROFILES.md, deliberate): the legacy OBR-21[:9] keys never matched CARESCAPE / Philips IIC
    r21 = {3: {"pid": "M9", "visit_id": "V5", "first_name": "JOHN", "last_name": "DOE"},
           4: {"pid": "M6", "visit_id": "V6", "first_name": "JANE", "last_name": "ROE"}}  # first set wins

    def override(i, pats):
        if i not in r21:
            return pats
        return [pats[0], {**pats[1], **r21[i]}]

    bad, n_rows, n_err = _parity(msgs, override)
    assert not bad, bad
    assert n_err == 0
    got = cp.CoreRows().extract(msgs[:1])[0][3]
    assert got[1]["pid"] == ["M8", "X"] and got[1]["first_name"] == "ANN" and got[1]["visit_id"] == "V1"
    assert got[1]["last_name"] == "" and got[0]["start_t"] == 1704182645 * 10**9


class _NoParquet:
    def to_parquet(self, *a, **k):
        pass


def _read(monkeypatch, path, engine):
    from hl7lite import hl7_io
    # update_patient_info's parquet write fails on these inputs on both engines (end_t mixes int and ''): stubbed out
    monkeypatch.setattr(hl7_io, "update_patient_info", lambda h, c, p: (_NoParquet(), None, _NoParquet()))
    return hl7_io.read_hl7_file(str(path), str(path) + ".h", str(path) + ".c", engine=engine)


# frugal: verifies REQ-068
@needs_core
@pytest.mark.parametrize("path", FILES, ids=lambda p: p.name)
def test_read_hl7_file_engines_equal(path, tmp_path, monkeypatch):
    logging.disable(logging.CRITICAL)
    try:
        msgs = [m for m in _messages(path, 60) if _oracle(m) is not None]  # the Python path raises on the others
        if not msgs:
            pytest.skip("no message the Python path accepts")
        f = tmp_path / "part-7.hl7"
        f.write_text("\n\n".join(msgs) + "\n")
        want = _read(monkeypatch, f, "python")
        got = _read(monkeypatch, f, "hl7core")
    finally:
        logging.disable(logging.NOTSET)
    assert _diff(want[0], got[0]) is None and _diff(want[1], got[1]) is None
    assert all(r["seg_id"] == 7 and r["file"] == "part-7.hl7" for r in got[0])
    assert len(got[1]) >= len(msgs)
