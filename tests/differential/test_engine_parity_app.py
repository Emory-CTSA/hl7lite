"""Whole-application engine parity (ISS-115, REQ-068, S4): the old app (read_hl7_file -> update_patient_info ->
parquet writers -> load_* readers) gives EQUAL results under engine='python' and engine='hl7core'.

Per message both engines must accept it or the difference is one of the documented divergences, each asserted
explicitly below (not masked): hl7core rejects an unknown OBR type (signal_type) and an empty non-ST OBX-5
(empty_obx5) which Python accepts; a message with a bad time aborts the whole Python file, hl7core drops the message.
"""
import logging
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from hl7lite import hl7_core_path as cp
from hl7lite.hl7_ds import HierarchicalMessage, hl7_data_factory
from hl7lite.hl7_io import read_hl7_file, update_patient_info
from hl7lite.hl7_tokenizer import tokenize_hl7_message
from io_utils.parquet_io import (
    hl7_to_parquet_bed,
    hl7_to_parquet_direct,
    load_bed_parquet,
    load_bed_parquets,
    load_bed_parquets2,
    load_direct_parquets,
)
from tests.integration.test_legacy_app import _adt, _alarm, _utc, _wave

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = sorted((ROOT / "tests/fixtures").glob("*.hl7"))
CORPUS = sorted((ROOT / "bench/corpus").glob("*.hl7"))
FILES = FIXTURES + CORPUS
MAX_MSGS = 40
KNOWN = {"signal_type", "empty_obx5"}  # hl7core's deliberate rejections (documented divergences)
needs_core = pytest.mark.skipif(cp.hl7core is None, reason="hl7core not importable")
pytestmark = needs_core


# ---------------------------------------------------------------- helpers
def _messages(path, limit=MAX_MSGS):
    text = Path(path).read_text()
    msgs = [m for m in text.replace("\r\n", "\n").replace("\r", "\n").split("\n\n") if m.strip()]
    return msgs[:limit] if limit else msgs


def _python_ok(msg):
    try:
        parsed, names = tokenize_hl7_message(msg)
        d = hl7_data_factory(HierarchicalMessage(parsed, names))
        d.to_row_dicts()
        d.get_pid_loc_mapping()
        return True
    except Exception:
        return False


def _split(msgs):
    """-> (messages both engines accept, [(index, hl7core error)] where Python accepts and hl7core rejects,
    [index] where both reject).  Anything else (Python rejects, hl7core accepts) is a failure of parity."""
    logging.disable(logging.CRITICAL)
    try:
        got = cp.CoreRows().extract(msgs)
    finally:
        logging.disable(logging.NOTSET)
    common, diverged, both_bad = [], [], []
    for i, (m, g) in enumerate(zip(msgs, got)):
        py, err = _python_ok(m), g[1]
        if py and not err:
            common.append(m)
        elif py and err:
            diverged.append((i, err))
        elif err:
            both_bad.append(i)
        else:
            pytest.fail(f"msg {i}: Python rejects, hl7core accepts")
    return common, diverged, both_bad


def _same(a, b):
    if a is pd.NaT or b is pd.NaT:
        return a is b
    if isinstance(a, float) and np.isnan(a):
        return isinstance(b, float) and np.isnan(b)
    if isinstance(a, (list, tuple, np.ndarray)) or isinstance(b, (list, tuple, np.ndarray)):
        a, b = list(a), list(b)
        return len(a) == len(b) and all(_same(x, y) for x, y in zip(a, b))
    return type(a) is type(b) and a == b


def _diff_dicts(want, got):
    if len(want) != len(got):
        return f"len {len(want)} != {len(got)}"
    for i, (w, g) in enumerate(zip(want, got)):
        if list(w) != list(g):
            return f"row {i} keys {sorted(set(w) ^ set(g))}"
        for k in w:
            if not _same(w[k], g[k]):
                return f"row {i} {k}: {w[k]!r} != {g[k]!r}"
    return None


def _diff_frames(a, b):
    if list(a.columns) != list(b.columns):
        return f"columns {list(a.columns)} != {list(b.columns)}"
    if list(a.dtypes.astype(str)) != list(b.dtypes.astype(str)):
        return f"dtypes {dict(a.dtypes.astype(str))} != {dict(b.dtypes.astype(str))}"
    if len(a) != len(b):
        return f"len {len(a)} != {len(b)}"
    for c in a.columns:
        for i, (x, y) in enumerate(zip(a[c].tolist(), b[c].tolist())):
            if not _same(x, y):
                return f"{c}[{i}]: {x!r} != {y!r}"
    return None


def _run(engine, msgs, tmp_path, **kw):
    """read_hl7_file for one engine in its own dir -> (rows, pat_infos, history frame, current frame)."""
    d = tmp_path / engine
    (d / "hl7").mkdir(parents=True)  # same parent dir name for both engines: rows carry 'dir'
    f = d / "hl7" / "part-7.hl7"
    f.write_text("\n\n".join(msgs) + "\n\n")
    h, c = str(d / "history.parquet"), str(d / "current.parquet")
    logging.disable(logging.CRITICAL)
    try:
        rows, pats = read_hl7_file(str(f), h, c, engine=engine, **kw)
    finally:
        logging.disable(logging.NOTSET)
    return rows, pats, pd.read_parquet(h, engine="fastparquet"), pd.read_parquet(c, engine="fastparquet")


def _both(msgs, tmp_path, **kw):
    return _run("python", msgs, tmp_path, **kw), _run("hl7core", msgs, tmp_path, **kw)


def _check_read(py, core):
    assert _diff_dicts(py[0], core[0]) is None, _diff_dicts(py[0], core[0])
    assert _diff_dicts(py[1], core[1]) is None, _diff_dicts(py[1], core[1])
    for i in (2, 3):
        assert _diff_frames(py[i], core[i]) is None, _diff_frames(py[i], core[i])
    for r in core[0]:
        for c in ("msh_time", "start_t", "end_t", "obx_start_t"):
            assert type(r[c]) is int  # epoch ns


def _writer_frame(rows):
    if not rows:
        return None
    return _utc(pd.DataFrame(rows)).drop(columns=["hl7_type"])


def _read_dir(d):
    return {str(p.relative_to(d)): pd.read_parquet(p, engine="fastparquet") for p in sorted(d.rglob("*.parquet"))}


def _check_dirs(a, b):
    fa, fb = _read_dir(a), _read_dir(b)
    assert list(fa) == list(fb), (list(fa), list(fb))  # file names
    for name in fa:
        assert _diff_frames(fa[name], fb[name]) is None, (name, _diff_frames(fa[name], fb[name]))
    return fa


def _check_write_and_load(py_rows, core_rows, tmp_path):
    pdf, cdf = _writer_frame(py_rows), _writer_frame(core_rows)
    if pdf is None:
        assert cdf is None
        return
    out = {}
    for name, df in (("python", pdf), ("hl7core", cdf)):
        d = tmp_path / name / "w"  # same basename: the direct file is named after it
        d.mkdir(parents=True)
        hl7_to_parquet_bed(str(d), df)
        hl7_to_parquet_direct(str(d), df, 3)
        out[name] = d
    stitched = _check_dirs(out["python"] / "stitched", out["hl7core"] / "stitched")
    assert any(n.startswith("BED_") for n in stitched) and any(n.endswith("-3.parquet") for n in stitched)
    # the load_* readers on both engines' outputs
    a, b = load_direct_parquets(str(out["python"]), 0, -1), load_direct_parquets(str(out["hl7core"]), 0, -1)
    assert _diff_frames(a, b) is None
    bed_files = sorted((out["python"] / "stitched").glob("BED_*.parquet"))
    for f in bed_files:
        ka, da = load_bed_parquet(str(f))
        kb, db = load_bed_parquet(str(out["hl7core"] / "stitched" / f.name))
        assert ka == kb and _diff_frames(da, db) is None
    ma = load_bed_parquets2([str(f) for f in bed_files])
    mb = load_bed_parquets2([str(out["hl7core"] / "stitched" / f.name) for f in bed_files])
    assert list(ma) == list(mb) and all(_diff_frames(ma[k], mb[k]) is None for k in ma)
    la, lb = load_bed_parquets(str(out["python"]), 0, -1), load_bed_parquets(str(out["hl7core"]), 0, -1)
    assert la is None or (list(la) == list(lb) and all(_diff_frames(la[k], lb[k]) is None for k in la))


# frugal: verifies REQ-068
@pytest.mark.parametrize("path", FILES, ids=lambda p: f"{p.parent.name}/{p.name}")
def test_app_parity_per_file(path, tmp_path):
    """rows, pat_infos, history/current parquet, update_patient_info, writers and load_* readers are equal; the
    messages hl7core rejects on purpose are only the documented classes."""
    msgs = _messages(path)
    common, diverged, _ = _split(msgs)
    assert {e for _, e in diverged} <= KNOWN, diverged
    if not common:
        pytest.skip("no message both engines accept")
    py, core = _both(common, tmp_path)
    _check_read(py, core)
    _check_write_and_load(py[0], core[0], tmp_path)
    # update_patient_info on the pat_infos, merged onto the written history/current (second pass)
    outs = [update_patient_info(py[2], py[3], py[1]), update_patient_info(core[2], core[3], core[1])]
    for i in (0, 2):
        assert _diff_frames(outs[0][i], outs[1][i]) is None, _diff_frames(outs[0][i], outs[1][i])
    assert list(outs[0][1]) == list(outs[1][1])
    for k in outs[0][1]:
        assert _diff_dicts(outs[0][1][k], outs[1][1][k]) is None


class _Err(tuple):
    pass


def _outcome(engine, msgs, tmp_path, **kw):
    try:
        return _run(engine, msgs, tmp_path, **kw)
    except Exception as e:
        return _Err((type(e), str(e)))


# frugal: verifies REQ-068
@pytest.mark.parametrize("path", FILES, ids=lambda p: f"{p.parent.name}/{p.name}")
def test_app_parity_verify_message(path, tmp_path):
    """verify_message=True: both engines raise the same error (a message without pd_samp), or give equal results."""
    common, _, _ = _split(_messages(path, 15))
    if not common:
        pytest.skip("no message both engines accept")
    py, core = (_outcome(e, common, tmp_path, verify_message=True) for e in ("python", "hl7core"))
    assert isinstance(py, _Err) == isinstance(core, _Err)
    if isinstance(py, _Err):
        assert py == core
    else:
        _check_read(py, core)


# frugal: verifies REQ-068
def test_app_parity_verify_message_passing_and_failing(tmp_path):
    ok = [_wave("W1", "20000101120000-0500"), _alarm("A1", "20000101120000-0500")]
    py, core = (_outcome(e, ok[:1], tmp_path / str(i), verify_message=True) for i, e in enumerate(("python", "hl7core")))
    assert not isinstance(py, _Err)
    _check_read(py, core)
    bad = [_wave("W2", "20000101120000-0500", pd_samp=False)]
    py, core = (_outcome(e, bad, tmp_path / f"b{i}", verify_message=True) for i, e in enumerate(("python", "hl7core")))
    assert isinstance(py, _Err) and py[0] is ValueError and py == core


# frugal: verifies REQ-068
@pytest.mark.slow
@pytest.mark.parametrize("path", CORPUS, ids=lambda p: p.name)
def test_app_parity_full_corpus(path, tmp_path):
    msgs = _messages(path, limit=None)
    common, diverged, _ = _split(msgs)
    assert {e for _, e in diverged} <= KNOWN, diverged[:3]
    py, core = _both(common, tmp_path)
    _check_read(py, core)
    _check_write_and_load(py[0], core[0], tmp_path)


# ---------------------------------------------------------------- documented divergences, asserted explicitly
def _vitals(obr_code, obx):
    return ("MSH|^~\\&|A|B|C|D|20240102030405-0500||ORU^R01|1|P|2.6\nPID|1||M1||L^F\nPV1|1|I|EUH-4TN-T434\n"
            f"OBR|1||x|{obr_code}|||20240102030405-0500\n{obx}")


# frugal: verifies REQ-068
def test_divergence_unknown_signal_python_accepts_hl7core_rejects(tmp_path):
    """A known OBR type code with an unknown signal name: Python keeps the patient info (and no rows), hl7core rejects
    the whole message.  (An unknown OBR type CODE is rejected by both: hl7_data_factory raises.)"""
    good = _vitals("182777000^monitoring of patient^SCT", "OBX|1|NM|1^HR^MDC||72|bpm")
    unknown = _vitals("182777000^other signal^SCT", "OBX|1|NM|1^HR^MDC||72|bpm").replace("PID|1||M1", "PID|1||M2")
    assert cp.CoreRows().extract([unknown])[0][1] == "signal_type"
    py, core = _both([good, unknown], tmp_path)
    assert _diff_dicts(py[0], core[0]) is None and len(py[0]) == 1
    assert [p["pid"] for p in py[1] if p["pid"]] == ["M1", "M2"] and [p["pid"] for p in core[1] if p["pid"]] == ["M1"]
    assert "M2" in set(py[2]["pid"]) and "M2" not in set(core[2]["pid"])  # M2's stay only exists under Python


# frugal: verifies REQ-068
def test_divergence_empty_obx5_python_accepts_hl7core_rejects(tmp_path):
    """R-04: an empty OBX-5 under the first OBR of a vitals message.  hl7core rejects it for every value type
    (core/src/legacy_rows.cpp:412 does not exempt ST); Python keeps the row."""
    good = _vitals("182777000^monitoring of patient^SCT", "OBX|1|NM|1^HR^MDC||72|bpm")
    empty_nm = _vitals("182777000^monitoring of patient^SCT", "OBX|1|NM|1^HR^MDC||")
    empty_st = _vitals("182777000^monitoring of patient^SCT", "OBX|1|ST|1^HR^MDC||")
    for m in (empty_nm, empty_st):
        assert cp.CoreRows().extract([m])[0][1] == "empty_obx5"
    py, core = _both([good, empty_nm, empty_st], tmp_path)
    assert len(core[0]) == 1 and _diff_dicts(py[0][:1], core[0]) is None
    assert len(py[0]) == 3 and len(py[1]) == 3 * len(core[1])


# frugal: verifies REQ-068
def test_divergence_bad_time_aborts_python_file_hl7core_drops_message(tmp_path):
    good = _adt("A1", "20000101120000-0500")
    bad = _alarm("A2", "2000XX01120000-0500")
    assert cp.CoreRows().extract([bad])[0][1]  # hl7core: the one message is an error
    py_dir = tmp_path / "py"
    py_dir.mkdir()
    f = py_dir / "part-7.hl7"
    f.write_text(good + "\n\n" + bad + "\n\n")
    with pytest.raises(Exception):
        read_hl7_file(str(f), str(py_dir / "h.parquet"), str(py_dir / "c.parquet"), engine="python")
    core = _run("hl7core", [good, bad], tmp_path)
    assert len(core[1]) == 1 and core[1][0]["pid"] == "P1"  # hl7core keeps the good message


# ---------------------------------------------------------------- synthetic multi-patient / reuse cases
# frugal: verifies REQ-068
def test_app_parity_patient_moves_and_merged_names(tmp_path):
    t = ["20000101120000-0500", "20000101121500-0500", "20000101130000-0500", "20000101133000-0500"]
    msgs = [_adt("A1", t[0], pid="P1", first="ANN", last="LEE"),
            _alarm("A2", t[1], pid="", first="", last=""),  # takes pid/name from the stay
            _adt("A3", t[2], pid="P2", first="BOB", last="ROE", visit="V2"),
            _wave("W1", t[3], end="20000101133001-0500"),
            _alarm("A4", t[3], pid="P2")]
    py, core = _both(msgs, tmp_path)
    _check_read(py, core)
    assert {r["pat_fn"] for r in core[0]} >= {"ANN", "BOB"} or {r["pid"] for r in core[0]} >= {"P1", "P2"}
    _check_write_and_load(py[0], core[0], tmp_path)
