"""Characterization of the legacy hl7lite application against the Python engine (ISS-112, S1).

HL7LITE_ENGINE=python is the oracle.  Passing tests pin what the code does today where that is correct;
tests marked xfail(strict) state the CORRECT behavior of a defect (ISS-113) and flip red when it is fixed (S2).
"""
import os
import shutil

import numpy as np
import pandas as pd
import pytest

from emory.fs_utils import get_file_list
from hl7lite.hl7_datatypes import missing_values
from hl7lite.hl7_ds import HierarchicalMessage, hl7_data_factory
from hl7lite.hl7_io import (
    convert_msg_to_json,
    extract_bed_channel_data,
    read_hl7_file,
    read_hl7_file_for_segment,
    update_patient_info,
)
from hl7lite.hl7_tokenizer import tokenize_hl7_message
from io_utils.parquet_io import (
    finalize_parquet,
    hl7_to_parquet_bed,
    hl7_to_parquet_direct,
    load_bed_parquet,
    load_bed_parquets,
    load_bed_parquets2,
    load_direct_parquets,
    write_hl7data_parquet,
)

FIX = os.path.join(os.path.dirname(__file__), "..", "fixtures")
CORPUS = os.path.join(os.path.dirname(__file__), "..", "..", "bench", "corpus")
NA = missing_values[int]  # INT64_MIN, the open-ended sentinel
T0, T1, T2 = "20000101120000-0500", "20000101121500-0500", "20000101130000-0500"
E0 = 946746000000000000  # epoch ns of T0
E1, E2 = E0 + 900 * 10**9, E0 + 3600 * 10**9
BED = "EUH-4TN-T434"
BEDKEY = ("EUH", "EUH 4T NORTH ICU", "T434-01")


def xf(short):
    return pytest.mark.xfail(strict=True, reason=f"ISS-113 {short}")


@pytest.fixture(autouse=True)
def _python_engine(monkeypatch):
    monkeypatch.setenv("HL7LITE_ENGINE", "python")


# ---------------------------------------------------------------- builders
def _fx(name):
    with open(os.path.join(FIX, f"{name}.hl7")) as f:
        return f.read()


def _hdr(kind, ctrl, t):
    return f"MSH|^~\\&|SYNTH|TESTHOSP|RECV|TESTHOSP|{t}||{kind}|{ctrl}|P|2.3"


def _pid(pid, first, last):
    return f"PID|1|{pid}|{pid}||{last}^{first}||19000101|M"


def _adt(ctrl, t, pid="P1", first="ANN", last="LEE", visit="V1", bed=BED):
    return "\n".join([_hdr("ADT^A01", ctrl, t), f"EVN|A01|{t}", _pid(pid, first, last),
                      f"PV1|1|I|{bed}" + "|" * 15 + visit])


def _alarm(ctrl, t, pid="P1", first="", last="", bed=BED, end=True):
    return "\n".join([
        _hdr("ORU^R01", ctrl, t), _pid(pid, first, last), f"PV1|1|I|{bed}",
        f"OBR|1||OBS1|196616^MDC_EVT_ALARM^MDC|||{t}|{t if end else ''}|||{bed}||||||||||||EUHM",
        f"OBX|1|ST|196616^MDC_EVT_ALARM^MDC||ALARM TEXT||||||F|||{t}"])


def _wave(ctrl, t, end="20000101120001-0500", pd_samp=True, obr_bed=BED):
    lines = [_hdr("ORU^R01", ctrl, t), _pid("P1", "ANN", "LEE"), f"PV1|1|I|{BED}",
             f"OBR|1||OBS1|69121^MDC_OBS_WAVE_CTS^MDC|||{t}|{end}|||{obr_bed}||||||||||||EUHM",
             f"OBX|1|NA|MDC_ECG_LEAD_I^MDC_ECG_LEAD_I^Local||1^2^3^-4^5^6^7^8||mV||N|||F|||{t}"]
    if pd_samp:
        lines.append(f"OBX|2|NM|MDC_ATTR_TIME_PD_SAMP^MDC_ATTR_TIME_PD_SAMP^MDC||125|ms||N|||F|||{t}")
    return "\n".join(lines)


def _file(tmp_path, name, *msgs):
    p = tmp_path / name
    p.write_text("\n\n".join(msgs) + "\n\n")
    return str(p)


def _copy_fx(tmp_path, fixture, name):
    p = tmp_path / name
    shutil.copy(os.path.join(FIX, f"{fixture}.hl7"), p)
    return str(p)


def _paths(tmp_path):
    return str(tmp_path / "history.parquet"), str(tmp_path / "current.parquet")


def _read(path, tmp_path, **kw):
    h, c = _paths(tmp_path)
    return read_hl7_file(path, h, c, engine="python", **kw)


def _pq(path):
    return pd.read_parquet(path, engine="fastparquet")


def _msg(text):
    parsed, segs = tokenize_hl7_message(text.replace("\r\n", "\n").replace("\r", "\n"))
    return hl7_data_factory(HierarchicalMessage(parsed, segs))


def _rows(*fixtures):
    rows = []
    for i, name in enumerate(fixtures):
        rows += extract_bed_channel_data(_msg(_fx(name)), "dir", f"{name}-{i}.hl7", i)
    return pd.DataFrame(rows)


def _utc(df):
    df = df.copy()
    for c in ("msh_time", "start_t", "end_t", "obx_start_t"):
        df[c] = df[c].dt.tz_localize("UTC")
    return df


def _frame():
    """Rows of the vitals, waveform and alarm fixtures in the tz-aware shape the writers accept, no hl7_type."""
    return _utc(_rows("vitals", "waveform", "alarm")).drop(columns=["hl7_type"])


def _pat(pid, t, end=NA, bed="B1", **kw):
    d = {"hospital": "H", "bed_unit": "U", "bed_id": bed, "pid": pid, "visit_id": "", "first_name": pid,
         "last_name": "L", "middle_initial": "", "start_t": t, "end_t": end}
    d.update(kw)
    return d


# ================================================================ read_hl7_file (history/current parquet I/O)
# frugal: verifies REQ-068
def test_read_adt_only_writes_history_and_current(tmp_path):
    f = _copy_fx(tmp_path, "adt", "adt-7.hl7")
    data, pats = _read(f, tmp_path)
    assert data == []
    assert pats == [{"hospital": "EUH", "bed_unit": "EUH 4T NORTH ICU", "bed_id": "T434-01", "pid": "MRN0000001",
                     "visit_id": "", "first_name": "SYNTHETIC", "last_name": "TESTPATIENT", "middle_initial": "",
                     "start_t": E0, "end_t": NA}]
    h, c = _paths(tmp_path)
    for p in (h, c):
        df = _pq(p)
        assert len(df) == 1
        assert df["start_t"].dtype == np.int64 and df["end_t"].dtype == np.int64
        assert df["start_t"][0] == E0 and df["end_t"][0] == NA


# frugal: verifies REQ-068
def test_read_same_patient_again_keeps_oldest_row(tmp_path):
    _read(_file(tmp_path, "a-1.hl7", _adt("A1", T0)), tmp_path)
    _read(_file(tmp_path, "a-2.hl7", _adt("A2", T2)), tmp_path)
    h, c = _paths(tmp_path)
    for p in (h, c):
        df = _pq(p)
        assert len(df) == 1 and df["start_t"][0] == E0 and df["pid"][0] == "P1"


# frugal: verifies REQ-068
def test_read_two_beds_make_two_history_rows(tmp_path):
    _read(_file(tmp_path, "a-1.hl7", _adt("A1", T0, bed="EUH-4TN-T434"), _adt("A2", T0, pid="P2", bed="EUH-4TN-T435")),
          tmp_path)
    h, c = _paths(tmp_path)
    assert sorted(_pq(h)["bed_id"]) == ["T434-01", "T435-01"]
    assert len(_pq(c)) == 2


# frugal: verifies REQ-068
def test_read_adt_only_verify_message_skips_adt(tmp_path, caplog):
    data, pats = _read(_file(tmp_path, "a-1.hl7", _adt("A1", T0)), tmp_path, verify_message=True)
    assert data == [] and len(pats) == 1
    assert not [r for r in caplog.records if r.levelname in ("ERROR", "WARNING")]


# frugal: verifies REQ-068
def test_read_segment_id_comes_from_file_name(tmp_path):
    with pytest.raises(ValueError):  # no '-<n>' in the name: int('hl7') fails before any I/O
        _read(_copy_fx(tmp_path, "adt", "adt.hl7"), tmp_path)


@xf("empty file: update_patient_info([]) KeyError 'hospital' (hl7_io.py:369)")
# frugal: verifies REQ-068
def test_read_empty_file_returns_nothing(tmp_path):
    data, pats = _read(_file(tmp_path, "e-1.hl7"), tmp_path)
    assert data == [] and pats == []


@xf("whitespace-only chunk raises 'first segment is not MSH' (hl7_io.py:92-101)")
# frugal: verifies REQ-068
def test_read_whitespace_chunk_is_skipped(tmp_path):
    f = tmp_path / "w-1.hl7"
    f.write_text(_adt("A1", T0) + "\n\n \n\n" + _adt("A2", T2) + "\n\n")
    _, pats = _read(str(f), tmp_path)
    assert len(pats) == 2


@xf("whitespace-only chunk raises 'first segment is not MSH' (hl7_io.py:228-240)")
# frugal: verifies REQ-068
def test_segment_scan_whitespace_chunk_is_skipped(tmp_path):
    f = tmp_path / "w-1.hl7"
    f.write_text(_adt("A1", T0) + "\n\n \n\n" + _adt("A2", T2) + "\n\n")
    assert len(read_hl7_file_for_segment(str(f), ["MSH.9"])) == 2


@xf("patient change on a bed: '' fill_value in int end_t breaks parquet write (hl7_io.py:390)")
# frugal: verifies REQ-068
def test_read_patient_change_across_files(tmp_path):
    _read(_file(tmp_path, "a-1.hl7", _adt("A1", T0, pid="P1")), tmp_path)
    _read(_file(tmp_path, "a-2.hl7", _adt("A2", T2, pid="P2")), tmp_path)
    h, c = _paths(tmp_path)
    hist, cur = _pq(h).sort_values("start_t").reset_index(drop=True), _pq(c)
    assert list(hist["pid"]) == ["P1", "P2"] and hist["end_t"][0] == E2 and hist["end_t"][1] == NA
    assert list(cur["pid"]) == ["P2"] and cur["end_t"][0] == NA


@xf("vitals PID plus blank OBX-PID entry gives '' in int end_t (hl7_io.py:390)")
# frugal: verifies REQ-068
def test_read_vitals_fixture(tmp_path):
    data, pats = _read(_copy_fx(tmp_path, "vitals", "vitals-1.hl7"), tmp_path)
    assert len(data) == 2 and {d["pid"] for d in data} == {"MRN0000001"}


@xf("datetime64 start_t compared with int epoch pstart (hl7_io.py:164)")
# frugal: verifies REQ-068
@pytest.mark.parametrize("name", ["alarm", "waveform"])
def test_read_single_patient_oru_fixture(tmp_path, name):
    data, pats = _read(_copy_fx(tmp_path, name, f"{name}-1.hl7"), tmp_path)
    assert len(data) == 1 and data[0]["pid"] == "MRN0000001"


@xf("open-ended INT64_MIN end_t never matches (hl7_io.py:164) and pat_fn/pat_ln KeyError (hl7_io.py:168)")
# frugal: verifies REQ-068
def test_read_merge_fills_missing_patient_fields_from_bed(tmp_path):
    f = _file(tmp_path, "m-1.hl7", _adt("A1", T0, first="ANN", last="LEE", visit="V1"), _alarm("R1", T1))
    data, _ = _read(f, tmp_path)
    assert len(data) == 1
    row = data[0]
    assert row["pid"] == "P1" and row["visit_id"] == "V1" and row["pat_fn"] == "ANN" and row["pat_ln"] == "LEE"


@xf("row dicts carry first_name/last_name; merge loop and parquet schema use pat_fn/pat_ln (R-02, hl7_io.py:168-169)")
# frugal: verifies REQ-068
def test_row_dicts_have_pat_fn_and_pat_ln():
    row = extract_bed_channel_data(_msg(_fx("vitals")), "d", "vitals-1.hl7", 1)[0]
    assert {"pat_fn", "pat_ln"} <= set(row)


@xf("unknown OBR service type: Signal.__init__ returns early, to_row_dicts AttributeError (hl7_ds.py:163,459)")
# frugal: verifies REQ-068
def test_read_unknown_obr_type_is_skipped(tmp_path):
    data, pats = _read(_copy_fx(tmp_path, "repeats", "repeats-1.hl7"), tmp_path)
    assert data == []


@xf("empty OBX-5: missing_values has no key for DataType.ANY container object (hl7_datatypes.py:172)")
# frugal: verifies REQ-068
def test_empty_obx5_value_converts():
    text = _fx("vitals").replace("||72|bpm", "|||bpm")
    assert len(_msg(text).to_row_dicts()) == 2


# frugal: verifies REQ-068
def test_convert_msg_to_json_vitals():
    import json
    rows = json.loads(convert_msg_to_json(_fx("vitals").replace("\r", "\n")))
    assert [r["channel"] for r in rows] == ["MDC_ECG_HEART_RATE", "MDC_PRESS_BLD_NONINV_SYS"]
    assert rows[0]["start_t"] == E0 and rows[0]["hospital"] == "EUH"


# ================================================================ update_patient_info
# frugal: verifies REQ-068
def test_update_single_patient_keeps_oldest_and_dedups_history():
    cur = pd.DataFrame([_pat("P1", 100)])
    hist, b2p, nxt = update_patient_info(cur.copy(), cur, [_pat("P1", 200)])
    assert list(hist["start_t"]) == [100] and list(nxt["start_t"]) == [100]
    assert [p["start_t"] for p in b2p[("H", "U", "B1")]] == [100]


# frugal: verifies REQ-068
def test_update_patient_change_closes_previous_stay():
    cur = pd.DataFrame([_pat("P1", 100)])
    hist, b2p, nxt = update_patient_info(cur.copy(), cur, [_pat("P2", 300)])
    stays = b2p[("H", "U", "B1")]
    assert [(p["pid"], p["start_t"]) for p in stays] == [("P1", 100), ("P2", 300)]
    assert stays[0]["end_t"] == 300
    assert list(nxt["pid"]) == ["P2"]
    assert list(hist["pid"]) == ["P1", "P2"]


# frugal: verifies REQ-068
def test_update_beds_are_independent():
    hist, b2p, nxt = update_patient_info(None, None, [_pat("P1", 100, bed="B1"), _pat("P2", 100, bed="B2")])
    assert set(b2p) == {("H", "U", "B1"), ("H", "U", "B2")} and len(nxt) == 2 and len(hist) == 2


@xf("'' fill_value for the last patient's end_t instead of INT64_MIN (hl7_io.py:390)")
# frugal: verifies REQ-068
def test_update_open_ended_stay_uses_int_sentinel():
    cur = pd.DataFrame([_pat("P1", 100)])
    hist, b2p, nxt = update_patient_info(cur.copy(), cur, [_pat("P2", 300)])
    assert b2p[("H", "U", "B1")][-1]["end_t"] == NA
    assert nxt["end_t"].dtype == np.int64 and hist["end_t"].dtype == np.int64


@xf("patient returning after another is dropped: only nth(0) per pid kept (hl7_io.py:387)")
# frugal: verifies REQ-068
def test_update_patient_bounce_a_b_a():
    pats = [_pat("A", 100), _pat("B", 200), _pat("A", 300)]
    _, b2p, _ = update_patient_info(None, None, pats)
    assert [(p["pid"], p["start_t"]) for p in b2p[("H", "U", "B1")]] == [("A", 100), ("B", 200), ("A", 300)]


# ================================================================ extract_bed_channel_data
# frugal: verifies REQ-068
def test_extract_bed_channel_data_vitals():
    rows = extract_bed_channel_data(_msg(_fx("vitals")), "dir1", "vitals-5.hl7", 5)
    assert [r["channel"] for r in rows] == ["MDC_ECG_HEART_RATE", "MDC_PRESS_BLD_NONINV_SYS"]
    assert all(r["seg_id"] == 5 and isinstance(r["seg_id"], int) and r["dir"] == "dir1" and r["file"] == "vitals-5.hl7"
               for r in rows)
    r = rows[0]
    assert (r["hospital"], r["bed_unit"], r["bed_id"]) == BEDKEY and r["values"] == ["72"] and r["UoM"] == "bpm"
    assert r["start_t"] == np.datetime64("2000-01-01T17:00:00")


# frugal: verifies REQ-068
def test_extract_bed_channel_data_waveform_and_default_seg():
    r = extract_bed_channel_data(_msg(_fx("waveform")), "d", "f.hl7")[0]
    assert r["seg_id"] == -1 and r["values"] == ["1", "2", "3", "-4", "5", "6", "7", "8"] and r["nsamp"] == 8
    assert r["channel_type"] == "other_waveform"


# ================================================================ read_hl7_file_for_segment, verify_message
# frugal: verifies REQ-068
def test_segment_msh_pid_pv1(tmp_path):
    out = read_hl7_file_for_segment(_copy_fx(tmp_path, "vitals", "v-1.hl7"), ["MSH.9", "PID.3", "PV1.3"])
    assert out == ["MSH.9:ORU^R01", "PID.3:MRN0000001", "PV1.3:EUH-4TN-T434"]


# frugal: verifies REQ-068
def test_segment_obr_and_obx_combination(tmp_path):
    f = _copy_fx(tmp_path, "vitals", "v-1.hl7")
    obr = "_OBR.4:182777000^monitoring of patient^SCT"
    assert read_hl7_file_for_segment(f, ["OBR.4"]) == [obr]
    assert read_hl7_file_for_segment(f, ["OBX.3"]) == ["_OBX.3:147842^MDC_ECG_HEART_RATE^MDC",
                                                       "_OBX.3:150456^MDC_PRESS_BLD_NONINV_SYS^MDC"]
    out = read_hl7_file_for_segment(f, ["OBR.4", "OBX.5"])
    assert out == [obr, f"{obr}\t_OBX.5:72", f"{obr}\t_OBX.5:120"]


# frugal: verifies REQ-068
def test_segment_whole_segment_and_adt(tmp_path):
    f = _copy_fx(tmp_path, "adt", "a-1.hl7")
    assert read_hl7_file_for_segment(f, ["PID"]) == ["PID.None:PID|1|MRN0000001|MRN0000001||TESTPATIENT^SYNTHETIC||19000101|M"]
    assert read_hl7_file_for_segment(f, ["EVN.1"]) == ["EVN.1:A01"]
    assert read_hl7_file_for_segment(f, ["OBX.3"]) == []


# frugal: verifies REQ-068
def test_segment_one_output_per_message(tmp_path):
    f = _file(tmp_path, "m-1.hl7", _adt("A1", T0), _adt("A2", T2, pid="P2"))
    assert read_hl7_file_for_segment(f, ["PID.3"]) == ["PID.3:P1", "PID.3:P2"]


@xf("repeated segment: one dict appended N times, so every copy holds the last segment (hl7_io.py:332-338)")
# frugal: verifies REQ-068
def test_segment_repeated_segments_are_distinct(tmp_path):
    f = _file(tmp_path, "d-1.hl7", _adt("A1", T0) + "\nDG1|1||Z00^FIRST DX\nDG1|2||Z99^SECOND DX")
    assert read_hl7_file_for_segment(f, ["DG1.3"]) == ["DG1.3:Z00^FIRST DX", "DG1.3:Z99^SECOND DX"]


@xf("repeating field (~) is a list of lists; _extract_field '^'.join TypeError (hl7_io.py:185)")
# frugal: verifies REQ-068
def test_segment_repeating_field(tmp_path):
    f = _copy_fx(tmp_path, "repeats", "r-1.hl7")
    out = read_hl7_file_for_segment(f, ["OBX.5"])
    assert any("alpha" in o and "gamma" in o for o in out)


@xf("verify of an event ORU without OBR end: len(NaT) TypeError (hl7_aecg_test.py:87)")
# frugal: verifies REQ-068
def test_segment_verify_message_clean(tmp_path, caplog):
    f = _file(tmp_path, "v-1.hl7", _alarm("R1", T0, end=False))
    with caplog.at_level("WARNING"):
        out = read_hl7_file_for_segment(f, ["MSH.9"], verify_message=True)
    assert out == ["MSH.9:ORU^R01"]
    assert not [r for r in caplog.records if r.levelname == "ERROR"]


@xf("verify of an event ORU without OBR end: len(NaT) TypeError (hl7_aecg_test.py:87)")
# frugal: verifies REQ-068
def test_segment_verify_message_logs_bed_mismatch(tmp_path, caplog):
    f = _file(tmp_path, "v-1.hl7", _alarm("R1", T0, end=False, bed="EUH-4TN-T999"))
    with caplog.at_level("WARNING"):
        out = read_hl7_file_for_segment(f, ["MSH.9"], verify_message=True)
    assert out == ["MSH.9:ORU^R01"]
    errs = [r.getMessage() for r in caplog.records if r.levelname == "ERROR"]
    assert any("PV1_OBR_BED_MISMATCH" in e for e in errs)


# frugal: verifies REQ-068
def test_segment_verify_message_skips_adt(tmp_path, caplog):
    f = _file(tmp_path, "v-1.hl7", _adt("A1", T0))
    assert read_hl7_file_for_segment(f, ["MSH.9"], verify_message=True) == ["MSH.9:ADT^A01"]
    assert not [r for r in caplog.records if r.levelname == "ERROR"]


@xf("verify raises ValueError (missing pd_samp) whose message formats Signal.__repr__ -> AttributeError 'target' (hl7_ds.py:227)")
# frugal: verifies REQ-068
def test_segment_verify_missing_pd_samp_raises_value_error(tmp_path):
    f = _file(tmp_path, "v-1.hl7", _wave("W1", T0, pd_samp=False))
    with pytest.raises(ValueError):
        read_hl7_file_for_segment(f, ["MSH.9"], verify_message=True)


@xf("verify of a waveform with OBR end: compute_duration returns int ns, divided by timedelta (hl7_aecg_test.py:14,112,170)")
# frugal: verifies REQ-068
def test_segment_verify_message_waveform(tmp_path, caplog):
    f = _file(tmp_path, "v-1.hl7", _wave("W1", T0))
    with caplog.at_level("WARNING"):
        assert read_hl7_file_for_segment(f, ["MSH.9"], verify_message=True) == ["MSH.9:ORU^R01"]
    assert not [r for r in caplog.records if r.levelname == "ERROR"]


@xf("datetime64 start_t compared with int epoch pstart (hl7_io.py:164)")
# frugal: verifies REQ-068
def test_read_oru_verify_message(tmp_path):
    data, _ = _read(_file(tmp_path, "v-1.hl7", _wave("W1", T0)), tmp_path, verify_message=True)
    assert len(data) == 1


# ================================================================ parquet writers
# frugal: verifies REQ-068
def test_bed_writer_groups_names_and_appends(tmp_path):
    df = _frame()
    hl7_to_parquet_bed(str(tmp_path), df)
    fn = tmp_path / "stitched" / "BED_EUH-EUH_4T_NORTH_ICU-T434_01.parquet"
    assert [p.name for p in (tmp_path / "stitched").iterdir()] == [fn.name]
    back = _pq(str(fn))
    assert len(back) == 4 and str(back["start_t"].dtype) == "datetime64[ns, UTC]"
    assert back["nsamp"].dtype.name == "Int64" and isinstance(back["values"][0], list)
    hl7_to_parquet_bed(str(tmp_path), df)
    assert len(_pq(str(fn))) == 8


# frugal: verifies REQ-068
def test_writers_ignore_none_and_empty(tmp_path):
    for df in (None, pd.DataFrame()):
        hl7_to_parquet_bed(str(tmp_path), df)
        hl7_to_parquet_direct(str(tmp_path), df, 1)
        write_hl7data_parquet(str(tmp_path), "x.parquet", df)
    assert os.listdir(tmp_path) == []


# frugal: verifies REQ-068
def test_direct_writer_names_by_dir_and_index_and_appends(tmp_path):
    d = tmp_path / "hr0"
    df = _frame()
    hl7_to_parquet_direct(str(d), df, 3)
    hl7_to_parquet_direct(str(d), df, 3)
    hl7_to_parquet_direct(str(d), df)
    assert sorted(p.name for p in (d / "stitched").iterdir()) == ["hr0-0.parquet", "hr0-3.parquet"]
    assert len(_pq(str(d / "stitched" / "hr0-3.parquet"))) == 8


# frugal: verifies REQ-068
def test_finalize_parquet_is_a_noop(tmp_path):
    hl7_to_parquet_direct(str(tmp_path / "d"), _frame(), 1)
    before = sorted(os.listdir(tmp_path / "d" / "stitched"))
    assert finalize_parquet(str(tmp_path / "d")) is None
    assert sorted(os.listdir(tmp_path / "d" / "stitched")) == before


@xf("writer astype to tz-aware UTC rejects the tz-naive datetime64 rows extract_bed_channel_data returns (parquet_io.py:105)")
# frugal: verifies REQ-068
def test_writer_accepts_rows_from_extract(tmp_path):
    hl7_to_parquet_direct(str(tmp_path / "d"), _rows("vitals"), 1)
    assert len(_pq(str(tmp_path / "d" / "stitched" / "d-1.parquet"))) == 2


@xf("hl7_type is a list column: write works, then load_* drop_duplicates TypeError unhashable list (parquet_io.py:246-248,320-322)")
# frugal: verifies REQ-068
def test_loaders_handle_hl7_type_list_column(tmp_path):
    df = _utc(_rows("vitals", "waveform", "alarm"))
    hl7_to_parquet_direct(str(tmp_path / "d"), df, 1)
    assert len(load_direct_parquets(str(tmp_path / "d"), 0, -1)) == 4


# ================================================================ parquet loaders
def _direct_dir(tmp_path):
    d = tmp_path / "hr"
    df = _frame()
    for i in (10, 2, 3):  # same rows in every file: dedup must collapse them
        hl7_to_parquet_direct(str(d), df, i)
    return d


# frugal: verifies REQ-068
def test_load_direct_parquets_dedups_and_windows(tmp_path):
    d = _direct_dir(tmp_path)
    assert len(load_direct_parquets(str(d), 0, -1)) == 4
    assert len(load_direct_parquets(str(d), 1, 1)) == 4
    assert len(load_direct_parquets(str(d), 99, None)) == 4  # start clamps to the last file
    assert "values" in load_direct_parquets(str(d), 0, 1).columns


# frugal: verifies REQ-068
def test_load_direct_parquets_orders_by_numeric_suffix(tmp_path):
    d = tmp_path / "hr"
    base = _frame().iloc[[0]].reset_index(drop=True)
    for i in (10, 2):
        df = base.copy()
        df["control_id"] = f"c{i}"
        hl7_to_parquet_direct(str(d), df, i)
    assert list(load_direct_parquets(str(d), 0, -1)["control_id"]) == ["c2", "c10"]


# frugal: verifies REQ-068
def test_load_direct_parquets_no_files(tmp_path):
    assert load_direct_parquets(str(tmp_path), 0, 1) is None


def _bed_layout(tmp_path, beds=("BEDA",), parts=(2, 1, 10)):
    for bed in beds:
        for i in parts:
            p = tmp_path / bed / "2020" / "01" / "01" / "00"
            p.mkdir(parents=True, exist_ok=True)
            _frame().to_parquet(str(p / f"part-{i}.parquet"), engine="fastparquet", compression="snappy")
    return str(tmp_path)


# frugal: verifies REQ-068
def test_load_bed_parquet_single_bed_and_errors(tmp_path):
    _bed_layout(tmp_path, parts=(1,))
    f = str(tmp_path / "BEDA" / "2020" / "01" / "01" / "00" / "part-1.parquet")
    key, df = load_bed_parquet(f)
    assert key == BEDKEY and len(df) == 4
    multi = pd.concat([_frame(), _frame().assign(bed_id="OTHER")], ignore_index=True)
    multi.to_parquet(str(tmp_path / "multi.parquet"), engine="fastparquet")
    with pytest.raises(ValueError, match="multiple"):
        load_bed_parquet(str(tmp_path / "multi.parquet"))
    _frame().drop(columns=["bed_id"]).to_parquet(str(tmp_path / "nobed.parquet"), engine="fastparquet")
    with pytest.raises(ValueError, match="missing"):
        load_bed_parquet(str(tmp_path / "nobed.parquet"))


# frugal: verifies REQ-068
def test_load_bed_parquets2_merges_files_per_bed_and_dedups(tmp_path):
    root = _bed_layout(tmp_path, parts=(1, 2))
    files = get_file_list(root, ".parquet")["BEDA"]
    other = _frame().assign(bed_id="B2")
    other.to_parquet(str(tmp_path / "other.parquet"), engine="fastparquet")
    out = load_bed_parquets2(files + [str(tmp_path / "other.parquet")])
    assert set(out) == {BEDKEY, ("EUH", "EUH 4T NORTH ICU", "B2")}
    assert len(out[BEDKEY]) == 4 and len(out[("EUH", "EUH 4T NORTH ICU", "B2")]) == 4


# frugal: verifies REQ-068
def test_load_bed_parquets_batched_yields_dicts(tmp_path):
    root = _bed_layout(tmp_path)
    batches = list(load_bed_parquets(root, 0, -1, batch_size=2))
    assert len(batches) == 2  # 3 files, 2 per batch
    assert all(set(b) == {BEDKEY} and len(b[BEDKEY]) == 4 for b in batches)


# frugal: verifies REQ-068
def test_load_bed_parquets_window_over_beds(tmp_path):
    root = _bed_layout(tmp_path, beds=("BEDA", "BEDB"), parts=(1,))
    got = list(load_bed_parquets(root, 1, 1, batch_size=5))  # second bed only
    assert len(got) == 1 and len(got[0]) == 1


@xf("ISS-011: yield makes load_bed_parquets always a generator, so batch_size<=0 never returns the dict (parquet_io.py:272-276)")
# frugal: verifies REQ-068
def test_load_bed_parquets_unbatched_returns_dict(tmp_path):
    out = load_bed_parquets(_bed_layout(tmp_path), 0, -1)
    assert isinstance(out, dict) and len(out[BEDKEY]) == 4


@xf("ISS-011: no-files None is swallowed by the generator (parquet_io.py:253)")
# frugal: verifies REQ-068
def test_load_bed_parquets_no_files_is_none(tmp_path):
    assert load_bed_parquets(str(tmp_path)) is None


@xf("get_file_list int() sort key rejects the BED_<hosp>-<unit>-<bed>.parquet names hl7_to_parquet_bed writes (fs_utils.py:40)")
# frugal: verifies REQ-068
def test_load_bed_parquets_reads_bed_writer_output(tmp_path):
    hl7_to_parquet_bed(str(tmp_path), _frame())
    got = list(load_bed_parquets(str(tmp_path), 0, -1, batch_size=5))
    assert len(got) == 1 and len(got[0][BEDKEY]) == 4


# ================================================================ emory.fs_utils.get_file_list
# frugal: verifies REQ-068
def test_get_file_list_layouts_sorting_and_extension(tmp_path):
    def touch(rel):
        p = tmp_path / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("")
        return str(p)
    root = [touch("part-3.hl7"), touch("part-10.hl7")]
    touch("skip.txt")
    b5 = [touch(f"BED9/2020/01/01/00/part-{i}.hl7") for i in (2, 1)]
    b7 = [touch(f"H/U/B/2020/01/01/00/part-{i}.hl7") for i in (1,)]
    b9 = [touch(f"P/H2/U2/B2/src/2020/01/01/00/part-{i}.hl7") for i in (1,)]
    out = get_file_list(str(tmp_path))
    assert out["all_beds"] == [root[0], root[1]]  # numeric, not lexical
    assert out["BED9"] == [b5[1], b5[0]]
    assert out["H_U_B"] == b7 and out["H2_U2_B2"] == b9
    assert set(out) == {"all_beds", "BED9", "H_U_B", "H2_U2_B2"}
    assert get_file_list(str(tmp_path), ".parquet") == {}


# frugal: verifies REQ-068
def test_get_file_list_empty_dir(tmp_path):
    assert get_file_list(str(tmp_path)) == {}


# ================================================================ corpus slices (bench/corpus, first messages)
def _slice(tmp_path, kind, n=12):
    with open(os.path.join(CORPUS, f"{kind}.hl7"), newline="") as f:
        head = f.read(200_000)
    msgs = head.replace("\r\n", "\n").replace("\r", "\n").split("\n\n")[:n]
    p = tmp_path / f"{kind}-1.hl7"
    p.write_text("\n\n".join(msgs) + "\n\n")
    return str(p), len(msgs)


KINDS = ["adt", "vitals", "alarm", "waveform", "mixed", "lab"]


# frugal: verifies REQ-068
@pytest.mark.parametrize("kind", KINDS)
def test_corpus_slice_segment_scan(tmp_path, kind):
    f, n = _slice(tmp_path, kind)
    out = read_hl7_file_for_segment(f, ["MSH.10"])
    assert len(out) == n and all(o.startswith("MSH.10:SYN") for o in out)


# frugal: verifies REQ-068
@pytest.mark.parametrize("kind", ["vitals", "alarm", "waveform"])
def test_corpus_slice_rows_extract(tmp_path, kind):
    f, n = _slice(tmp_path, kind)
    rows = 0
    for chunk in open(f).read().split("\n\n"):
        if chunk.strip():
            rows += len(extract_bed_channel_data(_msg(chunk), "d", os.path.basename(f), 1))
    assert rows >= n


@pytest.mark.parametrize("kind", [
    pytest.param("adt", marks=xf("pid change on a bed: '' in int end_t breaks the parquet write (hl7_io.py:390)")),
    pytest.param("vitals", marks=xf("'' in int end_t breaks the parquet write (hl7_io.py:390)")),
    pytest.param("alarm", marks=xf("'' in int end_t breaks the parquet write (hl7_io.py:390)")),
    pytest.param("waveform", marks=xf("'' in int end_t breaks the parquet write (hl7_io.py:390)")),
    pytest.param("mixed", marks=xf("empty OBX-5 KeyError object (hl7_datatypes.py:172)")),
    pytest.param("lab", marks=xf("empty OBX-5 KeyError object (hl7_datatypes.py:172)")),
])
# frugal: verifies REQ-068
def test_corpus_slice_read_hl7_file(tmp_path, kind):
    f, n = _slice(tmp_path, kind)
    data, pats = _read(f, tmp_path)
    assert len(pats) >= n
    if kind in ("vitals", "alarm", "waveform"):
        assert len(data) >= n
