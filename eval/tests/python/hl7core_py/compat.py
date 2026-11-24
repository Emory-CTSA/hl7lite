"""hl7lite-shaped test API on top of the hl7core binding (docs/HL7CORE_PY.md section 5; ISS-128, B6).

Test-only (moved from hl7core.testing.compat at ABI 6, R19): runs eval/tests/python/hl7lite against hl7core (`pytest eval/tests/python/hl7lite --backend=hl7core`). It implements the hl7lite
functions those tests call (read_hl7_file, hl7_data_factory/to_row_dicts, update_patient_info, parquet writers and
loaders, convert_msg_to_json, get_file_list, ...) with no import of hl7lite, io_utils or emory. `install()` registers
them as modules under those names, so the test files run unchanged.

Rules: legacy names and shapes are rebuilt here from hl7core rows; `values` are float32 -> str round-trip reprs
(exact input text stays in value_text / samples_text, debugging only); legacy `channel_id` = obx_subid ':'
obx_instance_id, `msg_type` = service component 2, `deployment` = processing_id, `UoM` = unit by the obx_6 rule,
`nsamp` = len(samples) (ISS-144, DV-16, DV-02); whatever has no
hl7core counterpart (tokenizer token lists, verify_message, hl7lite internals) skips with a divergence-register id.
"""
from __future__ import annotations

import importlib.abc
import importlib.machinery
import json
import logging
import os
import sys
import types
import warnings
from pathlib import Path

import numpy as np
import pandas as pd

from hl7core.session import INT64_MIN, Outcomes, Site, Session, load_site, parse_message

log = logging.getLogger(__name__)

DV_API = "DV-B6-01"  # hl7lite-internal API without an hl7core counterpart
DV_TOKENS = "DV-B6-02"  # tokenizer token lists / HierarchicalMessage attributes

missing_values = {
    int: INT64_MIN,
    float: np.nan,
    (int, float): np.nan,
    np.datetime64: pd.NaT,
    str: "",
    list: [],
    (str, list): "",
    object: "",
}
_OPEN_END = INT64_MIN


def _skip(dv: str, what: str):
    import pytest
    pytest.skip(f"{dv}: {what} (docs/HL7LITE_HL7CORE_DIVERGENCES.md)", allow_module_level=True)


# ---------------------------------------------------------------- profile
_PROFILE: Site | None = None


def set_profile(src) -> Site:
    """The profile every compat call uses (path, JSON text, dict or Site)."""
    global _PROFILE
    _PROFILE = src if isinstance(src, Site) else load_site(src)
    return _PROFILE


def get_profile() -> Site:
    """Set profile, else $HL7CORE_PROFILE, else profiles/sites/emory.profile.json found from cwd upward."""
    global _PROFILE
    if _PROFILE is None:
        env = os.environ.get("HL7CORE_PROFILE")
        if env:
            return set_profile(env)
        for d in (Path.cwd(), *Path.cwd().parents):
            p = d / "profiles" / "sites" / "emory.profile.json"
            if p.is_file():
                return set_profile(p)
        raise FileNotFoundError("hl7core compat: no profile (set_profile() or HL7CORE_PROFILE)")
    return _PROFILE


# ---------------------------------------------------------------- legacy rows
def _s(v):
    return "" if v is None else v


def _f32(v) -> str:
    """float32 -> str round-trip repr; integral values without '.0' ("72", "-4")."""
    if v is None:
        return ""
    s = str(np.float32(v))
    return s[:-2] if s.endswith(".0") else s


def _hl7_type(v):
    v = _s(v)
    return v.split("^") if "^" in v else v


def _t(ns, epoch: bool):
    if epoch:
        return INT64_MIN if ns is None else int(ns)
    return pd.NaT if ns is None or ns == INT64_MIN else np.datetime64(int(ns), "ns")


def _comp(v, n: int) -> str:
    """Component n (1-based) of the first repetition of a whole-field string (default separators); "" if absent."""
    if not v:
        return ""
    parts = v.split("~", 1)[0].split("^")
    return parts[n - 1] if len(parts) >= n else ""


# ISS-144: legacy names rebuilt from the whole-field columns (marker on _Rec.to_row_dicts)
def _alarm_text(value_text) -> str:
    """hl7lite alarm `values[0]`: the whole OBX-5 (hl7core value_text)."""
    return _s(value_text)


def _channel_id(r: dict) -> str:
    """hl7lite channel_id: OBX-4 ':' OBX-21, first repetitions (DV-16)."""
    sub, inst = r.get("obx_subid") or "", r.get("obx_instance_id") or ""
    return sub.split("~", 1)[0] + ":" + inst.split("~", 1)[0]


def _uom(unit) -> str:
    """hl7lite UoM from the whole OBX-6 (the obx_6 recipe rule, DV-44): 1 component c1; more: c2 if non-empty, else c1."""
    if not unit:
        return ""
    parts = unit.split("~", 1)[0].split("^")
    return parts[1] if len(parts) > 1 and parts[1] else parts[0]


# frugal: ISS-520
def build_stays(rows: list) -> list:
    """Stays (hl7lite pat_infos entries) from visit_to_bed row dicts in stored order. Rows are changes: a start (0) or move
    (1) row opens a stay (a move first closes the visit's open stay at its time), a closing row (2 end, 4 inferred end)
    sets `end_t` of the open stay it names (same ids, `start_time_ns`), a merge row (3) renames the open stay's ids
    (`prior_patient_id`, `prior_visit_id`) and opens nothing. An unclosed stay keeps `end_t` open."""
    stays, open_ = [], {}  # open_: (patient_id, visit_id) -> stay entry; the entry keeps the ids of its start row

    def close(key, at, start=None):
        st = open_.get(key)
        if st is not None and (start is None or start == INT64_MIN or st["start_t"] == start):
            st["end_t"] = INT64_MIN if at is None else at
            del open_[key]

    for p in rows:
        ch, key = p["change"], (p["patient_id"], p["visit_id"])
        if ch in (0, 1):
            if ch == 1:
                close(key, p["time_ns"])
            st = {"hospital": _s(p["hospital"]), "bed_unit": _s(p["bed_unit"]), "bed_id": _s(p["bed_id"]),
                  "pid": _s(p["patient_id"]), "visit_id": _s(p["visit_id"]), "first_name": _s(p["given_name"]),
                  "last_name": _s(p["family_name"]), "middle_initial": _s(p["middle_initial"]),
                  "start_t": INT64_MIN if p["time_ns"] is None else p["time_ns"], "end_t": _OPEN_END}
            stays.append(st)
            open_[key] = st
        elif ch in (2, 4):
            close(key, p["time_ns"], p.get("start_time_ns"))
        elif ch == 3:
            old = (p.get("prior_patient_id") or p["patient_id"], p.get("prior_visit_id") or p["visit_id"])
            if old in open_ and old != key:
                open_[key] = open_.pop(old)
    return stays


class _Rec:
    """One parsed message in hl7lite shape (HL7ORUData / HL7ADTData stand-in)."""
    is_adt = False

    def __init__(self, rec, prof: Site, rows=None):
        """rec: a MessageRecords (its batches hold this message only), or None with rows = (kind, control_id,
        visit_to_bed rows, [(bed kind, rows)], adt rows) already split from a multi-message take (read_hl7_file)."""
        self._rec, self._prof = rec, prof
        if rows is None:
            b = rec.batches
            rows = (rec.kind, rec.outcome.control_id, b.visit_to_bed.to_row_dicts("ns"),
                    [(k.kind, k.to_row_dicts("ns")) for k in b.bed.values()], b.adt_events.to_row_dicts("ns"))
        self.kind, self.control_id, self._v2b, beds, self._adt = rows
        own = [r for r in self._v2b if r["source"] in (0, 1)]
        self._own = own[0] if own else {}  # header-first: the message's own PID, never an OBX code
        bed = []
        for kind, krows in beds:
            for r in krows:
                alarm = "value" not in r and "samples" not in r
                r["_kind"], r["_channel"] = kind, r.get("channel") or (_alarm_channel(r.get("obx_id")) if alarm else None)
                bed.append(r)
        bed.sort(key=lambda r: r["seq"])
        self._bed = bed  # frugal: ISS-147  one row per OBX (DV-17), no dedup

    def _common(self, epoch: bool, ser: bool, r: dict) -> dict:
        d = {"msh_time": _t(r["msg_time_ns"], epoch), "profile": _comp(r["msg_profile"], 1),
             "hl7_type": _hl7_type(r["hl7_type"]), "control_id": r["control_id"], "deployment": _s(r["processing_id"]),
             "hospital": _s(r["hospital"]),
             "bed_unit": _s(r["bed_unit"]), "bed_id": _s(r["bed_id"])}
        if not ser:
            o = self._own
            d.update({"pid": _s(o.get("patient_id")), "visit_id": _s(o.get("visit_id")), "first_name": _s(o.get("given_name")),
                      "last_name": _s(o.get("family_name")), "middle_initial": _s(o.get("middle_initial"))})
        return d

    def _rows(self, epoch: bool, ser: bool) -> list:
        if self._adt:
            return [self._common(epoch, ser, r) for r in self._adt[:1]]
        out = []
        for r in self._bed:
            d = self._common(epoch, ser, r)
            wave = r["_kind"] == "waveform"
            if wave:
                vals = [_f32(x) for x in r["samples"] or ()]
                nsamp = len(vals)
                pd_ms = np.nan if r["sample_period_ms"] is None else r["sample_period_ms"]
            elif "value" in r:
                vals, nsamp, pd_ms = [_f32(r["value"])], 1, np.nan
            else:
                vals, nsamp, pd_ms = [_alarm_text(r["value_text"])], 1, np.nan
            d.update({"src": _s(r["src"]), "msg_type": _comp(r["service"], 2), "start_t": _t(r["obr_start_ns"], epoch),
                      "end_t": _t(r["obr_end_ns"], epoch), "channel": _s(r["_channel"]), "channel_id": _channel_id(r),
                      "channel_type": _s(r["channel_type"]),
                      "obx_start_t": _t(r["obx_time_ns"], epoch), "values": vals, "value_type": _s(r["value_type"]),
                      "UoM": _uom(r["unit"]), "ref_range": _s(r["ref_range"]), "pd_samp_ms": pd_ms, "nsamp": nsamp})
            out.append(d)
        return out

    # frugal: ISS-144
    def to_row_dicts(self, time_as_epoch: bool = False) -> list:
        return self._rows(time_as_epoch, False)

    def to_row_json(self, time_as_epoch: bool = False) -> str:
        rows = self._rows(time_as_epoch, True)
        if not time_as_epoch:
            rows = [{k: ("" if v is pd.NaT else str(v)) if isinstance(v, (np.datetime64, type(pd.NaT))) else v
                     for k, v in r.items()} for r in rows]
        return json.dumps(rows) if rows else ""

    def get_pid_loc_mapping(self) -> list:
        return build_stays(self._v2b)


def _alarm_channel(code) -> str:
    """Fallback when the obx_3 recipe gave no channel: hl7lite's alarm channel is the name component of obx_id (OBX-3)."""
    if not code:
        return ""
    parts = code.split("~", 1)[0].split("^")
    return parts[1] if len(parts) > 1 and parts[1] else parts[0]


class HL7ORUData(_Rec):
    pass


class HL7WaveformData(HL7ORUData):
    pass


class HL7ADTData(_Rec):
    is_adt = True


class _Tokens:
    """tokenize_hl7_message result: the raw text only (no token lists, DV-B6-02)."""

    def __init__(self, text: str):
        self.text = text

    def __getattr__(self, n):
        if n.startswith("__"):
            raise AttributeError(n)
        _skip(DV_TOKENS, f"token list access .{n}")

    def __len__(self):
        _skip(DV_TOKENS, "token list len()")

    def __getitem__(self, i):
        _skip(DV_TOKENS, "token list indexing")


def tokenize_hl7_message(text):
    t = text.decode() if isinstance(text, (bytes, bytearray)) else text
    names = [ln[:3] for ln in t.replace("\r\n", "\n").replace("\r", "\n").split("\n") if ln.strip()]
    return _Tokens(t), names


class HierarchicalMessage:
    """Holder of the raw text (DV-B6-02: no segment attributes)."""

    def __init__(self, parsed, names=None):
        self.text = parsed.text if isinstance(parsed, _Tokens) else parsed
        self.names = names

    def __getattr__(self, n):
        if n.startswith("__"):
            raise AttributeError(n)
        _skip(DV_TOKENS, f"HierarchicalMessage.{n}")


def hl7_data_factory(omsg, stream=None) -> _Rec:
    """HierarchicalMessage -> record; ValueError for a rejected, unknown-kind or empty message (as hl7lite)."""
    prof = get_profile()
    rec = parse_message(prof, omsg.text, stream if isinstance(stream, Session) else None)
    if rec.error or rec.kind in ("", "unknown"):
        raise ValueError(f"hl7core {rec.error or 'unknown_kind'}")
    adt_kinds = {k.name for k in prof.kinds() if k.family == "adt"}
    cls = HL7ADTData if rec.kind in adt_kinds else HL7WaveformData if rec.kind == "waveform" else HL7ORUData
    return cls(rec, prof)


def extract_bed_channel_data(msg: _Rec, dirname: str, filename: str, seg_id: int = -1) -> list:  # frugal: ISS-147  seg_id ignored (DV-33)
    out = []
    for d in msg.to_row_dicts(time_as_epoch=True):
        if "first_name" in d:
            d["pat_fn"] = d.pop("first_name")
        if "last_name" in d:
            d["pat_ln"] = d.pop("last_name")
        d.update({"dir": dirname, "file": filename})
        out.append(d)
    return out


def convert_msg_to_json(msg: str) -> str:
    return hl7_data_factory(HierarchicalMessage(msg)).to_row_json(time_as_epoch=True)


# ---------------------------------------------------------------- files
def _chunks(text: str) -> list:
    return text.replace("\r\n", "\n").replace("\r", "\n").split("\n\n")


def _to_epoch_ns(t):
    if t is None or pd.isna(t):
        return None
    if isinstance(t, (int, np.integer)):
        return None if t == _OPEN_END else int(t)
    return int(pd.Timestamp(t).value)


def _epoch_or_missing(t):
    v = _to_epoch_ns(t)
    return INT64_MIN if v is None else v


_PAT_COLS = {"hospital": object, "bed_unit": object, "bed_id": object, "pid": object, "visit_id": object,
             "first_name": object, "last_name": object, "middle_initial": object, "start_t": np.int64, "end_t": np.int64}


def _empty_patients():
    return pd.DataFrame({c: pd.Series(dtype=t) for c, t in _PAT_COLS.items()})


def _epoch_stays(df):
    if df is None:
        return None
    df = df.copy()
    for c in ("start_t", "end_t"):
        if c in df.columns and df[c].dtype != np.int64:
            df[c] = np.array([_epoch_or_missing(v) for v in df[c]], dtype=np.int64)
    return df


# frugal: ISS-138
def read_hl7_file(hl7_file: str, history_fn: str, current_fn: str, verify_message: bool = False, engine: str = None):
    """(data, pat_infos) as hl7lite; one Session (one fold stream) per file. verify_message warns (DV-31)."""
    if verify_message:  # frugal: ISS-147  DV-31
        warnings.warn("verify_message is not supported by hl7core; verification is a later QC step")
    prof = get_profile()
    segment_id = int(hl7_file.split("-")[-1].split(".")[0])
    with open(hl7_file, "r") as f:
        text = f.read()
    s = Session(prof)
    converted, all_v2b = [], []
    adt_kinds = {k.name for k in prof.kinds() if k.family == "adt"}
    msgs = [m for m in _chunks(text) if m.strip()]
    for lo in range(0, len(msgs), _TAKE_EVERY):  # frugal: ISS-138  batch add + one take per chunk, rows split by message
        # frugal: ISS-520  hl7lite reads each message alone: a fresh ADT state per message (a file out of time order would
        # otherwise lose its older messages as stale, ISS-511); the stays still come from the change rows (build_stays)
        ocs = []
        for j, m in enumerate(msgs[lo:lo + _TAKE_EVERY]):
            ocs.append(s.add_list([m], base=lo + j))
            s.reset_adt_state()
        oc = Outcomes(*(sum((list(getattr(o, f)) for o in ocs), []) for f in Outcomes._fields[:5]))
        for j, rows in enumerate(_split_rows(s.take(), oc, lo)):
            if oc.errors[j]:
                log.error(f"in file {hl7_file}, message {lo + j}: hl7core {oc.errors[j]}")
                continue
            cls = HL7ADTData if oc.kinds[j] in adt_kinds else HL7ORUData
            r = cls(None, prof, rows)
            converted.append(r)
            all_v2b.extend(r._v2b)
    pat_infos = build_stays(all_v2b)  # frugal: ISS-520  stays span messages: a closing row sits in a later one

    history_df = pd.read_parquet(history_fn, engine="fastparquet") if os.path.exists(history_fn) else None
    current_df = pd.read_parquet(current_fn, engine="fastparquet") if os.path.exists(current_fn) else None
    history_df, bed_to_pat, next_df = update_patient_info(history_df, current_df, pat_infos)
    history_df.to_parquet(history_fn, engine="fastparquet", compression="snappy", index=False)
    next_df.to_parquet(current_fn, engine="fastparquet", compression="snappy", index=False)

    data = []
    for r in converted:
        if r.is_adt:
            continue
        dd = extract_bed_channel_data(r, os.path.basename(os.path.dirname(hl7_file)), os.path.basename(hl7_file), segment_id)
        if bed_to_pat is not None:
            for d in dd:
                key = (d["hospital"], d["bed_unit"], d["bed_id"])
                start_t = _to_epoch_ns(d["start_t"])
                if start_t is not None and key in bed_to_pat:
                    for p in bed_to_pat[key]:
                        pend = p["end_t"]
                        if p["start_t"] <= start_t and (pend is None or pd.isna(pend) or pend == _OPEN_END or start_t < pend):
                            d["pid"] = p["pid"] if d["pid"] == "" else d["pid"]
                            d["visit_id"] = p["visit_id"] if d["visit_id"] == "" else d["visit_id"]
                            d["pat_fn"] = p["first_name"] if d["pat_fn"] == "" else d["pat_fn"]
                            d["pat_ln"] = p["last_name"] if d["pat_ln"] == "" else d["pat_ln"]
        data.extend(dd)
    return data, pat_infos


_TAKE_EVERY = 512  # read_hl7_file: messages per add_list + take (bounds pending batch memory)


def _split_rows(out, oc, base: int) -> list:
    """Rows of one take over the messages of `oc` (Session.add_list with base) -> per message (kind, control_id, v2b rows,
    [(bed kind, rows)], adt rows), as _Rec(None, prof, rows) wants. Bed/adt rows map by source_offset - base,
    visit_to_bed rows by the per-message counts (they are stored in message order)."""
    n = len(oc.kinds)
    beds = [{} for _ in range(n)]
    for kb in out.bed.values():
        if kb.rows:
            for r in kb.to_row_dicts("ns"):
                beds[r["source_offset"] - base].setdefault(kb.kind, []).append(r)
    adt = [[] for _ in range(n)]
    if out.adt_events.rows:
        for r in out.adt_events.to_row_dicts("ns"):
            adt[r["source_offset"] - base].append(r)
    v2b, at = out.visit_to_bed.to_row_dicts("ns"), 0
    res = []
    for i in range(n):
        k = oc.visit_to_bed[i]
        res.append((oc.kinds[i], oc.control_ids[i], v2b[at:at + k], list(beds[i].items()), adt[i]))
        at += k
    return res


# frugal: REQ-020  stays are int64 epoch ns
def update_patient_info(history, current, patient_ids: list):
    """Pass-through of patient observations (history/current frames, bed -> observations); no first-stay logic (DV-09)."""
    if len(patient_ids) == 0:
        hist = history if history is not None else _empty_patients()
        cur = current if current is not None else _empty_patients()
        return hist, {}, cur.reset_index(drop=True)
    pid_df = _epoch_stays(pd.DataFrame(patient_ids))
    current = _epoch_stays(current)
    history = _epoch_stays(history)
    merged = pd.concat([current, pid_df], ignore_index=True) if (current is not None and not current.empty) else pid_df
    # frugal: ISS-147  pass-through (DV-09): every observation is kept in time order; no first-stay filtering
    current = merged.sort_values("start_t", kind="stable").reset_index(drop=True)
    nxt = current.drop_duplicates(subset=["hospital", "bed_unit", "bed_id"], keep="last").reset_index(drop=True)
    history = pd.concat([history, current], ignore_index=True).sort_values("start_t")
    history = history.drop_duplicates(subset=["hospital", "bed_unit", "bed_id", "pid", "visit_id", "start_t"],
                                      keep="last").reset_index(drop=True)
    current_dict = {}
    for row in current.itertuples():
        current_dict.setdefault((row.hospital, row.bed_unit, row.bed_id), []).append(
            {"pid": row.pid, "visit_id": row.visit_id, "first_name": row.first_name, "last_name": row.last_name,
             "middle_initial": row.middle_initial, "start_t": row.start_t, "end_t": row.end_t})
    return history, current_dict, nxt


# ---------------------------------------------------------------- read_hl7_file_for_segment (raw-text fields)
def _segments(msg: str) -> list:
    return [ln for ln in msg.replace("\r\n", "\n").replace("\r", "\n").split("\n") if ln.strip()]


def _fields(seg: str) -> list:
    f = seg.split("|")
    return ["MSH", "|"] + f[1:] if f[0] == "MSH" else f


def _field(fields: list, n):
    if n is None:
        return "|".join(fields)
    return fields[n] if len(fields) > n else ""


def read_hl7_file_for_segment(hl7_file: str, fields: list = None, verify_message: bool = False) -> list:
    if verify_message:  # frugal: ISS-147  DV-31
        warnings.warn("verify_message is not supported by hl7core; verification is a later QC step")
    target = {}
    for fld in fields:
        tok = fld.split(".")
        target.setdefault(tok[0].upper(), []).append(None if len(tok) == 1 else int(tok[1]))
    data = []
    with open(hl7_file, "r") as f:
        text = f.read()
    for msg in _chunks(text):
        if not msg.strip():
            continue
        segs = [_fields(s) for s in _segments(msg)]
        by = {}
        for s in segs:
            by.setdefault(s[0], []).append(s)
        obrs, cur = [], None
        for s in segs:  # OBX lines hang under the preceding OBR
            if s[0] == "OBR":
                cur = {"obr": s, "obx": []}
                obrs.append(cur)
            elif s[0] == "OBX" and cur is not None:
                cur["obx"].append(s)
        output, msg_out = [], {}
        if "OBR" in target and "OBX" not in target:
            for o in obrs:
                output.append({f"_OBR.{t}": _field(o["obr"], t) for t in target["OBR"]})
        elif "OBR" not in target and "OBX" in target:
            for o in obrs:
                for x in o["obx"]:
                    output.append({f"_OBX.{t}": _field(x, t) for t in target["OBX"]})
        elif "OBR" in target and "OBX" in target:
            for o in obrs:
                ob = {f"_OBR.{t}": _field(o["obr"], t) for t in target["OBR"]}
                output.append(ob)
                for x in o["obx"]:
                    output.append({**ob, **{f"_OBX.{t}": _field(x, t) for t in target["OBX"]}})
        for name, ids in target.items():
            if name in ("OBR", "OBX"):
                continue
            if name == "MSH":
                msg_out = {}
                for t in ids:
                    msg_out[f"{name}.{t}"] = _field(by["MSH"][0], t)
                output.append(msg_out)
            elif name in ("PID", "PV1"):
                if name in by:
                    output.append({f"{name}.{t}": _field(by[name][0], t) for t in ids})
            else:
                for s in by.get(name, ()):
                    output.append({f"{name}.{t}": _field(s, t) for t in ids})
        for out in output:
            data.append("\t".join(f"{k}:{out[k]}" for k in sorted(out)))
    return data


# ---------------------------------------------------------------- emory.fs_utils
def file_sort_key(path: str):
    tail = path.split("-")[-1].split(".")[0]
    return (0, int(tail), path) if tail.isdigit() else (1, 0, path)


def get_file_list(hl7_dir: str, extension: str = ".hl7"):
    files = {}
    for root, _, names in os.walk(hl7_dir):
        if root == hl7_dir:
            bed_id = "all_beds"
        else:
            tokens = os.path.relpath(root, hl7_dir).split(os.sep)
            bed_id = (tokens[0] if len(tokens) == 5 else "_".join(tokens[0:3]) if len(tokens) == 7
                      else "_".join(tokens[1:4]) if len(tokens) == 9 else "all_beds")
        for f in names:
            if f.endswith(extension):
                files.setdefault(bed_id, []).append(os.path.join(root, f))
    for b in files:
        files[b].sort(key=file_sort_key)
    return files


# ---------------------------------------------------------------- io_utils.parquet_io (legacy layouts, no HL7 logic)
object_encoding = {
    "msh_time": "datetime64[ns, UTC]", "msh_send_app": "string", "src": "string", "profile": "string",
    "control_id": "string", "hospital": "string", "bed_unit": "string", "bed_id": "string", "pid": "string",
    "visit_id": "string", "pat_fn": "string", "pat_ln": "string", "msg_type": "string", "channel": "string",
    "channel_id": "string", "channel_type": "string", "start_t": "datetime64[ns, UTC]", "end_t": "datetime64[ns, UTC]",
    "obx_start_t": "datetime64[ns, UTC]", "obx_end_t": "datetime64[ns, UTC]", "values": "object", "value_type": "string",
    "UoM": "string", "ref_range": "string", "pd_samp_ms": "float", "nsamp": "Int64", "seg_id": "Int64", "dir": "string",
    "file": "string",
}


def write_hl7data_parquet(output_dir, file_name, df: pd.DataFrame):
    if df is None or df.empty:
        return
    outfile = os.path.join(output_dir, file_name)
    df = df.copy().reset_index(drop=True)
    df = df.astype({c: t for c, t in object_encoding.items() if c in df.columns}, copy=True, errors="raise")
    if os.path.exists(outfile):
        df.to_parquet(outfile, engine="fastparquet", compression="snappy", append=True)
    else:
        os.makedirs(os.path.dirname(outfile), exist_ok=True)
        df.to_parquet(outfile, engine="fastparquet", compression="snappy", file_scheme="simple")


def _safe_component(x) -> str:
    out = str(x)
    for ch in ("/", "\\", "\x00", os.sep, os.altsep or "/"):
        out = out.replace(ch, "_")
    if out.strip(".") == "":
        out = out.replace(".", "_")
    return out


def hl7_to_parquet_bed(hl7_dir: str, df: pd.DataFrame, i: int = 0):
    if df is None or df.empty:
        return
    for (hosp, unit, bed), g in df.groupby(["hospital", "bed_unit", "bed_id"], dropna=False):
        unit2 = _safe_component(unit).replace(" ", "_").replace("-", "_")
        bed2 = _safe_component(bed).replace(" ", "_").replace("-", "_")
        write_hl7data_parquet(os.path.join(hl7_dir, "stitched"), f"BED_{_safe_component(hosp)}-{unit2}-{bed2}.parquet", g)


def hl7_to_parquet_direct(hl7_dir: str, df: pd.DataFrame, i: int = 0):
    if df is None or df.empty:
        return
    write_hl7data_parquet(os.path.join(hl7_dir, "stitched"), os.path.basename(hl7_dir) + "-" + str(i) + ".parquet", df)


def finalize_parquet(hl7_dir: str):
    return None


def _drop_duplicates(df: pd.DataFrame, cols: list) -> pd.DataFrame:
    key = df[cols].copy()
    for c in cols:
        if key[c].dtype == object and key[c].map(lambda v: isinstance(v, (list, np.ndarray))).any():
            key[c] = key[c].map(lambda v: tuple(v) if isinstance(v, (list, np.ndarray)) else v)
    return df[~key.duplicated()]


def load_direct_parquets(hl7_dir: str, file_start: int, num_files: int):
    files = get_file_list(hl7_dir, extension=".parquet")
    if not files:
        return None
    files = [f for fs in files.values() for f in fs]
    files.sort(key=file_sort_key)
    file_start = min(max(0, file_start), len(files) - 1)
    nfiles = len(files) if (num_files is None) or (num_files < 0) else min(num_files, len(files))
    files = files[file_start:min(file_start + nfiles, len(files))]
    df = pd.concat([pd.read_parquet(f, engine="fastparquet") for f in files], ignore_index=True)
    return _drop_duplicates(df, [c for c in df.columns if c not in ("values", "index")])


def _bed_parquet_batches(files: list, batch_size: int):
    for b in range(0, len(files), batch_size):
        yield load_bed_parquets2(files[b:b + batch_size])


def load_bed_parquets(hl7_dir: str, file_start: int = 0, num_files: int = -1, batch_size: int = 0):
    files = get_file_list(hl7_dir, extension=".parquet")
    if not files:
        return None
    file_start = min(max(0, file_start), len(files) - 1)
    nfiles = len(files) if (num_files is None) or (num_files < 0) else min(num_files, len(files))
    keys = sorted(files.keys())[file_start:min(file_start + nfiles, len(files))]
    flist = [f for k in keys for f in files[k]]
    return load_bed_parquets2(flist) if batch_size <= 0 else _bed_parquet_batches(flist, batch_size)


def load_bed_parquet(filename: str):
    df = pd.read_parquet(filename, engine="fastparquet")
    if df is None:
        return (None, None, None), None
    req = ["hospital", "bed_unit", "bed_id"]
    if not all(c in df.columns for c in req):
        raise ValueError(f"File {filename} is missing one of the required columns: {req}")
    uniq = df[req].drop_duplicates()
    if len(uniq) != 1:
        raise ValueError(f"File {filename} contains multiple hospital/unit/bed combinations.")
    h, u, b = uniq.iloc[0]
    return (h, u, b), df


def load_bed_parquets2(filenames: list):
    dfs = {}
    for f in filenames:
        key, df = load_bed_parquet(f)
        if df is not None:
            dfs.setdefault(key, []).append(df)
    for k in dfs:
        dfs[k] = pd.concat(dfs[k], ignore_index=True)
        dfs[k] = _drop_duplicates(dfs[k], [c for c in dfs[k].columns if c not in ("values", "index")])
    return dfs


# ---------------------------------------------------------------- module shims
_MODULES = {
    "hl7lite": {},
    "hl7lite.hl7_io": ["read_hl7_file", "read_hl7_file_for_segment", "update_patient_info", "convert_msg_to_json",
                       "extract_bed_channel_data"],
    "hl7lite.hl7_ds": ["HierarchicalMessage", "hl7_data_factory", "HL7ORUData", "HL7ADTData", "HL7WaveformData"],
    "hl7lite.hl7_tokenizer": ["tokenize_hl7_message"],
    "hl7lite.hl7_datatypes": ["missing_values"],
    "io_utils": {},
    "io_utils.parquet_io": ["write_hl7data_parquet", "hl7_to_parquet_bed", "hl7_to_parquet_direct", "finalize_parquet",
                            "load_direct_parquets", "load_bed_parquets", "load_bed_parquet", "load_bed_parquets2"],
    "emory": {},
    "emory.fs_utils": ["get_file_list", "file_sort_key"],
}
_ROOTS = ("hl7lite", "io_utils", "emory")


class _SkipLoader(importlib.abc.Loader):
    def create_module(self, spec):
        return None

    def exec_module(self, module):
        _skip(DV_API, f"module {module.__name__} has no hl7core counterpart")


class _Finder(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split(".")[0] in _ROOTS and fullname not in _MODULES:
            return importlib.machinery.ModuleSpec(fullname, _SkipLoader())
        return None


def _make(name: str, attrs) -> types.ModuleType:
    m = types.ModuleType(name)
    g = globals()
    for a in attrs or ():
        setattr(m, a, g[a])
    if name in _ROOTS:
        m.__path__ = []

    def __getattr__(n, _name=name):
        if n.startswith("__") and n != "__version__":
            raise AttributeError(n)
        _skip(DV_API, f"{_name}.{n} has no hl7core counterpart")
    m.__getattr__ = __getattr__
    return m


def install(profile=None) -> None:
    """Register hl7lite / io_utils / emory stand-ins in sys.modules (before any test module imports them)."""
    if profile is not None:
        set_profile(profile)
    for name in _MODULES:
        if name in sys.modules and not getattr(sys.modules[name], "_hl7core_compat", False):
            raise RuntimeError(f"hl7core compat: real {name} already imported")
    for name, attrs in _MODULES.items():
        m = _make(name, attrs)
        m._hl7core_compat = True
        sys.modules[name] = m
        if "." in name:
            setattr(sys.modules[name.rsplit(".", 1)[0]], name.rsplit(".", 1)[1], m)
    if not any(isinstance(f, _Finder) for f in sys.meta_path):
        sys.meta_path.insert(0, _Finder())
