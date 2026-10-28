"""hl7core-backed extraction entry points, with the pure-Python path kept as an oracle.

Engine switch: env HL7LITE_ENGINE = auto (default: hl7core when importable, else python) | hl7core | python.
Scope: OBX.5 numeric (NM) values per OBX row (extract_obx_numbers), and the legacy rows of HL7*Data.to_row_dicts
(CoreRows: kind routing, header/bed/patient columns, OBR/OBX row assembly; ISS-107, .frugal/plans/iss107-design.md).
"""
import os
from importlib import resources
import re
from pathlib import Path

import numpy as np
import pandas as pd

from hl7lite.hl7_datatypes import DataType, convert_field
from hl7lite.hl7_tokenizer import MSH_2, _field_to_repetitions, tokenize_hl7_message
from hl7lite.hl7_waveform import channel_to_type

try:
    import hl7core
except ImportError:  # pragma: no cover
    hl7core = None

ENV_VAR = "HL7LITE_ENGINE"
_SPLIT = re.compile(r"(?=MSH\|)")


def selected_engine(engine: str = None) -> str:
    """Resolve 'hl7core' or 'python' from the argument or HL7LITE_ENGINE (default auto)."""
    choice = (engine or os.environ.get(ENV_VAR, "auto")).lower()
    if choice not in ("auto", "hl7core", "python"):
        raise ValueError(f"{ENV_VAR} must be auto|hl7core|python, got {choice!r}")
    if choice == "hl7core" and hl7core is None:
        raise ImportError("hl7core is not importable; install the bindings or use engine='python'")
    if choice == "auto":
        return "hl7core" if hl7core is not None else "python"
    return choice


def split_messages(text: str) -> list:
    """Messages of a file's text (any line ending), each with segments joined by \\r."""
    text = text.replace("\r\n", "\n").replace("\n", "\r")
    return [m for m in _SPLIT.split(text) if m.strip()]


def extract_obx_numbers_python(message: str) -> list:
    """Oracle: one entry per OBX row, float32 of OBX.5 when OBX.2 is NM and the value parses, else None."""
    segs, _ = tokenize_hl7_message(message.replace("\r", "\n"))
    out = []
    for seg in segs:
        if seg[0] != "OBX":
            continue
        vtype = seg[2] if len(seg) > 2 else ""
        val = seg[5] if len(seg) > 5 else ""
        v = None
        if vtype == "NM" and isinstance(val, str) and val != "":
            try:
                v = float(np.float32(float(val)))
            except ValueError:
                v = None
        out.append(v)
    return out


def extract_obx_numbers_core(message: str) -> list:
    """hl7core path: same output as extract_obx_numbers_python, via Extractor.store_rows."""
    if "\rOBX|" not in message:  # store_rows emits one row when no row segment exists (EXTRACT_WIRING.md); the oracle has none
        return []
    b = hl7core.new_batch([("value", "float32", True), ("ex", "extras")])
    e = hl7core.Extractor()
    e.bind("OBX", 5, 0)
    e.set_extras(1)
    e.store_rows(b, message.encode(), "OBX")
    n = b.rows
    vals = b.data(0).view("float32")
    valid = b.validity(0)
    return [float(vals[i]) if (valid[i >> 3] >> (i & 7)) & 1 else None for i in range(n)]


# frugal: REQ-068
def extract_obx_numbers(message: str, engine: str = None) -> list:
    """Public entry point; engine per selected_engine()."""
    if selected_engine(engine) == "hl7core":
        return extract_obx_numbers_core(message)
    return extract_obx_numbers_python(message)


# ---- legacy rows (ISS-107, REQ-068) ----
PROFILE_ENV = "HL7LITE_PROFILE"
SIGNAL_TYPES = ("MDC_OBS_WAVE_CTS", "monitoring of patient", "MDC_EVT_ALARM")  # hl7_ds.Signal
SAMPLE_PERIOD_MARKER = "TIME_PD_SAMP"  # hl7_ds.HL7WaveformData._extract_from_signal
_DEFAULT_PROFILE = Path(__file__).resolve().parents[1] / "profiles" / "site" / "emory.profile.json"


# frugal: REQ-068
def profile_json() -> str:
    """The compiled site profile: env HL7LITE_PROFILE, else the packaged hl7lite/data copy, else the repo checkout's."""
    env = os.environ.get(PROFILE_ENV)
    if env:
        return Path(env).read_text()
    packaged = resources.files("hl7lite").joinpath("data", "emory.profile.json")
    if packaged.is_file():
        return packaged.read_text()
    return _DEFAULT_PROFILE.read_text()


def _shape(raw: str):
    """The legacy tokenizer's value for one field (hl7_tokenizer._segment_to_fields, default separators)."""
    if raw == MSH_2:
        return raw
    if "~" in raw or "&" in raw:
        return _field_to_repetitions(raw)
    return raw.split("^") if "^" in raw else raw


def _strings(b, c, child=-1):
    arena = bytes(b.data(c, child))
    o = b.offsets(c, child).tolist()
    if arena.isascii():  # one decode, then byte offsets == character offsets
        s = arena.decode()
        return [s[o[i]:o[i + 1]] for i in range(len(o) - 1)]
    return [arena[o[i]:o[i + 1]].decode() for i in range(len(o) - 1)]


def _batch_rows(b) -> list:
    """Row dicts of one legacy batch, with the legacy Python types (np.datetime64 / NaT, '' / NaN, str or list)."""
    n = b.rows
    cols = {}
    for c in range(b.column_count):
        info = b.column_info(c)
        name, t = info["name"], info["type"]
        if t == 7:  # string
            vals = _strings(b, c)
        elif t == 10:  # list<string>
            o = b.offsets(c).tolist()
            flat = _strings(b, c, 0)
            vals = [flat[o[i]:o[i + 1]] for i in range(n)]
        elif t == 9:  # timestamp_ns
            vals = [np.datetime64(int(v), "ns") for v in b.data(c)]
        else:
            vals = [int(v) for v in b.data(c)]
        if info["nullable"]:
            bits = np.unpackbits(np.asarray(b.validity(c)), bitorder="little")
            null = pd.NaT if t == 9 else (np.nan if name == "pd_samp_ms" else None)
            vals = [v if bits[i] else null for i, v in enumerate(vals)]
        cols[name] = vals
    rows = []
    for i in range(n):
        r = {k: v[i] for k, v in cols.items() if k not in ("values_nested", "source")}
        if "hl7_type" in r:
            r["hl7_type"] = convert_field(_shape(r["hl7_type"]), DataType.STR_OR_LIST, as_string=True)
        if cols.get("values_nested") and cols["values_nested"][i]:
            v = _shape(r["values"][0])
            r["values"] = v if type(v) is list else [v]
        if cols.get("source") and cols["source"][i]:  # pat_infos entry from OBX-5 texts (get_with_default ANY)
            for k in ("pid", "visit_id", "first_name", "last_name"):
                if r[k]:
                    r[k] = convert_field(_shape(r[k]), DataType.ANY, as_string=True)
        rows.append(r)
    return rows


# frugal: REQ-068
class CoreRows:
    """hl7core legacy rows: extract(messages) -> [(kind, error, rows, pat_infos)] per message, rows as
    HL7*Data.to_row_dicts() and pat_infos as get_pid_loc_mapping(); error is None or the reason (no rows then)."""

    KINDS = ("adt", "vitals", "alarm", "waveform")

    def __init__(self, profile: str = None):
        r = hl7core.Rows(profile if profile is not None else profile_json())
        for t in SIGNAL_TYPES:
            r.option("signal_type", t)
        for k, v in channel_to_type.items():
            r.option("channel_type", k, v)
        r.option("sample_period_marker", SAMPLE_PERIOD_MARKER)
        self._r = r

    def extract(self, messages) -> list:
        batches = self._r.new_batches()
        res = []
        for m in messages:
            kind, err, n = self._r.extract(batches, m)
            res.append((kind, err, n))
        rows = [_batch_rows(b) for b in batches]
        pats = rows[-1]
        at = [0] * len(batches)
        out = []
        for kind, err, n in res:
            if err:
                out.append((self.KINDS[kind] if kind >= 0 else None, hl7core.Rows.error_name(err), [], []))
                continue
            np_ = 2 if self.KINDS[kind] == "vitals" else 1
            out.append((self.KINDS[kind], None, rows[kind][at[kind]:at[kind] + n], pats[at[-1]:at[-1] + np_]))
            at[kind] += n
            at[-1] += np_
        return out
