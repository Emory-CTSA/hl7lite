"""hl7core bed-centric binding (ABI 5; ISS-132, REQ-068; docs/HL7CORE_PY.md sections 2-4).

Message in -> typed columnar batches per profile kind (numpy views over hl7core record batches), row dicts only on request.
Kinds come from the profile `dispatch` + `kinds` blocks (any ORU service type, plus ADT); no site literal here. Three
association outputs, never merged: patient_to_bed, bed_to_observation (the bed kinds), patient_to_segment (reserved, empty);
plus message_unrouted / message_error (whole message text; ISS-146) and one Hl7CoreWarning per take()/add_list() (ISS-145).
Times are int64 UTC epoch ns; `KindBatch.column()` gives INT64_MIN for a null timestamp (the validity mask is authoritative).

Threading (REQ-033, docs/DESIGN.md): a Profile is immutable and shared by any number of threads; a Session (message buffer,
resolver, DST fold stream, batches, report) belongs to one thread. Every call holds the GIL (Q27).
"""
from __future__ import annotations

import datetime as _dt
import json
import os
import warnings
from itertools import repeat
from typing import Iterable, NamedTuple

import numpy as np

from . import _core

INT64_MIN = int(np.iinfo(np.int64).min)

# hl7c_type values (schema/generated/hl7core_schema.h)
_T_BOOL, _T_INT8, _T_INT16, _T_INT32, _T_INT64, _T_FLOAT32, _T_FLOAT64 = 0, 1, 2, 3, 4, 5, 6
_T_STRING, _T_BYTES, _T_TS, _T_LIST, _T_EXTRAS, _T_UINT8, _T_UINT16 = 7, 8, 9, 10, 11, 12, 13
TYPE_NAMES = {0: "bool", 1: "int8", 2: "int16", 3: "int32", 4: "int64", 5: "float32", 6: "float64", 7: "string",
              8: "bytes", 9: "timestamp_ns", 10: "list", 11: "extras", 12: "uint8", 13: "uint16"}
EXTRAS_FIELDS = ("segment", "set_id", "field", "repetition", "component", "subcomponent", "raw")
_KIND_NAMES = list(_core.kind_names())
_ERR_NAMES = list(_core.bed_error_names())


class Error(ValueError):
    """hl7core binding error."""


class ProfileError(Error):
    """A profile that does not load or validate (incl. one without a `kinds` block). `.code`, `.path`, `.offset`."""

    def __init__(self, code: str, path: str = "", offset: int = 0, detail: str = ""):
        self.code, self.path, self.offset = code, path, offset
        super().__init__(f"profile rejected: {code}" + (f" at {path}" if path else "") + (f" ({detail})" if detail else ""))


class MessageError(Error):
    """Raised only by parse_message(..., strict=True) for a rejected message. `.code`, `.control_id`."""

    def __init__(self, code: str, control_id: str = ""):
        self.code, self.control_id = code, control_id
        super().__init__(f"message rejected: {code}" + (f" (control_id {control_id})" if control_id else ""))


# frugal: ISS-145
class Hl7CoreWarning(UserWarning):
    """Session.take() / add_list() data warnings: one per call, the counts since the previous warning (ISS-145/146)."""


_REJECTS = ("utf8", "parse", "multiple_msh", "missing_pid")
_WARN_KEYS = ("dropped_no_pid", "pid_conflict", "no_period", "unknown", "errors")


def _warn_counts(r: dict) -> dict:
    e, p = r["errors"], r["patient_to_bed"]
    return {"dropped_no_pid": p.get("dropped_no_pid", 0), "pid_conflict": p.get("pid_conflict", 0),
            "no_period": e.get("no_period", 0), "unknown": e.get("unknown_kind", 0),
            "errors": sum(e.get(k, 0) for k in _REJECTS)}


class KindInfo(NamedTuple):
    name: str
    output: str
    family: str  # bed | adt | patient


class Outcome(NamedTuple):
    kind: str
    error: str | None  # a reject code (utf8, parse, multiple_msh, missing_pid), else None
    rows: int          # bed and adt_event rows stored (patient_to_bed observations not included)
    control_id: str


class Outcomes(NamedTuple):
    """Session.add_list result: per-message lists, message order. patient_to_bed = its patient_to_bed rows stored."""
    kinds: list
    errors: list           # reject code or None
    rows: list             # bed and adt_event rows stored
    patient_to_bed: list
    control_ids: list

    def outcome(self, i: int) -> Outcome:
        return Outcome(self.kinds[i], self.errors[i], self.rows[i], self.control_ids[i])


# frugal: ISS-157
class ScanCounts(NamedTuple):
    """scan / scan_buffer result, aggregated over the call. A message that does not parse counts in errors only.
    values = 1 + the '~' and '^' bytes of each non-empty OBX-5; extract only: numbers = OBX-5 numbers decoded (OBX-2 NM/NA,
    float32), sink = their sum plus the repetition sizes of other OBX-5 and the field sizes of PID/PV1/OBR (0 for tokenize)."""
    messages: int
    errors: int
    segments: int
    obx: int
    values: int
    numbers: int
    sink: float


# frugal: ISS-157
def scan(messages, mode: str = "tokenize") -> ScanCounts:
    """Parse-only pass over a sequence of messages (str or bytes) in one C++ loop: no rows, no session, no per-message
    Python object. mode: tokenize | extract."""
    if not isinstance(messages, (list, tuple)):
        messages = list(messages)
    return ScanCounts(*_core.scan(messages, mode))


# frugal: ISS-157
def scan_buffer(buf, mode: str = "tokenize", *, split: str = "auto") -> ScanCounts:
    """scan() over a whole-file buffer (str or bytes) split in C++ like Session.add_buffer (auto | blank | mllp | msh)."""
    return ScanCounts(*_core.scan_buffer(buf, mode, split))


class Report(dict):
    """Cumulative counters until Session.reset_report(): messages, rows[kind], errors[code], time[err], numbers{rounded,
    too_wide, bad, empty}, patient_to_bed{obs, null_pid, null_time, dropped_no_pid, pid_conflict}. Attribute access
    mirrors the keys. patient_to_bed (ISS-145, DV-12): an observation whose own source (PID-3, or the OBX vendor mrn code)
    gives no patient id is not stored, counted dropped_no_pid (bed rows are kept; null_pid stays 0); a PID-3 id and an OBX
    mrn that are both present and differ count pid_conflict (both observations kept, DV-11)."""

    def __getattr__(self, k):
        try:
            return self[k]
        except KeyError:
            raise AttributeError(k) from None


# frugal: ISS-132
class Profile:
    """Immutable, shareable profile (hl7core.load_profile)."""

    def __init__(self, raw, json_text: str):
        self._raw = raw
        self.json = json_text

    @property
    def name(self) -> str:
        return self._raw.name

    @property
    def zone(self) -> str:
        return self._raw.zone

    def kinds(self) -> list[KindInfo]:
        return [KindInfo(n, o, f) for n, o, f, _ in self._raw.kinds()]

    def _schema_kinds(self) -> dict[str, str]:
        return {n: _KIND_NAMES[k] for n, _, _, k in self._raw.kinds() if k >= 0}

    def __repr__(self):
        return f"Profile({self.name!r}, zone={self.zone!r})"


# frugal: ISS-132
def load_profile(src) -> Profile:
    """str path, PathLike, JSON text, bytes or dict -> Profile. Raises ProfileError."""
    if isinstance(src, dict):
        text = json.dumps(src)
    elif isinstance(src, (bytes, bytearray)):
        text = bytes(src).decode("utf-8")
    elif isinstance(src, os.PathLike) or (isinstance(src, str) and not src.lstrip().startswith("{")):
        try:
            with open(os.fspath(src), encoding="utf-8") as f:
                text = f.read()
        except OSError as e:
            raise ProfileError("io", os.fspath(src), detail=e.strerror or "") from None
    elif isinstance(src, str):
        text = src
    else:
        raise TypeError("load_profile: path, JSON text or dict expected")
    raw, code, path, offset = _core.profile_load(text)
    if raw is None:
        raise ProfileError(code, path, offset)
    return Profile(raw, text)


def _unpack(bits: np.ndarray, n: int) -> np.ndarray:
    return np.unpackbits(bits, bitorder="little")[:n].astype(bool) if n else np.zeros(0, bool)


def _objects(items: list) -> np.ndarray:
    out = np.empty(len(items), dtype=object)
    out[:] = items
    return out


# frugal: ISS-132
# frugal: REQ-068
class KindBatch:
    """One batch of a kind (docs/HL7CORE_PY.md section 2, Batch). `.raw` is the underlying hl7core.Batch (ABI view)."""

    def __init__(self, raw, kind: str, schema_kind: str, _info=None):
        self.raw, self.kind, self.schema_kind = raw, kind, schema_kind
        self._info = raw.column_infos() if _info is None else _info  # Session.take caches it per kind (ISS-138)
        self._idx = {d["name"]: c for c, d in enumerate(self._info)}

    @property
    def rows(self) -> int:
        return self.raw.rows

    def __len__(self):
        return self.rows

    @property
    def columns(self) -> list[str]:
        return [d["name"] for d in self._info]

    @property
    def schema(self) -> list[tuple[str, str, bool]]:
        return [(d["name"], TYPE_NAMES[d["type"]], d["nullable"]) for d in self._info]

    def _col(self, name: str) -> int:
        try:
            return self._idx[name]
        except KeyError:
            raise KeyError(f"{self.schema_kind} has no column {name!r}") from None

    def type(self, name: str) -> str:
        return TYPE_NAMES[self._info[self._col(name)]["type"]]

    def validity(self, name: str) -> np.ndarray:
        c = self._col(name)
        if not self._info[c]["nullable"]:
            return np.ones(self.rows, bool)
        return _unpack(self.raw.validity(c), self.rows)

    def column(self, name: str) -> np.ndarray:
        """Fixed-width columns: a read-only zero-copy view (bool as bool copy); timestamps int64 ns with INT64_MIN where
        null (a copy only when a null is present); strings: object array (strings()); lists: use list_column()."""
        c = self._col(name)
        t = self._info[c]["type"]
        if t in (_T_STRING, _T_BYTES):
            return self.strings(name)
        if t in (_T_LIST, _T_EXTRAS):
            raise TypeError(f"{name} is a {TYPE_NAMES[t]} column: use list_column() / extras()")
        a = self.raw.data(c)
        if t == _T_BOOL:
            return a.astype(bool)
        if t == _T_TS and self._info[c]["nullable"]:
            v = self.validity(name)
            if not v.all():
                a = a.copy()
                a[~v] = INT64_MIN
                a.flags.writeable = False
        return a

    def strings(self, name: str) -> np.ndarray:
        c = self._col(name)
        t = self._info[c]["type"]
        if t not in (_T_STRING, _T_BYTES):
            raise TypeError(f"{name} is not a string column")
        return _objects(self.raw.strings(c))

    def list_column(self, name: str) -> tuple[np.ndarray, np.ndarray]:
        """(offsets, values): row i is values[offsets[i]:offsets[i + 1]] (zero-copy views)."""
        c = self._col(name)
        if self._info[c]["type"] != _T_LIST:
            raise TypeError(f"{name} is not a list column")
        return self.raw.offsets(c), self.raw.data(c, 0)

    def extras(self, name: str = "extras") -> list[list[tuple]]:
        """Per row, the extras entries (segment, set_id, field, repetition, component, subcomponent, raw)."""
        c = self._col(name)
        if self.rows == 0:
            return []
        off = self.raw.offsets(c).tolist()
        kids = []
        for k in range(7):
            ty = self.raw.column_info(c, k)["type"]
            kids.append(self.raw.strings(c, k, True) if ty in (_T_STRING, _T_BYTES) else self.raw.data(c, k).tolist())
        ent = list(zip(*kids))  # frugal: ISS-138  one tuple per entry, then sliced per row
        return [ent[off[i]:off[i + 1]] for i in range(self.rows)]

    def to_columns(self, time: str = "ns") -> dict[str, np.ndarray]:
        """name -> numpy array: fixed-width as column() (timestamps per `time`: ns int64 with INT64_MIN null, datetime64
        with NaT, iso -> object strings or None), strings object (None null), lists/extras object arrays of lists."""
        out = {}
        for c, d in enumerate(self._info):
            n, t = d["name"], d["type"]
            if t == _T_LIST:
                off, vals = self.list_column(n)
                v = self.validity(n)
                a = np.empty(self.rows, dtype=object)
                for i in range(self.rows):
                    a[i] = vals[off[i]:off[i + 1]].tolist() if v[i] else None
                out[n] = a
            elif t == _T_EXTRAS:
                a = np.empty(self.rows, dtype=object)
                for i, e in enumerate(self.extras(n)):
                    a[i] = e
                out[n] = a
            elif t == _T_TS:
                out[n] = _time_out(self.column(n), time)
            else:
                out[n] = self.column(n)
        return out

    def to_row_dicts(self, time: str = "ns", lists: str = "list") -> list[dict]:
        """One dict per row, None for null; timestamps per `time` ("ns" int, "datetime64", "iso" UTC); list columns
        (waveform samples) per `lists`: "list" (Python floats) or "numpy" (a read-only zero-copy view per row)."""
        if time not in ("ns", "datetime64", "iso"):
            raise ValueError("time: ns | datetime64 | iso")
        if lists not in ("list", "numpy"):
            raise ValueError("lists: list | numpy")
        n = self.rows
        if n == 0:
            return []
        # frugal: ISS-138  column-wise Python lists (C++ string decode, tolist), then one zip: no per-cell numpy access
        names, cols = [], []
        for c, d in enumerate(self._info):
            name, t = d["name"], d["type"]
            if t in (_T_STRING, _T_BYTES):
                vals = self.raw.strings(c)  # None where null already
            elif t == _T_LIST:
                off, data = self.raw.offsets(c).tolist(), self.raw.data(c, 0)
                if lists == "list":
                    data = data.tolist()
                vals = [data[off[i]:off[i + 1]] for i in range(n)]
            elif t == _T_EXTRAS:
                vals = self.extras(name)
            elif t == _T_BOOL:
                vals = self.raw.data(c).astype(bool).tolist()
            elif t == _T_TS and time != "ns":
                vals = list(_time_out(self.column(name), time))
            else:
                vals = self.raw.data(c).tolist()
            if d["nullable"] and t not in (_T_STRING, _T_BYTES):
                for i in np.flatnonzero(~self.validity(name)).tolist():
                    vals[i] = None
            names.append(name)
            cols.append(vals)
        return list(map(dict, map(zip, repeat(names), zip(*cols))))

    # frugal: ISS-156
    def to_arrow(self, copy: bool = False):
        """pyarrow.Table. Default: zero-copy over the batch's validity/offset/data buffers (large_string/large_binary/
        large_list types; bool is bit-packed, a small copy; extras falls back to a Python copy). The arrays keep the
        batch alive, so they survive the next take(). copy=True: the old copying path (string/binary/list_ types)."""
        if copy:
            return self._to_arrow_copy()
        import pyarrow as pa
        n, arrays, names = self.rows, [], []
        raw = self.raw
        for c, d in enumerate(self._info):
            t = d["type"]
            vb = pa.py_buffer(raw.validity(c)) if d["nullable"] else None
            if t in (_T_STRING, _T_BYTES):
                a = pa.Array.from_buffers(pa.large_string() if t == _T_STRING else pa.large_binary(), n,
                                          [vb, pa.py_buffer(raw.offsets(c)), pa.py_buffer(raw.data(c))])
            elif t == _T_TS:
                a = pa.Array.from_buffers(pa.timestamp("ns", tz="UTC"), n, [vb, pa.py_buffer(raw.data(c))])
            elif t == _T_LIST:
                off, v = self.list_column(d["name"])
                child = pa.Array.from_buffers(pa.from_numpy_dtype(v.dtype), len(v), [None, pa.py_buffer(v)])
                a = pa.Array.from_buffers(pa.large_list(child.type), n, [vb, pa.py_buffer(off)], children=[child])
            elif t == _T_EXTRAS:
                a = self._arrow_extras(d["name"])
            elif t == _T_BOOL:
                x = np.packbits(raw.data(c).astype(bool), bitorder="little")
                a = pa.Array.from_buffers(pa.bool_(), n, [vb, pa.py_buffer(x)])
            else:
                x = raw.data(c)
                a = pa.Array.from_buffers(pa.from_numpy_dtype(x.dtype), n, [vb, pa.py_buffer(x)])
            arrays.append(a)
            names.append(d["name"])
        return pa.Table.from_arrays(arrays, names=names)

    def _arrow_extras(self, n):
        import pyarrow as pa
        st = pa.struct([(f, pa.string() if f in ("segment", "raw") else pa.int32()) for f in EXTRAS_FIELDS])
        return pa.array([[dict(zip(EXTRAS_FIELDS, e)) for e in row] for row in self.extras(n)], type=pa.list_(st))

    def _to_arrow_copy(self):
        import pyarrow as pa
        arrays, names = [], []
        for d in self._info:
            n, t = d["name"], d["type"]
            mask = ~self.validity(n) if d["nullable"] else None
            if t in (_T_STRING, _T_BYTES):
                arr = pa.array(self.strings(n), type=pa.string() if t == _T_STRING else pa.binary())
            elif t == _T_TS:
                arr = pa.array(self.raw.data(self._col(n)), type=pa.timestamp("ns", tz="UTC"), mask=mask)
            elif t == _T_LIST:
                off, vals = self.list_column(n)
                arr = pa.LargeListArray.from_arrays(pa.array(off, pa.int64()), pa.array(vals),
                                                    mask=pa.array(mask) if mask is not None and mask.any() else None)
            elif t == _T_EXTRAS:
                st = pa.struct([(f, pa.string() if f in ("segment", "raw") else pa.int32()) for f in EXTRAS_FIELDS])
                arr = pa.array([[dict(zip(EXTRAS_FIELDS, e)) for e in row] for row in self.extras(n)], type=pa.list_(st))
            elif t == _T_BOOL:
                arr = pa.array(self.column(n), type=pa.bool_(), mask=mask)
            else:
                arr = pa.array(self.column(n), mask=mask)
            arrays.append(arr)
            names.append(n)
        return pa.Table.from_arrays(arrays, names=names)

    def to_pandas(self):
        try:
            return self.to_arrow().to_pandas()
        except ImportError:
            import pandas as pd
            return pd.DataFrame(self.to_columns())

    def __repr__(self):
        return f"KindBatch({self.kind!r}, {self.schema_kind}, rows={self.rows})"


def _time_out(ns: np.ndarray, time: str):
    if time == "ns":
        return ns
    if time == "datetime64":
        a = ns.astype("datetime64[ns]")
        a[ns == INT64_MIN] = np.datetime64("NaT")
        return a
    if time == "iso":
        return format_time(ns, None, style="iso", zone="utc")
    raise ValueError("time: ns | datetime64 | iso")


class Outputs:
    """The batches of Session.take(): bed (= bed_to_observation, by profile kind name), adt_events, patient_to_bed,
    message_unrouted (a message with an unknown dispatch: code unknown_kind, ISS-146), message_error (a rejected message:
    utf8, parse, multiple_msh, missing_pid), patient_to_segment (reserved: always {}); `profile` = the name of the profile
    that parsed them (batch metadata, no longer a per-row column: ISS-144)."""

    # frugal: ISS-144
    # frugal: ISS-146
    def __init__(self, bed: dict, adt_events: KindBatch, patient_to_bed: KindBatch, profile: str | None = None,
                 message_unrouted: KindBatch | None = None, message_error: KindBatch | None = None):
        self.profile = profile
        self.bed = bed
        self.bed_to_observation = bed  # the same objects, no copy (section 3.8)
        self.adt_events = adt_events
        self.patient_to_bed = patient_to_bed
        self.message_unrouted = message_unrouted
        self.message_error = message_error
        self.patient_to_segment: dict = {}

    # frugal: ISS-156
    def to_arrow(self, copy: bool = False) -> dict:
        """kind name -> pyarrow.Table for every bed kind, adt_events, patient_to_bed, message_unrouted, message_error
        (zero-copy by default; see KindBatch.to_arrow)."""
        bs = {**self.bed, "adt_events": self.adt_events, "patient_to_bed": self.patient_to_bed}
        for n in ("message_unrouted", "message_error"):
            if getattr(self, n) is not None:
                bs[n] = getattr(self, n)
        return {k: b.to_arrow(copy=copy) for k, b in bs.items()}

    def __repr__(self):
        b = ", ".join(f"{k}={v.rows}" for k, v in self.bed.items())
        m = "".join(f", {n}={x.rows}" for n, x in (("message_unrouted", self.message_unrouted),
                                                   ("message_error", self.message_error)) if x is not None)
        return f"Outputs(bed[{b}], adt_events={self.adt_events.rows}, patient_to_bed={self.patient_to_bed.rows}{m})"


# frugal: ISS-132
# frugal: REQ-068
# frugal: REQ-033
class Session:
    """Per-thread (per-stream) builder: add messages, take() batches. Not thread-safe; share the Profile instead."""

    def __init__(self, prof: Profile, *, kinds=None, patient_to_bed: bool = True, adt: bool = True):
        if not isinstance(prof, Profile):
            raise TypeError("Session: a hl7core Profile expected (load_profile)")
        self.profile = prof
        try:
            self._s = _core.Session(prof._raw, None if kinds is None else list(kinds), patient_to_bed, adt)
        except ValueError as e:
            raise Error(str(e)) from None
        self._schema = prof._schema_kinds()
        self._adt_kind = next((k.name for k in prof.kinds() if k.family == "adt"), "adt")
        self._names = self._infos = None
        self._warned = dict.fromkeys(_WARN_KEYS, 0)  # counts already warned about (ISS-145)

    def _warn(self, where: str):
        """One Hl7CoreWarning with the nonzero counts since the previous one (dropped_no_pid, pid_conflict, no_period,
        unknown = unknown_kind dispatches, errors = rejected messages)."""
        cur = _warn_counts(self._s.report())
        d = {k: cur[k] - self._warned[k] for k in _WARN_KEYS}
        self._warned = cur
        if any(d.values()):
            warnings.warn(f"hl7core {where}: " + ", ".join(f"{k}={v}" for k, v in d.items() if v), Hl7CoreWarning,
                          stacklevel=3)

    @property
    def bed_kinds(self) -> list[str]:
        return list(self._s.bed_kinds())

    def add(self, message, source_offset: int = 0) -> Outcome:
        kind, err, rows, cid = self._s.add(message, source_offset)
        return Outcome(kind, _ERR_NAMES[err] if err else None, rows, cid)

    def add_many(self, messages: Iterable) -> Report:
        for m in messages:
            self._s.add(m, 0)
        return self.report()

    # frugal: ISS-138
    def add_list(self, messages, source_offsets=None, *, base: int = 0) -> "Outcomes":
        """Add a sequence of messages in one C++ loop (no per-message Python call). source_offset per message:
        `source_offsets[i]`, else base + i (so taken rows map back to their message). -> Outcomes (per-message lists).
        Warns (Hl7CoreWarning) once with the problem counts since the previous warning."""
        if not isinstance(messages, (list, tuple)):
            messages = list(messages)
        k, e, r, p, c = self._s.add_list(messages, source_offsets, base)
        self._warn("add_list")
        return Outcomes(k, [_ERR_NAMES[x] if x else None for x in e], r, p, c)

    def add_buffer(self, buf, *, split: str = "auto") -> Report:
        """Whole-file text (str or bytes) split in C++: auto | blank | mllp | msh. source_offset = byte offset."""
        self._s.add_buffer(buf, split)
        return self.report()

    def reset_stream(self):
        """A new DST fold-resolution stream (a new file); a Session starts with none."""
        self._s.reset_stream()

    # frugal: ISS-145
    # frugal: ISS-146
    def take(self) -> Outputs:
        """The batches so far (the session starts new ones). Warns (Hl7CoreWarning) once with the problem counts since
        the previous warning."""
        raws = self._s.take()
        if self._infos is None:  # frugal: ISS-138  a kind's batch schema is fixed for the session: read it once
            self._names = self.bed_kinds
            self._infos = [r.column_infos() for r in raws]
        names, inf = self._names, self._infos
        bed = {n: KindBatch(r, n, self._schema[n], i) for n, r, i in zip(names, raws, inf)}
        out = Outputs(bed, KindBatch(raws[-4], self._adt_kind, "patient_adt_event", inf[-4]),
                      KindBatch(raws[-3], "patient_to_bed", "patient_to_bed", inf[-3]), self.profile.name,
                      KindBatch(raws[-2], "message_unrouted", "message_unrouted", inf[-2]),  # frugal: ISS-146
                      KindBatch(raws[-1], "message_error", "message_error", inf[-1]))
        self._warn("take")
        return out

    # frugal: ISS-156
    def take_arrow(self, copy: bool = False) -> dict:
        """take() then Outputs.to_arrow(): kind -> pyarrow.Table."""
        return self.take().to_arrow(copy=copy)

    def report(self) -> Report:
        return Report(self._s.report())

    def reset_report(self):
        self._s.reset_report()
        self._warned = dict.fromkeys(_WARN_KEYS, 0)


class MessageRecords:
    """One message's records (parse_message): kind, error, batches (Outputs)."""

    def __init__(self, outcome: Outcome, batches: Outputs):
        self.outcome = outcome
        self.kind, self.error, self.batches = outcome.kind, outcome.error, batches

    def to_row_dicts(self, time: str = "ns") -> list[dict]:
        """Bed rows (profile kind order), then adt_event rows; each dict has `kind` (the profile kind name) first."""
        rows = []
        for b in list(self.batches.bed.values()) + [self.batches.adt_events]:
            rows += [{"kind": b.kind, **r} for r in b.to_row_dicts(time)]
        return rows

    def patient_to_bed(self, time: str = "ns") -> list[dict]:
        return self.batches.patient_to_bed.to_row_dicts(time)


# frugal: ISS-132
def parse_message(prof: Profile, text, stream: Session | None = None, *, strict: bool = False) -> MessageRecords:
    """One-message convenience on a throwaway Session, or on `stream` (its fold stream; its pending batches are taken)."""
    s = stream if stream is not None else Session(prof)
    o = s.add(text)
    rec = MessageRecords(o, s.take())
    if strict and o.error:
        raise MessageError(o.error, o.control_id)
    return rec


def _fmt_one(ns: int, tz, style: str) -> str | None:
    if ns == INT64_MIN:
        return None
    sec, frac = divmod(int(ns), 1_000_000_000)
    d = _dt.datetime.fromtimestamp(sec, tz)
    f = f".{frac:09d}".rstrip("0") if frac else ""
    off = d.utcoffset() or _dt.timedelta(0)
    m = int(off.total_seconds() // 60)
    sign, m = ("-" if m < 0 else "+"), abs(m)
    if style == "hl7":
        return f"{d:%Y%m%d%H%M%S}{f}{sign}{m // 60:02d}{m % 60:02d}"
    tail = "Z" if tz is _dt.timezone.utc else f"{sign}{m // 60:02d}:{m % 60:02d}"
    return f"{d:%Y-%m-%dT%H:%M:%S}{f}{tail}"


# frugal: ISS-132
def format_time(ns, prof: Profile | None = None, style: str = "iso", zone: str = "profile"):
    """Epoch ns (int or array; INT64_MIN = null -> None) -> strings: style iso | hl7, zone profile | utc."""
    if style not in ("iso", "hl7") or zone not in ("profile", "utc"):
        raise ValueError("style: iso | hl7; zone: profile | utc")
    tz = _dt.timezone.utc
    if zone == "profile" and prof is not None and prof.zone:
        from zoneinfo import ZoneInfo
        tz = ZoneInfo(prof.zone)
    if np.ndim(ns) == 0:
        return _fmt_one(int(ns), tz, style)
    a = np.asarray(ns, dtype=np.int64)
    out = np.empty(a.shape, dtype=object)
    for i, v in enumerate(a.ravel()):
        out.flat[i] = _fmt_one(int(v), tz, style)
    return out
