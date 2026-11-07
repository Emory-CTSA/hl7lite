"""ISS-219 (R23) prototype: cffi ABI-mode glue over libhl7core_c.so (CON-011), no compiler at install time.

Same work per call as the pybind11 _core Session: add -> (kind, error, rows, control_id); add_list -> 5 lists with
the per-message report read for the patient_to_bed delta; take -> zero-copy numpy views; report -> dict.
Declarations are copied from core/include/hl7core/hl7core_c.h (HL7C_API stripped); only what the Session needs.
"""

from __future__ import annotations

import os

import numpy as np
from cffi import FFI

ffi = FFI()
ffi.cdef(
    """
typedef struct hl7c_status { int32_t code; int64_t position; } hl7c_status;
typedef struct hl7c_batch hl7c_batch;
typedef struct hl7c_span { const void* ptr; int64_t len; int32_t elem_size; } hl7c_span;
typedef struct hl7c_column_desc {
  const char* name; int32_t type; int32_t elem_type; int32_t nullable; int32_t is_list; int32_t child_count;
  int32_t elem_width;
} hl7c_column_desc;
void hl7c_batch_free(hl7c_batch* b);
int64_t hl7c_batch_rows(const hl7c_batch* b);
int32_t hl7c_batch_column_count(const hl7c_batch* b);
hl7c_status hl7c_column_info(const hl7c_batch* b, int32_t col, int32_t child, hl7c_column_desc* out);
hl7c_status hl7c_column_validity(const hl7c_batch* b, int32_t col, hl7c_span* out);
hl7c_status hl7c_column_data(const hl7c_batch* b, int32_t col, int32_t child, hl7c_span* out);
hl7c_status hl7c_column_offsets(const hl7c_batch* b, int32_t col, int32_t child, hl7c_span* out);

typedef struct hl7c_profile hl7c_profile;
typedef struct hl7c_session hl7c_session;
typedef struct hl7c_profile_error { int32_t code; const char* name; int64_t offset; char path[256]; } hl7c_profile_error;
hl7c_status hl7c_profile_load(const char* json, int64_t len, hl7c_profile** out, hl7c_profile_error* error);
void hl7c_profile_free(hl7c_profile* p);
hl7c_status hl7c_session_create(const hl7c_profile* p, const char* const* kinds, int32_t nkinds, int32_t flags,
                                hl7c_session** out);
void hl7c_session_free(hl7c_session* s);
int32_t hl7c_session_bed_count(const hl7c_session* s);
typedef struct hl7c_outcome {
  const char* kind; int64_t kind_len; const char* control_id; int64_t control_id_len; int32_t error; int64_t rows;
} hl7c_outcome;
hl7c_status hl7c_session_add(hl7c_session* s, const char* msg, int64_t len, int64_t source_offset, hl7c_outcome* out);
hl7c_status hl7c_split_buffer(const char* buf, int64_t len, int32_t split, int64_t* offsets, int64_t* lengths,
                              int64_t cap, int64_t* n);
hl7c_status hl7c_session_take(hl7c_session* s, hl7c_batch** out, int32_t n);
typedef struct hl7c_session_report {
  int64_t messages; int64_t rounded, too_wide, bad, empty; int64_t p2b_obs, p2b_null_pid, p2b_null_time;
} hl7c_session_report;
hl7c_status hl7c_session_get_report(const hl7c_session* s, hl7c_session_report* out);
int32_t hl7c_session_counter_count(const hl7c_session* s, int32_t group);
hl7c_status hl7c_session_counter(const hl7c_session* s, int32_t group, int32_t i, const char** name, int64_t* value);
"""
)

_HERE = os.path.dirname(os.path.abspath(__file__))
LIB_PATH = os.environ.get(
    "HL7CORE_C_LIB", os.path.join(_HERE, "..", "..", "build", "glue", "libhl7core_c.so")
)
lib = ffi.dlopen(os.path.abspath(LIB_PATH))

# hl7c_type -> numpy dtype (schema/generated/hl7core_schema.h); default uint8 (bool, uint8, arenas, list/extras)
_DTYPES = {1: np.int8, 2: np.int16, 3: np.int32, 4: np.int64, 5: np.float32, 6: np.float64, 9: np.int64, 13: np.uint16}
_TAKE_MESSAGES = 2  # HL7C_SESSION_TAKE_MESSAGES
_U8 = np.dtype(np.uint8)
_I64 = np.dtype(np.int64)


def _check(st, what: str) -> None:
    if st.code:
        raise ValueError(f"{what}: code {st.code} position {st.position}")


def split_blank(buf: bytes, limit: int) -> list[bytes]:
    """Messages between blank-line runs (HL7C_SPLIT_BLANK), first `limit`; glue-neutral corpus loader."""
    n = ffi.new("int64_t*")
    _check(lib.hl7c_split_buffer(buf, len(buf), 1, ffi.NULL, ffi.NULL, 0, n), "split")
    off = ffi.new("int64_t[]", n[0])
    ln = ffi.new("int64_t[]", n[0])
    _check(lib.hl7c_split_buffer(buf, len(buf), 1, off, ln, n[0], n), "split")
    return [buf[off[i] : off[i] + ln[i]] for i in range(min(limit, n[0]))]


def _view(keep, sp, dtype):
    if sp.ptr == ffi.NULL or sp.len == 0:
        return np.empty(0, dtype)
    nbytes = sp.len * dtype.itemsize
    # keep: a cdata whose gc destructor closes over the batch owner, so the batch lives as long as any view.
    a = np.frombuffer(ffi.buffer(ffi.gc(ffi.cast("char*", sp.ptr), keep), nbytes), dtype)
    a.flags.writeable = False  # ffi.buffer is read-write; the batch is the library's (same as the compiled glues)
    return a


def _columns(b, keep):
    cols = []
    d = ffi.new("hl7c_column_desc*")
    sp = ffi.new("hl7c_span*")
    for c in range(lib.hl7c_batch_column_count(b)):
        _check(lib.hl7c_column_info(b, c, -1, d), "column_info")
        _check(lib.hl7c_column_validity(b, c, sp), "validity")
        arrs = [_view(keep, sp[0], _U8)]
        _check(lib.hl7c_column_data(b, c, -1, sp), "data")
        arrs.append(_view(keep, sp[0], np.dtype(_DTYPES.get(d.type, np.uint8))))
        _check(lib.hl7c_column_offsets(b, c, -1, sp), "offsets")
        arrs.append(_view(keep, sp[0], _I64))
        for k in range(d.child_count):
            cd = ffi.new("hl7c_column_desc*")
            _check(lib.hl7c_column_info(b, c, k, cd), "column_info")
            _check(lib.hl7c_column_data(b, c, k, sp), "data")
            arrs.append(_view(keep, sp[0], np.dtype(_DTYPES.get(cd.type, np.uint8))))
            _check(lib.hl7c_column_offsets(b, c, k, sp), "offsets")
            arrs.append(_view(keep, sp[0], _I64))
        cols.append(arrs)
    return cols


class Session:
    """create(profile_json) / add / add_list / take / report over the C ABI."""

    def __init__(self, profile_json: str | bytes):
        js = profile_json.encode() if isinstance(profile_json, str) else profile_json
        pp = ffi.new("hl7c_profile**")
        err = ffi.new("hl7c_profile_error*")
        _check(lib.hl7c_profile_load(js, len(js), pp, err), "profile_load")
        self._p = ffi.gc(pp[0], lib.hl7c_profile_free)
        sp = ffi.new("hl7c_session**")
        _check(lib.hl7c_session_create(self._p, ffi.NULL, 0, 0, sp), "Session")
        self._s = ffi.gc(sp[0], lib.hl7c_session_free)
        self._o = ffi.new("hl7c_outcome*")
        self._r = ffi.new("hl7c_session_report*")

    def add(self, msg: bytes, source_offset: int = 0):
        o = self._o
        _check(lib.hl7c_session_add(self._s, msg, len(msg), source_offset, o), "add")
        return (
            ffi.unpack(o.kind, o.kind_len).decode(),
            o.error,
            o.rows,
            ffi.unpack(o.control_id, o.control_id_len).decode(),
        )

    def add_list(self, msgs: list[bytes], base: int = 0):
        s, o, r = self._s, self._o, self._r
        add, rep, unpack = lib.hl7c_session_add, lib.hl7c_session_get_report, ffi.unpack
        kinds, errors, rows, p2b, cids = [], [], [], [], []
        _check(rep(s, r), "add_list")
        obs = r.p2b_obs
        for i, m in enumerate(msgs):
            st = add(s, m, len(m), base + i, o)
            if st.code:
                _check(st, "add_list")
            _check(rep(s, r), "add_list")
            kinds.append(unpack(o.kind, o.kind_len).decode())
            errors.append(o.error)
            rows.append(o.rows)
            p2b.append(r.p2b_obs - obs)
            obs = r.p2b_obs
            cids.append(unpack(o.control_id, o.control_id_len).decode())
        return kinds, errors, rows, p2b, cids

    def take(self):
        """-> [(owner, [[arrays] per column])]: bed kinds, patient_adt_event, patient_to_bed, unrouted, error."""
        n = lib.hl7c_session_bed_count(self._s) + 2 + _TAKE_MESSAGES
        out = ffi.new("hl7c_batch*[]", n)
        _check(lib.hl7c_session_take(self._s, out, n), "take")
        res = []
        for i in range(n):
            owner = ffi.gc(out[i], lib.hl7c_batch_free)
            keep = lambda _p, _o=owner: None  # noqa: E731 - holds the owner alive from every view
            res.append((owner, _columns(owner, keep)))
        return res

    def _counters(self, group: int) -> dict:
        name = ffi.new("const char**")
        val = ffi.new("int64_t*")
        d = {}
        for i in range(lib.hl7c_session_counter_count(self._s, group)):
            _check(lib.hl7c_session_counter(self._s, group, i, name, val), "report")
            d[ffi.string(name[0]).decode()] = val[0]
        return d

    def report(self) -> dict:
        r = self._r
        _check(lib.hl7c_session_get_report(self._s, r), "report")
        return {
            "messages": r.messages,
            "rows": self._counters(0),
            "errors": self._counters(1),
            "time": self._counters(2),
            "numbers": {"rounded": r.rounded, "too_wide": r.too_wide, "bad": r.bad, "empty": r.empty},
            "patient_to_bed": self._counters(3),
        }
