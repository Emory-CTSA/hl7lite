"""ISS-219 (R23) prototype: cffi ABI-mode glue over libhl7core_c.so (CON-011), no compiler at install time.

Same work per call as the pybind11 _core Session: add -> (kind, error, rows, control_id); add_list -> 5 lists (ABI 6: one
hl7c_session_add_many call, the patient_to_bed count from each outcome); take -> zero-copy numpy views; report -> dict.
Declarations are copied from cabi/include/hl7core/cabi/hl7core_c.h (HL7C_API stripped); only what the Session needs.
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
int64_t hl7c_batch_row_count(const hl7c_batch* b);
int32_t hl7c_batch_column_count(const hl7c_batch* b);
hl7c_status hl7c_column_info(const hl7c_batch* b, int32_t col, int32_t child, hl7c_column_desc* out);
hl7c_status hl7c_column_validity(const hl7c_batch* b, int32_t col, hl7c_span* out);
hl7c_status hl7c_column_data(const hl7c_batch* b, int32_t col, int32_t child, hl7c_span* out);
hl7c_status hl7c_column_offsets(const hl7c_batch* b, int32_t col, int32_t child, hl7c_span* out);

typedef struct hl7c_site hl7c_site;
typedef struct hl7c_session hl7c_session;
typedef struct hl7c_site_error { int32_t code; const char* name; int64_t offset; char path[256]; } hl7c_site_error;
hl7c_status hl7c_site_load(const char* json, int64_t len, hl7c_site** out, hl7c_site_error* error);
void hl7c_site_free(hl7c_site* p);
hl7c_status hl7c_session_create(const hl7c_site* p, const char* const* kinds, int32_t nkinds, int32_t flags,
                                hl7c_session** out);
void hl7c_session_free(hl7c_session* s);
int32_t hl7c_session_bed_count(const hl7c_session* s);
typedef struct hl7c_outcome {
  const char* kind; int64_t kind_len; const char* control_id; int64_t control_id_len; int32_t error; int64_t rows;
  int64_t patient_to_bed; int64_t warn[5]; /* HL7C_WARN_COUNT (ISS-242): the library writes it, the struct size must match */
} hl7c_outcome;
hl7c_status hl7c_session_add(hl7c_session* s, const char* msg, int64_t len, int64_t source_offset, hl7c_outcome* out);
hl7c_status hl7c_session_add_many(hl7c_session* s, const char* const* msgs, const size_t* lens,
                                  const int64_t* offsets, size_t n, hl7c_outcome* out);
int32_t hl7io_split_buffer(const char* buf, int64_t len, int32_t mode, int64_t* offsets, int64_t* lengths, int64_t cap,
                           int64_t* n, void* stats);
hl7c_status hl7c_session_take(hl7c_session* s, hl7c_batch** out, int32_t n);
hl7c_status hl7c_session_counter(const hl7c_session* s, int32_t i, const char** name, int64_t* value);
"""
)

_HERE = os.path.dirname(os.path.abspath(__file__))
LIB_PATH = os.environ.get(
    "HL7CORE_C_LIB", os.path.join(_HERE, "..", "..", "..", "build", "glue", "libhl7core_c.so")
)
lib = ffi.dlopen(os.path.abspath(LIB_PATH))

# hl7c_type -> numpy dtype (core/generated/records/include/hl7core/generated/records/hl7core_schema.h); default uint8 (bool, uint8, arenas, list/extras)
_DTYPES = {1: np.int8, 2: np.int16, 3: np.int32, 4: np.int64, 5: np.float32, 6: np.float64, 9: np.int64, 13: np.uint16}
_TAKE_FIXED = 4  # HL7C_SESSION_TAKE_FIXED: adt_event, patient_to_bed, message_unrouted, message_error
_U8 = np.dtype(np.uint8)
_I64 = np.dtype(np.int64)


def _check(st, what: str) -> None:
    if st.code:
        raise ValueError(f"{what}: code {st.code} position {st.position}")


def split_blank(buf: bytes, limit: int) -> list[bytes]:
    """Messages between blank-line runs (HL7IO_SPLIT_BLANK = 1, hl7core/io/split.h; ISS-409: the glue library exports
    hl7io_split_buffer beside hl7c_*), first `limit`; glue-neutral corpus loader."""
    n = ffi.new("int64_t*")
    if lib.hl7io_split_buffer(buf, len(buf), 1, ffi.NULL, ffi.NULL, 0, n, ffi.NULL):
        raise ValueError("split: bad argument")
    off = ffi.new("int64_t[]", n[0])
    ln = ffi.new("int64_t[]", n[0])
    if lib.hl7io_split_buffer(buf, len(buf), 1, off, ln, n[0], n, ffi.NULL):
        raise ValueError("split: bad argument")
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
        pp = ffi.new("hl7c_site**")
        err = ffi.new("hl7c_site_error*")
        _check(lib.hl7c_site_load(js, len(js), pp, err), "site_load")
        self._p = ffi.gc(pp[0], lib.hl7c_site_free)
        sp = ffi.new("hl7c_session**")
        _check(lib.hl7c_session_create(self._p, ffi.NULL, 0, 0, sp), "Session")
        self._s = ffi.gc(sp[0], lib.hl7c_session_free)
        self._o = ffi.new("hl7c_outcome*")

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
        """One hl7c_session_add_many call (source_offset = base + index; offsets NULL when base == 0)."""
        s, unpack = self._s, ffi.unpack
        n = len(msgs)
        oc = ffi.new("hl7c_outcome[]", n)
        keep = [ffi.from_buffer(m) for m in msgs]
        offs = ffi.NULL if base == 0 else ffi.new("int64_t[]", list(range(base, base + n)))
        _check(lib.hl7c_session_add_many(s, ffi.new("const char*[]", keep), ffi.new("size_t[]", [len(m) for m in msgs]),
                                         offs, n, oc), "add_list")
        kinds = [unpack(o.kind, o.kind_len).decode() for o in oc]
        cids = [unpack(o.control_id, o.control_id_len).decode() for o in oc]
        return kinds, [o.error for o in oc], [o.rows for o in oc], [o.patient_to_bed for o in oc], cids

    def take(self):
        """-> [(owner, [[arrays] per column])]: bed kinds, adt_event, patient_to_bed, unrouted, error."""
        n = lib.hl7c_session_bed_count(self._s) + _TAKE_FIXED
        out = ffi.new("hl7c_batch*[]", n)
        _check(lib.hl7c_session_take(self._s, out, n), "take")
        res = []
        for i in range(n):
            owner = ffi.gc(out[i], lib.hl7c_batch_free)
            keep = lambda _p, _o=owner: None  # noqa: E731 - holds the owner alive from every view
            res.append((owner, _columns(owner, keep)))
        return res

    def report(self) -> dict:
        """The one counter enumeration (ABI 6): "group.key" -> d[group][key], "messages" -> d["messages"]."""
        name = ffi.new("const char**")
        val = ffi.new("int64_t*")
        d = {g: {} for g in ("numbers", "rows", "errors", "time", "patient_to_bed")}
        i = 0
        while True:
            st = lib.hl7c_session_counter(self._s, i, name, val)
            if st.code == 2:  # HL7C_E_RANGE: past the last counter
                break
            _check(st, "report")
            g, sep, k = ffi.string(name[0]).decode().partition(".")
            if sep:
                d.setdefault(g, {})[k] = val[0]
            else:
                d[g] = val[0]
            i += 1
        return d
