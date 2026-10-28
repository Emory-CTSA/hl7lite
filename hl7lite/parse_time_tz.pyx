# cython: language_level=3
# from libc.time cimport tm, strptime, mktime, time_t
# ISS-120: no longer used by hl7lite (hl7lite.hl7_time parses in the profile zone with zoneinfo) and no longer sets the
# process TZ at import.  Only timestamps with an explicit +/-HHMM offset are accepted here; offset-less ones raise.
from libc.time cimport tm, strptime, time_t
from cpython.unicode cimport PyUnicode_AsUTF8String
from cpython.bytes cimport PyBytes_AsString
from cpython cimport PyObject
import numpy as np
cimport numpy as np

cdef extern from "time.h":
    time_t timegm(tm* timeptr)

cdef char* fmt_basic = b"%Y%m%d%H%M%S"
# cdef char* fmt_frac = b"%Y%m%d%H%M%S.%f"
# cdef char* fmt_basic_tz = b"%Y%m%d%H%M%S%z"
# cdef char* fmt_frac_tz = b"%Y%m%d%H%M%S.%f%z"

# ✅ Single timestamp parser
def _c_parse_time_as_epoch_ns(str ts):
    cdef tm tt
    cdef time_t epoch
    cdef char* fmt

    if len(ts) < 14:
        raise ValueError(f"Invalid timestamp format: {ts}")

    # parse the actual timestamp part.
    cdef bytes dt_bytes = PyUnicode_AsUTF8String(ts[0:14])
    cdef char* c_dt = PyBytes_AsString(dt_bytes)

    if strptime(c_dt, fmt_basic, &tt) == NULL:
        raise ValueError(f"Invalid timestamp format: {ts}")


    # check to see if we have a fraction and/or timezone.
    cdef int has_frac = len(ts) >= 15 and ts[14] == '.'
    cdef int has_tz = len(ts) >= 19 and ts[-5] in ('+', '-')


    cdef time_t frac = 0
    if has_frac:
        frac_str = "000000000"
        src_frac_str = ts[15:-5] if has_tz else ts[15:]
        src_frac_str2 = src_frac_str[:min(9, len(src_frac_str))]  # take up to 9 digits
        frac_str = src_frac_str + frac_str[0:(9-len(src_frac_str))] # pad right with zeros to 9 digits
        frac = int(frac_str)
    
    # if we have timezone, parse it.

    cdef int sign, tz_hour, tz_min, tz_offset
    if has_tz:
        # parse timezone info if present
        # HL7 timezone format is ±HHMM at the end
        sign = 1 if ts[-5] == '+' else -1
        tz_hour = int(ts[-4:-2])
        tz_min = int(ts[-2:])
        tz_offset = sign * (tz_hour * 3600 + tz_min * 60)

        epoch = (timegm(&tt) - tz_offset) * 1000000000 + frac

    else:
        raise ValueError(f"offset-less timestamp {ts}: use hl7lite.hl7_time (profile zone)")

    return epoch


def c_parse_time(str time_str, bint as_epoch_ns=False):
    cdef time_t epoch = _c_parse_time_as_epoch_ns(time_str)
    return epoch if as_epoch_ns else np.datetime64(epoch, 'ns' )

# ✅ Batch parser
def c_parse_time_batch(list time_strs, bint as_epoch_ns=False):
    cdef time_t epoch
    cdef int i
    cdef int n = len(time_strs)

    cdef np.ndarray[np.int64_t, ndim=1] result = np.empty(n, dtype=np.int64)

    for i in range(n):
        ts = time_strs[i]

        epoch = _c_parse_time_as_epoch_ns(ts)

        result[i] = epoch

    return result if as_epoch_ns else result.astype("datetime64[ns]")


# ISS-123: the strict scanner behind hl7lite.hl7_time_fast, the grammar of hl7_time.parse_legacy (no strptime, no TZ).
# Per element: kind 0 = explicit offset (sec = UTC seconds), 1 = offset-less (sec = local wall-clock seconds), 2 = declined
# (malformed, not a str, or out of the int64-ns range): the caller sends it through hl7_time's scalar path.
cimport cython
from libc.stdint cimport int64_t, int8_t

cdef int64_t _SEC_LIMIT = 9_000_000_000  # |seconds| * 1e9 + 1e9 stays inside int64


cdef inline int64_t _days(int64_t y, int64_t m, int64_t d) noexcept:
    y -= m <= 2
    cdef int64_t era = (y if y >= 0 else y - 399) // 400
    cdef int64_t yoe = y - era * 400
    cdef int64_t doy = (153 * (m + (-3 if m > 2 else 9)) + 2) // 5 + d - 1
    cdef int64_t doe = yoe * 365 + yoe // 4 - yoe // 100 + doy
    return era * 146097 + doe - 719468


@cython.boundscheck(False)
@cython.wraparound(False)
cdef inline int _scan(str ts, int64_t* sec, int64_t* frac) noexcept:
    cdef Py_ssize_t n = len(ts), i, end, flen
    cdef Py_UCS4 c
    cdef int64_t dg[14]
    if n < 14:
        return 2
    for i in range(14):
        c = ts[i]
        if c < 48 or c > 57:
            return 2
        dg[i] = (<int64_t>c - 48)
    cdef int64_t y = dg[0] * 1000 + dg[1] * 100 + dg[2] * 10 + dg[3]
    cdef int64_t mo = dg[4] * 10 + dg[5], d = dg[6] * 10 + dg[7]
    cdef int64_t h = dg[8] * 10 + dg[9], mi = dg[10] * 10 + dg[11], s = dg[12] * 10 + dg[13]
    if not (1 <= mo <= 12 and 1 <= d <= 31 and h <= 23 and mi <= 59 and s <= 61):
        return 2
    cdef bint has_frac = n >= 15 and ts[14] == 46
    cdef Py_UCS4 sg = ts[n - 5] if n >= 19 else 32
    cdef bint has_tz = n >= 19 and (sg == 43 or sg == 45)
    cdef int64_t f = 0
    if has_frac:
        end = n - 5 if has_tz else n
        flen = end - 15 if end > 15 else 0
        if flen > 9:
            return 2
        for i in range(15, 15 + flen):
            c = ts[i]
            if c < 48 or c > 57:
                return 2
            f = f * 10 + (<int64_t>c - 48)
        for i in range(flen, 9):
            f *= 10
    cdef int64_t naive = _days(y, mo, d) * 86400 + h * 3600 + mi * 60 + s
    cdef int64_t zd[4]
    cdef int64_t off
    if has_tz:
        for i in range(4):
            c = ts[n - 4 + i]
            if c < 48 or c > 57:
                return 2
            zd[i] = (<int64_t>c - 48)
        if sg == 45 and zd[0] == 0:  # fix_time repair: -0359/-0401 -> -0400, -0459/-0501 -> -0500
            if (zd[1] == 3 or zd[1] == 4) and zd[2] == 5 and zd[3] == 9:
                zd[1] += 1; zd[2] = 0; zd[3] = 0
            elif (zd[1] == 4 or zd[1] == 5) and zd[2] == 0 and zd[3] == 1:
                zd[3] = 0
        off = (zd[0] * 10 + zd[1]) * 3600 + (zd[2] * 10 + zd[3]) * 60
        naive = naive + off if sg == 45 else naive - off
        if naive > _SEC_LIMIT or naive < -_SEC_LIMIT:
            return 2
        sec[0] = naive
        frac[0] = f
        return 0
    sec[0] = naive
    frac[0] = f
    return 1


# frugal: REQ-020
@cython.boundscheck(False)
@cython.wraparound(False)
def c_scan_time_batch(list time_strs):
    """[str] -> (sec int64, frac_ns int64, kind int8) arrays; see the ISS-123 note above."""
    cdef Py_ssize_t i, n = len(time_strs)
    cdef np.ndarray[np.int64_t, ndim=1] sec = np.empty(n, dtype=np.int64)
    cdef np.ndarray[np.int64_t, ndim=1] frac = np.empty(n, dtype=np.int64)
    cdef np.ndarray[np.int8_t, ndim=1] kind = np.empty(n, dtype=np.int8)
    cdef int64_t s, f
    cdef object o
    for i in range(n):
        o = time_strs[i]
        if type(o) is str:
            s = 0
            f = 0
            kind[i] = _scan(<str>o, &s, &f)
            sec[i] = s
            frac[i] = f
        else:
            kind[i] = 2
            sec[i] = 0
            frac[i] = 0
    return sec, frac, kind
