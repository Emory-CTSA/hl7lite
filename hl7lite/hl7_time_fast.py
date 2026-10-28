"""Batch legacy-time parsing with the results of hl7_time, element for element (ISS-123, REQ-020).

hl7_time.parse_legacy / TimeStream.parse stay the oracle; this module only makes the ordinary case fast:
 - parse_time_tz.c_scan_time_batch (Cython) scans the text with parse_legacy's grammar: explicit offsets become UTC
   seconds, offset-less ones local wall-clock seconds; anything it declines goes to the scalar path;
 - local -> UTC is a vectorized lookup (np.searchsorted) in a per-zone table of unambiguous local intervals, derived
   once from zoneinfo (UTC chunks built lazily for the years the data needs; never the process TZ, never mktime);
 - a local time in a gap or fold, outside the table, or malformed goes through hl7_time's scalar path: parse_legacy
   (stateless) or the TimeStream itself, in stream order, so the fold resolution is unchanged.
"""
import threading
from datetime import datetime

import numpy as np

from hl7lite.hl7_time import NS, _days_from_civil, parse_legacy, profile_rules

try:
    from hl7lite.parse_time_tz import c_scan_time_batch as _scan
except ImportError:  # extension not built: the scalar path for everything
    _scan = None

_CHUNK = 1 << 25  # UTC seconds per lazily built table chunk (about 388 days)
_D = 86400  # run-edge shrink: no transition outside a run can affect a time whose UTC is this far inside it
_NEED = 3 * 86400  # chunks needed around a value (local vs UTC differ by < 26 h)
_LIMIT = 9_000_000_000  # |UTC seconds| the table covers (int64 ns stays in range); also the scanner's limit
_NAIVE_LO = _days_from_civil(1, 1, 1) * 86400
_NAIVE_HI = _days_from_civil(10000, 1, 1) * 86400


def _off(tz, s):
    return int(datetime.fromtimestamp(s, tz).utcoffset().total_seconds())


class _ZoneTable:
    """Unambiguous local intervals [lo, hi) with their offset, the fold windows [T - F, T + F) and the UTC runs the
    table knows exactly.  Immutable snapshots (self._snap) are swapped under a lock: safe to share across threads."""

    def __init__(self, rules):
        self.tz, self.folds = rules.tz, rules.has_folds
        self._lock = threading.Lock()
        self._chunks, self._start, self._trans = set(), {}, {}
        e = np.empty(0, dtype=np.int64)
        if self.folds:
            self._snap = (e, e, e, e, e, e, e)
        else:  # fixed offset or UTC: one interval, no transitions
            o = int(rules.tz.utcoffset(None).total_seconds())
            one = lambda v: np.array([v], dtype=np.int64)  # noqa: E731
            lo, hi = max(_NAIVE_LO, -_LIMIT + o), min(_NAIVE_HI, _LIMIT + o)
            self._snap = (one(lo), one(hi), one(o), e, e, one(-_LIMIT), one(_LIMIT))

    def _build_chunk(self, c):
        tz, a, b = self.tz, c * _CHUNK, (c + 1) * _CHUNK
        self._start[c] = prev = _off(tz, a)
        s = a
        while s < b:
            nxt = min(s + 3600, b)
            o = _off(tz, nxt)
            lo = s
            while prev != o:  # one or more transitions in (lo, nxt]: the first second with a new offset
                l, h = lo, nxt
                while h - l > 1:
                    m = (l + h) // 2
                    if _off(tz, m) == prev:
                        l = m
                    else:
                        h = m
                oh = _off(tz, h)
                self._trans[h] = (prev, oh)
                prev, lo = oh, h
            s = nxt
        self._chunks.add(c)

    def _rebuild(self):
        lo, hi, off, wlo, whi, clo, chi = [], [], [], [], [], [], []
        cs = sorted(self._chunks)
        trans = sorted(self._trans.items())
        i = 0
        while i < len(cs):
            j = i
            while j + 1 < len(cs) and cs[j + 1] == cs[j] + 1:
                j += 1
            a, b = cs[i] * _CHUNK, (cs[j] + 1) * _CHUNK
            ua, ub = a + _D, b - _D  # the interior known exactly
            clo.append(ua)
            chi.append(ub)
            cur, start = self._start[cs[i]], None

            def add(l, h, o):
                l = max(l, ua + o) if l is not None else ua + o
                h = min(h, ub + o)
                if l < h:
                    lo.append(l), hi.append(h), off.append(o)
            for t, (ob, oa) in trans:
                if not a < t < b:
                    continue
                add(start, t + min(ob, oa), cur)
                start, cur = t + max(ob, oa), oa
                if oa < ob:
                    wlo.append(t - (ob - oa)), whi.append(t + (ob - oa))
            add(start, ub + cur, cur)
            i = j + 1
        arr = lambda v: np.array(v, dtype=np.int64)  # noqa: E731
        self._snap = tuple(arr(v) for v in (lo, hi, off, wlo, whi, clo, chi))

    def ensure(self, x):
        """Build the chunks around the seconds x (local or UTC) within the covered range."""
        if not self.folds or x.size == 0:
            return
        x = x[(x > -_LIMIT) & (x < _LIMIT)]
        need = np.union1d(np.unique((x - _NEED) // _CHUNK), np.unique((x + _NEED) // _CHUNK))
        need = need[(need * _CHUNK >= -_LIMIT) & ((need + 1) * _CHUNK <= _LIMIT)]
        missing = [int(c) for c in need if int(c) not in self._chunks]
        if not missing:
            return
        with self._lock:
            missing = [c for c in missing if c not in self._chunks]
            for c in missing:
                self._build_chunk(c)
            if missing:
                self._rebuild()

    def local_to_utc(self, naive):
        """(utc seconds, ok): ok where the local time is in an unambiguous interval of the table."""
        self.ensure(naive)
        lo, hi, off = self._snap[:3]
        if lo.size == 0:
            return naive, np.zeros(naive.shape, dtype=bool)
        k = np.searchsorted(lo, naive, side="right") - 1
        kk = np.maximum(k, 0)
        return naive - off[kk], (k >= 0) & (naive < hi[kk])

    def plain(self, utc):
        """True where fold_at(utc) is certainly None: outside every fold window and inside the known runs."""
        if not self.folds:
            return np.ones(utc.shape, dtype=bool)
        self.ensure(utc)
        _, _, _, wlo, whi, clo, chi = self._snap
        if clo.size == 0:
            return np.zeros(utc.shape, dtype=bool)
        k = np.searchsorted(clo, utc, side="right") - 1
        ok = (k >= 0) & (utc < chi[np.maximum(k, 0)])
        if wlo.size:
            w = np.searchsorted(wlo, utc, side="right") - 1
            ok &= ~((w >= 0) & (utc < whi[np.maximum(w, 0)]))
        return ok


_TABLES = {}
_TABLES_LOCK = threading.Lock()


def _table(rules) -> _ZoneTable:
    t = _TABLES.get(rules.tz)
    if t is None:
        with _TABLES_LOCK:
            t = _TABLES.setdefault(rules.tz, _ZoneTable(rules))
    return t


def _fast(strs, rules):
    """(out ns, fast mask): out is final where fast; the rest needs the scalar path."""
    sec, frac, kind = _scan(strs)
    out = np.zeros(len(strs), dtype=np.int64)
    fast = kind == 0
    out[fast] = sec[fast] * NS + frac[fast]
    loc = np.flatnonzero(kind == 1)
    if loc.size:
        utc, ok = _table(rules).local_to_utc(sec[loc])
        good = loc[ok]
        out[good] = utc[ok] * NS + frac[good]
        fast[good] = True
    return out, fast


def _as_list(v):
    """A list of the values; ndarray / Series give plain str (np.str_ would take the scalar path)."""
    return v if type(v) is list else (v.tolist() if hasattr(v, "tolist") else list(v))


# frugal: REQ-020
def parse_batch_ns(time_strs, rules=None) -> np.ndarray:
    """Stateless batch: the int64 array of [parse_legacy(t, rules)[0] for t in time_strs] (profile zone by default),
    raising what that would raise."""
    rules = rules if rules is not None else profile_rules()
    strs = _as_list(time_strs)
    if _scan is None:
        return np.array([parse_legacy(t, rules)[0] for t in strs], dtype=np.int64)
    out, fast = _fast(strs, rules)
    slow = np.flatnonzero(~fast)
    if slow.size:
        out[slow] = np.array([parse_legacy(strs[i], rules)[0] for i in slow], dtype=np.int64)
    return out


# frugal: REQ-020
def parse_stream_ns(time_strs, stream) -> np.ndarray:
    """In-order batch through a TimeStream: the int64 array of [stream.parse(t) for t in time_strs], with the same
    stream state afterwards (and at a raised ValueError)."""
    strs = _as_list(time_strs)
    if _scan is None:
        return np.array([stream.parse(t) for t in strs], dtype=np.int64)
    out, fast = _fast(strs, stream.rules)
    idx = np.flatnonzero(fast)
    if idx.size:  # fold_at must be None for an element to skip the stream (it only resets the state)
        fast[idx[~_table(stream.rules).plain(out[idx] // NS)]] = False
    slow = np.flatnonzero(~fast)
    vals, prev = [], -1
    for i in slow.tolist():
        if i > prev + 1:
            stream.reset()  # a plain element in between cleared the state
        vals.append(stream.parse(strs[i]))
        prev = i
    if prev < len(strs) - 1:
        stream.reset()
    if slow.size:
        out[slow] = np.array(vals, dtype=np.int64)
    return out
