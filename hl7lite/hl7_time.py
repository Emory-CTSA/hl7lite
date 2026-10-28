"""Legacy HL7 DTM parsing of the Python oracle: int64 epoch ns UTC with hl7core's DST rules (ISS-120, REQ-020).

Timezones matter only at input parsing and in explicit output; everything internal is epoch ns UTC.  A timestamp with an
offset uses it; an offset-less one is local time in the profile's zone (tz.zone, tz.fixed_offset_minutes, else UTC; read
from the HL7LITE_PROFILE / packaged profile, never from the process TZ), through zoneinfo:
 - gap (spring forward): shifted forward by the gap (02:30 on 2024-03-10 in New York is 03:30 EDT);
 - fold (fall back): the first occurrence, unless a TimeStream (one per stream of in-order messages) has seen the clock
   walk back, the rules of hl7core::TimeResolver (core/include/hl7core/time.hpp, core/src/time.cpp).
The grammar is LegacyRowBuilder::time (core/src/legacy_rows.cpp) = the old c_parse_time after fix_time.
"""
import json
import os
import re
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

NS = 1_000_000_000
_EPOCH = datetime(1970, 1, 1)
_D14 = re.compile(r"[0-9]{14}")
_DIGITS = re.compile(r"[0-9]+")
_REPAIR = {"-0359": "-0400", "-0401": "-0400", "-0459": "-0500", "-0501": "-0500"}  # fix_time


def _days_from_civil(y: int, m: int, d: int) -> int:
    """Days since 1970-01-01, proleptic Gregorian; d may exceed the month (normalized like timegm/mktime)."""
    y -= m <= 2
    era = (y if y >= 0 else y - 399) // 400
    yoe = y - era * 400
    doy = (153 * (m + (-3 if m > 2 else 9)) + 2) // 5 + d - 1
    doe = yoe * 365 + yoe // 4 - yoe // 100 + doy
    return era * 146097 + doe - 719468


# frugal: REQ-020
class ZoneRules:
    """The tz block of a profile: local -> UTC and the fold windows, UTC seconds [T - F, T + F) around a backward
    transition T of F seconds."""

    def __init__(self, zone: str = None, fixed_offset_minutes: int = None, walkback_minutes: int = 5):
        if zone and zone != "UTC":
            self.tz, self.has_folds = ZoneInfo(zone), True
        elif fixed_offset_minutes is not None and not zone:
            self.tz, self.has_folds = timezone(timedelta(minutes=fixed_offset_minutes)), False
        else:
            self.tz, self.has_folds = timezone.utc, False
        self.zone = zone
        self.walkback_ns = int(walkback_minutes) * 60 * NS
        self._windows = []  # (T, F) found so far

    @classmethod
    def from_profile(cls, profile: dict) -> "ZoneRules":
        tz = profile.get("tz") or {}
        return cls(tz.get("zone"), tz.get("fixed_offset_minutes"), tz.get("ambiguous_walkback_minutes", 5))

    def local_to_utc(self, naive_s: int):
        """Local wall-clock seconds -> (UTC seconds, fold_seconds): a gap time shifted forward by the gap, a fold time
        at its first occurrence with fold_seconds = F (0 otherwise)."""
        local = _EPOCH + timedelta(seconds=naive_s)
        o0 = local.replace(tzinfo=self.tz).utcoffset()  # PEP 495 fold=0: before the transition (gap and fold alike)
        fold_s = 0
        if self.has_folds:
            o1 = local.replace(tzinfo=self.tz, fold=1).utcoffset()
            if o1 < o0:
                fold_s = int((o0 - o1).total_seconds())
        return naive_s - int(o0.total_seconds()), fold_s

    def _offset(self, s: int):
        return datetime.fromtimestamp(s, self.tz).utcoffset()

    def fold_at(self, utc_s: int):
        """(T, F) of the fold window containing the instant, None outside every window (TimeParser::fold_at)."""
        if not self.has_folds:
            return None
        for t, f in self._windows:
            if t - f <= utc_s < t + f:
                return t, f
        try:
            d = datetime.fromtimestamp(utc_s, self.tz)
        except (OverflowError, OSError, ValueError):
            return None
        o, oa = d.utcoffset(), d.replace(fold=1 - d.fold).utcoffset()
        if o == oa:  # local time not ambiguous: outside every window
            return None
        f = int(abs((o - oa).total_seconds()))
        lo, hi = (utc_s, utc_s + f) if d.fold == 0 else (utc_s - f, utc_s)  # offset(lo) is the earlier one, T in (lo, hi]
        before = self._offset(lo)
        while hi - lo > 1:
            mid = (lo + hi) // 2
            if self._offset(mid) == before:
                lo = mid
            else:
                hi = mid
        self._windows.append((hi, f))
        return hi, f


def parse_legacy(ts: str, rules: ZoneRules):
    """Stateless: text -> (epoch ns, fold_seconds, explicit_offset). Raises ValueError (LegacyErr::time) on bad input.
    >= 14 digits YYYYMMDDHHMMSS (month 1..12, day 1..31, hour <= 23, minute <= 59, second <= 61, normalized), '.' + up
    to 9 fraction digits, a trailing +/-HHMM when len >= 19 (fix_time repair); other trailing text is ignored."""
    if not isinstance(ts, str) or len(ts) < 14 or not _D14.match(ts):
        raise ValueError(f"Invalid timestamp format: {ts}")
    y, mo, d = int(ts[0:4]), int(ts[4:6]), int(ts[6:8])
    h, mi, s = int(ts[8:10]), int(ts[10:12]), int(ts[12:14])
    if not (1 <= mo <= 12 and 1 <= d <= 31 and h <= 23 and mi <= 59 and s <= 61):
        raise ValueError(f"Invalid timestamp format: {ts}")
    n = len(ts)
    has_frac = n >= 15 and ts[14] == "."
    has_tz = n >= 19 and ts[-5] in "+-"
    frac = 0
    if has_frac:
        f = ts[15:n - 5] if has_tz else ts[15:]
        if len(f) > 9 or (f and not _DIGITS.fullmatch(f)):
            raise ValueError(f"Invalid timestamp format: {ts}")
        frac = int(f.ljust(9, "0")) if f else 0
    naive = _days_from_civil(y, mo, d) * 86400 + h * 3600 + mi * 60 + s
    if has_tz:
        z = _REPAIR.get(ts[-5:], ts[-5:])
        if not _DIGITS.fullmatch(z[1:]):
            raise ValueError(f"Invalid timestamp format: {ts}")
        off = (1 if z[0] == "+" else -1) * (int(z[1:3]) * 3600 + int(z[3:5]) * 60)
        return (naive - off) * NS + frac, 0, True
    if not (_days_from_civil(1, 1, 1) * 86400 <= naive < _days_from_civil(10000, 1, 1) * 86400):
        raise ValueError(f"Invalid timestamp format: {ts}")  # year 1..9999 after normalization
    utc_s, fold_s = rules.local_to_utc(naive)
    return utc_s * NS + frac, fold_s, False


# frugal: REQ-020
class TimeStream:
    """Per-stream fold resolution (hl7core::TimeResolver): one per read_hl7_file call or message converter, never
    module-global.  Messages are assumed in time order: a fold time is the first occurrence until the stream walks back
    by more than tz.ambiguous_walkback_minutes, then the second (sticky for the rest of that window)."""

    def __init__(self, rules: ZoneRules = None):
        self.rules = rules if rules is not None else profile_rules()
        self.reset()

    def reset(self):
        self._have = self._sticky = False
        self._last = self._window = 0

    def snapshot(self):
        return (self._have, self._sticky, self._last, self._window)

    def restore(self, snap):
        self._have, self._sticky, self._last, self._window = snap

    @property
    def sticky(self) -> bool:
        return self._sticky

    def resolve(self, utc_ns: int, fold_seconds: int = 0) -> int:
        w = self.rules.fold_at(utc_ns // NS)
        if w is None:  # outside every window: clears the state
            self.reset()
            return utc_ns
        t, _ = w
        same = self._have and self._window == t
        if not same:
            self._sticky, self._window = False, t
        if fold_seconds > 0:
            if same and (self._sticky or utc_ns < self._last - self.rules.walkback_ns):  # walked back: second occurrence
                utc_ns += fold_seconds * NS
                self._sticky = True
        elif utc_ns >= t * NS:  # an explicit instant past the transition
            self._sticky = True
        self._have, self._last = True, utc_ns
        return utc_ns

    def parse(self, ts: str) -> int:
        """Epoch ns; ValueError leaves the state unchanged."""
        ns, fold_s, _ = parse_legacy(ts, self.rules)
        return self.resolve(ns, fold_s)

    def parse_batch(self, time_strs):
        """int64 array of [self.parse(t) for t in time_strs], same state afterwards; vectorized (ISS-123)."""
        from hl7lite.hl7_time_fast import parse_stream_ns
        return parse_stream_ns(time_strs, self)


_RULES = {}


def profile_rules() -> ZoneRules:
    """ZoneRules of the active profile (hl7_core_path.profile_json: HL7LITE_PROFILE, else the packaged copy)."""
    from hl7lite.hl7_core_path import PROFILE_ENV, profile_json
    key = os.environ.get(PROFILE_ENV, "")
    r = _RULES.get(key)
    if r is None:
        r = _RULES[key] = ZoneRules.from_profile(json.loads(profile_json()))
    return r


def parse_time_ns(ts: str) -> int:
    """Stateless parse in the profile zone (fold -> first occurrence)."""
    return parse_legacy(ts, profile_rules())[0]


def format_local(ns: int, fmt: str = "%Y%m%d%H%M%S%z", rules: ZoneRules = None) -> str:
    """Explicit local-time output: epoch ns -> text in the profile zone (with its offset, so it round-trips)."""
    r = rules if rules is not None else profile_rules()
    d = datetime.fromtimestamp(ns // NS, r.tz)
    return d.strftime(fmt)
