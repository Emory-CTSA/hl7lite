"""Shared pieces of the equal-work `records` benchmark task (ISS-167; definition in bench/SPEC.md, plan Q3).

One module every contestant's glue uses, so that the numbers they produce are comparable:
  * `epoch_ns(text)`   calendar routine HL7 timestamp -> UTC epoch nanoseconds (no profile, no tz database);
  * `number(text)`     "is this text a number" test, shared by every contestant;
  * `Checksum` / `ACC` accumulation of the per-message records into the five checksum numbers;
  * `format_checksum`  the canonical string compared across contestants (and later across languages, Q4).

The epoch routine and the accumulation are meant to be re-implemented unchanged in Go, Rust and Java and validated against
the golden table `bench/records_golden.json` (tests/test_bench_records.py runs the Python one against it).

--- Timestamp grammar (the only one the routine knows) ---
  text   := the field text up to the first `^` or `~` (first component of the first repetition); no trimming
  ts     := YYYY [MM [DD [HH [MM [SS [ "." F{1,9} ]]]]]] [ ("+" | "-") HHMM ]
  digit counts before the offset: 4, 6, 8, 10, 12 or 14 (the fraction only follows the 14-digit form)
  defaults: month 1, day 1, hour 0, minute 0, second 0; fraction padded on the right to 9 digits (ns)
  ranges: year 0001..9999, month 1..12, day 1..days in that month (Gregorian leap years), hour 0..23, minute 0..59,
          second 0..59, offset hours 0..23 and minutes 0..59
  offset: the timestamp's own; absent -> UTC (+0000). epoch_ns = (local time as if UTC) - offset
  anything else (empty, letters, 5-digit offset, junk after the offset, out-of-range part) -> null (None)
A null OBX-14 contributes nothing to the checksum; a null MSH-7 is a required-field error (the message is rejected).
MSH-7, MSH-10 and MSH-12 (version id) are the required MSH fields: an empty/absent one rejects the message (MSH-12 is only checked, not summed).

--- Calendar (days since 1970-01-01) ---
  days_from_civil (H. Hinnant): y -= (m <= 2); era = y div 400; yoe = y - 400*era; doy = (153*(m + (m > 2 ? -3 : 9)) + 2) div 5 + d - 1;
  doe = 365*yoe + yoe div 4 - yoe div 100 + doy; days = 146097*era + doe - 719468   (y >= 0 here, so div is plain integer division)
  epoch_ns = ((days*86400 + hh*3600 + mi*60 + ss) - sign*(oh*3600 + om*60)) * 10^9 + frac_ns

--- Number test (value rule) ---
  text matches [+-]? (digits+ ("." digits*)? | "." digits+) with ASCII digits only (no exponent, no spaces, no inf/nan);
  its value is the correctly rounded IEEE double of that text (Python float(), Go ParseFloat, Rust parse, Java parseDouble).
  Anything else (including the empty text) is a string.

--- Checksum (accumulated in message order, OBX in segment order; failed messages add nothing) ---
  messages   count of accepted messages
  rows       count of OBX rows
  num_sum    sum of the double values (IEEE double addition, in that order), compared by its 64-bit pattern
  epoch_sum  sum of every non-null epoch ns (MSH-7 and OBX-14) modulo 2^64
  str_len    sum of the lengths (characters of the latin-1 decoded record = bytes) of: control_id, PV1-3 raw text, PID-3 first
             component, and per OBX: OBX-3, OBX-4, OBX-6, OBX-11 text and the value when it is a string
  canonical string: "messages:rows:<num_sum bits as 16 hex digits>:epoch_sum:str_len"

--- The record definition (what each contestant's glue extracts per message) ---
  control_id = MSH-10 text (required, non-empty); msh7 = epoch_ns(MSH-7) (required, non-null); MSH-12 raw text (required,
  non-empty, not otherwise used); bed = PV1-3 raw field text (first
  PV1; "" if none); pid3 = first component of the first repetition of PID-3 (first PID; "" if none); per OBX (every OBX segment):
  OBX-3 raw text, OBX-4 raw text, value = number(OBX-5 raw text) else the raw text, OBX-6 raw text, OBX-11 raw text,
  epoch_ns(OBX-14). A field absent from a short segment is "". "Raw text" = the field exactly as written in the message
  (separators included), as far as the library can give it back. A message the library cannot parse, or without a
  parseable MSH-7, a non-empty MSH-10 or a non-empty MSH-12, raises (counted as one error), for every contestant.
"""
import re
import struct
from datetime import date as _date
from functools import reduce
from operator import add

MASK64 = (1 << 64) - 1
_TS = re.compile(r"(\d{4})(?:(\d\d)(?:(\d\d)(?:(\d\d)(?:(\d\d)(?:(\d\d)(?:\.(\d{1,9}))?)?)?)?)?)?(?:([+-])(\d\d)(\d\d))?(?=[\^~]|\Z)",
                 re.ASCII)
_TS14 = re.compile(r"(\d{4})(\d\d)(\d\d)(\d\d)(\d\d)(\d\d)(?:([+-])(\d\d)(\d\d))?(?=[\^~]|\Z)", re.ASCII)  # the common full form, no fraction
_I2 = {"%02d" % i: i for i in range(100)}  # 2-digit text -> int (digit groups of _TS are ASCII, so every key is present)
_EPOCH_ORD = _date(1970, 1, 1).toordinal()
_NUM = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)\Z", re.ASCII)


def epoch_ns(text):
    """frugal: ISS-167, ISS-179  HL7 timestamp text -> UTC epoch nanoseconds (int) or None; the grammar is in the module docstring.
    The text up to the first `^` or `~` is the timestamp (no timestamp character is a separator, so the regex simply has to end at
    one); the civil-date validation and day count are `datetime.date`'s (proleptic Gregorian, year 1..9999, same leap rule) and
    the 2-digit parts are looked up, not parsed: the same value as the Hinnant routine of the docstring for every input."""
    m = _TS14.match(text)
    if m is not None:  # YYYYMMDDHHMMSS[+-ZZZZ]: no fraction
        y, mo, d, hh, mi, ss, sign, oh, om = m.groups()
        frac = None
    else:
        m = _TS.match(text)
        if m is None:
            return None
        y, mo, d, hh, mi, ss, frac, sign, oh, om = m.groups()
    if ss is not None:  # the full form
        mo = _I2[mo]
        d = _I2[d]
        hh = _I2[hh]
        mi = _I2[mi]
        ss = _I2[ss]
    else:
        mo = _I2[mo] if mo else 1
        d = _I2[d] if d else 1
        hh = _I2[hh] if hh else 0
        mi = _I2[mi] if mi else 0
        ss = 0
    if hh > 23 or mi > 59 or ss > 59:
        return None
    try:
        days = _date(int(y), mo, d).toordinal() - _EPOCH_ORD
    except ValueError:  # year 0000, month 0 / > 12, day 0 / past the end of the month
        return None
    off = 0
    if sign:
        oh, om = _I2[oh], _I2[om]
        if oh > 23 or om > 59:
            return None
        off = (oh * 3600 + om * 60) * (1 if sign == "+" else -1)
    ns = int(frac.ljust(9, "0")) if frac else 0
    return (days * 86400 + hh * 3600 + mi * 60 + ss - off) * 1_000_000_000 + ns


def check_required(control_id, msh7_text, version_id):
    """frugal: ISS-167  the shared required-MSH-field rule: -> msh7 epoch ns, or raises ValueError (one error for the message)."""
    if not control_id:
        raise ValueError("MSH-10 missing")
    if not version_id:
        raise ValueError("MSH-12 missing")
    t = epoch_ns(msh7_text)
    if t is None:
        raise ValueError("MSH-7 missing or invalid")
    return t


def number(text):
    """frugal: ISS-167  the double for a numeric text (see docstring) or None."""
    return float(text) if _NUM.match(text) else None


# frugal: ISS-179  the shared bulk form of the number rule for `extract/3`: all tokens of a list (or of delimited texts) are tested
# with ONE regex pass over their `\x1f`-joined text and the matches converted in C (map(float)) and added by reduce(add): the same
# rule (`_NUM`), the same doubles, the same sequential left-to-right additions as `for t in tokens: total += float(t)`.
# (`sum()` is NOT used: CPython 3.12 sums floats with compensation, which changes the last bits.) A token boundary is the start /
# end of the text or a separator; a token holding the joiner itself, or a separator made of number characters, takes the
# per-token path, so the result is the definition's for every input.
_SEP = "\x1f"
_NUM_CHARS = frozenset("0123456789+-.")
_NUM_BODY = r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)"
_NUMS = re.compile(r"(?<![^\x1f])" + _NUM_BODY + r"(?![^\x1f])")
_SPLIT_RES = {}  # (comp, rep) -> compiled bulk regex over a joined OBX-5 text
_NUM_MATCH = _NUM.match


def _numbers_loop(tokens, total):
    """The definition, token by token (also the fallback of numbers_sum): -> (count, sequential double sum)."""
    n = 0
    for t in tokens:
        if _NUM_MATCH(t):
            n += 1
            total += float(t)
    return n, total


_DEL_NUM = ("0123456789+-." + _SEP).encode("ascii")  # bytes.translate(None, ...) deletes these: what is left is a non-number char


def _fast_sum(good, total):
    """-> running sum of `good` (non-empty tokens drawn only from [0-9+-.]: float() accepts exactly the rule's tokens among them, so
    it either converts every one or raises ValueError) or None; strictly sequential, never sum()."""
    try:
        return reduce(add, map(float, good), total)
    except ValueError:  # e.g. "1.2.3", "-", ".": not numbers by the rule, the regex path sorts them out
        return None


def numbers_sum(tokens, total):
    """frugal: ISS-179  -> (count, running sum) of the tokens that are numbers by the shared rule, each added to `total` in
    turn (one sequential double sum over the stream); other tokens (empty, exponent, inf/nan, spaces, ...) add nothing."""
    k = len(tokens)
    if k < 2:
        if k and _NUM_MATCH(tokens[0]):
            return 1, total + float(tokens[0])
        return 0, total
    joined = _SEP.join(tokens)
    if joined.count(_SEP) != k - 1:  # a token contains the joiner: boundaries are ambiguous
        return _numbers_loop(tokens, total)
    try:
        pure = not joined.encode("ascii").translate(None, _DEL_NUM)  # only digits, sign and point (and the joiner)
    except UnicodeEncodeError:
        pure = False
    if pure:  # no exponent/inf/nan/space/underscore/non-ASCII digit can be in a token: float() == the rule
        good = list(filter(None, tokens))
        t = _fast_sum(good, total)
        if t is not None:
            return len(good), t
    vals = _NUMS.findall(joined)
    if not vals:
        return 0, total
    return len(vals), reduce(add, map(float, vals), total)


def numbers_in_texts(texts, comp, rep, total):
    """frugal: ISS-179  the OBX-5 form of numbers_sum for raw field texts (non-empty `str`s) whose tokens are delimited by the
    single characters `comp` and `rep` (MSH-2): -> (token count, numeric count, running sum); the tokens are those of
    text.replace(rep, comp).split(comp) over every text, in order, as the per-token definition."""
    k = len(texts)
    if not k:
        return 0, 0, total
    joined = _SEP.join(texts)
    if (len(comp) != 1 or len(rep) != 1 or comp in _NUM_CHARS or rep in _NUM_CHARS or comp == _SEP or rep == _SEP
            or joined.count(_SEP) != k - 1):
        toks = []
        for t in texts:
            toks.extend((t.replace(rep, comp) if rep != comp else t).split(comp))
        c, total = _numbers_loop(toks, total)
        return len(toks), c, total
    ent = _SPLIT_RES.get((comp, rep))
    if ent is None:
        cls = "[^" + _SEP + re.escape(comp) + re.escape(rep) + "]"
        try:
            dele = _DEL_NUM + (comp + rep).encode("ascii")
        except UnicodeEncodeError:
            dele = None
        ent = _SPLIT_RES[(comp, rep)] = (re.compile(r"(?<!" + cls + ")" + _NUM_BODY + "(?!" + cls + ")"), dele)
    rx, dele = ent
    ntok = k + joined.count(comp)
    if rep != comp:
        ntok += joined.count(rep)
    if dele is not None:
        try:
            pure = not joined.encode("ascii").translate(None, dele)
        except UnicodeEncodeError:
            pure = False
        if pure:  # every token is made of [0-9+-.] only (or empty)
            toks = (joined.replace(rep, comp) if rep != comp else joined).replace(_SEP, comp).split(comp)
            good = list(filter(None, toks))
            t = _fast_sum(good, total)
            if t is not None:
                return ntok, len(good), t
    vals = rx.findall(joined)
    if not vals:
        return ntok, 0, total
    return ntok, len(vals), reduce(add, map(float, vals), total)


class Checksum:
    """frugal: ISS-167  accumulates the records of accepted messages into the five checksum numbers."""
    __slots__ = ("messages", "rows", "num_sum", "epoch_sum", "str_len")

    def __init__(self):
        self.reset()

    def reset(self):
        self.messages = self.rows = self.epoch_sum = self.str_len = 0
        self.num_sum = 0.0

    def add(self, control_id, msh7, bed, pid3, obx):
        """One accepted message. msh7: epoch ns (int); obx: iterable of (obx3, obx4, value, obx6, obx11, obx14_ns|None),
        value a float or a str. Values are added to num_sum one by one, in order (the rounding is part of the definition)."""
        n = len(control_id) + len(bed) + len(pid3)
        e = msh7
        acc = self.num_sum
        rows = 0
        for t3, t4, v, t6, t11, t14 in obx:
            rows += 1
            n += len(t3) + len(t4) + len(t6) + len(t11)
            if v.__class__ is float:
                acc += v
            else:
                n += len(v)
            if t14 is not None:
                e += t14
        self.num_sum = acc
        self.messages += 1
        self.rows += rows
        self.epoch_sum = (self.epoch_sum + e) & MASK64
        self.str_len += n

    def value(self):
        return (self.messages, self.rows, self.num_sum, self.epoch_sum, self.str_len)


ACC = Checksum()


def format_checksum(c):
    """frugal: ISS-167  canonical comparison string of a Checksum (or its value() tuple)."""
    m, r, f, e, n = c.value() if isinstance(c, Checksum) else c
    return f"{m}:{r}:{struct.pack('>d', f).hex()}:{e}:{n}"
