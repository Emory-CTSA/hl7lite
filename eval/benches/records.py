"""Shared pieces of the equal-work `records` benchmark task (ISS-167; definition in eval/benches/SPEC.md, plan Q3).

One module every contestant's glue uses, so that the numbers they produce are comparable:
  * `timestamp_ns(text)`  explicit-offset HL7 timestamp -> UTC epoch nanoseconds with Python datetime (ISS-194);
  * `number(text)`     "is this text a number" test, shared by every contestant;
  * `Checksum` / `ACC` accumulation of the per-message records into the five checksum numbers;
  * `format_checksum`  the canonical string compared across contestants (and later across languages, Q4).

The accumulation is meant to be re-implemented unchanged in Go, Rust and Java.

--- Timestamp rule (ISS-194) ---
  Benchmark data always carries an explicit UTC offset: YYYYMMDDHHMMSS[.F{1,9}]+/-HHMM, the whole field text (no trimming). Each
  contestant converts it with its own language's date/time facility (Python datetime, Go time, Java java.time, C++ hl7core
  TimeParser; Rust: see eval/benches/RESULTS_NOTES.md) and takes the UTC epoch in nanoseconds; there is no shared calendar routine.
  Text that facility rejects (empty, junk, out-of-range part) is null. Offset-less / short forms are local per the site profile
  (REQ-020), tested in eval/tests/core/time_test.cpp and eval/tests/python/test_hl7core_time_golden.py, never benchmarked.
A null OBX-14 contributes nothing to the checksum; a null MSH-7 is a required-field error (the message is rejected).
MSH-7, MSH-10 and MSH-12 (version id) are the required MSH fields: an empty/absent one rejects the message (MSH-12 is only checked, not summed).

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
  control_id = MSH-10 text (required, non-empty); msh7 = timestamp_ns(MSH-7) (required, non-null); MSH-12 raw text (required,
  non-empty, not otherwise used); bed = PV1-3 raw field text (first
  PV1; "" if none); pid3 = first component of the first repetition of PID-3 (first PID; "" if none); per OBX (every OBX segment):
  OBX-3 raw text, OBX-4 raw text, value = number(OBX-5 raw text) else the raw text, OBX-6 raw text, OBX-11 raw text,
  timestamp_ns(OBX-14). A field absent from a short segment is "". "Raw text" = the field exactly as written in the message
  (separators included), as far as the library can give it back. A message the library cannot parse, or without a
  parseable MSH-7, a non-empty MSH-10 or a non-empty MSH-12, raises (counted as one error), for every contestant.
"""
import re
import struct
from datetime import datetime, timezone
from functools import reduce
from operator import add

MASK64 = (1 << 64) - 1
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_NUM = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)\Z", re.ASCII)


def timestamp_ns(text):
    """frugal: ISS-194  explicit-offset HL7 timestamp text -> UTC epoch nanoseconds (int) or None, by datetime.strptime and timedelta
    arithmetic. strptime's %f takes 1..6 fraction digits (microseconds): a 7..9 digit fraction is None here (core accepts it)."""
    try:
        dt = datetime.strptime(text, "%Y%m%d%H%M%S.%f%z" if "." in text else "%Y%m%d%H%M%S%z")
    except ValueError:
        return None
    d = dt - _EPOCH
    return (d.days * 86400 + d.seconds) * 1_000_000_000 + d.microseconds * 1000


def check_required(control_id, msh7_text, version_id):
    """frugal: ISS-167  the shared required-MSH-field rule: -> msh7 epoch ns, or raises ValueError (one error for the message)."""
    if not control_id:
        raise ValueError("MSH-10 missing")
    if not version_id:
        raise ValueError("MSH-12 missing")
    t = timestamp_ns(msh7_text)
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


def _f32(texts):
    """frugal: ISS-206  extract/4 float32 conversion of number-rule texts: numpy float32 (np.float32(text)), widened to Python floats
    for the sum. numpy converts the text through a double, so it may round twice; irrelevant on float32-exact data (ISS-206)."""
    import numpy as np
    return np.array(texts, dtype=np.float32).tolist()


def _f64(texts):
    return map(float, texts)


# frugal: ISS-206  extract/4 type rule. The OBX-2 value decides what an OBX-5 token contributes: `NM` and `NA` tokens are converted
# (double; float32 for `NA` in the waveform class), every other OBX-2 (ST, TX, SN, empty, absent, ...) contributes nothing.
# Waveform class: MSH-9 is `ORU^R01` (alone or followed by `^`) and the first OBR-4 starts with `69121^MDC_OBS_WAVE_` (literal `^`).
WAVE_OBR4 = "69121^MDC_OBS_WAVE_"


def is_waveform(msh9, obr4):
    return (msh9 == "ORU^R01" or msh9.startswith("ORU^R01^")) and obr4.startswith(WAVE_OBR4)


def obx_conv(obx2, wave):
    """-> None (OBX-5 adds nothing), `_f64` or `_f32`: the conversion of the OBX-5 tokens of one OBX segment."""
    if obx2 == "NM":
        return _f64
    if obx2 == "NA":
        return _f32 if wave else _f64
    return None


def _numbers_loop(tokens, total, conv=_f64):
    """The definition, token by token (also the fallback of numbers_sum): -> (count, sequential double sum)."""
    n = 0
    for t in tokens:
        if _NUM_MATCH(t):
            n += 1
            total += next(iter(conv((t,))))
    return n, total


_DEL_NUM = ("0123456789+-." + _SEP).encode("ascii")  # bytes.translate(None, ...) deletes these: what is left is a non-number char


def _fast_sum(good, total, conv=_f64):
    """-> running sum of `good` (non-empty tokens drawn only from [0-9+-.]: float() accepts exactly the rule's tokens among them, so
    it either converts every one or raises ValueError) or None; strictly sequential, never sum()."""
    try:
        return reduce(add, conv(good), total)
    except ValueError:  # e.g. "1.2.3", "-", ".": not numbers by the rule, the regex path sorts them out
        return None


def numbers_sum(tokens, total, conv=_f64):
    """frugal: ISS-179  -> (count, running sum) of the tokens that are numbers by the shared rule, each added to `total` in
    turn (one sequential double sum over the stream); other tokens (empty, exponent, inf/nan, spaces, ...) add nothing.
    `conv` (ISS-206, extract/4): `_f64` (default) or `_f32`, the conversion of the numeric texts (see obx_conv)."""
    k = len(tokens)
    if k < 2:
        if k and _NUM_MATCH(tokens[0]):
            return 1, total + next(iter(conv(tokens)))
        return 0, total
    joined = _SEP.join(tokens)
    if joined.count(_SEP) != k - 1:  # a token contains the joiner: boundaries are ambiguous
        return _numbers_loop(tokens, total, conv)
    try:
        pure = not joined.encode("ascii").translate(None, _DEL_NUM)  # only digits, sign and point (and the joiner)
    except UnicodeEncodeError:
        pure = False
    if pure:  # no exponent/inf/nan/space/underscore/non-ASCII digit can be in a token: float() == the rule
        good = list(filter(None, tokens))
        t = _fast_sum(good, total, conv)
        if t is not None:
            return len(good), t
    vals = _NUMS.findall(joined)
    if not vals:
        return 0, total
    return len(vals), reduce(add, conv(vals), total)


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
