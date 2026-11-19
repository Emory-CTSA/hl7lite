"""hl7core_bench.extras_numbers / extras_epoch_ns (ISS-193): thin benchmark-side wrappers over core's decode_numbers_f64 and
TimeParser, read back from the generic Extractor's extras column. They carry no rule of their own; the UTC table of the retired
benchmark epoch routine (eval/tests/python/fixtures/profile/time_utc_table.json, ISS-194) runs through the TimeParser wrapper here."""
import json
import random
import re
import struct
from pathlib import Path

import numpy as np
import pytest

import hl7core

try:
    import hl7core_bench as hb
except ImportError:  # an install without the _bench extension
    hb = None
pytestmark = pytest.mark.skipif(not getattr(hb, "HAS_EXTRAS_NUMBERS", False), reason="hl7core_bench (ISS-193) is not built in this install")

HEAD = "MSH|^~\\&|A|B|C|D|20250101120000+0000||ORU^R01|C1|P|2.5\r"
NUM = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)\Z", re.ASCII)
TABLE = Path(__file__).resolve().parents[4] / "eval" / "tests" / "python" / "fixtures" / "profile" / "time_utc_table.json"


def _store(msg):
    ex = hl7core.Extractor()
    ex.set_extras(0)
    b = hl7core.new_batch([("ex", "extras")])
    ex.store_rows(b, msg, "OBX")
    return b


def _tokens(b, comp="^", rep="~"):
    out = []
    for s, f, r in zip(b.strings(0, 0, True), b.data(0, 2).tolist(), b.strings(0, 6, True)):
        if s == "OBX" and f == 5:
            out.extend((r.replace(rep, comp) if rep != comp else r).split(comp))
    return out


def _check_numbers(b, comp="^", rep="~"):
    """The parsed values are, in order, the bit-identical doubles of the tokens that match the decimal rule; `tokens` counts all."""
    vals, ntok = hb.extras_numbers(b, 0, "OBX", 5, comp, rep)
    toks = _tokens(b, comp, rep)
    assert vals.dtype == np.float64 and ntok == len(toks)
    want = [float(t) for t in toks if NUM.match(t)]
    assert [struct.pack(">d", v) for v in vals.tolist()] == [struct.pack(">d", v) for v in want], toks


# frugal: verifies ISS-193
@pytest.mark.parametrize("text", [
    "1", "0.1", "0.1~0.1^0.1", "1_0^ 1^1 ^\t2^٣^1٣^0x10^--1^+-1^1+1^1.2.3^+^-^.^+.^-.", "5.^.5^+.5^-.5^-0^+0^00012^0.^-0.0",
    "123456789012345678901234567890^" + "1" * 30 + "^0." + "0" * 30 + "1", "^^1^^2~~3^", "é^1~2", "0.30000000000000004^0.1^0.2^2.2250738585072014",
])
def test_extras_numbers_values_are_the_decimal_doubles(text):
    _check_numbers(_store(HEAD + "OBX|1|ST|x||" + text + "\r"))


# frugal: verifies ISS-193
@pytest.mark.parametrize("comp,rep,text", [("#", "$", "1#2$3.5#x"), ("1", ".", "5.2.3^1.5"), (".", "~", "1.5.2"), ("~", "~", "1~2~3"),
                                          ("-", "+", "5-2+3.5-1"), ("^", "^", "1^2")])
def test_extras_numbers_custom_and_number_character_separators(comp, rep, text):
    """Tokens are split at comp/rep first and each is then decoded, also when the separators are number characters."""
    _check_numbers(_store(HEAD + "OBX|1|ST|x||" + text + "\rOBX|2|ST|x||7" + comp + "8\r"), comp, rep)


# frugal: verifies ISS-193
def test_extras_numbers_empty_and_missing():
    vals, n = hb.extras_numbers(_store(HEAD + "OBX|1|NM|x||\rOBX|2|NM|x\r"), 0, "OBX", 5)
    assert len(vals) == 0 and n == 0
    vals, n = hb.extras_numbers(_store(HEAD + "OBX|1|NM|x||^\r"), 0, "OBX", 5)
    assert len(vals) == 0 and n == 2
    with pytest.raises(ValueError):
        hb.extras_numbers(_store(HEAD + "OBX|1|NM|x||1\r"), 0, "OBX", 5, "ab", "~")
    with pytest.raises(ValueError):
        hb.extras_numbers(_store(HEAD + "OBX|1|NM|x||1\r"), 0, "OBX", 5, "é", "~")


# frugal: verifies ISS-193
def test_extras_numbers_seeded_fuzz_against_python_float():
    """Seeded random OBX-5 texts over number-heavy and junk-heavy alphabets (no exponent letters: those are the engine's, not the rule's)."""
    rnd = random.Random(193)
    alphabets = ["0123456789", "0123456789+-.", "0123456789.^~", "0123456789+-. _\t^~", "012+-.^~#$é٣"]
    for it in range(2000):
        al = alphabets[it % len(alphabets)]
        n = rnd.choice([3, 8, 20, 40]) if it % 7 == 0 else rnd.randint(0, 9)
        texts = ["".join(rnd.choice(al) for _ in range(rnd.randint(0, n))) for _ in range(rnd.randint(1, 4))]
        _check_numbers(_store(HEAD + "".join(f"OBX|{i + 1}|ST|x||{t}\r" for i, t in enumerate(texts))))
    for _ in range(1000):  # doubles with repr-like digit counts: exact round trips and halfway cases
        x = rnd.choice([rnd.uniform(-1e3, 1e3), rnd.random() * 10 ** rnd.randint(-30, 30)])
        _check_numbers(_store(HEAD + f"OBX|1|ST|x||{x:.{rnd.randint(1, 25)}f}\r"))


# frugal: verifies ISS-193
def test_extras_numbers_exponent_is_the_f64_engines_not_a_benchmark_rule():
    """core's f64 engine reads exponent forms through parse_double; the wrapper adds no restriction (exponents are test-only data)."""
    vals, n = hb.extras_numbers(_store(HEAD + "OBX|1|ST|x||1e3^2.5E-1^x\r"), 0, "OBX", 5)
    assert vals.tolist() == [1000.0, 0.25] and n == 3


def _epoch(texts):
    msg = HEAD + "".join(f"OBX|{i + 1}|ST|x|||||||||||{t}\r" for i, t in enumerate(texts))
    ids, ns, st = hb.extras_epoch_ns(_store(msg), 0, "OBX", 14)
    assert ids.dtype == np.int32 and ns.dtype == np.int64 and st.dtype == np.uint8
    got = dict(zip(ids.tolist(), zip(ns.tolist(), st.tolist())))
    return [got.get(i + 1) for i in range(len(texts))]


# frugal: verifies ISS-193
# frugal: verifies ISS-194
def test_extras_epoch_ns_matches_the_utc_table():
    """The table of the retired benchmark routine through core's TimeParser (no tz: offset-less = UTC): values, nulls (must not
    parse), values beyond int64 ns and '^' / '~' text (one field here) are errors; a 10..12 digit fraction is core's documented
    truncation (ISS-143)."""
    cases = json.loads(TABLE.read_text(encoding="utf-8"))["cases"]
    assert len(cases) >= 70
    texts = [c["in"] for c in cases if c["in"]]
    got = _epoch(texts)
    exp = {c["in"]: c for c in cases}
    bad = []
    for t, g in zip(texts, got):
        c = exp[t]
        if "wide" in c or "^" in t or "~" in t:
            ok = g == (0, 0)
        elif c["ns"] is None:
            ok = g == (0, 0) or (re.search(r"\.\d{10,}", t) is not None and g[1] == 1)
        else:
            ok = g == (c["ns"], 1)
        if not ok:
            bad.append((t, g, c))
    assert not bad, bad[:5]


# frugal: verifies ISS-193
def test_extras_epoch_ns_missing_and_row():
    b = _store(HEAD + "OBX|1|ST|x\rOBX|2|ST|x|||||||||||20000101120000-0500\r")
    ids, ns, st = hb.extras_epoch_ns(b, 0, "OBX", 14)
    assert ids.tolist() == [2] and st.tolist() == [1] and ns.tolist() == [946746000 * 10 ** 9]
    ids, ns, st = hb.extras_epoch_ns(b, 0, "MSH", 7)
    assert ids.tolist() == [1] and st.tolist() == [1] and ns[0] == 1735732800 * 10 ** 9
    with pytest.raises(IndexError):
        hb.extras_epoch_ns(b, 0, "OBX", 14, row=5)
