"""Batch.extras_table / Batch.extras_numbers (ISS-181): bulk selection and numeric decode over the generic Extractor's extras column."""
import random
import re
import struct

import numpy as np
import pytest

import hl7core

pytestmark = pytest.mark.skipif(not getattr(hl7core, "HAS_EXTRAS_TABLE", False), reason="installed hl7core predates ISS-181")

HEAD = "MSH|^~\\&|A|B|C|D|20250101120000||ORU^R01|C1|P|2.5\r"
NUM = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)\Z", re.ASCII)


def _store(msg):
    ex = hl7core.Extractor()
    ex.set_extras(0)
    b = hl7core.new_batch([("ex", "extras")])
    ex.store_rows(b, msg, "OBX")
    return b


def _ref_tokens(b, seg, fld, comp="^", rep="~"):
    out = []
    for s, f, r in zip(b.strings(0, 0, True), b.data(0, 2).tolist(), b.strings(0, 6, True)):
        if s == seg and f == fld:
            out.extend((r.replace(rep, comp) if rep != comp else r).split(comp))
    return out


def _check_numbers(b, comp="^", rep="~"):
    vals, ok = b.extras_numbers(0, "OBX", 5, comp, rep)
    toks = _ref_tokens(b, "OBX", 5, comp, rep)
    assert vals.dtype == np.float64 and ok.dtype == np.uint8 and len(vals) == len(ok) == len(toks)
    for t, v, k in zip(toks, vals.tolist(), ok.tolist()):
        if NUM.match(t):
            assert k == 1 and struct.pack(">d", v) == struct.pack(">d", float(t)), t
        else:
            assert k == 0 and v == 0.0, t


# frugal: verifies ISS-181
def test_extras_table_pivots_a_segment():
    b = _store(HEAD + "PID|1||123^^^X||N^M\rOBX|1|NM|x||1.5|u\rOBX|2|ST|y\rOBX|3|ST|z||abc||||||t\rOBX|4|ST\r")
    ids, fl, cols = b.extras_table(0, "OBX", (3, 5, 14, 6))
    assert ids.tolist() == [1, 2, 3] and fl.tolist() == [3, 5, 14, 6] and ids.dtype == np.int32
    assert cols == [["x", "y", "z"], ["1.5", "", "abc"], ["", "", ""], ["u", "", ""]]  # OBX 4 has no requested field: no row
    ids, fl, cols = b.extras_table(0, "OBX")
    assert fl.tolist() == sorted(fl.tolist()) and 5 in fl.tolist() and len(cols) == len(fl) and len(cols[0]) == len(ids) == 4  # all fields: every OBX with any entry
    ids, fl, cols = b.extras_table(0, "MSH", (10, 12, 2))
    assert ids.tolist() == [1] and cols == [["C1"], ["2.5"], ["^~\\&"]]
    ids, fl, cols = b.extras_table(0, "ZZZ", (1,))
    assert len(ids) == 0 and cols == [[]]


# frugal: verifies ISS-181
def test_extras_table_row_limit_and_errors():
    ex = hl7core.Extractor()
    ex.set_extras(0)
    b = hl7core.new_batch([("ex", "extras")])
    ex.store_rows(b, HEAD + "OBX|1|NM|x||1\rOBX|2|NM|y||2\r", "OBX")
    assert b.extras_table(0, "OBX", (3,))[2] == [["x", "y"]]
    assert b.extras_table(0, "OBX", (3,), row=0)[2] == [["x"]] and b.extras_table(0, "OBX", (3,), row=1)[2] == [["y"]]
    with pytest.raises(IndexError):
        b.extras_table(0, "OBX", (3,), row=9)
    with pytest.raises(ValueError):
        hl7core.new_batch([("v", "float32")]).extras_table(0, "OBX")
    with pytest.raises(ValueError):
        b.extras_numbers(0, "OBX", 5, "^^", "~")
    with pytest.raises(ValueError):
        b.extras_numbers(0, "OBX", 5, "é", "~")


# frugal: verifies ISS-181
@pytest.mark.parametrize("text", [
    "1", "0.1", "0.1~0.1^0.1", "1e3^2E1^inf^nan^-inf^+inf", "1_0^ 1^1 ^\t2^٣^1٣^0x10^1e^e1^--1^+-1^1+1^1.2.3^+^-^.^+.^-.",
    "5.^.5^+.5^-.5^-0^+0^00012^0.^-0.0", "123456789012345678901234567890^" + "1" * 400 + "^" + "9" * 330 + "^0." + "0" * 330 + "1",
    "4.9e-324^.0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000"
    "000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000"
    "000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000"
    "0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000049",
    "^^1^^2~~3^", "é^1~2", "1.7976931348623157" + "0" * 300, "0.30000000000000004^0.1^0.2^2.2250738585072014",
])
def test_extras_numbers_is_float_text_and_the_shared_rule(text):
    """Every token: is_number equals the rule regex and the double is bit-identical to Python float(text); others 0.0."""
    _check_numbers(_store(HEAD + "OBX|1|ST|x||" + text + "\r"))


# frugal: verifies ISS-181
@pytest.mark.parametrize("comp,rep,text", [("#", "$", "1#2$3.5#x"), ("1", ".", "5.2.3^1.5"), (".", "~", "1.5.2"), ("~", "~", "1~2~3"),
                                          ("-", "+", "5-2+3.5-1"), ("^", "^", "1^2")])
def test_extras_numbers_custom_and_number_character_separators(comp, rep, text):
    """Tokens are split at comp/rep first and each token is then tested, also when the separators are number characters."""
    b = _store(HEAD + "OBX|1|ST|x||" + text + "\rOBX|2|ST|x||7" + comp + "8\r")
    _check_numbers(b, comp, rep)


# frugal: verifies ISS-181
def test_extras_numbers_empty_and_missing():
    b = _store(HEAD + "OBX|1|NM|x||\rOBX|2|NM|x\r")
    vals, ok = b.extras_numbers(0, "OBX", 5)
    assert len(vals) == len(ok) == 0
    vals, ok = _store(HEAD + "OBX|1|NM|x||^\r").extras_numbers(0, "OBX", 5)
    assert ok.tolist() == [0, 0]


# frugal: verifies ISS-181
def test_extras_numbers_seeded_fuzz_against_python_float():
    """Seeded random OBX-5 texts over number-heavy and junk-heavy alphabets, many digits (long mantissas, subnormal / overflow range)."""
    rnd = random.Random(181)
    alphabets = ["0123456789", "0123456789+-.", "0123456789.^~", "0123456789+-.eE _\t^~", "012+-.^~#$é٣inanf"]
    for it in range(3000):
        al = alphabets[it % len(alphabets)]
        n = rnd.choice([3, 8, 20, 40, 400]) if it % 7 == 0 else rnd.randint(0, 9)
        texts = ["".join(rnd.choice(al) for _ in range(rnd.randint(0, n))) for _ in range(rnd.randint(1, 4))]
        msg = HEAD + "".join(f"OBX|{i + 1}|ST|x||{t}\r" for i, t in enumerate(texts))
        _check_numbers(_store(msg))
    for _ in range(2000):  # doubles written with repr-like digit counts: exact round trips and halfway cases
        x = rnd.choice([rnd.uniform(-1e3, 1e3), rnd.random() * 10 ** rnd.randint(-320, 300)])
        t = f"{x:.{rnd.randint(1, 25)}f}" if abs(x) < 1e30 else f"{x:.0f}"
        _check_numbers(_store(HEAD + f"OBX|1|ST|x||{t}\r"))


# ---------------------------------------------------------------- Batch.extras_epoch_ns: the records timestamp rule (bench/records.py)
import json
import sys
from pathlib import Path

_BENCH = Path(__file__).resolve().parents[3] / "bench"


def _records():
    sys.path.insert(0, str(_BENCH))
    import records
    return records


def _epoch(texts):
    """-> [(epoch_ns, status)] per text through one batch (a text per OBX-14), by set_id."""
    msg = HEAD + "".join(f"OBX|{i + 1}|ST|x|||||||||||{t}\r" for i, t in enumerate(texts))
    ids, ns, st = _store(msg).extras_epoch_ns(0, "OBX", 14)
    assert ids.dtype == np.int32 and ns.dtype == np.int64 and st.dtype == np.uint8
    got = dict(zip(ids.tolist(), zip(ns.tolist(), st.tolist())))
    return [got.get(i + 1) for i in range(len(texts))]


def _wrap(x):
    return (x + (1 << 63)) % (1 << 64) - (1 << 63)


def _check_epoch(texts):
    R = _records()
    for t, g in zip(texts, _epoch(texts)):
        want = R.epoch_ns(t)
        if not t:
            assert g is None  # an empty field is not stored: no slot
        elif want is None:
            assert g == (0, 0), t
        else:
            assert g == (_wrap(want), 1 if -(1 << 63) <= want < (1 << 63) else 2), (t, g, want)


# frugal: verifies ISS-181
def test_extras_epoch_ns_matches_the_golden_table():
    """All cases of bench/records_golden.json: the expected epoch ns (null = invalid)."""
    cases = json.loads((_BENCH / "records_golden.json").read_text())["cases"]
    assert len(cases) >= 73
    texts = [t for t, _ in cases if t and "|" not in t and "\r" not in t and "\n" not in t]
    got = _epoch(texts)
    exp = {t: w for t, w in cases}
    for t, g in zip(texts, got):
        w = exp[t]
        assert (g == (0, 0)) if w is None else (g == (_wrap(w), 1 if -(1 << 63) <= w < (1 << 63) else 2)), (t, g, w)


# frugal: verifies ISS-181
def test_extras_epoch_ns_forms_and_overflow():
    _check_epoch(["2000", "200006", "20000615", "2000061512", "200006151230", "20000615123045", "20000615123045.1",
                  "20000615123045.123456789", "20000615123045.1234567890", "20000615123045.", "2000061512.5", "20000615123045+0530",
                  "20000615123045-2359", "20000615123045+2400", "20000615123045+0560", "20000615123045+053", "20000615123045+05300",
                  "200006151230+0000", "2000+0100", "20000615123045^X", "20000615123045~X", "20000615123045 ", "20000615123045x",
                  "00010101", "00000101", "99991231235959.999999999", "99991231235959+2359", "00010101000000+2359", "00010101000000-2359",
                  "20000230", "20000229", "19000229", "21000229", "20000431", "20001301", "20000001", "20000100", "2000061524",
                  "20000615236000", "20000615235960", "2000١٢", "20000615٣", "abcd", "2000-06-15", "20000615123045.١", "1234567",
                  "123456789012345", "20000615123045E3", "+20000615", "20000615T1230"])


# frugal: verifies ISS-181
def test_extras_epoch_ns_seeded_fuzz_against_the_python_routine():
    rnd = random.Random(1810)
    texts = []
    for _ in range(6500):
        k = rnd.choice([4, 6, 8, 10, 12, 14, 14, 14, 3, 5, 7, 9, 13, 15, 16])
        y = rnd.choice([rnd.randint(0, 9999), rnd.randint(1900, 2100), rnd.choice([0, 1, 1600, 1900, 2000, 2100, 2262, 9999])])
        digs = f"{y:04d}" + f"{rnd.choice([rnd.randint(0, 13), rnd.randint(1, 12)]):02d}" + f"{rnd.choice([rnd.randint(0, 32), rnd.randint(1, 28)]):02d}"
        digs += f"{rnd.choice([rnd.randint(0, 24), rnd.randint(0, 23)]):02d}{rnd.choice([rnd.randint(0, 60), rnd.randint(0, 59)]):02d}"
        digs += f"{rnd.choice([rnd.randint(0, 60), rnd.randint(0, 59)]):02d}" + "".join(rnd.choice("0123456789") for _ in range(4))
        t = digs[:k]
        r = rnd.random()
        if r < 0.35 and k >= 14:
            t = t[:14] + "." + "".join(rnd.choice("0123456789") for _ in range(rnd.choice([0, 1, 3, 6, 9, 9, 10, 12])))
        elif r < 0.45:
            t += "." + "".join(rnd.choice("0123456789") for _ in range(rnd.randint(0, 3)))
        r = rnd.random()
        if r < 0.35:
            t += rnd.choice("+-") + f"{rnd.choice([rnd.randint(0, 25), rnd.randint(0, 23)]):02d}{rnd.choice([rnd.randint(0, 61), rnd.randint(0, 59)]):02d}"
        elif r < 0.4:
            t += rnd.choice(["+", "-", "+1", "+123", "+12345", "Z", " ", "e", "٣"])
        if rnd.random() < 0.1:
            t += rnd.choice(["^", "~"]) + rnd.choice(["", "x", "20000101"])
        texts.append(t)
    for i in range(0, len(texts), 500):
        _check_epoch(texts[i:i + 500])


# frugal: verifies ISS-181
def test_extras_epoch_ns_missing_and_row():
    b = _store(HEAD + "OBX|1|ST|x\rOBX|2|ST|x|||||||||||20000101\r")
    ids, ns, st = b.extras_epoch_ns(0, "OBX", 14)
    assert ids.tolist() == [2] and st.tolist() == [1]
    ids, ns, st = b.extras_epoch_ns(0, "MSH", 7)
    assert ids.tolist() == [1] and st.tolist() == [1] and ns[0] == 1735732800 * 10 ** 9
    with pytest.raises(IndexError):
        b.extras_epoch_ns(0, "OBX", 14, row=5)
