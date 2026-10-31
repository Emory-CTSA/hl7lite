"""Equal-work `records` benchmark task (ISS-167): shared epoch routine vs the golden table, number rule, checksum, and the
Python contestants' agreement on the committed fixtures (incl. rejected messages). frugal: verifies ISS-167
"""
import argparse
import importlib.util
import json
import os
import struct
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
BENCH = ROOT / "bench"
FIX = ROOT / "tests" / "fixtures"
sys.path.insert(0, str(BENCH))
import records as R  # noqa: E402
import records_glue as G  # noqa: E402
import run_bench  # noqa: E402

EDGE = FIX / "records_edge.hl7"
# edge file: 7 messages, 3 accepted (E1 E2 E7) with 13 OBX; E3 (no MSH-12), MSH-10 empty, MSH-7 invalid, MSH-7 empty are rejected (4 errors)
EDGE_SUM = "3:13:4043400000000000:12628204199373000000:194"  # numeric sum 38.5 checked by hand; rest agreed by all contestants
FIXTURES = ("adt", "alarm", "lab", "vitals", "waveform", "repeats", "corpus_lf", "corpus_crlf", "records_edge")
CORPUS = ("adt", "alarm", "lab", "vitals", "waveform", "mixed")  # bench/corpus (generated, not committed): first records


def _ref(version):
    p = ROOT / "build" / "refs" / f"hl7lite-{version}"
    return p if (p / "hl7lite").is_dir() else None


def _run_glue(contestant, files, limit=None, ref=None):
    env = dict(os.environ)
    if ref:
        env["PYTHONPATH"] = str(ref) + os.pathsep + env.get("PYTHONPATH", "")
        env["HL7LITE_REF"] = str(ref)
    else:
        env.pop("HL7LITE_REF", None)
    cmd = [sys.executable, str(BENCH / "records_glue.py"), contestant, *map(str, files)]
    if limit:
        cmd += ["--limit", str(limit)]
    p = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=600)
    assert p.returncode == 0, p.stderr[-300:]
    return {line.split()[1]: line.split()[2:] for line in p.stdout.splitlines()}  # file -> [checksum, errors]


def _inproc():
    return ("python-hl7", "hl7apy") + (("hl7core-py",) if importlib.util.find_spec("hl7core") else ())


# ---------------------------------------------------------------- epoch routine, number rule, checksum
def test_epoch_matches_golden_table():
    doc = json.loads((BENCH / "records_golden.json").read_text(encoding="utf-8"))
    cases = doc["cases"]
    assert len(cases) >= 60 and any(e is None for _, e in cases) and any(e is not None for _, e in cases)
    bad = [(t, e, R.epoch_ns(t)) for t, e in cases if R.epoch_ns(t) != e]
    assert not bad, bad[:5]


def test_epoch_offset_and_utc_default():
    assert R.epoch_ns("20000101120000-0500") == R.epoch_ns("20000101170000") == 946746000 * 10**9
    assert R.epoch_ns("20000101120000+0000") == R.epoch_ns("20000101120000")  # offset-less = UTC


@pytest.mark.parametrize("text,want", [("12.5", 12.5), ("+5", 5.0), ("-.5", -0.5), ("5.", 5.0), ("007", 7.0), ("0", 0.0),
                                       ("1e3", None), ("", None), (" 5", None), ("5 ", None), ("1,5", None), ("nan", None),
                                       ("inf", None), ("1^2", None), ("-", None), (".", None), ("٣", None)])
def test_number_rule(text, want):
    assert R.number(text) == want


def test_checksum_format_and_order():
    c = R.Checksum()
    c.add("ab", R.MASK64, "c", "d", [("x", "y", 0.1, "z", "w", None), ("x", "", "str", "", "", 5)])
    c.add("e", 7, "", "", [("", "", 0.2, "", "", 1)])
    assert c.value()[:2] == (2, 3)
    assert c.value()[3] == (R.MASK64 + 5 + 7 + 1) & R.MASK64  # epoch ns sums wrap modulo 2^64
    assert c.value()[4] == 13  # control_id, bed, pid3, OBX-3/4/6/11 texts and string values; numbers excluded
    assert c.value()[2] == 0.1 + 0.2  # sequential IEEE addition, in order
    assert R.format_checksum(c) == f"2:3:{struct.pack('>d', 0.1 + 0.2).hex()}:{c.value()[3]}:{c.value()[4]}"


# ---------------------------------------------------------------- the glue
def test_hl7core_py_has_a_records_glue():
    """frugal: verifies ISS-167  hl7core-py meets the definition through the generic Extractor (no bindings, extras column)."""
    pytest.importorskip("hl7core")
    assert G.make("hl7core-py") is not None and G.make("nope") is None
    assert run_bench.MAKERS["hl7core-py"]  # still a measured contestant for the other tasks


def test_accepts_and_rejects_per_the_definition():
    for name in _inproc():
        fn = G.make(name)
        c, e = G.stream_checksum(fn, [run_bench.load_records(str(EDGE))])
        assert (c, e) == (EDGE_SUM, 4), name


def test_contestants_agree_on_fixtures():
    files = [FIX / f"{n}.hl7" for n in FIXTURES]
    got = {}
    for name in _inproc():
        got[name] = _run_glue(name, files)
    for v in ("0.1.0", "0.1.5", "0.2.0"):
        ref = _ref(v)
        if ref is not None:
            got[f"hl7lite-{v}"] = _run_glue("hl7lite", files, ref=ref)
    assert len(got) >= 2
    first = next(iter(got.values()))
    for name, per in got.items():
        assert per == first, (name, {k: (per[k], first[k]) for k in per if per[k] != first[k]})
    assert first["records_edge.hl7"] == [EDGE_SUM, "4"]
    assert all(first[f"{n}.hl7"][1] == "0" for n in FIXTURES if n != "records_edge")


def test_contestants_agree_on_corpus_heads():
    files = [BENCH / "corpus" / f"{n}.hl7" for n in CORPUS]
    if not all(f.exists() for f in files):
        pytest.skip("bench/corpus not generated")
    got = {name: _run_glue(name, files, 10) for name in _inproc()}
    for v in ("0.1.0", "0.1.5", "0.2.0"):
        ref = _ref(v)
        if ref is not None:
            got[f"hl7lite-{v}"] = _run_glue("hl7lite", files, 10, ref=ref)
    first = next(iter(got.values()))
    for name, per in got.items():
        assert per == first, name
    assert all(v[1] == "0" for v in first.values())


def test_documented_library_limits(tmp_path):
    """RESULTS_NOTES.md: hl7lite's HierarchicalMessage needs PID, PV1 and an OBR before any OBX (its extract has the same limit):
    such a message is one error there and accepted by the others; the row then differs in `messages` (not comparable)."""
    f = tmp_path / "noperson.hl7"
    f.write_bytes(b"MSH|^~\\&|A|B|C|D|20200101120000||ORU^R01|N1|P|2.3\rOBX|1|NM|x^y||1|u\n\n")
    for name in _inproc():
        assert _run_glue(name, [f])["noperson.hl7"][1] == "0", name
    ref = _ref("0.2.0")
    if ref is not None:
        assert _run_glue("hl7lite", [f], ref=ref)["noperson.hl7"][1] == "1"


def test_compare_flags_a_mismatch_never_hides_it():
    base = {"task": "records", "class": "k", "messages": 5, "version": "v"}
    ok = {**base, "contestant": "a", "records_checksum": {"prefix": "1:1:0:0:1", "full": "5:9:0:1:7"}}
    same = {**base, "contestant": "b", "records_checksum": {"prefix": "1:1:0:0:1", "full": "5:9:0:1:7"}}
    off = {**base, "contestant": "c", "records_checksum": {"prefix": "1:1:0:0:1", "full": "5:9:0:1:8"}}
    assert G.compare([ok, same]) == []
    (m,) = G.compare([ok, same, off])
    assert m["scope"] == "full" and m["task"] == "records" and set(m["values"]) == {"a", "b", "c"}
    assert run_bench.compare([ok, same, off]) == [m]  # run_bench.compare reports it too
    sub = {**off, "msgs_subset": True}  # a subset row is not compared on the full checksum
    assert G.compare([ok, sub]) == []
    cap = {**off, "capped_bytes": 1000, "records_checksum": {"prefix": "other", "full": None}}
    assert G.compare([ok, cap], run_bench.EQUIV_PREFIX_BYTES) == []  # shorter than the prefix window: not compared
    assert len(G.compare([ok, cap])) == 1


def test_child_run_row_carries_the_checksum(tmp_path):
    out = tmp_path / "row.json"
    a = argparse.Namespace(contestant="python-hl7", task="records", corpus=str(EDGE), corpus_list=None, threads=1, budget=5,
                           min_passes=1, no_warmup=True, label="edge", out=str(out), child_group=None)
    run_bench.child_run(a)
    row = json.loads(out.read_text())["row"]
    assert row["semantics"] == "records/1" and row["errors"] == 4 and row["messages"] == 7
    assert row["records_checksum"] == {"prefix": EDGE_SUM, "full": EDGE_SUM}
    assert row["checks"]["segments"] > 0 and row["checks"]["obx"] == 13
    # frugal: verifies ISS-167  prefix and full counts are of the same set (the accepted messages), not prefix = every record
    assert row["prefix_checks"] == dict(row["checks"], values=None) and row["prefix_checks"]["obx"] == 13
    assert "records_checksum" in run_bench.ROW_KEYS and run_bench.clean_row(row)["records_checksum"]


def test_hl7core_py_obx_row_counting(tmp_path):
    """frugal: verifies ISS-167  the Extractor stores only non-empty fields: empty OBX segments are still rows when the message has
    another OBX (store_rows has one row per OBX); a message whose only OBX is entirely empty counts 0 rows (RESULTS_NOTES.md)."""
    pytest.importorskip("hl7core")
    hdr = "MSH|^~\\&|A|B|C|D|20200101120000||ORU^R01|%s|P|2.3\r"
    msgs = [hdr % "R1" + "OBX|1|NM|a||1\rOBX\rOBX||||\rOBX|4|ST|b||x", hdr % "R2" + "PID|1||p", hdr % "R3" + "OBX|"]
    fn = G.make("hl7core-py")
    c, e = G.stream_checksum(fn, [msgs])
    assert c.split(":")[:2] == ["3", "4"] and e == 0  # R1: 4 rows, R2: 0, R3: the documented 0 (python-hl7 would count 1)
    assert G.stream_checksum(G.make("python-hl7"), [msgs])[0].split(":")[:2] == ["3", "5"]


def test_msh12_is_required_for_every_contestant():
    """frugal: verifies ISS-167  owner decision: MSH-7, MSH-10 and MSH-12 are required; a message missing MSH-12 (absent or empty) is one error."""
    ok = "MSH|^~\\&|A|B|C|D|20200101120000||ORU^R01|M1|P|2.3\rOBX|1|NM|x^y||1|u"
    no12 = "MSH|^~\\&|A|B|C|D|20200101120000||ORU^R01|M1|P\rOBX|1|NM|x^y||1|u"
    empty12 = "MSH|^~\\&|A|B|C|D|20200101120000||ORU^R01|M1|P|\rOBX|1|NM|x^y||1|u"
    for name in _inproc():
        c, e = G.stream_checksum(G.make(name), [[ok, no12, empty12]])
        assert (c.split(":")[:2], e) == (["1", "1"], 2), name
    with pytest.raises(ValueError):
        R.check_required("M1", "20200101120000", "")


# ---------------------------------------------------------------- ISS-179: the faster epoch routine is the docstring's routine
import re as _re  # noqa: E402

_REF_TS = _re.compile(r"(\d{4})(?:(\d\d)(?:(\d\d)(?:(\d\d)(?:(\d\d)(?:(\d\d)(?:\.(\d{1,9}))?)?)?)?)?)?(?:([+-])(\d\d)(\d\d))?\Z",
                      _re.ASCII)
_REF_DIM = (31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31)


def _ref_epoch_ns(text):
    """The routine exactly as the module docstring states it (cut at ^/~, grammar, ranges, Hinnant days_from_civil)."""
    for sep in ("^", "~"):
        i = text.find(sep)
        if i >= 0:
            text = text[:i]
    m = _REF_TS.match(text)
    if m is None:
        return None
    y, mo, d, hh, mi, ss, frac, sign, oh, om = m.groups()
    y = int(y)
    mo, d, hh, mi, ss = (int(mo) if mo else 1), (int(d) if d else 1), (int(hh) if hh else 0), (int(mi) if mi else 0), (int(ss) if ss else 0)
    leap = y % 4 == 0 and (y % 100 != 0 or y % 400 == 0)
    if y < 1 or not 1 <= mo <= 12 or hh > 23 or mi > 59 or ss > 59:
        return None
    if not 1 <= d <= _REF_DIM[mo - 1] + (1 if mo == 2 and leap else 0):
        return None
    off = 0
    if sign:
        oh, om = int(oh), int(om)
        if oh > 23 or om > 59:
            return None
        off = (oh * 3600 + om * 60) * (1 if sign == "+" else -1)
    y2 = y - (1 if mo <= 2 else 0)
    era = y2 // 400
    yoe = y2 - 400 * era
    doy = (153 * (mo + (-3 if mo > 2 else 9)) + 2) // 5 + d - 1
    days = 146097 * era + 365 * yoe + yoe // 4 - yoe // 100 + doy - 719468
    ns = int(frac.ljust(9, "0")) if frac else 0
    return (days * 86400 + hh * 3600 + mi * 60 + ss - off) * 1_000_000_000 + ns


def test_epoch_ns_equals_the_documented_routine_on_random_text():
    """frugal: verifies ISS-179  records.epoch_ns (regex fast path + datetime.date day count) returns the same value / None as the
    docstring's Hinnant routine on seeded random timestamps (valid, out-of-range, leap days, offsets, fractions, partial forms, junk
    tails, ^ ~ cuts) and on the golden table."""
    import random
    rnd = random.Random(179)
    cases = [t for t, _ in json.loads((BENCH / "records_golden.json").read_text(encoding="utf-8"))["cases"]]
    cases += ["", "^", "~2000", "2000^x", "20000229", "19000229", "20000230", "00010101", "00000101", "99991231235959", "20001301",
              "20000100", "20000101240000", "20000101126000", "20000101120060", "20000101120000+2400", "20000101120000+0060", "2000010112000",
              "20000101120000\n", "20000101120000 ", "٢000", "20000101120000.1234567890", "20000101120000.123456789-2359"]
    for _ in range(6000):
        y = rnd.choice([1, 4, 1900, 1970, 2000, 2024, 2100, 9999, rnd.randint(0, 9999)])
        parts = [f"{y:04d}", f"{rnd.choice([1, 2, 12, rnd.randint(0, 13)]):02d}", f"{rnd.choice([1, 28, 29, 30, 31, rnd.randint(0, 32)]):02d}",
                 f"{rnd.randint(0, 25):02d}", f"{rnd.randint(0, 61):02d}", f"{rnd.randint(0, 61):02d}"]
        t = "".join(parts[:rnd.choice([1, 2, 3, 4, 5, 6, 6, 6])])
        if len(t) == 14 and rnd.random() < 0.3:
            t += "." + str(rnd.randint(0, 10**rnd.randint(1, 10)))
        if rnd.random() < 0.4:
            t += rnd.choice("+-") + f"{rnd.randint(0, 24):02d}{rnd.randint(0, 61):02d}"
        t += rnd.choice(["", "", "", "^X", "~Y", "x", " ", "^", "\n"])
        cases.append(t)
    bad = [(t, _ref_epoch_ns(t), R.epoch_ns(t)) for t in cases if R.epoch_ns(t) != _ref_epoch_ns(t)]
    assert not bad, bad[:5]
    assert sum(_ref_epoch_ns(t) is not None for t in cases) > 1500
