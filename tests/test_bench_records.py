"""Equal-work `records` benchmark task (ISS-167): Python timestamp reading vs the core table, number rule, checksum, and the
Python contestants' agreement on the committed fixtures (incl. rejected messages). frugal: verifies ISS-167
"""
import argparse
import importlib.util
import json
import os
import re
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
EDGE_SUM = "3:13:4043400000000000:11050428599373000000:194"  # numeric sum 38.5 checked by hand; rest agreed by all contestants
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


# ---------------------------------------------------------------- timestamp, number rule, checksum
_FULL = re.compile(r"\d{14}(\.\d{1,9})?[+-]\d{4}\Z", re.ASCII)  # the benchmark timestamp form (explicit offset)


def test_timestamp_ns_agrees_with_core_table_on_explicit_offset_text():
    """frugal: verifies ISS-194  Python's datetime reading (records.timestamp_ns) gives core's value for every explicit-offset, full-form
    case of the UTC table (tests/fixtures/profile/time_utc_table.json); fractions of 7..9 digits are the documented mismatch (datetime
    holds microseconds: None)."""
    cases = json.loads((FIX / "profile" / "time_utc_table.json").read_text(encoding="utf-8"))["cases"]
    full = [c for c in cases if _FULL.match(c["in"]) and "ns" in c and c["ns"] is not None]
    assert len(full) >= 10
    long_frac = [c for c in full if len(c["in"].split(".")[-1]) - 5 > 6 and "." in c["in"]]
    bad = [(c["in"], c["ns"], R.timestamp_ns(c["in"])) for c in full if c not in long_frac and R.timestamp_ns(c["in"]) != c["ns"]]
    assert not bad, bad[:5]
    assert all(R.timestamp_ns(c["in"]) is None for c in long_frac)
    for t in ("", "notatime", "2020-01-01", "20201301120000-0500", "20200101120060-0500", "20190229120000+0000", "20200101120000"):
        assert R.timestamp_ns(t) is None, t  # junk, out-of-range part, and offset-less (never benchmark data)
    assert R.timestamp_ns("20000101120000-0500") == 946746000 * 10**9
    assert R.timestamp_ns("20000101120000.5-0500") == 946746000500000000


# frugal: verifies ISS-194
def test_benchmark_data_has_no_offset_less_timestamps():
    """Every non-empty MSH-7 / OBX-14 of the committed fixtures and (when generated) bench/corpus is either an explicit-offset timestamp
    or text that is not a bare digit string (junk, ISO date): benchmark data never relies on a zone."""
    bare = re.compile(r"\d{4,14}(\.\d+)?\Z", re.ASCII)
    files = sorted(FIX.glob("*.hl7")) + sorted((BENCH / "corpus").glob("*.hl7"))
    assert len(files) >= 10
    n = 0
    for f in files:
        for line in f.read_bytes().decode("latin-1").replace("\r\n", "\r").replace("\n", "\r").split("\r"):
            p = line.split("|")
            t = p[6] if p[0] == "MSH" and len(p) > 6 else p[14] if p[0] == "OBX" and len(p) > 14 else ""
            if t:
                n += 1
                assert not bare.match(t), (f.name, t)
    assert n > 1000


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
    f.write_bytes(b"MSH|^~\\&|A|B|C|D|20200101120000-0500||ORU^R01|N1|P|2.3\rOBX|1|NM|x^y||1|u\n\n")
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
    hdr = "MSH|^~\\&|A|B|C|D|20200101120000-0500||ORU^R01|%s|P|2.3\r"
    msgs = [hdr % "R1" + "OBX|1|NM|a||1\rOBX\rOBX||||\rOBX|4|ST|b||x", hdr % "R2" + "PID|1||p", hdr % "R3" + "OBX|"]
    fn = G.make("hl7core-py")
    c, e = G.stream_checksum(fn, [msgs])
    assert c.split(":")[:2] == ["3", "4"] and e == 0  # R1: 4 rows, R2: 0, R3: the documented 0 (python-hl7 would count 1)
    assert G.stream_checksum(G.make("python-hl7"), [msgs])[0].split(":")[:2] == ["3", "5"]


def test_msh12_is_required_for_every_contestant():
    """frugal: verifies ISS-167  owner decision: MSH-7, MSH-10 and MSH-12 are required; a message missing MSH-12 (absent or empty) is one error."""
    ok = "MSH|^~\\&|A|B|C|D|20200101120000-0500||ORU^R01|M1|P|2.3\rOBX|1|NM|x^y||1|u"
    no12 = "MSH|^~\\&|A|B|C|D|20200101120000-0500||ORU^R01|M1|P\rOBX|1|NM|x^y||1|u"
    empty12 = "MSH|^~\\&|A|B|C|D|20200101120000-0500||ORU^R01|M1|P|\rOBX|1|NM|x^y||1|u"
    for name in _inproc():
        c, e = G.stream_checksum(G.make(name), [[ok, no12, empty12]])
        assert (c.split(":")[:2], e) == (["1", "1"], 2), name
    with pytest.raises(ValueError):
        R.check_required("M1", "20200101120000", "")


def test_hl7apy_rep_handles_an_unnamed_component():
    """frugal: verifies REQ-034  hl7apy_text.rep used to raise AttributeError on a component whose name is None (the third
    component of MSH-9 `ORU^R01^ORU_R01`); it must return the field text unchanged."""
    pytest.importorskip("hl7apy")
    from hl7apy.parser import parse_message

    txt = "MSH|^~\\&|A|B|C|D|20200101000000+0000||ORU^R01^ORU_R01|1|P|2.5\rPID|1\r"
    m = parse_message(txt, find_groups=False)
    _, rep, er7 = G.hl7apy_text()
    field = next(c for c in m.msh.children if c.name == "MSH_9")
    assert rep(field) == "ORU^R01^ORU_R01" == er7(field)
