"""Equal-work `records` benchmark task (ISS-167): Python timestamp reading vs the core table, number rule, checksum, and the
Python contestants' agreement on the committed fixtures (incl. rejected messages). frugal: verifies ISS-167
"""
import argparse
import json
import re
import struct

import pytest

import bench_support as S
from bench_support import BENCH, FIX, G, R, REC_EDGE as EDGE, EDGE_SUM, run_bench


# ---------------------------------------------------------------- timestamp, number rule, checksum
_FULL = re.compile(r"\d{14}(\.\d{1,9})?[+-]\d{4}\Z", re.ASCII)  # the benchmark timestamp form (explicit offset)


def test_timestamp_ns_agrees_with_core_table_on_explicit_offset_text():
    """frugal: verifies ISS-194  Python's datetime reading (records.timestamp_ns) gives core's value for every explicit-offset, full-form
    case of the UTC table (eval/tests/python/fixtures/profile/time_utc_table.json); fractions of 7..9 digits are the documented mismatch (datetime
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
    """Every non-empty MSH-7 / OBX-14 of the committed fixtures and (when generated) eval/benches/corpus is either an explicit-offset timestamp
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
def test_reference_reads_the_edge_fixture_per_the_definition():
    """The lexical reference of eval/benches/tests/bench_support.py (eval/benches/records.py pieces, no library) gives the hand-checked edge checksum: the
    per-contestant agreement tests in eval/benches/tests/test_bench_{ext_python,hl7core_py}.py compare against it."""
    assert S.records_reference(run_bench.load_records(str(EDGE))) == (EDGE_SUM, 4)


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


def test_msh12_is_required_by_the_shared_rule():
    """frugal: verifies ISS-167  the shared required-field rule rejects an empty MSH-12 (the per-contestant checks are in the family files)."""
    with pytest.raises(ValueError):
        R.check_required("M1", "20200101120000", "")
