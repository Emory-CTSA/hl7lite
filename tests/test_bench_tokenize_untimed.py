"""`tokenize` does no value work (ISS-173; bench/SPEC.md "tokenize", `tokenize/3`). The native runners (C++ hl7core, Go, Rust, Java) used to count the
lexical OBX-5 `values` inside the timed region. Now the timed region of a tokenize record is the parse (plus the segment/OBX walk) and `values`
is counted from the raw text after the timer. A timer cannot be tested directly, so this pins (1) the source shape: the tokenize path of each runner
never calls a value counter between the two clock reads, the count follows the clock read; (2) the reported counts: a smoke `tokenize` row of each
built runner carries exactly the lexical (segments, obx, values) of the oracle, in the report and its prefix, and the tag is `tokenize/4` (ISS-180).
A runner whose binary is absent is skipped (rebuild with its bench/runners/manifest.json command).
"""
import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_bench_extract_equal_work as eq  # noqa: E402  runner locators, oracle, manifest names

ROOT, BENCH, FIX = eq.ROOT, eq.BENCH, eq.FIX
run_bench = eq.run_bench
SRC = BENCH / "runners"


def _text(*parts):
    return SRC.joinpath(*parts).read_text()


# ---------------------------------------------------------------- source shape
# frugal: verifies ISS-173
def test_cpp_tokenize_returns_before_any_value_count():
    s = _text("hl7core", "hl7core_runner.cpp")
    for fn in ("static bool process(State& st, sv rec, bool extract, Checks& c)", "static bool process_router(State& st, sv rec, bool extract, Checks& c)"):
        a = s.index(fn)
        assert s.index("if (!extract) { g_sink", a) < s.index("count_rep_comp(v)", a), fn
    assert re.search(r"untimed_counts\(sv rec, Checks& c\) \{ if \(g_full \|\| g_records \|\| g_tokenize[^)]*\) lexical_counts", s)  # ISS-218 adds g_bed
    assert '"tokenize") g_tokenize = true' in s
    h = _text("cpp", "harness.hpp")  # the grouped path counts after its clock pair too
    g = h.index("auto g1 = clk::now();")
    assert "R::untimed_counts(recs[ri], c)" in h[g:g + 400]


# frugal: verifies ISS-173
def test_go_tokenize_counts_values_after_the_clock():
    s = _text("go", "main.go")
    body = s[s.index("func process(rec []byte"):]
    body = body[:body.index("\nfunc ", 10)]
    assert "rawValues" not in body
    # ISS-189: the untimed loop over the call's records follows the clock stop
    assert re.search(r"d := time\.Since\(t0\)[\s\S]{0,500}?if oks\[k\] \{[\s\S]{0,200}?rawValues\(r, &cs\)", s)
    assert re.search(r"if process\(r, extract, &pre, &pex\) \{\s*\n\s*rawValues\(r, &pre\)", s)


# frugal: verifies ISS-173
def test_rust_tokenize_counts_values_after_the_clock():
    s = _text("rust", "src", "main.rs")
    body = s[s.index("fn process(rec: &str"):s.index("fn raw_values(")]
    assert "raw_values(" not in body and "bytes().filter" not in body
    # ISS-189: the untimed loop over the call's records follows the clock stop
    assert re.search(r"let d_rec = t0\.elapsed\(\)[\s\S]{0,600}?if !records && !extract && ok \{ raw_values\(r, &mut w\.c\); \}", s)
    assert "let d = d_rec;" in s


# frugal: verifies ISS-173
def test_java_tokenize_counts_values_after_the_clock():
    s = _text("java", "Runner.java")
    # ISS-189: the timed region is one clock pair around a loop over the G records of a call.
    timed = re.search(r"long t0 = System\.nanoTime\(\);\s*(for \([^\n]*\{\s*)?boolean accepted = true;.*?long d = System\.nanoTime\(\) - t0;", s, re.S)
    assert timed and "rawValues" not in timed.group(0)
    assert re.search(r"else rawValues\(recs\[k\], p\.c\);", s[timed.end():timed.end() + 700])
    walk = s[s.index("static void walk(Structure s"):s.index("static void rawValues(")]
    assert "rawValues" not in walk.replace("// Lexical OBX.5 value count", "")


# ---------------------------------------------------------------- reported counts
def _lex(path):
    _, _, _, seg, obx, val = eq.oracle(run_bench.load_records(str(path)))
    return {"segments": seg, "obx": obx, "values": val}


# frugal: verifies ISS-173
@pytest.mark.parametrize("name", list(eq.RUNNERS))
@pytest.mark.parametrize("fixture", ["extract_edge", "vitals"])
def test_native_tokenize_row_counts_are_the_lexical_counts(name, fixture, tmp_path):
    """A smoke `--task tokenize` row through the manifest command: tag tokenize/4 (ISS-180), no errors, checks and prefix_checks = the oracle's lexical counts."""
    eq._cmd(name)
    spec = run_bench.load_manifest()[eq.MANIFEST[name]]
    f = FIX / f"{fixture}.hl7"
    lst = run_bench.write_list("g", [f], tmp_path)
    a = argparse.Namespace(budget=0.2, min_passes=1)
    row = run_bench.run_external(a, eq.MANIFEST[name], spec, "tokenize", ("g", lst, [f]), 1, tmp_path)[0]
    assert not row.get("skipped"), row
    assert row["errors"] == 0 and row["semantics"] == "tokenize/4"
    want = _lex(f)
    assert row["checks"] == want and row["prefix_checks"] == want


# frugal: verifies ISS-173
def test_cpp_grouped_tokenize_counts_after_the_group(tmp_path):
    """--group N (the sweep) takes the lexical counts after the group's clock pair, for accepted records only: same counts as group 1."""
    cmd = eq._cmd("cpp")
    f = FIX / "vitals.hl7"
    out = {}
    for g in (1, 4):
        o = tmp_path / f"g{g}.json"
        p = subprocess.run(cmd + ["--task", "tokenize", "--corpus", str(f), "--out", str(o), "--threads", "1", "--budget", "0.2", "--group", str(g), "--eq"],
                           capture_output=True, text=True, timeout=300, cwd=ROOT)
        assert p.returncode == 0, p.stderr[-300:]
        out[g] = json.loads(o.read_text())[0]
    want = _lex(f)
    assert out[1]["checks"] == out[4]["checks"] == want and out[4]["errors"] == 0
