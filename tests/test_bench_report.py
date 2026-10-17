"""hl7bench report safety: whitelist schema + canary leak test (bench/run_bench.py, ISS-004).

frugal: verifies ISS-004
"""
import json
import re
import subprocess
import sys
from pathlib import Path

import pytest

RUN = Path(__file__).resolve().parent.parent / "bench" / "run_bench.py"
sys.path.insert(0, str(RUN.parent))
import run_bench  # noqa: E402

SAFE = re.compile(r"^[A-Za-z0-9._+ -]{0,200}$")
SAFE_MACHINE = re.compile(r"^[A-Za-z0-9._+ ()@:/,-]{0,200}$")
INT_KEYS = ("messages", "bytes", "passes", "peak_rss_kb", "threads", "errors")
NUM_KEYS = ("seconds", "msgs_per_s", "mb_per_s", "p50_us", "p99_us")


def _marked_message(n: int, kind: str) -> str:
    """Every field of every segment carries a unique marker (OBX.5 of NM is a non-numeric marker to force errors)."""
    k = 0

    def m():
        nonlocal k
        k += 1
        return f"CANARY{kind}{n}x{k}ZZ"

    def seg(name, nfields):
        return name + "|" + "|".join(f"{m()}^{m()}" for _ in range(nfields))

    segs = [f"MSH|^~\\&|{m()}|{m()}|{m()}|{m()}|{m()}||ORU^R01|{m()}|P|2.3",
            seg("PID", 8), seg("PV1", 5), seg("OBR", 6), seg("ZZZ", 4)]
    for i in range(4):
        segs.append(f"OBX|{i + 1}|NM|{m()}^{m()}||{m()}|{m()}||{m()}")      # non-numeric NM value
        segs.append(f"OBX|{i + 1}|ST|{m()}^{m()}||{m()}\\T\\{m()}|{m()}")   # escapes
        segs.append(f"OBX|{i + 1}|NA|{m()}||{m()}^{m()}^{m()}|{m()}")
    return "\r".join(segs)


def _malformed(n: int) -> list:
    m = f"CANARYBAD{n}ZZ"
    return [f"{m}|{m}|{m}", f"MSH|^~\\&|{m}", f"MSH{m}", f"PID|{m}\rOBX|1|NM|{m}||{m}",
            f"MSH|^~\\&|{m}\rOBX|1|{m}|{m}||{m}\rPID\rPV1", "MSH|^~\\&|\r\r\rOBX|||||||\xe9\xff" + m,
            f"MSH|^~\\&|{m}\rPID|{m}\rPV1|{m}\rOBR|{m}\rOBX|{m}"]


@pytest.fixture(scope="module")
def corpus(tmp_path_factory):
    d = tmp_path_factory.mktemp("canary")
    msgs = []
    for n in range(40):
        msgs.append(_marked_message(n, "A"))
        if n % 5 == 0:
            msgs.extend(_malformed(n))
    sep = ["\n\n", "\r\n\r\n"]
    text = "".join(m + (sep[i % 2] if i < len(msgs) - 1 else "") for i, m in enumerate(msgs))
    f = d / "adt.hl7"
    f.write_bytes(text.encode("latin-1"))
    return f, text


@pytest.fixture(scope="module")
def run(corpus, tmp_path_factory):
    f, _ = corpus
    out = tmp_path_factory.mktemp("rep") / "report.json"
    p = subprocess.run([sys.executable, str(RUN), "--task", "tokenize", "extract", "--corpus", str(f), "--out", str(out),
                        "--threads", "2", "--budget", "4", "--contestants", "hl7lite", "python-hl7", "hl7apy"],
                       capture_output=True, text=True, errors="replace", timeout=600)
    return p, out


def test_runs_and_covers_python_contestants(run):
    p, out = run
    assert p.returncode == 0
    rows = json.loads(out.read_text())
    assert {r["contestant"] for r in rows} == {"hl7lite", "python-hl7", "hl7apy"}
    assert {r["threads"] for r in rows if not r.get("skipped")} == {1, 2}


def test_report_whitelist_schema(run):
    _, out = run
    for r in json.loads(out.read_text()):
        assert set(r) <= set(run_bench.ROW_KEYS)
        assert r["schema"] == "hl7bench/1"
        if r.get("skipped"):
            assert r["skip_reason"] in run_bench.SKIP_REASONS
            continue
        for k in INT_KEYS:
            assert isinstance(r[k], int) and not isinstance(r[k], bool) and r[k] >= 0, k
        for k in NUM_KEYS:
            assert isinstance(r[k], (int, float)) and r[k] >= 0, k
        assert set(r["checks"]) == set(run_bench.CHECK_KEYS)
        assert all(v is None or isinstance(v, int) for v in r["checks"].values())
        assert set(r["machine"]) == {"cpu_model", "cores", "os"}
        for k in ("contestant", "version", "task", "class"):
            assert SAFE.match(r[k]), k
        assert all(isinstance(v, str) and SAFE_MACHINE.match(v) or isinstance(v, int) for v in r["machine"].values())


def test_canary_markers_never_leak(run, corpus):
    p, out = run
    _, text = corpus
    markers = set(re.findall(r"CANARY[A-Z]+\d+(?:x\d+)?ZZ", text))
    assert len(markers) > 500
    blobs = [out.read_text(), out.with_suffix(".equiv.json").read_text(), p.stdout, p.stderr]
    for b in blobs:
        assert "CANARY" not in b
        assert not any(mk in b for mk in markers)


def test_errors_are_counts_only(run):
    _, out = run
    rows = [r for r in json.loads(out.read_text()) if not r.get("skipped")]
    assert any(r["errors"] > 0 for r in rows)  # malformed input exercised the error path


def test_equivalence_checks_exposed(run):
    _, out = run
    eq = json.loads(out.with_suffix(".equiv.json").read_text())
    assert set(eq) == {"mismatches", "prefix_checks"}
    for m in eq["mismatches"]:
        assert set(m) <= {"scope", "class", "task", "check", "values"}


SUMMARIZE = RUN.parent / "summarize.py"
DOCS_MD = RUN.parent.parent / "docs" / "BENCHMARKS.md"


def test_summarize_explicit_report_does_not_touch_docs(tmp_path):
    """frugal: verifies ISS-004. An explicit report gets its own .md beside it; docs/BENCHMARKS.md is left alone."""
    before = DOCS_MD.read_bytes() if DOCS_MD.exists() else None
    rep = tmp_path / "phi_run.json"
    rep.write_text(json.dumps([{"schema": "hl7bench/1", "contestant": "x", "task": "extract", "class": "corpus",
                                "skipped": "failed"}]))
    p = subprocess.run([sys.executable, "-I", str(SUMMARIZE), str(rep)], capture_output=True, text=True)
    assert p.returncode == 0, p.stderr[-300:]
    assert (tmp_path / "phi_run.md").exists()
    assert (DOCS_MD.read_bytes() if DOCS_MD.exists() else None) == before


def test_summarize_refuses_to_blank_the_docs_report(tmp_path):
    """frugal: verifies ISS-004. Writing docs/BENCHMARKS.md from a report with no successful rows is refused."""
    rep = tmp_path / "empty.json"
    rep.write_text(json.dumps([{"schema": "hl7bench/1", "contestant": "x", "task": "extract", "class": "corpus",
                                "skipped": "failed"}]))
    before = DOCS_MD.read_bytes() if DOCS_MD.exists() else None
    p = subprocess.run([sys.executable, "-I", str(SUMMARIZE), str(rep), "--out", str(DOCS_MD)],
                       capture_output=True, text=True)
    assert p.returncode != 0
    assert (DOCS_MD.read_bytes() if DOCS_MD.exists() else None) == before


def test_run_bench_rejects_missing_corpus(tmp_path):
    """frugal: verifies ISS-004. A missing --corpus file is an error, not 28 silent skips."""
    out = tmp_path / "r.json"
    p = subprocess.run([sys.executable, "-I", str(RUN), "--corpus", str(tmp_path / "nope.hl7"), "--out", str(out)],
                       capture_output=True, text=True)
    assert p.returncode != 0 and "not found" in p.stderr
    assert not out.exists()
