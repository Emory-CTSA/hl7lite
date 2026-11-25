"""hl7bench report safety: whitelist schema + canary leak test (eval/benches/run_bench.py, ISS-004).

frugal: verifies ISS-004
"""
import json
import re
import subprocess
import sys
from pathlib import Path

import pytest

RUN = Path(__file__).resolve().parent.parent / "run_bench.py"
sys.path.insert(0, str(RUN.parent))
import run_bench  # noqa: E402

SAFE = re.compile(r"^[A-Za-z0-9._+ -]{0,200}$")
SAFE_MACHINE = re.compile(r"^[A-Za-z0-9._+ ()@:/,-]{0,200}$")
INT_KEYS = ("messages", "bytes", "passes", "peak_rss_kb", "threads", "errors", "stream_files", "stream_bytes")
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
                        "--threads", "2", "--budget", "0", "--min-passes", "1", "--contestants", "hl7lite", "python-hl7", "hl7apy"],
                       capture_output=True, text=True, errors="replace", timeout=600)
    return p, out


# frugal: verifies REQ-032
def test_runs_and_covers_python_contestants(run):
    p, out = run
    assert p.returncode == 0
    rows = json.loads(out.read_text())
    assert {r["contestant"] for r in rows} == {"hl7lite", "python-hl7", "hl7apy"}
    # one-file class: effective workers = min(2, 1) = 1, so only the threads=1 row (N>1 is covered by the file-level tests)
    assert {r["threads"] for r in rows if not r.get("skipped")} == {1}


# frugal: verifies REQ-030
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
        if r["prefix_checks"] is not None:  # frugal: ISS-366  None: stream shorter than the prefix window
            assert set(r["prefix_checks"]) == set(run_bench.CHECK_KEYS)
            assert all(v is None or (isinstance(v, int) and v >= 0) for v in r["prefix_checks"].values())
        assert set(r["machine"]) == {"cpu_model", "cores", "os"}
        if "error_positions" in r:
            assert r["errors"] > 0 and len(r["error_positions"]) <= 20
            assert all(len(e) == 4 and all(isinstance(x, int) and not isinstance(x, bool) and x >= 0 for x in e)
                       for e in r["error_positions"])
        for k in ("contestant", "version", "task", "class"):
            assert SAFE.match(r[k]), k
        assert all(isinstance(v, str) and SAFE_MACHINE.match(v) or isinstance(v, int) for v in r["machine"].values())


def test_python_rows_carry_the_rss_floor(run):
    """frugal: verifies ISS-485  every measured Python row keeps its raw peak RSS and gets the no-op harness floor (one floor child per
    stream, threads and record type, shared by the rows) and the peak above it."""
    _, out = run
    rows = [r for r in json.loads(out.read_text()) if not r.get("skipped")]
    assert rows
    for r in rows:
        assert r["rss_floor_kb"] > 0 and r["rss_above_floor_kb"] == max(0, r["peak_rss_kb"] - r["rss_floor_kb"]), r["contestant"]
    assert len({r["rss_floor_kb"] for r in rows}) == 1  # str records, one stream, threads 1: one floor


def test_rss_floor_is_measured_once_and_cached(tmp_path, monkeypatch, corpus):
    """frugal: verifies ISS-485  rss_floor runs the no-op child once per (stream, threads, raw) and then answers from the cache."""
    f, _ = corpus
    lst = tmp_path / "list.txt"
    lst.write_text(f"{f}\n")
    monkeypatch.setattr(run_bench, "_FLOORS", {})
    group = ("c", lst, [str(f)])
    kb = run_bench.rss_floor(None, group, 1, True, tmp_path)
    assert isinstance(kb, int) and kb > 0
    monkeypatch.setattr(run_bench, "_launch", lambda *a, **k: pytest.fail("floor child launched twice"))
    assert run_bench.rss_floor(None, group, 1, True, tmp_path) == kb


# frugal: verifies REQ-031
# frugal: verifies REQ-030
def test_canary_markers_never_leak(run, corpus):
    p, out = run
    _, text = corpus
    markers = set(re.findall(r"CANARY[A-Z]+\d+(?:x\d+)?ZZ", text))
    assert len(markers) > 500
    blobs = [out.read_text(), out.with_suffix(".equiv.json").read_text(), p.stdout, p.stderr]
    for b in blobs:
        assert "CANARY" not in b
        assert not any(mk in b for mk in markers)


# frugal: verifies REQ-030
def test_errors_are_counts_only(run):
    _, out = run
    rows = [r for r in json.loads(out.read_text()) if not r.get("skipped")]
    assert any(r["errors"] > 0 for r in rows)  # malformed input exercised the error path


# frugal: verifies REQ-032
def test_equivalence_checks_exposed(run):
    _, out = run
    eq = json.loads(out.with_suffix(".equiv.json").read_text())
    assert set(eq) == {"mismatches", "prefix_checks"}
    for m in eq["mismatches"]:
        assert set(m) <= {"scope", "class", "task", "check", "values"}
    for e in eq["prefix_checks"]:
        assert set(e) == {"contestant", "class", "task", "threads", "prefix_checks"}
        assert set(e["prefix_checks"]) == set(run_bench.CHECK_KEYS)


SUMMARIZE = RUN.parent / "summarize.py"
DOCS_MD = RUN.parent.parent.parent / "docs" / "BENCHMARKS.md"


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


FIX = Path(__file__).resolve().parents[3] / "eval" / "tests" / "fixtures"


def _bench(args):
    return subprocess.run([sys.executable, "-I", str(RUN), "--contestants", "hl7lite", "--task", "tokenize",
                           "--threads", "1", "--budget", "0", "--min-passes", "1", *args], capture_output=True, text=True, timeout=300)


def test_group_directory_is_one_stream_and_hides_filenames(tmp_path):
    """frugal: verifies ISS-004. A --group directory is one class named by the label; file names never reach output."""
    d = tmp_path / "split"
    d.mkdir()
    (d / "SECRETNAME_a.hl7").write_bytes((FIX / "corpus_lf.hl7").read_bytes())
    (d / "SECRETNAME_b.hl7").write_bytes((FIX / "corpus_crlf.hl7").read_bytes().rstrip(b"\r\n"))  # no trailing blank line
    out = tmp_path / "r.json"
    p = _bench(["--group", "adt", str(d), "--out", str(out)])
    assert p.returncode == 0, p.stderr[-300:]
    ok = [r for r in json.loads(out.read_text()) if not r.get("skipped")]
    assert ok and {r["class"] for r in ok} == {"adt"}
    expect = len(run_bench.load_records(FIX / "corpus_lf.hl7")) + len(run_bench.load_records(FIX / "corpus_crlf.hl7"))
    assert ok[0]["messages"] == expect
    assert "SECRETNAME" not in out.read_text() + p.stdout + p.stderr


def test_corpus_outside_synthetic_dir_is_one_anonymous_stream(tmp_path):
    """frugal: verifies ISS-004. --corpus files/directories outside eval/benches/corpus form ONE class `corpus`, no names."""
    d = tmp_path / "pieces"
    d.mkdir()
    (d / "SECRETNAME_1.hl7").write_bytes((FIX / "corpus_lf.hl7").read_bytes())
    (d / "SECRETNAME_2.hl7").write_bytes((FIX / "corpus_crlf.hl7").read_bytes().rstrip(b"\r\n"))
    extra = tmp_path / "SECRETNAME_3.hl7"
    extra.write_bytes((FIX / "corpus_lf.hl7").read_bytes())
    out = tmp_path / "r.json"
    p = _bench(["--corpus", str(d), str(extra), "--out", str(out)])
    assert p.returncode == 0, p.stderr[-300:]
    ok = [r for r in json.loads(out.read_text()) if not r.get("skipped")]
    assert {r["class"] for r in ok} == {"corpus"}
    n = len(run_bench.load_records(FIX / "corpus_lf.hl7"))
    assert ok[0]["messages"] == 2 * n + len(run_bench.load_records(FIX / "corpus_crlf.hl7"))
    assert "SECRETNAME" not in out.read_text() + p.stdout + p.stderr


def test_directory_files_are_read_in_natural_order(tmp_path):
    """frugal: verifies ISS-004. part2 comes before part10 when a directory is expanded."""
    import argparse
    for name in ("part10.txt", "part2.txt", "part1.txt"):
        (tmp_path / name).write_text("MSH|^~\\&|A\r")
    a = argparse.Namespace(corpus=[str(tmp_path)], group=None, glob="*", recursive=False)
    (label, files), = run_bench.build_groups(a)
    assert label == "corpus" and [f.name for f in files] == ["part1.txt", "part2.txt", "part10.txt"]


def test_group_glob_selects_files(tmp_path):
    """frugal: verifies ISS-004. --glob narrows what a directory contributes to its group."""
    d = tmp_path / "d"
    d.mkdir()
    (d / "a.keep").write_bytes((FIX / "corpus_lf.hl7").read_bytes())
    (d / "b.skip").write_bytes((FIX / "corpus_crlf.hl7").read_bytes())
    out = tmp_path / "r.json"
    p = _bench(["--group", "g", str(d), "--glob", "*.keep", "--out", str(out)])
    assert p.returncode == 0, p.stderr[-300:]
    ok = [r for r in json.loads(out.read_text()) if not r.get("skipped")]
    assert ok[0]["messages"] == len(run_bench.load_records(FIX / "corpus_lf.hl7"))


@pytest.mark.parametrize("args,msg", [(["--group", "bad label!", "{f}"], "bad group label"),
                                      (["--group", "a", "{f}", "--group", "a", "{f}"], "duplicate group label"),
                                      (["--group", "a", "{d}"], "no non-empty files")])
def test_group_argument_errors(tmp_path, args, msg):
    """frugal: verifies ISS-004. Bad labels, duplicate labels and empty groups fail before any benchmarking."""
    f = tmp_path / "x.hl7"
    f.write_bytes((FIX / "corpus_lf.hl7").read_bytes())
    d = tmp_path / "empty"
    d.mkdir()
    out = tmp_path / "r.json"
    p = _bench([a.format(f=f, d=d) for a in args] + ["--out", str(out)])
    assert p.returncode != 0 and msg in p.stderr
    assert not out.exists()


def _msg(i, marker="MARK"):
    return f"MSH|^~\\&|A|B|C|D|20240101||ADT^A01|{i}|P|2.5\rPID|1||{marker}{i}||{marker}^N\rOBX|1|NM|X||{i}"


def test_many_small_files_are_one_class_with_summed_count(tmp_path):
    """frugal: verifies ISS-004. 50 small files in a directory -> one class, exact summed message count."""
    d = tmp_path / "many"
    d.mkdir()
    total = 0
    for k in range(50):
        n = 1 + k % 4
        (d / f"FILEMARK_{k}.hl7").write_text("\n\n".join(_msg(i) for i in range(n)) + "\n\n")
        total += n
    out = tmp_path / "r.json"
    p = _bench(["--group", "many", str(d), "--out", str(out)])
    assert p.returncode == 0, p.stderr[-300:]
    ok = [r for r in json.loads(out.read_text()) if not r.get("skipped")]
    assert {r["class"] for r in ok} == {"many"} and ok[0]["messages"] == total
    assert ok[0]["errors"] == 0


def test_records_never_span_files_and_missing_trailing_blank_line(tmp_path):
    """frugal: verifies ISS-004. A file without a trailing blank line ends its last record; the next file starts anew."""
    a, b = tmp_path / "a.hl7", tmp_path / "b.hl7"
    a.write_text(_msg(1) + "\n\n" + _msg(2))  # no trailing newline at all
    b.write_text(_msg(3) + "\n\n" + _msg(4) + "\n")
    got = [(len(r), sum(len(x) for x in r)) for r, _ in run_bench.iter_stream([a, b])]
    assert [n for n, _ in got] == [2, 2]
    recs = [r for rs, _ in run_bench.iter_stream([a, b]) for r in rs]
    assert all(r.count("MSH|") == 1 for r in recs) and len(recs) == 4
    out = tmp_path / "r.json"
    p = _bench(["--group", "g", str(a), str(b), "--out", str(out)])
    ok = [r for r in json.loads(out.read_text()) if not r.get("skipped")]
    assert p.returncode == 0 and ok[0]["messages"] == 4 and ok[0]["errors"] == 0


# frugal: verifies REQ-031
# frugal: verifies REQ-030
def test_report_and_stdout_never_contain_file_or_marker_names(tmp_path):
    """frugal: verifies ISS-004. File names and field markers stay out of rows, equivalence file, stdout, stderr."""
    d = tmp_path / "d"
    d.mkdir()
    for k in range(3):
        (d / f"FILENAMEMARK_{k}.hl7").write_text(_msg(k, "FIELDMARK") + "\n\n")
    out = tmp_path / "r.json"
    p = _bench(["--corpus", str(d), "--out", str(out)])
    assert p.returncode == 0, p.stderr[-300:]
    blob = out.read_text() + out.with_suffix(".equiv.json").read_text() + p.stdout + p.stderr
    assert "FILENAMEMARK" not in blob and "FIELDMARK" not in blob and "MARK" not in blob


def test_stream_iterator_is_lazy_one_file_at_a_time(tmp_path, monkeypatch):
    """frugal: verifies ISS-004. Consuming file 1 must not have opened files 2..n (no whole-stream materialization)."""
    files = []
    for k in range(5):
        f = tmp_path / f"f{k}.hl7"
        f.write_text(_msg(k) + "\n\n")
        files.append(f)
    opened = []
    real = run_bench.load_records
    monkeypatch.setattr(run_bench, "load_records", lambda p, *raw: (opened.append(Path(p).name), real(p, *raw))[1])
    it = run_bench.iter_stream(files)
    assert opened == []
    next(it)
    assert opened == ["f0.hl7"]
    next(it)
    assert opened == ["f0.hl7", "f1.hl7"]


def test_list_file_format_and_class_from_label(tmp_path):
    """frugal: verifies ISS-004. List file = UTF-8, one resolved path per line, in order; child takes class from label."""
    fs = [tmp_path / "b.hl7", tmp_path / "a.hl7"]
    for f in fs:
        f.write_text(_msg(1) + "\n\n")
    lst = run_bench.write_list("lbl", fs, tmp_path)
    assert lst.name == "lbl.list"
    assert lst.read_text(encoding="utf-8").splitlines() == [str(f.resolve()) for f in fs]
    assert run_bench.read_list(lst) == [str(f.resolve()) for f in fs]


def _tiny_dir(tmp_path, nfiles=50):
    d = tmp_path / "tiny"
    d.mkdir()
    for k in range(nfiles):
        (d / f"t{k:03d}.hl7").write_text("\n\n".join(_msg(k * 10 + i) for i in range(1 + k % 3)) + "\n\n")
    return d


def _rows(tmp_path, d, threads, name="r.json", budget="0"):  # frugal: ISS-327  counts only: no time budget
    out = tmp_path / name
    p = subprocess.run([sys.executable, str(RUN), "--group", "g", str(d), "--task", "extract", "--contestants",
                        "hl7lite", "--budget", budget, "--threads", str(threads), "--out", str(out)],
                       capture_output=True, text=True, timeout=300)
    assert p.returncode == 0, p.stderr[-300:]
    return {r["threads"]: r for r in json.loads(out.read_text()) if not r.get("skipped")}


# frugal: verifies REQ-032
@pytest.mark.slow  # ~132 s serial (measured 2026-11-10): budget 2 per task is needed for the throughput-ratio assertion
def test_file_level_parallelism_same_results_and_effective_threads(tmp_path):
    """frugal: verifies ISS-004. 50 tiny files: threads 1 and 4 agree on messages/checks; (c) t4 not far below t1."""
    # budget 2 kept: this test asserts a (loose) throughput ratio, so it needs real timed passes
    by = _rows(tmp_path, _tiny_dir(tmp_path), 4, budget="2")
    assert sorted(by) == [1, 4]  # min(4, 50) == 4
    assert by[1]["messages"] == by[4]["messages"] and by[1]["checks"] == by[4]["checks"]
    assert not by[4].get("msgs_subset")  # frugal: verifies ISS-538
    assert by[1]["bytes"] == by[4]["bytes"] and by[1]["errors"] == by[4]["errors"]
    # loose on purpose: timing on a shared/small box is noisy; this only catches catastrophic regressions
    assert by[4]["msgs_per_s"] >= 0.25 * by[1]["msgs_per_s"]


def test_single_file_group_has_only_threads_1_row(tmp_path):
    """frugal: verifies ISS-004. A one-file group with --threads 8 yields only the threads=1 row (no skipped row)."""
    f = tmp_path / "one.hl7"
    f.write_text("\n\n".join(_msg(i) for i in range(20)) + "\n\n")
    out = tmp_path / "r.json"
    p = subprocess.run([sys.executable, str(RUN), "--corpus", str(f), "--task", "tokenize", "--contestants",
                        "hl7lite", "--budget", "0", "--min-passes", "1", "--threads", "8", "--call-modes", "1", "--out", str(out)],
                       capture_output=True, text=True, timeout=300)
    assert p.returncode == 0, p.stderr[-300:]
    rows = json.loads(out.read_text())
    assert [(r["threads"], r.get("skipped")) for r in rows] == [(1, None)]


# frugal: verifies REQ-032
def test_pool_built_once_per_run_not_per_file(tmp_path, monkeypatch):
    """frugal: verifies ISS-004. child_run builds one pool for all passes and files (warm-up included)."""
    import argparse
    d = _tiny_dir(tmp_path, 12)
    lst = run_bench.write_list("g", sorted(d.glob("*.hl7")), tmp_path)
    built = []
    real = run_bench._new_pool
    monkeypatch.setattr(run_bench, "_new_pool", lambda n: (built.append(n), real(n))[1])
    out = tmp_path / "c.json"
    run_bench.child_run(argparse.Namespace(contestant="hl7lite", task="tokenize", corpus=None, corpus_list=str(lst),
                                           label="g", threads=4, budget=0, min_passes=1, out=str(out)))
    row = json.loads(out.read_text())["row"]
    assert built == [4] and row["threads"] == 4 and row["passes"] >= 1


# ---------------------------------------------------------------- values unit (lexical), prefix_checks, --plan
def _lexical_values(rec: str) -> int:
    n = 0
    for seg in rec.split("\r"):
        if seg.startswith("OBX|"):
            v = seg.split("|")[5]
            n += 0 if v == "" else 1 + v.count("~") + v.count("^")
    return n


REPEAT_CONTESTANTS = ["hl7lite", "python-hl7", "hl7apy"]


@pytest.mark.parametrize("name", REPEAT_CONTESTANTS)
def test_values_unit_is_lexical_on_repeats_fixture(name):
    """frugal: verifies ISS-004. `extract` values == 1 + (~ plus ^) per non-empty OBX.5 (SPEC), per record."""
    pytest.importorskip({"hl7lite": "hl7lite", "python-hl7": "hl7", "hl7apy": "hl7apy"}[name])
    recs = run_bench.load_records(FIX / "repeats.hl7")
    assert len(recs) >= 6
    fn = run_bench.MAKERS[name]("extract")
    got = [fn(m)[2] for m in recs]
    assert got == [_lexical_values(m) for m in recs]
    assert sum(got) > 300  # waveform-like list included


# frugal: verifies REQ-032
def test_prefix_checks_in_row_and_compared_across_contestants(tmp_path):
    """frugal: verifies ISS-004. Rows carry prefix_checks; compare() flags a disagreement, ignores absent fields."""
    rows = [{"contestant": c, "class": "k", "task": "extract", "messages": 5, "checks": {"segments": 1, "obx": 1,
             "values": 1}, "prefix_checks": pc} for c, pc in
            [("a", {"segments": 10, "obx": 4, "values": 9}), ("b", {"segments": 10, "obx": 4, "values": 9}),
             ("c", {"segments": 10, "obx": 4, "values": 7}), ("d", None)]]
    rows[3].pop("prefix_checks")
    mm = run_bench.compare(rows)
    assert [(m["scope"], m["check"], m["values"]) for m in mm] == [("prefix100", "values", {"a": 9, "b": 9, "c": 7})]
    rows[2]["prefix_checks"]["values"] = None
    assert run_bench.compare(rows) == []


def test_summarize_reports_prefix_agreement_and_disagreement(tmp_path):
    """frugal: verifies ISS-004. summarize states per class/task whether prefix checks agree, with numbers."""
    def row(c, vals, sub=False):
        return {"schema": "hl7bench/1", "contestant": c, "version": "1", "task": "extract", "class": "k", "messages": 5,
                "bytes": 9, "passes": 3, "seconds": 1.0, "msgs_per_s": 5.0, "mb_per_s": 1.0, "p50_us": 1.0, "p99_us": 2.0,
                "peak_rss_kb": 1024, "threads": 1, "errors": 0, "msgs_subset": sub,
                "checks": {"segments": 1, "obx": 1, "values": 1},
                "prefix_checks": {"segments": 10, "obx": 4, "values": vals},
                "machine": {"cpu_model": "x", "cores": 1, "os": "y"}}
    rep = tmp_path / "r.json"
    rep.write_text(json.dumps([row("hl7lite", 9), row("python-hl7", 9, True), row("rust", 7)]))
    p = subprocess.run([sys.executable, "-I", str(SUMMARIZE), str(rep)], capture_output=True, text=True)
    assert p.returncode == 0, p.stderr[-300:]
    md = (tmp_path / "r.md").read_text()
    assert "Prefix checks" in md and "DISAGREE" in md
    assert "hl7lite=9" in md and "python-hl7=9" in md and "rust=7" in md


# frugal: verifies REQ-030
def test_plan_prints_numbers_only_and_writes_nothing(tmp_path):
    """frugal: verifies ISS-004. --plan: no file names, no output written, exit 0, counts/sizes/threads shown."""
    d = tmp_path / "d"
    d.mkdir()
    for k in range(5):
        (d / f"PLANSECRET_{k}.hl7").write_text(_msg(k, "FIELDMARK") + "\n\n")
    out = tmp_path / "planned.json"
    p = subprocess.run([sys.executable, "-I", str(RUN), "--group", "g", str(d), "--out", str(out), "--threads", "3",
                        "--contestants", "hl7lite", "python-hl7", "--plan"], capture_output=True, text=True, timeout=60)
    assert p.returncode == 0, p.stderr[-300:]
    assert "PLANSECRET" not in p.stdout + p.stderr and "FIELDMARK" not in p.stdout + p.stderr
    assert "group g: files=5" in p.stdout and "last_index=4" in p.stdout and "MB" in p.stdout
    assert "hl7lite: threads=[1, 3]" in p.stdout and "python-hl7: threads=[1, 3]" in p.stdout
    assert str(out) in p.stdout
    assert not out.exists() and not out.with_suffix(".equiv.json").exists()
    assert sorted(x.name for x in tmp_path.iterdir()) == ["d"]


@pytest.mark.parametrize("rc,stderr,expect", [
    (1, b"Traceback (most recent call last):\n  File x\nMemoryError\n", "rc 1 MemoryError"),
    (1, b"Traceback...\nValueError: PATIENT^SECRET^12345 is not a number\n", "rc 1 ValueError"),
    (1, b"Traceback...\nmodule.CustomError: SECRETTEXT\n", "rc 1 module.CustomError"),
    (2, b"MSH|^~\\&|SECRET|FAC|PID|123\n", "rc 2"),                       # last line is data, not an exception class
    (1, b"Traceback...\nSECRET Error: leaked words\n", "rc 1"),            # not a bare class token
    (-9, b"MSH|SECRET\n", "signal 9"),                                    # killed (for example by the OOM killer)
    (0, b"", "rc 0")])
# frugal: verifies REQ-030
def test_failure_detail_is_phi_safe(rc, stderr, expect):
    """frugal: verifies ISS-004. A failed runner reports exit code/signal and at most an exception CLASS name."""
    p = subprocess.CompletedProcess(args=[], returncode=rc, stdout=b"", stderr=stderr)
    d = run_bench.failure_detail(p)
    assert d == expect
    assert "SECRET" not in d and SAFE.match(d)


# frugal: verifies REQ-030
def test_skipped_row_detail_passes_the_whitelist():
    """frugal: verifies ISS-004. skip_detail is a whitelisted row key and survives clean_row."""
    r = run_bench.skipped_row("c", "extract", "adt", "failed", "rc 1 MemoryError")
    assert "skip_detail" in run_bench.ROW_KEYS and run_bench.clean_row(r)["skip_detail"] == "rc 1 MemoryError"
    assert SAFE.match(r["skip_detail"])


def _nested(tmp_path):
    """root/{a.hl7, sub/b.hl7, sub/deeper/c.hl7, sub/skip.txt, .hidden/h.hl7, sub/.dot.hl7}"""
    root = tmp_path / "root"
    for rel in ("a.hl7", "sub/b.hl7", "sub/deeper/c.hl7", "sub/skip.txt", ".hidden/h.hl7", "sub/.dot.hl7"):
        f = root / rel
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text("MSH|^~\\&|A\r")
    return root


def _groups(root, glob="*", recursive=True):
    import argparse
    a = argparse.Namespace(corpus=[str(root)], group=None, glob=glob, recursive=recursive)
    (_, files), = run_bench.build_groups(a)
    return [str(f.relative_to(root)) for f in files]


def test_directories_are_searched_recursively_by_default(tmp_path):
    """frugal: verifies ISS-004. Subdirectories are included, dot files/dirs are not, and --glob works at any depth."""
    root = _nested(tmp_path)
    assert _groups(root) == ["a.hl7", "sub/b.hl7", "sub/deeper/c.hl7", "sub/skip.txt"]
    assert _groups(root, glob="*.hl7") == ["a.hl7", "sub/b.hl7", "sub/deeper/c.hl7"]
    assert _groups(root, glob="c.hl7") == ["sub/deeper/c.hl7"]


def test_no_recursive_reads_only_the_top_level(tmp_path):
    """frugal: verifies ISS-004. --no-recursive limits a directory to its own files."""
    assert _groups(_nested(tmp_path), recursive=False) == ["a.hl7"]


def test_recursive_default_end_to_end(tmp_path):
    """frugal: verifies ISS-004. A nested tree is one stream: messages are the sum over all matching files."""
    root = tmp_path / "tree"
    (root / "x" / "y").mkdir(parents=True)
    (root / "top.hl7").write_bytes((FIX / "corpus_lf.hl7").read_bytes())
    (root / "x" / "mid.hl7").write_bytes((FIX / "corpus_lf.hl7").read_bytes())
    (root / "x" / "y" / "low.hl7").write_bytes((FIX / "corpus_crlf.hl7").read_bytes())
    (root / "x" / "ignore.log").write_text("not hl7\n\n")
    out = tmp_path / "r.json"
    p = _bench(["--corpus", str(root), "--glob", "*.hl7", "--out", str(out)])
    assert p.returncode == 0, p.stderr[-300:]
    ok = [r for r in json.loads(out.read_text()) if not r.get("skipped")]
    n = len(run_bench.load_records(FIX / "corpus_lf.hl7"))
    assert ok[0]["messages"] == 2 * n + len(run_bench.load_records(FIX / "corpus_crlf.hl7"))
    flat = _bench(["--corpus", str(root), "--glob", "*.hl7", "--no-recursive", "--out", str(tmp_path / "f.json")])
    assert flat.returncode == 0, flat.stderr[-300:]
    fok = [r for r in json.loads((tmp_path / "f.json").read_text()) if not r.get("skipped")]
    assert fok[0]["messages"] == n    # only top.hl7 at the top level


def test_summary_wording_follows_the_data_source(tmp_path):
    """frugal: verifies ISS-004. Explicit report paths are described as user-supplied data (with a Streams table);
    --synthetic or the no-argument default keeps the synthetic wording."""
    lines = (RUN.parent / "results" / "ledger.jsonl").read_text().splitlines()[-6:]   # a few ledger rows as a report
    rep = tmp_path / "rep.json"
    rep.write_text(json.dumps([json.loads(x) for x in lines]))
    user, syn = tmp_path / "u.md", tmp_path / "s.md"
    for out, extra in ((user, []), (syn, ["--synthetic"])):
        p = subprocess.run([sys.executable, "-I", str(SUMMARIZE), str(rep), "--out", str(out), *extra],
                           capture_output=True, text=True)
        assert p.returncode == 0, p.stderr[-300:]
    u, s = user.read_text(), syn.read_text()
    assert "User-supplied data" in u and "## Streams" in u and "Synthetic data only" not in u
    assert "Synthetic data only" in s and "## Streams" not in s


# frugal: verifies REQ-032
def test_external_command_gets_the_budget(monkeypatch, tmp_path):
    """frugal: verifies ISS-004. run_external substitutes {budget} so external runners obey the same per-pass deadline
    as the Python children (without it they ran unbounded and hit the orchestrator timeout)."""
    import argparse
    seen = {}

    def fake_run(cmd, **kw):
        seen["cmd"] = cmd
        return subprocess.CompletedProcess(cmd, 1, b"", b"")

    monkeypatch.setattr(run_bench.subprocess, "run", fake_run)
    lst = tmp_path / "g.list"
    lst.write_text("x\n")
    rows = run_bench.run_external(argparse.Namespace(budget=7.5), "x", {"cmd": "tool --budget {budget} --task {task}"},
                                  "tokenize", ("g", lst, [Path("x")]), 1, tmp_path)
    assert seen["cmd"] == ["tool", "--budget", "7.5", "--task", "tokenize"]
    assert rows[0]["skip_reason"] == "failed" and rows[0]["skip_detail"] == "rc 1"


# frugal: verifies REQ-030
def test_preflight_names_modules_only():
    """frugal: verifies ISS-004. preflight reports the failing module per contestant, ignores external runners."""
    def imp(mod):
        if mod == "lz4":
            raise ModuleNotFoundError("No module named 'lz4' SECRETTEXT", name="lz4")
    assert run_bench.preflight(["hl7lite", "python-hl7", "rust-hl7-parser"], imp) == [("hl7lite", "ModuleNotFoundError lz4")]
    assert run_bench.preflight(["python-hl7", "hl7apy"], imp) == []


def test_wrong_environment_stops_before_any_run(tmp_path):
    """frugal: verifies ISS-004. A missing dependency fails fast with an environment hint and writes nothing."""
    import os
    fake = tmp_path / "shadow"
    (fake / "lz4").mkdir(parents=True)
    (fake / "lz4" / "__init__.py").write_text("raise ImportError('simulated missing dependency')\n")
    out = tmp_path / "r.json"
    env = {**os.environ, "PYTHONPATH": str(fake)}
    p = subprocess.run([sys.executable, str(RUN), "--corpus", str(FIX / "corpus_lf.hl7"), "--contestants", "hl7lite",
                        "--task", "tokenize", "--threads", "1", "--budget", "0", "--out", str(out)],
                       capture_output=True, text=True, env=env, timeout=120)
    assert p.returncode != 0 and "Wrong Python environment" in p.stderr and "lz4" in p.stderr
    assert ".venv/bin/python" in p.stderr and "PYTHONPATH" in p.stderr and not out.exists()


# ---------------------------------------------------------------- --rerun-from
def _ok(c, t, label, th, ident=(4, 1000)):
    r = {"schema": "hl7bench/1", "contestant": c, "task": t, "class": label, "threads": th, "messages": 5, "bytes": 9,
         "msgs_per_s": 1.0, "mb_per_s": 1.0, "errors": 0, "checks": {"segments": 1, "obx": 1, "values": 1},
         "prefix_checks": {"segments": 1, "obx": 1, "values": 1}, "stream_files": ident[0], "stream_bytes": ident[1]}
    return r


def _sk(c, t, label, reason="timeout", th=None):
    r = run_bench.skipped_row(c, t, label, reason)
    if th is not None:
        r["threads"] = th
    return r


@pytest.fixture
def rr(tmp_path, monkeypatch):
    """4-file group g (real fixtures), fake runners recording (contestant, threads); manifest has cpp-split-baseline."""
    monkeypatch.setattr(run_bench, "DEFAULT_CALL_MODES", (1,))  # frugal: ISS-189  per-message calls only (batched: test_bench_group.py)
    d = tmp_path / "g"
    d.mkdir()
    for k in range(4):
        (d / f"f{k}.hl7").write_text(_msg(k) + "\n\n")
    calls = []
    monkeypatch.setattr(run_bench, "load_manifest", lambda: {"cpp-split-baseline": {"cmd": ["x"]}})
    monkeypatch.setattr(run_bench, "preflight", lambda names: [])

    def child(args, name, task, group, th, tmp, reuse=False):
        calls.append((name, task, group[0], th))
        return {"row": _ok(name, task, group[0], th)}, None

    def ext(args, name, spec, task, group, th, tmp, reuse=False):
        calls.append((name, task, group[0], th))
        return [{k: v for k, v in _ok(name, task, group[0], th).items() if k != "threads"}]  # runner omitted threads

    monkeypatch.setattr(run_bench, "run_child", child)
    monkeypatch.setattr(run_bench, "run_external", ext)
    ident = run_bench._identity(sorted(d.iterdir()))

    def go(report_rows, *extra, out=None, expect_exit=0):
        rep = tmp_path / "old.json"
        rep.write_text(json.dumps(report_rows))
        calls.clear()
        argv = ["--group", "g", str(d), "--task", "tokenize", "--threads", "3", "--rerun-from", str(rep),
                "--out", str(out or rep), *extra]
        if expect_exit:
            with pytest.raises(SystemExit) as e:
                run_bench.main(argv)
            return e.value.code, list(calls), rep
        assert run_bench.main(argv) == 0
        return json.loads(Path(out or rep).read_text()), list(calls), rep

    go.ident, go.dir = ident, d
    return go


def _full(ident, skip=()):
    rows = [_ok(c, "tokenize", "g", th, ident) for c in ("hl7lite", "python-hl7", "hl7apy", "cpp-split-baseline")
            for th in (1, 3)]
    return [r for r in rows if (r["contestant"], r["threads"]) not in skip]


def test_rerun_only_the_timed_out_combo(rr):
    """(a) skipped/timeout with threads: only that combo runs; old ok rows are untouched; output is merged."""
    old = _full(rr.ident, skip={("hl7lite", 3)}) + [_sk("hl7lite", "tokenize", "g", "timeout", 3)]
    rows, calls, _ = rr(old, "--contestants", "hl7lite", "python-hl7", "hl7apy", "cpp-split-baseline")
    assert calls == [("hl7lite", "tokenize", "g", 3)]
    assert len(rows) == 8 and not any(r.get("skipped") for r in rows)
    assert rows[:-1] == [r for r in old if not r.get("skipped")]
    assert rows[-1]["contestant"] == "hl7lite" and rows[-1]["threads"] == 3 and rows[-1]["stream_files"] == 4


def test_rerun_skip_without_threads_targets_missing_thread_counts(rr):
    """(b) a legacy skipped row (no threads) reruns only thread counts without a successful row; external rows get threads."""
    old = _full(rr.ident, skip={("cpp-split-baseline", 3)}) + [_sk("cpp-split-baseline", "tokenize", "g")]
    rows, calls, _ = rr(old, "--contestants", "cpp-split-baseline", "hl7lite")
    assert calls == [("cpp-split-baseline", "tokenize", "g", 3)]
    assert rows[-1]["threads"] == 3 and not any(r.get("skipped") for r in rows)
    old = [r for r in _full(rr.ident, skip={("cpp-split-baseline", 1), ("cpp-split-baseline", 3)})] \
        + [_sk("cpp-split-baseline", "tokenize", "g")]
    _, calls, _ = rr(old, "--contestants", "cpp-split-baseline")
    assert calls == [("cpp-split-baseline", "tokenize", "g", 1), ("cpp-split-baseline", "tokenize", "g", 3)]


def test_rerun_other_reasons_kept_unless_listed(rr):
    """(c) a failed row is kept and not rerun by default; listed in --rerun-reasons it is rerun and replaced."""
    old = _full(rr.ident, skip={("hl7lite", 3)}) + [_sk("hl7lite", "tokenize", "g", "failed", 3)]
    rows, calls, _ = rr(old, "--contestants", "hl7lite")
    assert calls == [] and rows == old
    rows, calls, _ = rr(old, "--contestants", "hl7lite", "--rerun-reasons", "failed", "timeout")
    assert calls == [("hl7lite", "tokenize", "g", 3)] and not any(r.get("skipped") for r in rows)


def test_rerun_again_skipped_replaces_old_skip(rr, monkeypatch):
    """A target that times out again yields one new skipped row (with threads), replacing the old one."""
    monkeypatch.setattr(run_bench, "run_child", lambda a, n, t, g, th, tmp, reuse=False: (None, _sk(n, t, g[0], "timeout")))
    old = _full(rr.ident, skip={("hl7lite", 3)}) + [_sk("hl7lite", "tokenize", "g", "timeout", 3)]
    rows, _, _ = rr(old, "--contestants", "hl7lite")
    sk = [r for r in rows if r.get("skipped")]
    assert len(sk) == 1 and sk[0]["threads"] == 3 and sk[0]["stream_bytes"] == rr.ident[1]
    assert set(sk[0]) <= set(run_bench.ROW_KEYS)


def test_rerun_refuses_changed_stream_unless_forced(rr, capsys):
    """(d) differing stream_files/stream_bytes is refused (counts only); --force-rerun allows it."""
    old = _full((9, 5), skip={("hl7lite", 3)}) + [_sk("hl7lite", "tokenize", "g", "timeout", 3)]
    code, calls, rep = rr(old, "--contestants", "hl7lite", expect_exit=1)
    assert "mismatch" in str(code) and "f0.hl7" not in str(code) and calls == []
    rows, calls, _ = rr(old, "--contestants", "hl7lite", "--force-rerun")
    assert calls == [("hl7lite", "tokenize", "g", 3)]


def test_rerun_without_old_identity_runs_and_says_so(rr, capsys):
    old = [{k: v for k, v in r.items() if not k.startswith("stream_")} for r in _full(rr.ident, skip={("hl7lite", 3)})]
    old.append(_sk("hl7lite", "tokenize", "g", "timeout"))
    _, calls, _ = rr(old, "--contestants", "hl7lite")
    assert calls == [("hl7lite", "tokenize", "g", 3)]
    assert "cannot be verified" in capsys.readouterr().out


def test_rerun_missing_label_errors(rr):
    """(e) a skipped class with no matching group is an error."""
    old = _full(rr.ident) + [_sk("hl7lite", "tokenize", "other", "timeout", 1)]
    code, calls, _ = rr(old, "--contestants", "hl7lite", expect_exit=1)
    assert "no matching" in str(code) and calls == []


def test_rerun_plan_lists_targets_writes_nothing_hides_names(rr, capsys):
    """(f) --plan with --rerun-from: targets and kept count, nothing run or written, no file names."""
    old = _full(rr.ident, skip={("hl7lite", 3)}) + [_sk("hl7lite", "tokenize", "g", "timeout", 3)]
    out = rr.dir.parent / "never.json"
    rep = rr.dir.parent / "old.json"
    rep.write_text(json.dumps(old))
    before = rep.read_text()
    assert run_bench.main(["--group", "g", str(rr.dir), "--task", "tokenize", "--threads", "3", "--rerun-from", str(rep),
                           "--contestants", "hl7lite", "--plan", "--out", str(out)]) == 0
    o = capsys.readouterr().out
    assert "targets=1" in o and "kept_old_rows=7" in o and "hl7lite tokenize g threads=3" in o
    assert "f0.hl7" not in o and str(rr.dir) not in o
    assert not out.exists() and rep.read_text() == before
    assert sorted(x.name for x in rr.dir.parent.iterdir()) == ["g", "old.json"]


def test_rerun_rewrites_equiv_json(rr):
    """(g) the merged report's .equiv.json is recomputed over the merged rows (a stale mismatch disappears)."""
    old = _full(rr.ident, skip={("hl7lite", 3)}) + [_sk("hl7lite", "tokenize", "g", "timeout", 3)]
    rep = rr.dir.parent / "old.json"
    rep.with_suffix(".equiv.json").write_text(json.dumps({"mismatches": [{"stale": 1}], "prefix_checks": []}))
    rr(old, "--contestants", "hl7lite")
    eq = json.loads(rep.with_suffix(".equiv.json").read_text())
    assert eq["mismatches"] == [] and len(eq["prefix_checks"]) == 8


# frugal: verifies REQ-032
def test_report_is_written_after_every_combination(rr, monkeypatch):
    """OUT and .equiv.json exist before the first run and grow by one finished combination at a time; no temp files stay."""
    out = rr.dir.parent / "o.json"
    seen, orig = [], run_bench.run_child

    def spy(*args, **kw):
        seen.append(len(json.loads(out.read_text())))
        return orig(*args, **kw)

    monkeypatch.setattr(run_bench, "run_child", spy)
    rows, calls, _ = rr([], "--contestants", "hl7lite", out=out)
    assert seen == [0, 1] and len(rows) == 2 and len(calls) == 2
    assert out.with_suffix(".equiv.json").is_file()
    assert sorted(p.name for p in rr.dir.parent.iterdir()) == ["g", "o.equiv.json", "o.json", "old.json"]


# frugal: verifies REQ-032
def test_rerun_appends_combinations_with_no_row(rr):
    """A planned combination absent from the old report (no skipped row either) is run and appended; the old file stays."""
    old = _full(rr.ident, skip={("hl7lite", 3), ("python-hl7", 1)})
    out = rr.dir.parent / "merged.json"
    rows, calls, rep = rr(old, "--contestants", "hl7lite", "python-hl7", out=out)
    assert sorted(calls) == [("hl7lite", "tokenize", "g", 3), ("python-hl7", "tokenize", "g", 1)]
    assert rows[:len(old)] == old and len(rows) == len(old) + 2 and not any(r.get("skipped") for r in rows)
    assert json.loads(rep.read_text()) == old


# frugal: verifies REQ-032
def test_interrupted_run_keeps_finished_rows_and_rerun_completes_it(rr, monkeypatch):
    """A run killed after one combination leaves that row on disk; --rerun-from on it runs only the missing combination."""
    out = rr.dir.parent / "o.json"
    n = []

    def dies(args, name, task, group, th, tmp, reuse=False):
        n.append(th)
        if len(n) == 2:
            raise KeyboardInterrupt
        return {"row": _ok(name, task, group[0], th)}, None

    fake = run_bench.run_child
    monkeypatch.setattr(run_bench, "run_child", dies)
    with pytest.raises(KeyboardInterrupt):
        rr([], "--contestants", "hl7lite", out=out)
    part = json.loads(out.read_text())
    assert len(part) == 1 and part[0]["threads"] == 1
    monkeypatch.setattr(run_bench, "run_child", fake)
    rows, calls, _ = rr(part, "--contestants", "hl7lite")
    assert calls == [("hl7lite", "tokenize", "g", 3)] and len(rows) == 2


# frugal: verifies REQ-032
def test_new_rows_carry_threads_and_stream_identity_for_real(tmp_path):
    """Real hl7lite run: rows (incl. a rerun merge) carry threads, stream_files, stream_bytes as ints."""
    d = _tiny_dir(tmp_path, 3)
    out = tmp_path / "r.json"
    p = subprocess.run([sys.executable, str(RUN), "--group", "g", str(d), "--task", "tokenize", "--contestants",
                        "hl7lite", "--budget", "0", "--min-passes", "1", "--threads", "1", "--call-modes", "1", "--out", str(out)],
                       capture_output=True, text=True, timeout=300)
    assert p.returncode == 0, p.stderr[-300:]
    r = json.loads(out.read_text())[0]
    assert r["stream_files"] == 3 and r["stream_bytes"] == sum(f.stat().st_size for f in d.iterdir())
    out.write_text(json.dumps([_sk("hl7lite", "tokenize", "g", "timeout", 1)]))
    p = subprocess.run([sys.executable, str(RUN), "--group", "g", str(d), "--task", "tokenize", "--contestants",
                        "hl7lite", "--budget", "0", "--min-passes", "1", "--threads", "1", "--call-modes", "1", "--rerun-from", str(out), "--out", str(out)],
                       capture_output=True, text=True, timeout=300)
    assert p.returncode == 0, p.stderr[-300:]
    new = json.loads(out.read_text())
    assert len(new) == 1 and not new[0].get("skipped") and new[0]["threads"] == 1 and new[0]["stream_files"] == 3


# ---------------------------------------------------------------- bounded prefix (EQUIV_PREFIX / EQUIV_PREFIX_BYTES)
def expected_prefix(records):
    """Reusable by runner tests: (segments, obx, values) expected for the equivalence prefix of `records` (the whole
    stream, in order), computed from raw text (selection per SPEC.md, independent of run_bench; values lexical)."""
    head, nbytes = [], 0
    for r in records:
        head.append(r)
        nbytes += len(r)
        if len(head) >= 100 or nbytes >= 1048576:
            break
    seg = sum(1 for r in head for s in r.split("\r") if s)
    obx = sum(1 for r in head for s in r.split("\r") if s.startswith("OBX|"))
    return seg, obx, sum(_lexical_values(r) for r in head)


def _sel(*lists):
    return run_bench.take_prefix(iter(lists))


def test_prefix_constants():
    assert (run_bench.EQUIV_PREFIX, run_bench.EQUIV_PREFIX_BYTES) == (100, 1048576)
    import summarize
    assert (summarize.EQUIV_PREFIX, summarize.EQUIV_PREFIX_BYTES) == (100, 1048576)


# frugal: verifies REQ-032
def test_take_prefix_selection():
    assert len(_sel(["x" * 50] * 300)) == 100
    assert len(_sel(["x" * 600_000] * 5)) == 2  # 1.2 MB crosses the limit; the crossing record is included
    assert len(_sel(["x" * 5_000_000])) == 1
    assert len(_sel(["x" * 1_048_575, "y"])) == 2 and len(_sel(["x" * 1_048_576, "y"])) == 1  # >= limit
    assert _sel() == [] and _sel([]) == []
    assert len(_sel(["a"] * 60, [], ["b"] * 60, ["c"] * 60)) == 100  # spans files, in order
    assert _sel(["a"] * 60, ["b"] * 60)[-1] == "b"
    assert _sel(["x" * 600_000], ["y" * 600_000], ["z"]) == ["x" * 600_000, "y" * 600_000]


def test_select_prefix_reads_files_lazily_and_in_order(tmp_path):
    paths = []
    for k in range(3):
        f = tmp_path / f"f{k}.hl7"
        f.write_text("\n\n".join(_msg(k * 100 + i) for i in range(40)) + "\n\n")
        paths.append(f)
    got = run_bench.select_prefix(paths)
    assert got == (run_bench.load_records(paths[0]) + run_bench.load_records(paths[1])
                   + run_bench.load_records(paths[2]))[:100]


def test_hl7lite_prefix_checks_hit_byte_bound(tmp_path):
    pytest.importorskip("hl7lite")
    recs = []
    for i in range(8):  # ~300 KB each: the byte bound (4 records) is hit long before 100 records
        wave = "~".join("^".join(str(i + j + k) for k in range(8)) for j in range(8000))
        recs.append("\r".join([
            f"MSH|^~\\&|SYNTH|TESTHOSP|RECV|TESTHOSP|20000101120000-0500||ORU^R01|BIG{i}|P|2.3",
            "PID|1|MRN1|MRN1||TESTPATIENT^SYNTHETIC||19000101|M", "PV1|1|I|LOC", "OBR|1||OBS1|1^SYNTH",
            "OBX|1|NM|C1^SYNTH^L||72|u||N|||F", f"OBX|2|ST|W^SYNTH^L||{wave}|u||N|||F",
            "OBX|3|ST|C3^SYNTH^L||a^b|u||N|||F"]))
    assert all(len(r) > 300_000 for r in recs) and sum(map(len, recs[:3])) < 1048576
    d = tmp_path / "big"
    d.mkdir()
    (d / "a.hl7").write_text("\n\n".join(recs[:5]) + "\n\n")
    (d / "b.hl7").write_text("\n\n".join(recs[5:]) + "\n\n")
    exp = expected_prefix(recs)
    assert exp == expected_prefix(recs[:4])  # 4 records reach 1 MiB
    assert exp[0] == 4 * 7
    assert exp[1] == 12 and exp[2] > 0
    rows = _rows(tmp_path, d, 1)  # budget 0: whole passes, so the full-stream check below sees the whole stream (ISS-327)
    pc = rows[1]["prefix_checks"]
    assert (pc["segments"], pc["obx"], pc["values"]) == exp
    assert rows[1]["checks"]["obx"] == 24  # full stream is larger than the prefix


# ---------------------------------------------------------------- error locator, inspect_record
INSPECT = RUN.parent / "inspect_record.py"
GOOD = "MSH|^~\\&|A|B|C|D|20240101||ORU^R01|{i}|P|2.3\rPID|1||X{i}\rPV1|1|I\rOBR|1|2|3|4|5\rOBX|1|NM|X||{i}"
NOPV1 = "MSH|^~\\&|A|B|C|D|20240101||ORU^R01|{i}|P|2.3\rPID|1||X{i}\rOBR|1|2|3|4|5\rOBX|1|NM|X||{i}"
NOMSH = "PID|1||X{i}\rPV1|1|I\rOBR|1|2|3|4|5"


def _stream(tmp_path, spec):
    """spec: list of files, each a list of templates; -> (dir, expected [(file, rec, bytes, segs)] for non-GOOD)."""
    d = tmp_path / "st"
    d.mkdir()
    exp = []
    for fi, recs in enumerate(spec):
        texts = []
        for ri, t in enumerate(recs):
            r = t.format(i=fi * 100 + ri)
            texts.append(r)
            if t is not GOOD:
                exp.append((fi, ri, len(r), len([x for x in r.split("\r") if x])))
        (d / f"f{fi:02d}.hl7").write_bytes(("\n\n".join(texts) + "\n\n").encode("latin-1"))
    return d, exp


def _child(tmp_path, d, threads, task="extract", contestant="hl7lite"):
    import argparse
    lst = run_bench.write_list("g", sorted(d.glob("*.hl7")), tmp_path)
    out = tmp_path / f"c{threads}.json"
    run_bench.child_run(argparse.Namespace(contestant=contestant, task=task, corpus=None, corpus_list=str(lst),
                                           label="g", threads=threads, budget=0, out=str(out)))
    return json.loads(out.read_text())["row"]


@pytest.mark.parametrize("threads", [1, 4])
# frugal: verifies REQ-032
def test_error_positions_exact_and_order_independent(tmp_path, threads):
    """frugal: verifies ISS-004. Positions are (file, record, bytes, segments), sorted, whatever the file finish order."""
    spec = [[GOOD] * 400 + [NOPV1], [GOOD, NOMSH, GOOD], [GOOD], [NOPV1, GOOD, NOMSH], [GOOD] * 3]
    d, exp = _stream(tmp_path, spec)
    row = _child(tmp_path, d, threads)
    assert row["errors"] == len(exp) == 4
    assert row["error_positions"] == [list(e) for e in exp]


# frugal: verifies REQ-032
def test_error_positions_cap_20_and_total_errors_kept(tmp_path):
    spec = [[NOPV1] * 15, [GOOD, NOPV1] * 10, [NOPV1] * 5]
    d, exp = _stream(tmp_path, spec)
    row = _child(tmp_path, d, 4)
    assert row["errors"] == 30 and len(exp) == 30
    assert row["error_positions"] == [list(e) for e in exp[:20]]


# frugal: verifies REQ-032
def test_error_positions_from_first_pass_only(tmp_path, monkeypatch):
    """frugal: verifies ISS-004. Later passes (and the warm-up) never contribute positions."""
    d, exp = _stream(tmp_path, [[GOOD, NOPV1, GOOD]])
    calls = []
    real = run_bench.stream_pass

    def sp(*a, **k):
        r = real(*a, **k)
        calls.append(r[9])
        # make every later call report different (wrong) positions
        return r[:9] + ([[9, 9, 9, 9]] if len(calls) > 2 else r[9],)
    monkeypatch.setattr(run_bench, "stream_pass", sp)
    row = _child(tmp_path, d, 1)
    assert row["passes"] >= 3 and row["error_positions"] == [list(e) for e in exp]


# frugal: verifies REQ-030
def test_no_positions_without_errors_and_clean_row_validates(tmp_path):
    d, _ = _stream(tmp_path, [[GOOD, GOOD]])
    assert "error_positions" not in _child(tmp_path, d, 1)
    r = run_bench.clean_row({"error_positions": [[1, 2, 3, 4], [1, 2, 3], "x", [1, -2, 3, 4], [1, True, 3, 4], [1.5, 2, 3, 4]]})
    assert r["error_positions"] == [[1, 2, 3, 4]]
    assert "error_positions" not in run_bench.clean_row({"error_positions": "junk"})
    assert len(run_bench.clean_row({"error_positions": [[1, 2, 3, 4]] * 30})["error_positions"]) == 20


@pytest.mark.parametrize("name", ["python-hl7", "hl7apy"])
def test_other_python_contestants_carry_positions(tmp_path, name):
    d, exp = _stream(tmp_path, [[GOOD, NOMSH], [GOOD]])
    row = _child(tmp_path, d, 1, task="tokenize", contestant=name)
    if row["errors"]:
        assert set(map(tuple, row["error_positions"])) <= set(exp)


def _srow(c, cls, errs, pos, task="extract", threads=1):
    r = {"schema": "hl7bench/1", "contestant": c, "version": "1", "task": task, "class": cls, "messages": 100,
         "bytes": 1000, "passes": 3, "seconds": 1.0, "msgs_per_s": 100.0, "mb_per_s": 1.0, "p50_us": 1.0, "p99_us": 2.0,
         "peak_rss_kb": 1000, "threads": threads, "errors": errs, "checks": {"segments": 1, "obx": 1, "values": 1},
         "prefix_checks": {"segments": 1, "obx": 1, "values": 1},
         "machine": {"cpu_model": "x", "cores": 1, "os": "x"}}
    if pos is not None:
        r["error_positions"] = pos
    return r


# frugal: verifies REQ-030
def test_summarize_failing_records_and_cross_contestant(tmp_path):
    rows = [_srow("hl7lite", "corpus", 2, [[0, 3, 120, 5], [2, 7, 88, 4]]),
            _srow("python-hl7", "corpus", 1, [[2, 7, 88, 4]]),
            _srow("hl7apy", "corpus", 4, None),
            _srow("hl7lite", "other", 1, [[2, 7, 11, 1]])]
    rep = tmp_path / "r.json"
    rep.write_text(json.dumps(rows))
    p = subprocess.run([sys.executable, "-I", str(SUMMARIZE), str(rep)], capture_output=True, text=True)
    assert p.returncode == 0, p.stderr[-300:]
    md = (tmp_path / "r.md").read_text()
    assert "## Failing records" in md and "### Records failing in more than one contestant" in md
    assert "file 0 record 3 (120 bytes, 5 segments)" in md
    assert "hl7apy / extract / corpus / 1 threads: 4 errors, no positions recorded" in md
    shared = md.split("### Records failing in more than one contestant")[1].split("\n\n")[1]
    assert shared.strip() == "- corpus file 2 record 7 (88 bytes, 4 segments): hl7lite, python-hl7"
    assert "inspect_record.py" in md and "natural-order" in md


def _inspect(*args):
    return subprocess.run([sys.executable, "-I", str(INSPECT), *map(str, args)], capture_output=True, text=True)


# frugal: verifies REQ-030
def test_inspect_record_structure_ranges_and_out_rules(tmp_path):
    rec = ("MSH|^~\\&|A|B\rPID|1|a|b|c\rMSH|^~\\&\rZZ9|1\rPV1|1\rpid|x\rOBX|1\x01\x02|\xe9\xe9|\r\rOBX|2")
    d = tmp_path / "ins"
    d.mkdir()
    (d / "a.hl7").write_bytes(b"MSH|^~\\&|ONLY\r\rPID|1\n\n" + rec.encode("latin-1") + b"\n\n")
    base = ["--corpus", d, "--file-index", 0]
    p = _inspect(*base, "--record-index", 1)
    assert p.returncode == 0, p.stderr
    lines = p.stdout.splitlines()
    assert "bytes: %d" % len(rec) in lines and "segments: 8" in lines
    assert "starts with MSH: yes" in lines and "first segment name: MSH" in lines
    assert "embedded MSH segment markers after the first: 1" in lines
    assert "control bytes (excluding CR/LF): 2" in lines and "non-ASCII bytes: 2" in lines
    assert "  MSH: 2, 4" in lines and "  OBX: 2, 4" in lines and "  PID: 1, 5" in lines and "  other: 1, 2" in lines
    assert "  ZZ9: 1, 2" in lines
    # range and group errors
    for bad in (["--record-index", 5], ["--record-index", -1]):
        q = _inspect(*base, *bad)
        assert q.returncode != 0 and "out of range" in q.stderr
    q = _inspect("--corpus", d, "--file-index", 3, "--record-index", 0)
    assert q.returncode != 0 and "out of range" in q.stderr
    q = _inspect("--group", "a", d, "--group", "b", d, "--file-index", 0, "--record-index", 0)
    assert q.returncode != 0 and "--label" in q.stderr
    assert _inspect("--group", "a", d, "--group", "b", d, "--label", "b", "--file-index", 0, "--record-index", 0).returncode == 0
    # --out: refused in the repo unless eval/benches/results/phi_*, mode 600 elsewhere
    repo = RUN.parent.parent.parent
    for bad in (repo / "x_out.hl7", repo / "eval" / "benches" / "phi_x.hl7", repo / "eval" / "benches" / "results" / "out.hl7"):
        q = _inspect(*base, "--record-index", 1, "--out", bad)
        assert q.returncode != 0 and not bad.exists()
    out = tmp_path / "raw.hl7"
    out.write_bytes(b"old" * 1000)
    out.chmod(0o644)
    q = _inspect(*base, "--record-index", 1, "--out", out)
    assert q.returncode == 0 and out.read_bytes() == rec.encode("latin-1")
    assert (out.stat().st_mode & 0o777) == 0o600


# frugal: verifies REQ-030
def test_inspect_record_prints_the_file_name_for_the_index_unless_hidden(tmp_path):
    d = tmp_path / "two"
    (d / "sub").mkdir(parents=True)
    (d / "a.hl7").write_bytes(b"MSH|^~\\&|A\rPID|1\n\n")
    (d / "sub" / "b.hl7").write_bytes(b"MSH|^~\\&|B\rPID|2\n\n")
    base = ["--corpus", d, "--record-index", 0]
    p = _inspect(*base, "--file-index", 1)
    assert p.returncode == 0 and f"file name: {d / 'sub' / 'b.hl7'}" in p.stdout.splitlines()
    assert f"file name: {d / 'a.hl7'}" in _inspect(*base, "--file-index", 0).stdout.splitlines()
    q = _inspect(*base, "--file-index", 1, "--hide-file")
    assert q.returncode == 0 and "file name" not in q.stdout and "b.hl7" not in q.stdout


# frugal: verifies REQ-031
# frugal: verifies REQ-030
def test_leak_markers_only_in_out_file(tmp_path):
    """frugal: verifies ISS-004. Unique markers in every field never reach report, summary or inspect stdout/stderr."""
    mk = "LEAKMARK{n}Q"
    m = lambda n: mk.format(n=n)  # noqa: E731
    recs = ["MSH|^~\\&|" + "|".join(m(k) for k in range(3, 9)) + "|ORU^R01|" + "|".join(m(k) for k in range(10, 13)) + "\rPID|" + "|".join(m(k) for k in range(13, 19)),
            "MSH|" + m(30) + "|" + m(31) + "|" + m(32) + "|" + m(33) + "|" + m(34) + "|" + m(35) + "|" + m(36) + "|" + m(37) + "|" + m(38) + "^" + m(39) + "\rPID|" + m(40),
            "MSH|^~\\&|" + m(41) + "|x|x|x|x||" + m(42) + "^" + m(43) + "|1|P|2.3\rPID|1",
            "ZLEAK" + m(20) + "|" + m(21) + "\rPID|" + m(22)]
    d = tmp_path / "lk"
    d.mkdir()
    (d / "a.hl7").write_bytes(("\n\n".join(recs) + "\n\n").encode())
    rep = tmp_path / "rep.json"
    p = subprocess.run([sys.executable, str(RUN), "--task", "tokenize", "extract", "--corpus", str(d), "--out", str(rep),
                        "--threads", "1", "--budget", "0", "--min-passes", "1", "--contestants", "hl7lite", "python-hl7", "hl7apy"],
                       capture_output=True, text=True, errors="replace", timeout=300)
    assert p.returncode == 0, p.stderr[-300:]
    blobs = [p.stdout, p.stderr, rep.read_text()]
    s = subprocess.run([sys.executable, "-I", str(SUMMARIZE), str(rep)], capture_output=True, text=True)
    blobs += [s.stdout, s.stderr, (tmp_path / "rep.md").read_text()]
    out = tmp_path / "raw.hl7"
    for ri in (0, 1, 2, 3):
        q = _inspect("--corpus", d, "--file-index", 0, "--record-index", ri, "--out", out)
        assert q.returncode == 0
        blobs += [q.stdout, q.stderr]
    assert "error_positions" in rep.read_text()
    assert not any("LEAKMARK" in b or "ZLEAK" in b for b in blobs)
    assert b"LEAKMARK" in out.read_bytes()


def _msh_out(tmp_path, rec, name="m"):
    d = tmp_path / name
    d.mkdir()
    (d / "a.hl7").write_bytes(rec.encode("latin-1") + b"\n\n")
    p = _inspect("--corpus", d, "--file-index", 0, "--record-index", 0)
    assert p.returncode == 0, p.stderr
    ls = p.stdout.splitlines()
    return [x.split(": ", 1)[1] for x in ls if x.startswith(("MSH-1 ", "MSH-2 ", "MSH-9 "))]


@pytest.mark.parametrize("rec,expect", [
    ("MSH|^~\\&|A|B|C|D|T||ORU^R01^ORU_R01|1", ["'|'", "'^~\\\\&'", "ORU^R01^ORU_R01"]),
    ("MSH#!@$%#A#B#C#D#T##ADT^A01#1", ["'#'", "'!@$%'", "ADT^A01"]),
    ("MSH|abcd|A|B|C|D|T||oru^r01|1", ["'|'", "non-standard (length 4)", "other"]),
    ("MSH|^~\\&|A|B|C|D|T||ORU^R01^TOOLONGSUFFIX|1", ["'|'", "'^~\\\\&'", "other"]),
    ("MSH|^~\\&|A|B|C|D|T", ["'|'", "'^~\\\\&'", "absent"]),
    ("MSH", ["absent", "absent", "absent"]),
    ("MSH|", ["'|'", "absent", "absent"]),
    ("MSH|^~\\&&&&&&&&&|A", ["'|'", "non-standard (length 12)", "absent"]),
    ("PID|1\rMSH|^~\\&", ["n/a (no MSH first)"] * 3),
])
# frugal: verifies REQ-030
def test_inspect_msh_lines(tmp_path, rec, expect):
    assert _msh_out(tmp_path, rec) == expect


SHORT = ["MSH|^~\\&|A|B|C|D|T||ORU^R01|1|P|2.3\rPID|1\rPV1|1|I\rOBR|1|2\rOBX|1|NM|X||1",
         "MSH|^~\\&|A|B|C|D|T||ORU^R01|1|P|2.3\rPID|1|2\rPV1|1\rOBR|1|2|3\rOBX|1|NM|X||1"]


@pytest.mark.parametrize("name", ["hl7lite", "python-hl7", "hl7apy"])
@pytest.mark.parametrize("task", ["tokenize", "extract"])
@pytest.mark.parametrize("rec", SHORT)
# frugal: verifies REQ-032
def test_short_pid_pv1_obr_are_accepted(name, task, rec):
    """frugal: verifies ISS-004. Valid records with short PID/PV1/OBR must not error in any Python runner."""
    assert run_bench.MAKERS[name](task)(rec)[0] == 5


# frugal: verifies REQ-032
def test_canonical_record_splitting_and_list_reading(tmp_path):
    f = tmp_path / "a.hl7"
    f.write_bytes(b"\n\nA\r\n\r\nB\r\n\nC\n\r\nD\r\rE\nF\n\n\n\n   \n\n\xa0\n\nG\r")
    assert run_bench.load_records(f) == ["A", "B", "C", "D\r\rE\nF", "   ", "\xa0", "G"]
    (tmp_path / "e.hl7").write_bytes(b"")
    assert run_bench.load_records(tmp_path / "e.hl7") == []
    lst = tmp_path / "l.txt"
    lst.write_bytes(b"/x/a b\n\n/y/c\x0bd\n")
    assert run_bench.read_list(lst) == ["/x/a b", "/y/c\x0bd"]


# frugal: verifies REQ-030
def test_default_glob_takes_only_hl7_files_from_directories_in_every_cli(tmp_path, capsys):
    """run_bench, inspect_record and extract_records share the *.hl7 default, so file indexes agree; '*' and explicit files override."""
    d = tmp_path / "mix"
    (d / "sub").mkdir(parents=True)
    (d / "a.txt").write_bytes(b"not hl7\n\n")
    (d / "b.hl7").write_bytes(b"MSH|^~\\&|B\rPID|1\n\n")
    (d / "sub" / "c.json").write_bytes(b"{}\n")
    (d / "sub" / "d.hl7").write_bytes(b"MSH|^~\\&|D\rPID|1\n\n")
    assert run_bench.main(["--group", "g", str(d), "--plan"]) == 0
    assert "group g: files=2 " in capsys.readouterr().out
    assert run_bench.main(["--group", "g", str(d), "--glob", "*", "--plan"]) == 0
    assert "group g: files=4 " in capsys.readouterr().out
    p = _inspect("--group", "g", d, "--file-index", 1, "--record-index", 0)
    assert p.returncode == 0 and f"file name: {d / 'sub' / 'd.hl7'}" in p.stdout.splitlines()
    assert _inspect("--group", "g", d, "--file-index", 2, "--record-index", 0).returncode != 0   # only 2 files
    q = _inspect("--group", "g", d, "--glob", "*", "--file-index", 0, "--record-index", 0)
    assert f"file name: {d / 'a.txt'}" in q.stdout.splitlines()
    assert f"file name: {d / 'a.txt'}" in _inspect("--corpus", d / "a.txt", "--file-index", 0,
                                                    "--record-index", 0).stdout.splitlines()


# frugal: verifies ISS-189
def test_default_run_has_per_message_and_batched_rows_with_equal_counts(tmp_path):
    """Real run, --budget 0: one row per call mode for a comparable task; a trailing partial batch (137 = 100 + 37) is flushed."""
    f = tmp_path / "one.hl7"
    f.write_text("\n\n".join(_msg(i) for i in range(137)) + "\n\n")
    out = tmp_path / "r.json"
    p = subprocess.run([sys.executable, str(RUN), "--corpus", str(f), "--task", "tokenize", "extract", "--contestants",
                        "python-hl7", "--budget", "0", "--threads", "1", "--no-ledger", "--out", str(out)],
                       capture_output=True, text=True, timeout=300)
    assert p.returncode == 0, p.stderr[-300:]
    rows = json.loads(out.read_text())
    assert sorted((r["task"], r["group"]) for r in rows) == [("extract", 1), ("extract", 100), ("tokenize", 1), ("tokenize", 100)]
    for t in ("tokenize", "extract"):
        a, b = [r for r in rows if r["task"] == t]
        assert a["messages"] == b["messages"] == 137 and a["errors"] == b["errors"]
        assert a["checks"] == b["checks"] and a["prefix_checks"] == b["prefix_checks"]
        assert run_bench.compare(rows) == []  # the checks agree across group sizes


# frugal: verifies ISS-189
def test_summarize_shows_both_modes_and_the_unsupported_group_reason(tmp_path):
    m = {"cpu_model": "X", "cores": 2, "os": "L"}

    def row(c, g, mps, **kw):
        return {"schema": "hl7bench/1", "contestant": c, "version": "1", "task": "tokenize", "class": "adt", "threads": 1,
                "messages": 137, "bytes": 9, "msgs_per_s": mps, "mb_per_s": 1.0, "p50_us": 200.0, "p99_us": 300.0,
                "peak_rss_kb": 2048, "errors": 0, "checks": {"segments": 1, "obx": 1, "values": None},
                "prefix_checks": {"segments": 1, "obx": 1, "values": None}, "machine": m, "group": g,
                "semantics": "tokenize/4", "layer": "lib", **kw}
    rows = [row("hl7lite", 1, 10.0), row("hl7lite", 100, 20.0),
            {"schema": "hl7bench/1", "contestant": "go-esequiel378-hl7", "task": "tokenize", "class": "adt", "skipped": True,
             "skip_reason": "unsupported_group", "skip_detail": "group 100 not yet supported: Go runner has no --group", "group": 100}]
    rep = tmp_path / "rep.json"
    rep.write_text(json.dumps(rows))
    md = tmp_path / "rep.md"
    p = subprocess.run([sys.executable, str(RUN.parent / "summarize.py"), str(rep), "--out", str(md)], capture_output=True, text=True)
    assert p.returncode == 0, p.stderr[-300:]
    t = md.read_text()
    assert "#### per message (group 1)" in t and "#### batched (group 100)" in t
    assert "p50/p99 per call of 100 msgs; p50 2.0 us/msg; p99 3.0 us/msg (per-message = per call / 100)" in t
    assert "unsupported_group (group 100 not yet supported: Go runner has no --group)" in t


# frugal: verifies ISS-352
def test_summarize_notes_a_wall_capped_row():
    import summarize
    r = {"contestant": "hl7apy", "version": "1", "task": "extract", "class": "x", "threads": 1, "messages": 3, "bytes": 9,
         "passes": 1, "seconds": 1.0, "msgs_per_s": 3.0, "mb_per_s": 1.0, "p50_us": 1.0, "p99_us": 2.0,
         "peak_rss_kb": 2048, "errors": 0, "wall_capped": True, "msgs_subset": True}
    assert any("wall cap (1 passes run)" in ln for ln in summarize.table([r]))


# frugal: verifies ISS-538
def test_deadline_cut_pass_is_dropped_when_whole_passes_exist(tmp_path, monkeypatch):
    """The row deadline cuts the fifth pass (87 of 99 messages, wall time at the median): the row is the median of the four whole passes."""
    import argparse
    from array import array
    d, _ = _stream(tmp_path, [[GOOD, GOOD]])
    walls = iter([0.5, 0.1, 0.2, 0.3, 0.4, 0.25])  # warm-up, four whole passes, the cut pass
    calls = []

    def sp(paths, pool, deadline):
        w = next(walls)
        calls.append(w)
        whole = len(calls) < 6
        return (w, 10, 5, 5, 0, array("d", [1e-5]), 99 if whole else 87, 1000, whole, [])
    monkeypatch.setattr(run_bench, "stream_pass", sp)
    monkeypatch.setattr(run_bench, "WALL_CAP_FACTOR", 0)  # the row deadline is already due: it binds every pass
    out = tmp_path / "c.json"
    lst = run_bench.write_list("g", sorted(d.glob("*.hl7")), tmp_path)
    run_bench.child_run(argparse.Namespace(contestant="hl7lite", task="extract", corpus=None, corpus_list=str(lst),
                                           label="g", threads=1, budget=100, min_passes=5, out=str(out)))
    row = json.loads(out.read_text())["row"]
    assert len(calls) == 6 and row["passes"] == 4 and row["messages"] == 99 and row["seconds"] == 0.3
    assert not row["msgs_subset"] and row["wall_capped"] is True
