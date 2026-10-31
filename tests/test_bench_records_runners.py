"""Equal-work `records` task of the native runners (ISS-168): C++ hl7core, Go esequiel378, Rust hl7-parser and Java HAPI each
reproduce the golden epoch table and the Python reference checksum (python-hl7: exact raw text) on the committed fixtures
(incl. the 4 rejected messages of records_edge.hl7) and on bench/corpus heads; a smoke `--task records` row carries the
checksum strings. A runner whose toolchain or binary is absent (or predates ISS-168) is skipped, never approximated.
The one documented HAPI limit (bench/RESULTS_NOTES.md) is pinned as such: HAPI drops trailing empty components/repetitions,
so Java's checksum differs on exactly those inputs. frugal: verifies ISS-168
"""
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
BENCH = ROOT / "bench"
FIX = ROOT / "tests" / "fixtures"
sys.path.insert(0, str(BENCH))
import records_glue as G  # noqa: E402
import run_bench  # noqa: E402

EDGE = FIX / "records_edge.hl7"
FIXTURES = ("adt", "alarm", "lab", "vitals", "waveform", "repeats", "corpus_lf", "corpus_crlf", "records_edge")
CORPUS = ("adt", "alarm", "lab", "vitals", "waveform", "mixed")
EDGE_SUM = "3:13:4043400000000000:12628204199373000000:194"  # 3 accepted (E1 E2 E7), 4 errors (E3 has no MSH-12)
HAPI = ROOT / "bench" / "third_party" / "hapi"


def _cpp():
    p = Path(os.environ.get("HL7BENCH_CPP_BIN", ROOT / "build" / "release" / "bench" / "runners" / "hl7core" / "hl7core_runner"))
    return [str(p)] if p.exists() else None


def _go():
    p = ROOT / "bench" / "runners" / "go" / "build" / "hl7bench-go"
    return [str(p)] if p.exists() else None


def _rust():  # HL7BENCH_RUST_BIN: a build outside bench/third_party (the offline cargo index of that tree may not match the installed cargo)
    p = Path(os.environ.get("HL7BENCH_RUST_BIN", BENCH / "third_party" / "rust-target" / "release" / "hl7bench-rust"))
    return [str(p)] if p.exists() else None


def _java():
    d = Path(os.environ.get("HL7BENCH_JAVA_CLASSES", BENCH / "runners" / "java" / "build"))
    if not shutil.which("java") or not (d / "Runner.class").exists() or not HAPI.is_dir():
        return None
    return ["java", "-cp", f"{d}{os.pathsep}{HAPI}/*", "Runner"]


RUNNERS = {"cpp": _cpp, "go": _go, "rust": _rust, "java": _java}
TIMEOUT = {"java": 600}


def _cmd(name, tmp_path):
    """The runner's command, or a skip when the toolchain/binary is absent or the binary predates `--epoch-ns` (ISS-168)."""
    cmd = RUNNERS[name]()
    if cmd is None:
        pytest.skip(f"{name} runner not built")
    probe = tmp_path / "probe.txt"
    probe.write_text("2000\n", encoding="utf-8")
    p = subprocess.run(cmd + ["--epoch-ns", str(probe)], capture_output=True, text=True, timeout=120)
    if p.returncode != 0 or p.stdout.strip() != "946684800000000000":
        pytest.skip(f"{name} runner predates ISS-168 (rebuild it with its bench/runners/manifest.json build command)")
    return cmd


def _run(name, cmd, args):
    p = subprocess.run(cmd + args, capture_output=True, text=True, timeout=TIMEOUT.get(name, 300), cwd=ROOT)
    assert p.returncode == 0, (name, p.returncode, p.stderr[-300:])
    return p.stdout


def _checksums(name, cmd, files, limit=None):
    out = _run(name, cmd, ["--records-checksum"] + (["--limit", str(limit)] if limit else []) + [str(f) for f in files])
    rows = {}
    for line in out.splitlines():
        t = line.split()
        if len(t) == 4 and t[0] == name_tag(name):
            rows[t[1]] = (t[2], int(t[3]))
    return rows


def name_tag(name):
    return {"cpp": "hl7core", "go": "go", "rust": "rust", "java": "java"}[name]


def _reference(files, limit=None):
    pytest.importorskip("hl7")
    fn = G.make("python-hl7")
    out = {}
    for f in files:
        recs = run_bench.load_records(str(f))[:limit]
        c, e = G.stream_checksum(fn, [recs])
        out[Path(f).name] = (c, e)
    return out


def _split(ck):
    m, r, f, e, n = ck.split(":")
    return m, r, f, e, int(n)


@pytest.mark.parametrize("name", list(RUNNERS))
def test_epoch_routine_matches_golden_table(name, tmp_path):
    """frugal: verifies ISS-168  each runner's epoch routine reproduces records_golden.json."""
    cmd = _cmd(name, tmp_path)
    cases = json.loads((BENCH / "records_golden.json").read_text(encoding="utf-8"))["cases"]
    f = tmp_path / "golden.txt"
    f.write_text("".join(t + "\n" for t, _ in cases), encoding="utf-8")
    got = _run(name, cmd, ["--epoch-ns", str(f)]).split("\n")[:-1]
    want = ["null" if e is None else str(e) for _, e in cases]
    assert len(got) == len(want)
    assert [(c[0], g, w) for c, g, w in zip(cases, got, want) if g != w] == []


@pytest.mark.parametrize("name", list(RUNNERS))
def test_checksum_equals_python_reference_on_fixtures(name, tmp_path):
    """frugal: verifies ISS-168  checksum = python-hl7 reference on the committed fixtures."""
    cmd = _cmd(name, tmp_path)
    files = [FIX / f"{n}.hl7" for n in FIXTURES]
    want, got = _reference(files), _checksums(name, cmd, files)
    assert set(got) == set(want)
    for f, w in want.items():
        if name == "java" and f == "repeats.hl7":
            continue  # documented HAPI limit, pinned in test_java_documented_limit
        assert got[f] == w, (name, f, got[f], w)
    assert got["records_edge.hl7"] == (EDGE_SUM, 4)  # E3 (no MSH-12), MSH-10 empty, MSH-7 invalid, MSH-7 empty rejected, by every contestant


def test_java_documented_limit(tmp_path):
    """frugal: verifies ISS-168  HAPI generic parser (RESULTS_NOTES.md) drops trailing empty components/repetitions at parse, so those
    fields are shorter: 'trail~', '^' and '~' fields lose 1 char each in repeats.hl7 and only str_len differs."""
    cmd = _cmd("java", tmp_path)
    rep = FIX / "repeats.hl7"
    j, p = _checksums("java", cmd, [rep])["repeats.hl7"], _reference([rep])["repeats.hl7"]
    jm, pm = _split(j[0]), _split(p[0])
    assert jm[:4] == pm[:4] and jm[4] == pm[4] - 3 and j[1] == p[1] == 0


@pytest.mark.parametrize("name", list(RUNNERS))
def test_checksum_equals_python_reference_on_corpus_heads(name, tmp_path):
    """frugal: verifies ISS-168  checksum = python-hl7 reference on bench/corpus heads."""
    cmd = _cmd(name, tmp_path)
    files = [BENCH / "corpus" / f"{n}.hl7" for n in CORPUS]
    if not all(f.exists() for f in files):
        pytest.skip("bench/corpus not generated")
    want, got = _reference(files, 10), _checksums(name, cmd, files, 10)
    assert got == want, (name, {k: (got.get(k), want[k]) for k in want if got.get(k) != want[k]})


@pytest.mark.parametrize("name", list(RUNNERS))
def test_records_row_carries_the_checksum(name, tmp_path):
    """frugal: verifies ISS-168  smoke `--task records` (not a measurement): one pass of the edge fixture, 4 errors, values undefined (null), group 1,
    prefix and whole-stream checksums equal (the file is shorter than the prefix window) and equal to the reference."""
    cmd = _cmd(name, tmp_path)
    lst = tmp_path / "edge.lst"
    lst.write_text(str(EDGE) + "\n")
    out = tmp_path / "row.json"
    _run(name, cmd, ["--task", "records", "--corpus-list", str(lst), "--out", str(out), "--threads", "1", "--budget", "0.05"])
    (row,) = [run_bench.stamp(r, name) for r in json.loads(out.read_text())]
    assert row["task"] == "records" and row["messages"] == 7 and row["errors"] == 4
    # prefix and passes count the same set: the 3 accepted messages
    assert (row["checks"]["segments"], row["checks"]["obx"]) == (row["prefix_checks"]["segments"], row["prefix_checks"]["obx"])
    assert row["checks"].get("values") is None and (row["checks"]["segments"], row["checks"]["obx"]) == (25, 13)  # E1 E2 E7 only
    assert row["prefix_checks"].get("values") is None and row["group"] == 1 and row["semantics"] == "records/1"
    ck = row["records_checksum"]
    assert ck["prefix"] == ck["full"] == EDGE_SUM
    assert len(row["error_positions"]) == 4


def test_manifest_declares_records_for_every_runner():
    """frugal: verifies ISS-168  manifest tasks."""
    man = {r["name"]: r for r in json.loads((BENCH / "runners" / "manifest.json").read_text())["runners"]}
    for n in ("hl7core", "go-esequiel378-hl7", "rust-hl7-parser", "java-hapi-hl7v2"):
        assert "records" in man[n]["tasks"], n
    assert "full" in man["hl7core"]["tasks"] and "full" in man["hl7core"]["task_notes"]  # the non-comparable columnar task stays
    assert run_bench.SEMANTICS["records"] == "records/1"
