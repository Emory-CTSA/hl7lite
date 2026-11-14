"""Staleness guard for the staged Python build (hl7core_pybuild.check): missing and stale cases fail with one clear line."""
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
import hl7core_pybuild as pb  # noqa: E402


def _tree(tmp_path, with_mods=True, src_newer=False):
    (tmp_path / "core/src").mkdir(parents=True)
    src = tmp_path / "core/src/a.cpp"
    src.write_text("x")
    stage = tmp_path / "bt/python/hl7core"
    stage.mkdir(parents=True)
    if with_mods:
        for m in pb.MODULES:
            f = stage / f"{m}.cpython-312-x86_64-linux-gnu.so"
            f.write_text("")
            os.utime(f, (1000, 1000))
    os.utime(src, (2000, 2000) if src_newer else (500, 500))
    return tmp_path


def test_fresh_ok(tmp_path):  # frugal: verifies REQ-073
    assert pb.check("bt", _tree(tmp_path)) is None


def test_missing(tmp_path):  # frugal: verifies REQ-073
    msg = pb.check("bt", _tree(tmp_path, with_mods=False))
    assert "missing" in msg and "cmake --build bt" in msg and "\n" not in msg


def test_stale(tmp_path):  # frugal: verifies REQ-073
    msg = pb.check("bt", _tree(tmp_path, src_newer=True))
    assert "older than core/src/a.cpp" in msg and "cmake --build bt" in msg and "\n" not in msg


def test_installed_optout():  # frugal: verifies REQ-073
    assert pb.select({"HL7CORE_PY_BUILD": "installed"}) is None


def test_direct_path_run_uses_the_staged_build():  # frugal: verifies REQ-073
    """Regression: a pytest run on a tests/hl7core_py path (as frugal test runs it) loads that directory's conftest,
    which imports hl7core; binding must already have happened (root conftest import), else the stale installed _core
    is used and the conftest's Profile is a second class."""
    import subprocess
    root = Path(__file__).resolve().parents[2]
    if os.environ.get("HL7CORE_PY_BUILD") == "installed" or pb.check(os.environ.get("HL7CORE_PY_BUILD", "build"), root):
        import pytest
        pytest.skip("no fresh staged build to bind to")
    r = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "tests/hl7core_py/test_pybuild_probe.py"],
                       cwd=root, capture_output=True, text=True)
    assert r.returncode == 0, r.stdout[-2000:] + r.stderr[-2000:]


def _two_module_tree(tmp_path, core_t, bench_t, touch):
    """Own sources per module: touch maps a source path to its mtime; others are old."""
    paths = ["core/src/a.cpp", "bindings/python/src/bindings.cpp", "bindings/python/src/bench.cpp", "core/bench_c/src/scan.cpp"]
    for rel in paths:
        f = tmp_path / rel
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text("x")
        os.utime(f, (touch.get(rel, 500),) * 2)
    stage = tmp_path / "bt/python/hl7core"
    stage.mkdir(parents=True)
    for m, t in (("_core", core_t), ("_bench", bench_t)):
        f = stage / f"{m}.cpython-312-x86_64-linux-gnu.so"
        f.write_text("")
        os.utime(f, (t, t))
    return tmp_path


def test_core_only_source_does_not_flag_older_bench(tmp_path):  # frugal: verifies REQ-073
    """Regression: bindings.cpp rebuilds only _core; _bench (older than it, not built from it) is not stale."""
    root = _two_module_tree(tmp_path, core_t=3000, bench_t=1000, touch={"bindings/python/src/bindings.cpp": 2000})
    assert pb.check("bt", root) is None


def test_bench_source_newer_than_bench_is_stale(tmp_path):  # frugal: verifies REQ-073
    root = _two_module_tree(tmp_path, core_t=3000, bench_t=1000, touch={"core/bench_c/src/scan.cpp": 2000})
    msg = pb.check("bt", root)
    assert "_bench" in msg and "older than core/bench_c/src/scan.cpp" in msg


def test_shared_source_flags_the_older_module(tmp_path):  # frugal: verifies REQ-073
    root = _two_module_tree(tmp_path, core_t=3000, bench_t=1000, touch={"core/src/a.cpp": 2000})
    assert "_bench" in pb.check("bt", root)
