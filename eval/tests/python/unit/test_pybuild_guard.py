"""Staleness guard for the staged Python build (hl7core_pybuild.check): missing and stale cases fail with one clear line."""
import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[4]))
import hl7core_pybuild as pb  # noqa: E402


def _tree(tmp_path, with_mods=True, src_newer=False):
    (tmp_path / "core/parse").mkdir(parents=True)
    src = tmp_path / "core/parse/a.cpp"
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
    assert "older than core/parse/a.cpp" in msg and "cmake --build bt" in msg and "\n" not in msg


def test_installed_optout():  # frugal: verifies REQ-073
    assert pb.select({"HL7CORE_PY_BUILD": "installed"}) is None


def test_direct_path_run_uses_the_staged_build():  # frugal: verifies REQ-073
    """Regression: a pytest run on a eval/tests/python/hl7core_py path (as frugal test runs it) loads that directory's conftest,
    which imports hl7core; binding must already have happened (root conftest import), else the stale installed _core
    is used and the conftest's Profile is a second class."""
    import subprocess
    root = Path(__file__).resolve().parents[4]
    if os.environ.get("HL7CORE_PY_BUILD") == "installed" or pb.check(os.environ.get("HL7CORE_PY_BUILD", "build"), root):
        import pytest
        pytest.skip("no fresh staged build to bind to")
    r = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "eval/tests/python/hl7core_py/test_pybuild_probe.py"],
                       cwd=root, capture_output=True, text=True)
    assert r.returncode == 0, r.stdout[-2000:] + r.stderr[-2000:]


def _two_module_tree(tmp_path, core_t, bench_t, touch):
    """Own sources per module: touch maps a source path to its mtime; others are old."""
    paths = ["core/parse/a.cpp", "bindings/python/src/bindings.cpp", "bindings/python/src/bench.cpp", "eval/benches/c/src/scan.cpp",
             "bindings/python/src/testing.cpp"]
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
    (tmp_path / "bt/python/hl7core_bench").mkdir()   # the wrapper link staged with _bench
    return tmp_path


def test_testing_module_checked_only_when_staged(tmp_path):  # frugal: verifies REQ-073
    root = _two_module_tree(tmp_path, core_t=3000, bench_t=3000, touch={"bindings/python/src/testing.cpp": 2000})
    assert pb.check("bt", root) is None   # no _testing staged: its source is ignored
    (root / "bt/python/hl7core_testing").mkdir()
    t = root / "bt/python/hl7core/_testing.cpython-312-x86_64-linux-gnu.so"
    t.write_text("")
    os.utime(t, (1000, 1000))
    assert "_testing" in pb.check("bt", root) and "older than bindings/python/src/testing.cpp" in pb.check("bt", root)
    os.utime(t, (2500, 2500))
    assert pb.check("bt", root) is None


@pytest.mark.parametrize("ext,pkg", [("_bench", "hl7core_bench"), ("_testing", "hl7core_testing")])
def test_wrapper_link_missing_or_dangling_says_rebuild(tmp_path, ext, pkg):  # frugal: verifies ISS-389
    """A staged optional extension without its wrapper package link (missing, or dangling after the source moved) fails
    with the one-line rebuild message, not an ImportError later."""
    root = _two_module_tree(tmp_path, core_t=3000, bench_t=3000, touch={})
    (root / "bt/python/hl7core" / f"{ext}.cpython-312-x86_64-linux-gnu.so").write_text("")
    os.utime(root / "bt/python/hl7core" / f"{ext}.cpython-312-x86_64-linux-gnu.so", (3000, 3000))
    link = root / "bt/python" / pkg
    if link.is_dir():
        link.rmdir()
    for setup in ("missing", "dangling"):
        if setup == "dangling":
            link.symlink_to(root / "gone")
        msg = pb.check("bt", root)
        assert msg and pkg in msg and "missing or dangling" in msg and "cmake --build bt" in msg and "\n" not in msg
    link.unlink()
    link.mkdir()
    assert pb.check("bt", root) is None


def test_bench_module_optional(tmp_path):  # frugal: verifies ISS-313
    """Regression: _bench is built only with HL7CORE_BUILD_BENCH, so a stage with _core and no _bench is fresh; a staged
    _bench is still checked for staleness."""
    root = _two_module_tree(tmp_path, core_t=3000, bench_t=3000, touch={"eval/benches/c/src/scan.cpp": 2000})
    (root / "bt/python/hl7core/_bench.cpython-312-x86_64-linux-gnu.so").unlink()
    assert pb.check("bt", root) is None
    b = root / "bt/python/hl7core/_bench.cpython-312-x86_64-linux-gnu.so"
    b.write_text("")
    os.utime(b, (1000, 1000))
    assert "_bench" in pb.check("bt", root)


def test_core_only_source_does_not_flag_older_bench(tmp_path):  # frugal: verifies REQ-073
    """Regression: bindings.cpp rebuilds only _core; _bench (older than it, not built from it) is not stale."""
    root = _two_module_tree(tmp_path, core_t=3000, bench_t=1000, touch={"bindings/python/src/bindings.cpp": 2000})
    assert pb.check("bt", root) is None


def test_bench_source_newer_than_bench_is_stale(tmp_path):  # frugal: verifies REQ-073
    root = _two_module_tree(tmp_path, core_t=3000, bench_t=1000, touch={"eval/benches/c/src/scan.cpp": 2000})
    msg = pb.check("bt", root)
    assert "_bench" in msg and "older than eval/benches/c/src/scan.cpp" in msg


def test_shared_source_flags_the_older_module(tmp_path):  # frugal: verifies REQ-073
    root = _two_module_tree(tmp_path, core_t=3000, bench_t=1000, touch={"core/parse/a.cpp": 2000})
    assert "_bench" in pb.check("bt", root)


@pytest.mark.parametrize("init,why", [("raise ImportError('fake broken build')", "does not import (ImportError: fake broken build)"),
                                      ("", "has no Session")])
def test_staged_build_that_does_not_import_fails_not_skips(tmp_path, init, why):  # frugal: verifies REQ-073
    """Regression: a staged build that passes the mtime check but whose hl7core does not import (or lacks Session) made
    eval/tests/python/hl7core_py/conftest.py's importorskip skip the whole directory; it must fail and name `cmake --build`."""
    import subprocess
    root = Path(__file__).resolve().parents[4]
    stage = tmp_path / "bt/python/hl7core"
    stage.mkdir(parents=True)
    for m in pb.MODULES:   # empty extensions, newer than every source: check() passes
        (stage / f"{m}.cpython-312-x86_64-linux-gnu.so").write_text("")
    (stage / "__init__.py").write_text(init + "\n")
    env = dict(os.environ, HL7CORE_PY_BUILD=str(tmp_path / "bt"))
    r = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "eval/tests/python/hl7core_py/test_pybuild_probe.py"],
                       cwd=root, env=env, capture_output=True, text=True)
    out = r.stdout + r.stderr
    assert r.returncode not in (0, 5), out[-2000:]
    assert why in out and "cmake --build" in out and "skipped" not in out, out[-2000:]
