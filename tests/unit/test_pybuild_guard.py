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
