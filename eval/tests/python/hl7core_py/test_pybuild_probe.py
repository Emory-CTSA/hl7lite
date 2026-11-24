"""REQ-073 probe: inside eval/tests/python/hl7core_py (whose conftest imports hl7core), hl7core and its compiled _core come from the
staged local build and the conftest's profile is the tests' hl7core.Site. Run directly by
eval/tests/python/unit/test_pybuild_guard.py::test_direct_path_run_uses_the_staged_build."""
import os
from pathlib import Path

import hl7core


def test_conftest_profile_and_core_come_from_the_staged_build(prof):  # frugal: verifies REQ-073
    assert isinstance(prof, hl7core.Site)
    tree = os.environ.get("HL7CORE_PY_BUILD", "build")
    if tree == "installed":
        return
    root = Path(__file__).resolve().parents[4]
    stage = ((Path(tree) if Path(tree).is_absolute() else root / tree) / "python" / "hl7core").resolve()
    assert Path(hl7core._core.__file__).resolve().parent == stage
    assert Path(hl7core.__file__).resolve().parent in (stage, (root / "bindings/python/hl7core").resolve())


def test_build_version_matches_cmake_and_pyproject():  # frugal: verifies ISS-495
    """A build without dist metadata reports the CMake PROJECT_VERSION (not 0+unknown); pyproject.toml must not drift from it."""
    import re
    root = Path(__file__).resolve().parents[4]
    cmake = re.search(r"project\(hl7core VERSION ([0-9.]+)", (root / "CMakeLists.txt").read_text()).group(1)
    pyproj = re.search(r"^version = \"([^\"]+)\"", (root / "bindings/python/pyproject.toml").read_text(), re.M).group(1)
    assert cmake == pyproj
    assert hl7core._core.VERSION == cmake
    assert hl7core.__version__ != "0+unknown"
