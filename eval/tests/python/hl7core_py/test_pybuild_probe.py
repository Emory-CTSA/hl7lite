"""REQ-073 probe: inside eval/tests/python/hl7core_py (whose conftest imports hl7core), hl7core and its compiled _core come from the
staged local build and the conftest's profile is the tests' hl7core.Profile. Run directly by
eval/tests/python/unit/test_pybuild_guard.py::test_direct_path_run_uses_the_staged_build."""
import os
from pathlib import Path

import hl7core


def test_conftest_profile_and_core_come_from_the_staged_build(prof):  # frugal: verifies REQ-073
    assert isinstance(prof, hl7core.Profile)
    tree = os.environ.get("HL7CORE_PY_BUILD", "build")
    if tree == "installed":
        return
    root = Path(__file__).resolve().parents[4]
    stage = ((Path(tree) if Path(tree).is_absolute() else root / tree) / "python" / "hl7core").resolve()
    assert Path(hl7core._core.__file__).resolve().parent == stage
    assert Path(hl7core.__file__).resolve().parent in (stage, (root / "bindings/python/hl7core").resolve())
