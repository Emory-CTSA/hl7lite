"""Regression: a pytest run rooted at bindings/python (its own pyproject is the rootdir, so the repo-root conftest.py is
not loaded) must still import hl7core from the local CMake build, not the installed copy (REQ-073)."""
import os
from pathlib import Path

import hl7core._core


def test_core_comes_from_the_staged_build():  # frugal: verifies REQ-073
    tree = os.environ.get("HL7CORE_PY_BUILD", "build")
    if tree == "installed":
        return
    root = Path(__file__).resolve().parents[3]
    stage = (Path(tree) if Path(tree).is_absolute() else root / tree) / "python" / "hl7core"
    assert Path(hl7core._core.__file__).resolve().parent == stage.resolve()
