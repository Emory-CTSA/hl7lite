"""The repo uses only its own .venv: no conda in the interpreter or in the configured build trees (ISS-293)."""
import glob
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[4]
KEYS = ("Python3_EXECUTABLE", "_Python3_EXECUTABLE", "CMAKE_MAKE_PROGRAM", "CMAKE_PREFIX_PATH", "nanobind_DIR", "Python_EXECUTABLE")


# frugal: verifies ISS-293
def test_interpreter_is_repo_venv():
    venv = ROOT / ".venv"
    if not venv.is_dir():
        pytest.skip("no .venv in this checkout")
    assert Path(sys.prefix).resolve() == venv.resolve(), f"sys.prefix={sys.prefix}, expected {venv}"


def _caches():
    pats = ("build/*/CMakeCache.txt", "build/cmp/*/build*/CMakeCache.txt")
    return sorted({p for pat in pats for p in glob.glob(str(ROOT / pat))})


# frugal: verifies ISS-293
def test_build_trees_have_no_conda_paths():
    caches = _caches()
    if not caches:
        pytest.skip("no configured build trees")
    bad = []
    for c in caches:
        for line in Path(c).read_text(errors="replace").splitlines():
            if re.match(r"(%s)[:=]" % "|".join(KEYS), line) and re.search(r"miniconda|anaconda", line):
                bad.append(f"{Path(c).relative_to(ROOT)}: {line}")
    assert not bad, "\n".join(bad)
