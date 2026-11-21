"""A bench file run on its own gets the eval/tests/python/conftest.py behaviour: the hl7lite baseline binding (REQ-074) and the
ISS-374 bench marker and deselection. The hooks are eval/tests/python/conftest.py's own functions; each is idempotent, so a run that
loads both conftests applies them once (pytest_configure) or harmlessly twice (the item hooks)."""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))  # eval/: the package `tests` (eval/tests/python) imports from there
from tests.python import conftest as _tc  # noqa: E402


@pytest.fixture(scope="session")
def bench_trees():
    """Rebuild build/release (hl7core_runner) and build/glue (+ its core tree build/a-glue) once per session; used by the
    hl7core runner and glue test modules via `pytestmark`. Unconfigured trees are left to those tests' own skips."""
    import bench_trees as _bt
    msg = _bt.rebuild_bench_trees(Path(__file__).resolve().parents[3])
    if msg:
        pytest.fail(msg, pytrace=False)


def pytest_addoption(parser):
    try:
        _tc.pytest_addoption(parser)
    except ValueError:  # eval/tests/python/conftest.py registered the options already
        pass


pytest_configure = _tc.pytest_configure
pytest_collection_modifyitems = _tc.pytest_collection_modifyitems
pytest_deselected = _tc.pytest_deselected
pytest_sessionfinish = _tc.pytest_sessionfinish
