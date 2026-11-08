"""pytest run from bindings/python (its own pyproject makes it the rootdir, so the repo-root conftest.py is not loaded):
bind hl7core to the local CMake build with the same guard (hl7core_pybuild.py, REQ-073)."""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
import hl7core_pybuild  # noqa: E402


# frugal: REQ-073
def pytest_configure(config):
    try:
        config._hl7core_stage = hl7core_pybuild.select()
    except RuntimeError as e:
        raise pytest.UsageError(str(e))


def pytest_report_header(config):
    stage = getattr(config, "_hl7core_stage", None)
    return f"hl7core: {stage if stage else 'installed'}"
