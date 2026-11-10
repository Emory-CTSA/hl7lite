"""The packaging clean-install test runs only when selected (REQ-069, REQ-074): an unfiltered ctest skips it (exit 77)."""
import importlib.util
from pathlib import Path

import pytest

_SPEC = importlib.util.spec_from_file_location(
    "clean_install_test", Path(__file__).resolve().parent / "packaging" / "clean_install_test.py")
guard = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(guard)


# frugal: verifies REQ-074
@pytest.mark.parametrize("argv,want", [
    ([b"/usr/bin/ctest", b"--test-dir", b"build"], False),                  # unfiltered run: skip
    ([b"/usr/bin/ctest", b"-R", b"clean_install"], False),                  # filter not naming packaging: skip
    ([b"/usr/bin/ctest", b"-R", b"^(core:|packaging_clean_install$)"], True),  # frugal component filter: run
    ([b"ctest", b"--test-dir", b"build", b"-L", b"packaging"], True),       # label: run
    ([b"/bin/bash", b"tools/packaging_test.sh"], True),                     # not started by ctest: run
])
def test_packaging_runs_only_when_selected(argv, want, monkeypatch):
    monkeypatch.delenv("HL7CORE_PKG_RUN", raising=False)
    assert guard.requested(argv) is want


def test_packaging_env_forces_a_run(monkeypatch):
    monkeypatch.setenv("HL7CORE_PKG_RUN", "1")
    assert guard.requested([b"/usr/bin/ctest"]) is True
