"""The shared conftest must not report a failure when only deselected (slow) tests were named."""
import shutil
import subprocess
import sys
from pathlib import Path

import pytest


def _run(tmp_path, *args):
    shutil.copy(Path(__file__).with_name("conftest.py"), tmp_path / "conftest.py")
    (tmp_path / "test_x.py").write_text("import pytest\n\n@pytest.mark.slow\ndef test_s():\n    pass\n")
    cmd = [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "-o", "markers=slow: slow", *args]
    return subprocess.run(cmd, cwd=tmp_path, capture_output=True, text=True).returncode


# frugal: verifies REQ-042
def test_only_deselected_tests_named_exits_zero(tmp_path):
    assert _run(tmp_path, "-m", "not slow", "test_x.py::test_s") == 0


# frugal: verifies REQ-042
def test_nothing_to_collect_still_fails(tmp_path):
    (tmp_path / "test_empty.py").write_text("")
    assert _run(tmp_path, "test_empty.py") == pytest.ExitCode.NO_TESTS_COLLECTED
