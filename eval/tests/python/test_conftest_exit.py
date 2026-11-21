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


def _collect(tmp_path, *args):
    shutil.copy(Path(__file__).with_name("conftest.py"), tmp_path / "conftest.py")
    d = tmp_path / "tests"
    d.mkdir(exist_ok=True)
    for n in ("test_bench_foo.py", "test_bench_runner_hl7core.py", "test_plain.py"):
        (d / n).write_text("def test_a():\n    pass\n")
    cmd = [sys.executable, "-m", "pytest", "--collect-only", "-q", "-p", "no:cacheprovider", "-o", "markers=slow: s", "-o",
           "markers=bench: b", "-m", "not slow", "--hl7lite-ref=", *args]
    return subprocess.run(cmd, cwd=tmp_path, capture_output=True, text=True).stdout


# frugal: verifies ISS-374
def test_bench_files_deselected_unless_marker_mentions_bench(tmp_path):
    default = _collect(tmp_path, "tests")
    assert "test_bench_foo" not in default and "test_plain" in default and "test_bench_runner_hl7core" in default
    assert "test_bench_foo" not in _collect(tmp_path, "tests/test_bench_foo.py", "tests/test_plain.py")
    assert "test_bench_foo" in _collect(tmp_path, "tests", "-m", "bench")
