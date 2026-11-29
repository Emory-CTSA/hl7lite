"""eval/perf/test_matrix.sh: one result line per preset, and a nonzero exit when any preset fails (cmake/ctest/setarch stubbed)."""
import os
import shutil
import stat
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[4]
SCRIPT = ROOT / "eval/perf/test_matrix.sh"
PASS = "100% tests passed, 0 tests failed out of 670"
FAIL = "99% tests passed, 2 tests failed out of 670"


def _exe(path: Path, body: str) -> None:
    path.write_text("#!/bin/sh\n" + body)
    path.chmod(path.stat().st_mode | stat.S_IXUSR)


@pytest.fixture
def matrix(tmp_path):
    """A copy of the script in a scratch tree (it cds to its ../..), with stub cmake, ctest and setarch first on PATH."""
    (tmp_path / "eval/perf").mkdir(parents=True)
    shutil.copy(SCRIPT, tmp_path / "eval/perf/test_matrix.sh")
    bin_ = tmp_path / "bin"
    bin_.mkdir()
    # cmake fails for the presets in FAIL_BUILD; ctest reports failures for the build dirs in FAIL_TESTS
    _exe(bin_ / "cmake", 'case " $FAIL_BUILD " in *" $2 "*) exit 1;; esac\nexit 0\n')
    _exe(bin_ / "ctest", 'echo "$@" >> "$CTEST_ARGS"\n'
         f'case " $FAIL_TESTS " in *" ${{2##*/}} "*) echo "{FAIL}"; exit 8;; esac\necho "{PASS}"\n')
    _exe(bin_ / "setarch", 'shift 2\nexec "$@"\n')

    def run(*args, fail_build="", fail_tests="", **extra):
        env = {k: v for k, v in os.environ.items() if k != "HL7_MATRIX_SLOW"}
        env.update(PATH=f"{bin_}{os.pathsep}{os.environ['PATH']}", HL7_TEST_JOBS="1", FAIL_BUILD=fail_build,
                   FAIL_TESTS=fail_tests, CTEST_ARGS=str(tmp_path / "ctest_args"), **extra)
        return subprocess.run(["sh", str(tmp_path / "eval/perf/test_matrix.sh"), *args], env=env,
                              capture_output=True, text=True, timeout=60)
    run.ctest_args = lambda: (tmp_path / "ctest_args").read_text()
    return run


# frugal: verifies ISS-330
def test_stage_pass_exits_zero(matrix):
    r = matrix("stage")
    assert (r.returncode, r.stdout) == (0, "asan-avx2: PASS 670\n")


# frugal: verifies ISS-330
def test_stage_test_failure_exits_nonzero(matrix):
    r = matrix("stage", fail_tests="asan-avx2")
    assert r.returncode != 0
    assert r.stdout == f"asan-avx2: FAIL {FAIL}\n"


# frugal: verifies ISS-330
def test_one_failing_preset_of_several_exits_nonzero(matrix):
    r = matrix("scalar", "test-avx2", "tsan", fail_tests="avx2")
    assert r.returncode != 0
    assert r.stdout.splitlines() == ["scalar: PASS 670", f"test-avx2: FAIL {FAIL}", "tsan: PASS 670"]


# owner 2026-11-29 (docs/AGENT_PROMPT.md): slow corpus tests run by default; HL7_MATRIX_SLOW=0 leaves them out under sanitizers
def test_slow_tests_run_by_default_and_skip_with_the_switch(matrix):
    assert matrix("stage").returncode == 0
    assert matrix.ctest_args().split("-LE ")[1].split()[0] == "packaging"
    assert matrix("stage", HL7_MATRIX_SLOW="0").returncode == 0
    assert matrix.ctest_args().splitlines()[-1].split("-LE ")[1].split()[0] == "packaging|slow"


# frugal: verifies ISS-330
def test_build_failure_exits_nonzero(matrix):
    r = matrix("asan", fail_build="asan")
    assert r.returncode != 0
    assert r.stdout.startswith("asan: FAIL build (log ")
