"""tools/agent_worktree.sh: -j derivation and the options copied from the main build's CMakeCache.txt (sourced; main does not run)."""
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
SCRIPT = ROOT / "tools/agent_worktree.sh"


def _call(*args):
    out = subprocess.run(["bash", "-c", f'. "{SCRIPT}" && "$@"', "_", *args], capture_output=True, text=True, check=True)
    return out.stdout.split("\n")[:-1]


def test_build_jobs_shares_cores_with_running_builds():
    assert _call("build_jobs", "8", "0") == ["8"]
    assert _call("build_jobs", "8", "2") == ["2"]
    assert _call("build_jobs", "12", "3") == ["3"]
    assert _call("build_jobs", "2", "5") == ["1"]  # at least 1


def test_worktree_name_is_the_directory_under_worktrees():
    assert _call("worktree_name", "/m", "/m/.claude/worktrees/agent-1") == ["agent-1"]
    for top in ("/m", "/m/.claude/worktrees", "/m/.claude/worktrees/a/b", "/x/.claude/worktrees/a"):
        out = subprocess.run(["bash", "-c", f'. "{SCRIPT}" && worktree_name /m {top}'], capture_output=True, text=True)
        assert out.returncode != 0 and out.stdout == "", top


def test_dev_options_copies_options_and_calibration(tmp_path):
    cache = tmp_path / "CMakeCache.txt"
    cache.write_text(
        "# comment\n//help text\n"
        "CMAKE_BUILD_TYPE:STRING=Debug\n"
        "CMAKE_MAKE_PROGRAM:UNINITIALIZED=/usr/bin/ninja\n"
        "CMAKE_CXX_FLAGS:STRING=\n"
        "Python3_EXECUTABLE:UNINITIALIZED=/m/.venv/bin/python\n"
        "HL7CORE_BUILD_PYTHON:BOOL=ON\n"
        "HL7CORE_KJUMP:STRING=\n"
        "HL7CORE_CCACHE_DIR:PATH=/m/.ccache\n"
        "_HL7CORE_CAL_LINEAR_MAX:INTERNAL=0\n"
        "OTHER:INTERNAL=x\n"
    )
    assert _call("dev_options", str(cache), "/m", "/m/.claude/worktrees/a") == [
        "-DCMAKE_BUILD_TYPE:STRING=Debug",
        "-DPython3_EXECUTABLE:UNINITIALIZED=/m/.claude/worktrees/a/.venv/bin/python",  # under the worktree's base dir
        "-DHL7CORE_BUILD_PYTHON:BOOL=ON",
        "-DHL7CORE_KJUMP:STRING=",
        "-D_HL7CORE_CAL_LINEAR_MAX:INTERNAL=0",
    ]
