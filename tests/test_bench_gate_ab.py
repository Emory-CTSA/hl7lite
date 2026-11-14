"""gate_ab.py: Python A/B mode builds pinned, single-thread commands and selects the package per side (ISS-246).

frugal: verifies ISS-246
"""
import os
import sys
from pathlib import Path

from tests.bench_support import run_bench  # noqa: F401  (puts bench/ on sys.path)
import gate_ab  # noqa: E402


def _args(*extra):
    import argparse
    ns = argparse.Namespace(python="--python" in extra, core="3")
    return ns


def test_python_mode_command_and_env(tmp_path):
    a = _args("--python")
    cmd = gate_ab.command(a, tmp_path / "t", ["--task", "full-take", "--group-size", "100"], Path("c.hl7"), Path("o.json"))
    assert cmd[:3] == ["taskset", "-c", "3"] and cmd[3] == sys.executable
    assert cmd[cmd.index("--contestants") + 1] == "hl7core-py"
    assert cmd[cmd.index("--threads") + 1] == "1" and cmd[cmd.index("--budget") + 1] == "0"
    assert cmd[cmd.index("--group-size") + 1] == "100"
    env = gate_ab.run_env(a, tmp_path / "t")
    assert env["PYTHONPATH"].split(os.pathsep)[0] == str(tmp_path / "t" / "python")


def test_runner_mode_unchanged(tmp_path):
    a = _args()
    cmd = gate_ab.command(a, tmp_path / "runner", ["--task", "full-take"], Path("c.hl7"), Path("o.json"))
    assert cmd[:4] == ["taskset", "-c", "3", str(tmp_path / "runner")]
    assert gate_ab.run_env(a, tmp_path / "runner") is None
