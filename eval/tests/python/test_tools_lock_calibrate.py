"""ISS-376 lock root in a linked worktree; ISS-410 calibrator median rule (synthetic picks, no timing)."""
import os
import shutil
import stat
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "eval/perf"))
import gate_base  # noqa: E402


def _layout(tmp_path):
    """A main checkout (git init) and a hand-made linked worktree layout: wt/.git is a file naming main/.git/worktrees/wt."""
    main, wt = tmp_path / "main", tmp_path / "wt"
    subprocess.run(["git", "init", "-q", str(main)], check=True)
    adm = main / ".git/worktrees/wt"
    adm.mkdir(parents=True)
    (adm / "HEAD").write_text("ref: refs/heads/master\n")
    (adm / "commondir").write_text("../..\n")
    (adm / "gitdir").write_text(f"{wt}/.git\n")
    (wt / "tools").mkdir(parents=True)
    (wt / ".git").write_text(f"gitdir: {adm}\n")
    return main, wt


def test_gate_base_lock_root_is_main_checkout_from_worktree(tmp_path):  # frugal: verifies ISS-376
    main, wt = _layout(tmp_path)
    assert gate_base.main_checkout(wt) == main.resolve()
    assert gate_base.main_checkout(main) == main.resolve()
    assert gate_base.main_checkout(tmp_path / "nogit") == tmp_path / "nogit"  # no git: the root itself


@pytest.mark.skipif(shutil.which("flock") is None, reason="needs flock")
def test_build_sh_takes_lock_in_main_checkout_from_worktree(tmp_path):  # frugal: verifies ISS-376
    main, wt = _layout(tmp_path)
    shutil.copy(ROOT / "tools/build.sh", wt / "tools/build.sh")
    bindir = tmp_path / "bin"
    bindir.mkdir()
    fake = bindir / "cmake"
    fake.write_text("#!/bin/sh\nexit 0\n")
    fake.chmod(fake.stat().st_mode | stat.S_IEXEC)
    env = dict(os.environ, PATH=f"{bindir}:{os.environ['PATH']}")
    r = subprocess.run(["sh", str(wt / "tools/build.sh"), "somedir"], env=env, capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
    assert (main / "build/meas/timing.lock").exists()
    assert not (wt / "build").exists()


@pytest.mark.skipif(shutil.which("c++") is None, reason="needs a C++ compiler")
def test_calibrator_median_rule_on_synthetic_picks(tmp_path):  # frugal: verifies ISS-410
    exe = tmp_path / "pick_test"
    src = ROOT / "tools/calibrate/pick_test.cpp"
    c = subprocess.run(["c++", "-std=c++20", "-I", str(src.parent), str(src), "-o", str(exe)], capture_output=True, text=True)
    assert c.returncode == 0, c.stderr[-500:]
    r = subprocess.run([str(exe)], capture_output=True, text=True)
    assert r.returncode == 0, r.stdout
