"""A linked worktree reuses the main checkout's build/refs; the main checkout and a missing dir give None."""
import importlib.util
from pathlib import Path

_spec = importlib.util.spec_from_file_location("_conftest_py", Path(__file__).resolve().parents[1] / "conftest.py")
_conf = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_conf)


def test_linked_worktree_uses_main_refs(tmp_path):
    (tmp_path / "main" / "build" / "refs").mkdir(parents=True)
    common = tmp_path / "main" / ".git"
    common.mkdir()
    wt_git = common / "worktrees" / "wt"
    wt_git.mkdir(parents=True)
    assert _conf._shared_refs_dir(wt_git, common) == (tmp_path / "main" / "build" / "refs").resolve()


def test_main_checkout_or_missing_refs_gives_none(tmp_path):
    (tmp_path / "build" / "refs").mkdir(parents=True)
    (tmp_path / ".git").mkdir()
    assert _conf._shared_refs_dir(tmp_path / ".git", tmp_path / ".git") is None
    wt_git = tmp_path / ".git" / "worktrees" / "wt"
    wt_git.mkdir(parents=True)
    (tmp_path / "build" / "refs").rmdir()
    assert _conf._shared_refs_dir(wt_git, tmp_path / ".git") is None
