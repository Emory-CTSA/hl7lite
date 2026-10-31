"""Generators refuse to write when the hl7spec checkout is not at the commit pinned in schema/hl7_spec.lock (ISS-068 drift guard).
Hermetic: a temporary git repo holds the mini spec; no dependency on ~/src/hl7spec."""
import subprocess, sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(Path(__file__).resolve().parent))
import hl7spec_mini  # noqa: E402

GIT = ["git", "-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false"]


@pytest.fixture()
def repo(tmp_path):
    root = tmp_path / "spec"
    sdir = hl7spec_mini.make(root / "yaml")
    subprocess.run(["git", "init", "-q", str(root)], check=True)
    subprocess.run([*GIT, "-C", str(root), "add", "-A"], check=True)
    subprocess.run([*GIT, "-C", str(root), "commit", "-q", "-m", "m"], check=True)
    head = subprocess.run(["git", "-C", str(root), "rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()
    return sdir, head


def _gen_args(tmp, sdir, lock):
    o = tmp / "out"
    o.mkdir(exist_ok=True)
    return [sys.executable, str(ROOT / "tools/gen_field_engines.py"), "--spec", str(sdir), "--lock", str(lock), "--header", str(o / "fe.hpp"),
            "--types-header", str(o / "ft.hpp"), "--table", str(o / "v1.h7fe"), "--routing-header", str(o / "rt.hpp"), "--routing-table", str(o / "v2.h7fe")]


def _render_args(tmp, sdir, lock):
    return [sys.executable, str(ROOT / "tools/render_field_tables.py"), "--spec", str(sdir), "--lock", str(lock), "--out", str(tmp / "FE.md"),
            "--plans-out", str(tmp / "FP.md")]


def _written(tmp):
    return sorted(p.name for p in tmp.rglob("*") if p.is_file() and "spec" not in p.relative_to(tmp).parts[:1] and p.name != "hl7_spec.lock")


def test_gen_refuses_on_lock_mismatch(tmp_path, repo):  # frugal: verifies ISS-068
    sdir, head = repo
    lock = tmp_path / "hl7_spec.lock"
    lock.write_text("hl7spec " + "0" * 40 + "\n")
    r = subprocess.run(_gen_args(tmp_path, sdir, lock), capture_output=True, text=True, cwd=ROOT)
    assert r.returncode != 0 and "!= lock" in r.stderr
    assert _written(tmp_path) == [] and lock.read_text() == "hl7spec " + "0" * 40 + "\n"


def test_render_refuses_on_lock_mismatch(tmp_path, repo):  # frugal: verifies ISS-068
    sdir, head = repo
    lock = tmp_path / "hl7_spec.lock"
    lock.write_text("hl7spec " + "0" * 40 + "\n")
    r = subprocess.run(_render_args(tmp_path, sdir, lock), capture_output=True, text=True, cwd=ROOT)
    assert r.returncode != 0 and "!= lock" in r.stderr
    assert _written(tmp_path) == []


def test_render_writes_when_lock_matches_or_overridden(tmp_path, repo):  # frugal: verifies ISS-068
    sdir, head = repo
    lock = tmp_path / "hl7_spec.lock"
    lock.write_text(f"hl7spec {head}\n")
    r = subprocess.run(_render_args(tmp_path, sdir, lock), capture_output=True, text=True, cwd=ROOT)
    assert r.returncode == 0, r.stderr[-300:]
    assert (tmp_path / "FE.md").exists() and (tmp_path / "FP.md").exists()
    lock.write_text("hl7spec " + "0" * 40 + "\n")
    (tmp_path / "FE.md").unlink()
    r = subprocess.run([*_render_args(tmp_path, sdir, lock), "--allow-lock-mismatch"], capture_output=True, text=True, cwd=ROOT)
    assert r.returncode == 0 and (tmp_path / "FE.md").exists()


def test_gen_writes_when_lock_matches(tmp_path, repo):  # frugal: verifies ISS-068
    sdir, head = repo
    lock = tmp_path / "hl7_spec.lock"
    lock.write_text(f"hl7spec {head}\n")
    r = subprocess.run(_gen_args(tmp_path, sdir, lock), capture_output=True, text=True, cwd=ROOT)
    assert r.returncode == 0, r.stderr[-300:]
    assert (tmp_path / "out/fe.hpp").exists() and lock.read_text().startswith("# generated") and head in lock.read_text()
