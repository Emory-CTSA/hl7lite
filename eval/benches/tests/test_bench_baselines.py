"""Pinned hl7lite baselines in the benchmark runner (ISS-134, H5). Fake launcher, no timing.
frugal: verifies ISS-134
"""
import argparse
import os
import subprocess
import sys
from pathlib import Path

import pytest

BENCH = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BENCH))
import run_bench  # noqa: E402


@pytest.fixture
def refs(monkeypatch):
    monkeypatch.setattr(run_bench, "_REFS", {"0.1.0": "/r/0.1.0", "0.1.5": "/r/0.1.5", "0.2.0": "/r/0.2.0"})


def test_contestant_selection():
    assert run_bench.DEFAULT_PY == ("hl7lite", "hl7lite-0.1.5", "hl7lite-0.2.0", "python-hl7", "hl7apy", "hl7core-py")
    assert "hl7lite-repo" not in run_bench.PY_CONTESTANTS and not hasattr(run_bench, "REPO_FALLBACK")
    assert run_bench.BASELINES["hl7lite"] == "0.1.0"
    for n in run_bench.HL7LITE_NAMES:
        assert run_bench.MAKERS[n] is run_bench._make_hl7lite
    assert run_bench.contestant_meta("hl7lite")["tier"] == "frozen"  # v0.1.0 baseline, frozen by the owner (2026-10-29)
    assert run_bench.contestant_meta("hl7lite-0.2.0")["tier"] == "frozen"


def test_hl7core_py_is_a_measured_python_contestant():
    assert "hl7core-py" in run_bench.PY_CONTESTANTS and "hl7core-py" in run_bench.DEFAULT_PY
    assert "hl7core-py" not in run_bench.planned_contestants()
    assert "hl7core-py" not in run_bench.load_manifest()
    assert run_bench.contestant_meta("hl7core-py")["tier"] == "measured"
    assert run_bench.child_env("hl7core-py") is not None  # inherits; no pinned checkout


def test_hl7core_py_maker_counts_match_lexical_checks():
    pytest.importorskip("hl7core")
    assert run_bench._GROUP[0] == 1  # ISS-166: child_run restores the group size (no leak from another test)
    recs = run_bench.load_records(str(BENCH / "corpus" / "vitals.hl7"))[:5]
    want = (sum(len([s for s in m.replace("\n", "\r").split("\r") if s]) for m in recs),
            sum(m.count("\rOBX|") + m.startswith("OBX|") for m in recs))
    for task in ("tokenize-scan", "extract-scan", "full", "full-rows"):  # ISS-180 tokenize = the pure mode: eval/benches/tests/test_bench_tokenize_pure.py;  # frugal: verifies ISS-172  extract = ParsePlanExtractor glue, see test_bench_extract_equal_work
        fn = run_bench._make_hl7core_py(task)
        if task.startswith("full"):  # ISS-150: counts come from _lexical_counts, outside the timer
            assert [fn(m) for m in recs] == [run_bench._NO_COUNTS] * len(recs)
            c = [run_bench._lexical_counts(m) for m in recs]
            assert (sum(x[0] for x in c), sum(x[1] for x in c)) == want and all(x[2] is None for x in c)
        else:  # frugal: verifies ISS-157  frugal: verifies ISS-166  scan: per message (group 1) and per group, values included
            c = [fn(m) for m in recs]
            assert (sum(x[0] for x in c), sum(x[1] for x in c)) == want and sum(x[2] for x in c) > 0
            assert fn.group == 1 and fn.batch(recs) == 0
            seg, obx, vals = run_bench._drain_counts()
            assert (seg, obx) == want and vals == sum(x[2] for x in c)
    assert run_bench._make_hl7core_py("bogus") is None


def test_child_env_points_at_ref(refs, monkeypatch):
    monkeypatch.setenv("PYTHONPATH", "/repo")
    for name, v in run_bench.BASELINES.items():
        env = run_bench.child_env(name)
        assert env["PYTHONPATH"] == f"/r/{v}" and env["HL7LITE_REF"] == f"/r/{v}"
    assert run_bench.child_env("python-hl7")["PYTHONPATH"] == "/repo"


def test_run_child_passes_env_and_missing_ref(refs, monkeypatch, tmp_path):
    seen = []

    def fake(cmd, core=None, **kw):
        seen.append((list(cmd), kw.get("env")))
        return subprocess.CompletedProcess(cmd, 1, b"", b"")
    monkeypatch.setattr(run_bench, "_launch", fake)
    lst = tmp_path / "l"
    lst.write_text("")
    args = argparse.Namespace(budget=1.0, min_passes=3)
    for n in ("hl7lite", "hl7lite-0.2.0"):
        run_bench.run_child(args, n, "tokenize", ("g", lst, []), 1, tmp_path)
    assert [e["PYTHONPATH"] for _, e in seen] == ["/r/0.1.0", "/r/0.2.0"]
    assert seen[1][0][seen[1][0].index("--contestant") + 1] == "hl7lite-0.2.0"
    monkeypatch.setitem(run_bench._REFS, "0.2.0", None)
    d, skip = run_bench.run_child(args, "hl7lite-0.2.0", "tokenize", ("g", lst, []), 1, tmp_path)
    assert d is None and skip["skip_reason"] == "missing_runner" and len(seen) == 2


def test_preflight_does_not_import_repo_hl7lite():
    mods = []
    run_bench.preflight(list(run_bench.BASELINES), mods.append)
    assert not any(m.startswith("hl7lite") for m in mods)


def test_child_cannot_see_repo_hl7lite(tmp_path):
    """A child with PYTHONPATH at a stand-in ref imports that package, not the repo's (cwd/venv .pth ignored)."""
    ref = tmp_path / "ref"
    (ref / "hl7lite").mkdir(parents=True)
    (ref / "hl7lite" / "__init__.py").write_text("")
    code = "import hl7lite, os; print(os.path.dirname(os.path.dirname(hl7lite.__file__)))"
    env = {**os.environ, "PYTHONPATH": str(ref)}
    p = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=env, cwd=str(tmp_path))
    assert p.stdout.strip() == str(ref)
    run_env = {**env, "HL7LITE_REF": str(tmp_path / "other")}
    r = subprocess.run([sys.executable, "-c", "import sys; sys.path.insert(0, %r); import run_bench; "
                        "run_bench._check_ref()" % str(BENCH)], capture_output=True, text=True, env=run_env)
    assert r.returncode != 0 and "HL7LITE_REF" in r.stderr


def test_version_has_tag_and_sha(tmp_path, monkeypatch):
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    subprocess.run(["git", "-C", str(tmp_path), "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q",
                    "--allow-empty", "-m", "x"], check=True)
    monkeypatch.setenv("HL7LITE_REF", str(tmp_path))
    v = run_bench.contestant_version("hl7lite-0.1.5")
    assert v.startswith("0.1.5 hl7lite-v0.1.5 ") and len(v.split()[-1]) == 12
