"""Shared pytest fixtures for all test domains."""
import os
import subprocess
import sys
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[3]
_REFS = ("0.1.0", "0.1.5", "0.2.0")


def pytest_addoption(parser):
    g = parser.getgroup("hl7lite")
    g.addoption("--hl7lite-ref", default=None, help="hl7lite backend for eval/tests/python/hl7lite: 0.1.0|0.1.5|0.2.0|PATH "
                "(env HL7LITE_REF; default 0.2.0)")
    g.addoption("--backend", default="hl7lite", choices=("hl7lite", "hl7core"), help="backend for eval/tests/python/hl7lite (hl7core: eval/tests/python/hl7core_py/compat.py; run eval/tests/python/hl7lite on its own)")


def _covers_repo_tests(config):
    """Any run that includes a repo test binds the baseline: eval/tests/python/hl7lite and the bench hl7lite contestants
    (eval/benches/tests/test_bench_*) import hl7lite, so a run of a bench file alone needs it as much as a full run does."""
    tests = Path(__file__).resolve().parent
    if not (_ROOT / "tools" / "hl7lite_ref.sh").exists():
        return False  # a conftest copied out of the repo
    args = [a.split("::")[0] for a in config.args] or [str(config.rootpath / t) for t in config.getini("testpaths")]
    roots = (tests, _ROOT / "eval" / "benches" / "tests")
    return any(Path(a).resolve().is_relative_to(r) or r.is_relative_to(Path(a).resolve()) for a in args for r in roots)


def _shared_refs_dir(git_dir, common_dir):
    """In a linked worktree (git dir != common dir) the main checkout's build/refs, if it exists; else None."""
    git_dir, common_dir = Path(git_dir).resolve(), Path(common_dir).resolve()
    refs = common_dir.parent / "build" / "refs"
    return refs if git_dir != common_dir and refs.is_dir() else None


def _default_refs_dir():
    r = subprocess.run(["git", "rev-parse", "--git-dir", "--git-common-dir"], cwd=_ROOT, capture_output=True, text=True)
    out = r.stdout.splitlines()
    if r.returncode or len(out) != 2:
        return None
    return _shared_refs_dir(_ROOT / out[0], _ROOT / out[1])


def pytest_configure(config):
    if hasattr(config, "_hl7lite_version"):
        return  # eval/benches/tests/conftest.py re-exports this hook: a run that loads both binds once
    if config.getoption("--backend") == "hl7core":
        # eval/tests/python/hl7lite import hl7lite / io_utils / emory by name: bind those names to eval/tests/python/hl7core_py/compat.py (B6, R19).
        from tests.python.hl7core_py import compat
        compat.install(_ROOT / "profiles" / "sites" / "emory.profile.json")
        config._hl7lite_version = "hl7core"
        return
    ref = config.getoption("--hl7lite-ref") or os.environ.get("HL7LITE_REF")
    if not ref:
        if not _covers_repo_tests(config):
            config._hl7lite_version = "none"  # no repo test runs (a copied conftest): no baseline is bound
            return
        ref = "0.2.0"
    if ref in _REFS:
        if "HL7LITE_REF_DIR" not in os.environ and (shared := _default_refs_dir()):
            os.environ["HL7LITE_REF_DIR"] = str(shared)  # linked worktree (commit-gate hook): reuse the main checkout's refs
        r =subprocess.run([str(_ROOT / "tools" / "hl7lite_ref.sh"), ref], cwd=_ROOT, capture_output=True, text=True)
        if r.returncode:
            raise pytest.UsageError(f"hl7lite ref {ref} unavailable: {r.stderr.strip()[-300:]}")
        path = r.stdout.strip().splitlines()[-1]
        version = ref
    else:
        path, version = str(Path(ref).resolve()), "path"
    assert "hl7lite" not in sys.modules, "hl7lite imported before backend selection"
    if path:
        sys.path.insert(0, path)
        os.environ["PYTHONPATH"] = path + os.pathsep + os.environ.get("PYTHONPATH", "")
        import importlib  # pytest re-prepends rootdir later: bind every baseline package from the ref now
        for name in ("hl7lite", "io_utils", "emory"):
            m = importlib.import_module(name)
            assert Path(m.__file__).resolve().is_relative_to(Path(path).resolve()), (m.__file__, path)
    config._hl7lite_version = version


# ISS-374: eval/benches/tests/test_bench_* test the benchmark harness and competitor runners, not the product. They carry the `bench` marker
# and stay out of a default run unless the invocation names the file, or `-m` mentions bench (eval/perf/bench_tests.cmd). The
# checks of hl7core itself (its runner and its Python contestant against the oracle) stay in the default run.
_BENCH_KEEP = {"test_bench_runner_hl7core.py", "test_bench_hl7core_py.py", "test_bench_segment_field_table.py"}


def _is_bench(path):
    p = Path(path)
    return p.name.startswith("test_bench_") and p.name not in _BENCH_KEEP and p.parent.name in ("tests", "python")  # eval/benches/tests, eval/tests/bindings/python (ISS-347)


# frugal: ISS-374
@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(config, items):
    named = {Path(a.split("::")[0]).resolve() for a in config.args}
    by_mark = "bench" in (config.getoption("markexpr", "") or "")
    drop = []
    for item in items:
        if _is_bench(item.path):
            item.add_marker(pytest.mark.bench)
            if not by_mark and Path(item.path).resolve() not in named:
                drop.append(item)
    if drop:
        config.hook.pytest_deselected(items=drop)
        items[:] = [i for i in items if i not in drop]


_deselected = []


def pytest_deselected(items):
    _deselected.extend(items)


# frugal: REQ-042
def pytest_sessionfinish(session, exitstatus):
    # Naming only slow tests while 'not slow' is the default leaves nothing to run; that is not a failure.
    if exitstatus == pytest.ExitCode.NO_TESTS_COLLECTED and _deselected:
        session.exitstatus = pytest.ExitCode.OK
