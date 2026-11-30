"""The packaging clean-install test runs only when selected (REQ-069, REQ-074): an unfiltered ctest skips it (exit 77)."""
import importlib.util
import re
import tomllib
from pathlib import Path

import pytest

_SPEC = importlib.util.spec_from_file_location(
    "clean_install_test", Path(__file__).resolve().parent / "packaging" / "clean_install_test.py")
guard = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(guard)


# frugal: verifies REQ-074
@pytest.mark.parametrize("argv,want", [
    ([b"/usr/bin/ctest", b"--test-dir", b"build"], False),                  # unfiltered run: skip
    ([b"/usr/bin/ctest", b"-R", b"clean_install"], False),                  # filter not naming packaging: skip
    ([b"/usr/bin/ctest", b"-R", b"^(core:|packaging_clean_install$)"], True),  # frugal component filter: run
    ([b"ctest", b"--test-dir", b"build", b"-L", b"packaging"], True),       # label: run
    ([b"/bin/bash", b"eval/perf/packaging_test.sh"], True),                     # not started by ctest: run
])
def test_packaging_runs_only_when_selected(argv, want, monkeypatch):
    monkeypatch.delenv("HL7CORE_PKG_RUN", raising=False)
    assert guard.requested(argv) is want


def test_sdist_tree_keeps_nested_bench_headers(tmp_path):
    """Regression: the staged sdist dropped every directory named `bench`, including the bench C header dir
    (scan_c.h), so the sdist could not build a wheel."""
    guard.stage_sdist_tree(tmp_path)
    assert (tmp_path / "eval/benches/c/include/hl7core/eval/benches/c/scan_c.h").is_file()
    assert (tmp_path / "eval/benches/c/src/scan.cpp").is_file()
    assert not (tmp_path / "eval/benches/micro").exists() and not (tmp_path / "eval/tests/core").exists()
    assert not (tmp_path / "tools").exists()  # ISS-561: no store code in hl7core's sdist (the store is hl7core-store's)


# frugal: verifies ISS-561  the hl7core-store sdist: the store adapters (not their tests), store.cpp, the hl7core headers they use
# and the version source under hl7src/ at their repo paths; its pyproject reads the version from there
def test_store_sdist_tree_is_self_contained(tmp_path):
    guard.stage_sdist.stage_store(tmp_path)
    for f in ("pyproject.toml", "CMakeLists.txt", "hl7core_store/__init__.py", "hl7src/bindings/python/src/store.cpp",
              "hl7src/bindings/python/pyproject.toml", *("hl7src/" + h for h in guard.stage_sdist.STORE_HEADERS)):
        assert (tmp_path / f).is_file(), f
    for f in ("CMakeLists.txt", "include/hl7store/hl7store_c.h", "src/c_store.cpp", "src/duckdb_store.cpp", "src/sqlite_store.cpp"):
        assert (tmp_path / "hl7src/tools/store" / f).is_file(), f
    assert not (tmp_path / "hl7src/eval").exists() and not (tmp_path / "hl7src/core/parse/session.cpp").exists()
    cfg = tomllib.loads((tmp_path / "pyproject.toml").read_text())
    assert (tmp_path / cfg["tool"]["scikit-build"]["metadata"]["version"]["input"]).is_file()


# frugal: verifies ISS-561  one version source (hl7core's pyproject), each side pinned to exactly that version, the same release tags
def test_store_distribution_is_pinned_to_the_hl7core_version():
    root = Path(__file__).resolve().parents[3]
    core = tomllib.loads((root / "bindings/python/pyproject.toml").read_text())
    store = tomllib.loads((root / "bindings/python-store/pyproject.toml").read_text())
    assert core["tool"]["scikit-build"]["metadata"]["optional-dependencies"]["result"]["store"] == ["hl7core-store=={project[version]}"]
    meta = store["tool"]["scikit-build"]["metadata"]
    assert meta["dependencies"]["result"] == ["hl7core=={project[version]}"]
    assert (root / "bindings/python-store" / meta["version"]["input"]).resolve() == root / "bindings/python/pyproject.toml"
    m = re.search(meta["version"]["regex"], (root / "bindings/python/pyproject.toml").read_text())
    assert m and m.group("value") == core["project"]["version"]
    assert store["tool"]["cibuildwheel"] == core["tool"]["cibuildwheel"]   # ISS-486, ISS-547: per-version wheels incl. cp314t
    assert store["tool"]["scikit-build"]["wheel"]["py-api"] == core["tool"]["scikit-build"]["wheel"]["py-api"]   # the abi3 fallback


def test_packaging_env_forces_a_run(monkeypatch):
    monkeypatch.setenv("HL7CORE_PKG_RUN", "1")
    assert guard.requested([b"/usr/bin/ctest"]) is True
