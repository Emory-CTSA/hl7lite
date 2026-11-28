"""The packaging clean-install test runs only when selected (REQ-069, REQ-074): an unfiltered ctest skips it (exit 77)."""
import importlib.util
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
    assert [p.name for p in (tmp_path / "tools").iterdir()] == ["store"]  # REQ-084: only the store adapters of tools/


# frugal: verifies REQ-084  the sdist carries tools/store (a store-enabled build from the sdist), not the store tests (built only
# with HL7CORE_BUILD_TESTS, never in a wheel)
def test_sdist_tree_has_the_store_adapters(tmp_path):
    guard.stage_sdist_tree(tmp_path)
    for f in ("CMakeLists.txt", "include/hl7store/hl7store_c.h", "src/c_store.cpp", "src/duckdb_store.cpp", "src/sqlite_store.cpp"):
        assert (tmp_path / "tools/store" / f).is_file(), f
    assert not (tmp_path / "eval/tests/store").exists()


def test_packaging_env_forces_a_run(monkeypatch):
    monkeypatch.setenv("HL7CORE_PKG_RUN", "1")
    assert guard.requested([b"/usr/bin/ctest"]) is True
