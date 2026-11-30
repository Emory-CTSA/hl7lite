"""hl7core.store as a re-export of the hl7core-store distribution (ISS-561, REQ-084; docs/HL7CORE_PY.md 3.7): the same objects as
hl7core_store, a clear ImportError without it, and the C ABI check at import. Skips when this build has no hl7core_store
(CMake option HL7CORE_BUILD_STORE off); the missing-package case runs either way."""
# frugal: verifies ISS-561
import importlib
import sys

import pytest

import hl7core as hc


def _store_pkg():
    return pytest.importorskip("hl7core_store", reason="hl7core built without HL7CORE_BUILD_STORE")


def test_hl7core_store_is_the_reexport():
    pkg = _store_pkg()
    from hl7core import store
    for name in ("DuckDBStore", "SQLiteStore", "Store", "HAS_DUCKDB", "HAS_SQLITE"):
        assert getattr(store, name) is getattr(pkg, name), name
    assert pkg.ABI_VERSION == hc.ABI_VERSION


def test_abi_mismatch_is_an_import_error_with_both_numbers():
    pkg = _store_pkg()
    pkg._check_abi(hc.ABI_VERSION, hc.ABI_VERSION)    # equal: fine
    with pytest.raises(ImportError, match=r"C ABI 9\b.*C ABI 10\b.*pip install hl7core\[store\]"):
        pkg._check_abi(9, 10)


def test_import_checks_the_running_core_abi(monkeypatch):
    """A fresh import of hl7core_store against a _core that reports another ABI fails with both numbers."""
    _store_pkg()
    from hl7core import _core
    real = _core.abi_version()
    monkeypatch.setattr(_core, "abi_version", lambda: real + 1)
    for name in [n for n in sys.modules if n == "hl7core_store"]:
        monkeypatch.delitem(sys.modules, name)
    with pytest.raises(ImportError, match=rf"C ABI {real}\b.*C ABI {real + 1}\b"):
        importlib.import_module("hl7core_store")


def test_without_hl7core_store_the_import_error_says_how_to_install(monkeypatch):
    monkeypatch.setitem(sys.modules, "hl7core_store", None)    # as if not installed
    monkeypatch.delitem(sys.modules, "hl7core.store", raising=False)
    with pytest.raises(ImportError, match=r"pip install hl7core\[store\]"):
        importlib.import_module("hl7core.store")


def test_a_broken_hl7core_store_is_not_reported_as_missing(monkeypatch):
    """Only hl7core_store itself missing gets the install hint; another missing module propagates unchanged."""
    _store_pkg()
    monkeypatch.setitem(sys.modules, "hl7core_store._store", None)
    for name in ("hl7core_store", "hl7core.store"):
        monkeypatch.delitem(sys.modules, name, raising=False)
    with pytest.raises(ModuleNotFoundError) as e:
        importlib.import_module("hl7core.store")
    assert e.value.name == "hl7core_store._store" and "pip install" not in str(e.value)
