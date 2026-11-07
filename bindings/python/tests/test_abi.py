import hl7core
import pytest


# frugal: verifies REQ-069
def test_abi_version_matches_headers():
    assert hl7core.ABI_VERSION == 6  # 6: legacy rows/records removed, records renamed (ISS-208)
    assert hl7core._core.abi_version() == hl7core.ABI_VERSION


# frugal: verifies ISS-186
def test_older_library_is_refused_by_abi_version(monkeypatch):
    """A binding built against the live header, run against an older library: the import-time check refuses it, naming both
    versions (the hard-failure end of the feature-detection path; additive items are detected by symbol/attribute presence)."""
    monkeypatch.setattr(hl7core._core, "abi_version", lambda: hl7core.ABI_VERSION - 1)
    with pytest.raises(ImportError, match=rf"library {hl7core.ABI_VERSION - 1}, headers {hl7core.ABI_VERSION}"):
        hl7core._check_abi()
    monkeypatch.undo()
    hl7core._check_abi()  # the real library matches


# frugal: verifies ISS-186
def test_optional_components_are_absent_not_required():
    """hl7core.bench / hl7core.testing are separate extensions (ISS-182/184): the main module never imports them, so an install
    without them (or an older one that predates them) still imports and works; their absence is an ImportError at the use site."""
    import importlib
    import importlib.util
    import sys
    assert "hl7core.bench" not in sys.modules or sys.modules["hl7core.bench"] is not None
    if importlib.util.find_spec("hl7core.bench") is not None:  # an install older than ISS-184 still carries the hooks itself
        for name in ("scan", "scan_one", "SCAN_MODES", "fixture_batch"):
            assert not hasattr(hl7core, name), name  # nothing optional leaks into the main namespace
    saved = {k: sys.modules.get(k) for k in ("hl7core.bench", "hl7core.testing")}
    try:
        sys.modules["hl7core.bench"] = None  # makes `import` raise ImportError, as an install without the extension
        sys.modules["hl7core.testing"] = None
        with pytest.raises(ImportError):
            importlib.import_module("hl7core.bench")
        with pytest.raises(ImportError):
            importlib.import_module("hl7core.testing")
        assert hl7core._core.abi_version() == hl7core.ABI_VERSION  # the core still works without them
    finally:
        for k, v in saved.items():
            if v is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = v
