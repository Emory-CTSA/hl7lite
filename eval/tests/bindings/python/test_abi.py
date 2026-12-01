import hl7core
import pytest


# frugal: verifies REQ-069
def test_abi_version_matches_headers():
    assert hl7core.ABI_VERSION == 10  # 10: the ADT store (REQ-084); 9: patient_to_bed -> visit_to_bed (ISS-506); 8: split removed, message handle, no-extras (ISS-409, ISS-432, ISS-405); 7: site names, site extractor (ISS-358); 6: legacy rows/records removed (ISS-208)
    assert hl7core._core.abi_version() == hl7core.ABI_VERSION


# frugal: verifies ISS-225
# frugal: verifies ISS-242
def test_enum_name_groups_are_exposed():
    c = hl7core._core
    assert c.take_names() == ["adt_event", "visit_to_bed", "message_unrouted", "message_error"]
    assert c.item_kind_names()[0] == "none" and "partition_key" in c.item_kind_names()
    assert not any(hasattr(c, n) for n in ("split_names", "split_buffer"))  # ISS-409: hl7core_testing.split_buffer
    assert not hasattr(c.Session, "add_buffer") and not hasattr(hl7core.Session, "add_buffer")
    assert c.warn_names() == ["dropped_no_pid", "pid_conflict", "no_period", "unknown", "errors", "ed_value",
                              "rp_value"]  # frugal: ISS-242, verifies ISS-570
    assert c.type_names()[:2] == ["bool", "int8"] and "extras" in c.type_names()
    assert c.site_error_names()[0] == "ok" and "json_syntax" in c.site_error_names()
    t = c.time_error_names()  # index = TimeErr; retired slots 7 and 8 are None
    assert len(t) == 10 and t[7] is None and t[8] is None and t[9] == "no_zone" and t[1] == "too_short"
    from hl7core.session import T, TYPE_NAMES  # frugal: ISS-243
    assert TYPE_NAMES[11] == "extras" and T(11).name == "extras" and T.extras == 11


# frugal: verifies ISS-232
def test_sn_code_tables_are_exposed():
    c = hl7core._core
    assert c.sn_comparator_names() == ["", "<", "<=", "=", ">=", ">", "<>"]
    assert c.sn_separator_names() == ["", "-", "+", "/", ".", ":"]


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
    """hl7core_bench / hl7core_testing are separate extensions (ISS-182/184): the main module never imports them, so an install
    without them (or an older one that predates them) still imports and works; their absence is an ImportError at the use site."""
    import importlib
    import importlib.util
    import sys
    assert "hl7core_bench" not in sys.modules or sys.modules["hl7core_bench"] is not None
    if importlib.util.find_spec("hl7core_bench") is not None:  # an install older than ISS-184 still carries the hooks itself
        for name in ("scan", "scan_one", "SCAN_MODES", "fixture_batch"):
            assert not hasattr(hl7core, name), name  # nothing optional leaks into the main namespace
    saved = {k: sys.modules.get(k) for k in ("hl7core_bench", "hl7core_testing")}
    try:
        sys.modules["hl7core_bench"] = None  # makes `import` raise ImportError, as an install without the extension
        sys.modules["hl7core_testing"] = None
        with pytest.raises(ImportError):
            importlib.import_module("hl7core_bench")
        with pytest.raises(ImportError):
            importlib.import_module("hl7core_testing")
        assert hl7core._core.abi_version() == hl7core.ABI_VERSION  # the core still works without them
    finally:
        for k, v in saved.items():
            if v is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = v

