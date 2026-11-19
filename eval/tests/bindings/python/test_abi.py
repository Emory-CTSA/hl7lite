import hl7core
import pytest


# frugal: verifies REQ-069
def test_abi_version_matches_headers():
    assert hl7core.ABI_VERSION == 7  # 7: site names, site extractor (ISS-358); 6: legacy rows/records removed (ISS-208)
    assert hl7core._core.abi_version() == hl7core.ABI_VERSION


# frugal: verifies ISS-225
# frugal: verifies ISS-242
def test_enum_name_groups_are_exposed():
    c = hl7core._core
    assert c.take_names() == ["adt_event", "patient_to_bed", "message_unrouted", "message_error"]
    assert c.item_kind_names()[0] == "none" and "partition_key" in c.item_kind_names()
    assert c.split_names() == ["auto", "blank", "mllp", "msh"]
    assert c.warn_names() == ["dropped_no_pid", "pid_conflict", "no_period", "unknown", "errors"]  # frugal: ISS-242
    assert c.type_names()[:2] == ["bool", "int8"] and "extras" in c.type_names()
    assert c.profile_error_names()[0] == "ok" and "json_syntax" in c.profile_error_names()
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


# frugal: verifies ISS-309
def test_split_buffer_spans_match_core_per_mode():
    """_core.split_buffer (hl7c_split_buffer -> hl7core::split_buffer) gives the core records, as eval/tests/core/corpus_test.cpp pins."""
    a, b = b"MSH|^~\\&|A\rPID|1\r", b"MSH|^~\\&|B\rOBX|1\r"
    two = [a[:-1], b[:-1]]
    mllp = b"\x0b" + a + b"\x1c\r" + b"junk\x0b" + b + b"\x1c\r"
    cases = [
        ("msh", a + b, two),
        ("auto", a + b"\n\n  \n" + b, two),
        ("blank", a + b"\n\n" + b + b"\n\n", two),
        ("blank", a + b, [(a + b)[:-1]]),
        ("mllp", mllp, two),
        ("auto", mllp, two),
        ("msh", b"MSH|x \r\n\r\n", [b"MSH|x "]),  # space before the last terminator stays
        ("auto", b"", []),
    ]
    for mode, buf, want in cases:
        off, ln = hl7core._core.split_buffer(buf, mode)
        assert [buf[o:o + n] for o, n in zip(off, ln)] == want, mode
    many = b"".join(a for _ in range(1000))  # more spans than the first capacity guess (len/256 + 1)
    off, ln = hl7core._core.split_buffer(many, "msh")
    assert len(off) == 1000 and len(ln) == 1000
    with pytest.raises(ValueError, match="split: auto | blank | mllp | msh"):
        hl7core._core.split_buffer(a, "nope")
