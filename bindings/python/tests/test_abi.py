import hl7core


# frugal: verifies REQ-069
def test_abi_version_matches_headers():
    assert hl7core.ABI_VERSION >= 3
    assert hl7core._core.abi_version() == hl7core.ABI_VERSION
