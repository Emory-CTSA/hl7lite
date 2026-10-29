import hl7core


# frugal: verifies REQ-069
def test_abi_version_matches_headers():
    assert hl7core.ABI_VERSION == 5  # 5: bed-centric sessions (ISS-132)
    assert hl7core._core.abi_version() == hl7core.ABI_VERSION
