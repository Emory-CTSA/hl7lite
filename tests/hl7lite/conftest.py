"""hl7lite baseline tests: backend skip and per-version expectations (versions.py)."""
import pytest

from tests.hl7lite import versions


@pytest.fixture(autouse=True)
def _backend(request):
    if request.config.getoption("--backend") == "hl7core":
        pytest.skip("needs hl7core.testing.compat (B6)")


def _match(rel, pat):
    return rel == pat or rel.startswith(pat + "[")


def pytest_collection_modifyitems(config, items):
    v = getattr(config, "_hl7lite_version", "main")
    for it in items:
        if not it.nodeid.startswith("tests/hl7lite/"):
            continue
        rel = it.nodeid[len("tests/hl7lite/"):]
        for pat, reason in versions.SKIP.get(v, {}).items():
            if _match(rel, pat):
                it.add_marker(pytest.mark.skip(reason=f"not applicable to {v}: {reason}"))
        for pat, reason in versions.XFAIL.get(v, {}).items():
            if _match(rel, pat):
                it.add_marker(pytest.mark.xfail(strict=True, reason=f"known defect in hl7lite v{v} ({reason})"))
