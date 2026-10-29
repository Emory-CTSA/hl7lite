"""hl7lite baseline tests: per-version / per-backend expectations (versions.py)."""
import re

import pytest

from tests.hl7lite import versions


def _match(rel, pat):
    return rel == pat or rel.startswith(pat + "[") or rel.startswith(pat + "::")


def pytest_collection_modifyitems(config, items):
    v = getattr(config, "_hl7lite_version", "main")
    core = v == "hl7core"
    for it in items:
        if not it.nodeid.startswith("tests/hl7lite/"):
            continue
        rel = it.nodeid[len("tests/hl7lite/"):]
        for pat, reason in versions.SKIP.get(v, {}).items():
            if _match(rel, pat):
                assert not core or re.search(r"DV-\w+", reason), f"{pat}: hl7core skip must name a divergence row"
                it.add_marker(pytest.mark.skip(reason=f"not applicable to {v}: {reason}"))
        for pat, reason in versions.XFAIL.get(v, {}).items():
            if _match(rel, pat):
                assert not core or re.search(r"DV-\w+", reason), f"{pat}: hl7core xfail must name a divergence row"
                why = f"hl7core differs ({reason})" if core else f"known defect in hl7lite v{v} ({reason})"
                it.add_marker(pytest.mark.xfail(strict=True, reason=why))
        for pat, reason in getattr(versions, "XPASS", {}).get(v, {}).items():  # frugal: ISS-147
            if _match(rel, pat):
                assert re.search(r"DV-\w+", reason), f"{pat}: must name a divergence row"
                it.own_markers[:] = [m for m in it.own_markers if m.name != "xfail"]
