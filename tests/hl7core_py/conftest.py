"""Shared fixtures for the hl7core binding tests (ISS-132)."""
import json
import os

import pytest

import hl7core_pybuild
from ._msgs import EMORY


def _staged_failure(tree, why):
    """frugal: REQ-073  A staged build (the root conftest bound it) that does not import fails the run; never a silent skip."""
    stale = hl7core_pybuild.check(tree)
    raise pytest.UsageError(stale or f"staged hl7core ({tree}/python) {why}: run `cmake --build {tree}` "
                                     f"(or set HL7CORE_PY_BUILD=installed)")


_TREE = os.environ.get("HL7CORE_PY_BUILD", "build")
if _TREE == "installed":
    hc = pytest.importorskip("hl7core")
else:
    try:
        import hl7core as hc
    except ImportError as e:
        _staged_failure(_TREE, f"does not import ({type(e).__name__}: {e})")
if not hasattr(hc, "Session"):
    if _TREE != "installed":
        _staged_failure(_TREE, "has no Session")
    pytest.skip("hl7core without the ABI 5 Session (reinstall bindings/python)", allow_module_level=True)


@pytest.fixture(scope="session")
def emory_json():
    return EMORY.read_text()


@pytest.fixture(scope="session")
def prof():
    return hc.load_profile(EMORY)


@pytest.fixture(scope="session")
def neuro_prof(emory_json):
    """Emory plus a site-added ORU service type (OBR-4 99999) through one dispatch rule and one kinds entry (G2)."""
    d = json.loads(emory_json)
    d["dispatch"].insert(0, {"id": "neuro", "field": "OBR.4", "when": {"c1": "99999"}, "kind": "neuro",
                             "requires": {"field": "MSH.9", "when": {"c1": "ORU"}}})
    d["kinds"]["neuro"] = {"record": "numeric_sample", "map": "header"}
    return hc.load_profile(d)
