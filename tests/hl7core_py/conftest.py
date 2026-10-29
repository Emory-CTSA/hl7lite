"""Shared fixtures for the hl7core binding tests (ISS-132)."""
import json

import pytest

from ._msgs import EMORY

hc = pytest.importorskip("hl7core")
if not hasattr(hc, "Session"):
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
    d["kinds"]["neuro"] = {"output": "numeric_sample", "map": "header"}
    return hc.load_profile(d)
