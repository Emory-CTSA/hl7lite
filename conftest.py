"""Root pytest hook (covers tests/ and bindings/python/tests/): bind hl7core to the local CMake build, never the installed copy.

See hl7core_pybuild.py: env HL7CORE_PY_BUILD=<build tree> (default `build`), or `installed` to opt out.
"""
import pytest

import hl7core_pybuild


# frugal: REQ-073
def pytest_configure(config):
    try:
        config._hl7core_stage = hl7core_pybuild.select()
    except RuntimeError as e:
        raise pytest.UsageError(str(e))


def pytest_report_header(config):
    stage = getattr(config, "_hl7core_stage", None)
    return f"hl7core: {stage if stage else 'installed'}"
