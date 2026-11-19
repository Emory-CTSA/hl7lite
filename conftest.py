"""Root pytest hook (covers eval/tests/python/ and eval/tests/bindings/python/): bind hl7core to the local CMake build, never the installed copy.

See hl7core_pybuild.py: env HL7CORE_PY_BUILD=<build tree> (default `build`), or `installed` to opt out.
The binding happens when this file is imported: pytest imports the root conftest before any conftest below it (e.g.
eval/tests/python/hl7core_py/conftest.py imports hl7core), so the first import of hl7core already resolves to the staged build. A
later rebind would leave the conftests' classes and the cached compiled _core from the installed copy.
"""
import pytest

import hl7core_pybuild

# frugal: REQ-073
_STAGE, _ERROR = hl7core_pybuild.select_or_error()


def pytest_configure(config):
    if _ERROR:
        raise pytest.UsageError(_ERROR)
    config._hl7core_stage = _STAGE


def pytest_report_header(config):
    stage = getattr(config, "_hl7core_stage", None)
    return f"hl7core: {stage if stage else 'installed'}"
