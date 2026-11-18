"""A bench file run on its own gets the tests/conftest.py behaviour: the hl7lite baseline binding (REQ-074) and the
ISS-374 bench marker and deselection. The hooks are tests/conftest.py's own functions; each is idempotent, so a run that
loads both conftests applies them once (pytest_configure) or harmlessly twice (the item hooks)."""
from tests import conftest as _tc


def pytest_addoption(parser):
    try:
        _tc.pytest_addoption(parser)
    except ValueError:  # tests/conftest.py registered the options already
        pass


pytest_configure = _tc.pytest_configure
pytest_collection_modifyitems = _tc.pytest_collection_modifyitems
pytest_deselected = _tc.pytest_deselected
pytest_sessionfinish = _tc.pytest_sessionfinish
