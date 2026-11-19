"""Test-side shims for hl7lite baselines that lack newer keywords."""
import inspect

from hl7lite import hl7_io

_HAS_ENGINE = "engine" in inspect.signature(hl7_io.read_hl7_file).parameters


def read_hl7_file(*args, **kw):
    """hl7_io.read_hl7_file, dropping `engine=` on refs that do not accept it."""
    if not _HAS_ENGINE:
        kw.pop("engine", None)
    return hl7_io.read_hl7_file(*args, **kw)
