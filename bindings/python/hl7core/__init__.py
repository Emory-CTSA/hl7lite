from . import _core
from ._core import Batch, Extractor, fixture_batch, kind_names, new_batch, schema_json
from .canonical import canonical_text, fnv1a64
from .session import (INT64_MIN, Error, Hl7CoreWarning, KindBatch, KindInfo, MessageError, MessageRecords, Outcome,
                      Outputs, Profile, ProfileError, Report, ScanCounts, Session, format_time, load_profile, parse_message,
                      scan, scan_buffer)

__all__ = ["Batch", "Extractor", "Rows", "fixture_batch", "new_batch", "kind_names", "schema_json", "canonical_text", "fnv1a64",
           "INT64_MIN", "Error", "Hl7CoreWarning", "KindBatch", "KindInfo", "MessageError", "MessageRecords", "Outcome",
           "Outputs", "Profile", "ProfileError", "Report", "ScanCounts", "Session", "format_time", "load_profile",
           "parse_message", "scan", "scan_buffer"]

import warnings as _warnings


# frugal: ISS-135 - ABI 4 legacy rows, deprecated (not removed) in favour of Session.
class Rows(_core.Rows):
    """Deprecated: ABI 4 legacy rows. Use `hl7core.Session` (load_profile, Session.add/take)."""

    def __init__(self, *args, **kw):
        _warnings.warn("hl7core.Rows is deprecated; use hl7core.Session (see docs/HL7CORE_PY.md)", DeprecationWarning,
                       stacklevel=2)
        super().__init__(*args, **kw)


# frugal: REQ-069 - the extension must match the C ABI it was built against.
def _check_abi():
    if _core.abi_version() != _core.ABI_VERSION:
        raise ImportError(f"hl7core C ABI mismatch: library {_core.abi_version()}, headers {_core.ABI_VERSION}")


_check_abi()
ABI_VERSION = _core.ABI_VERSION
try:
    from importlib.metadata import version as _v
    __version__ = _v("hl7core")
except Exception:  # not installed (source tree)
    __version__ = "0+unknown"
