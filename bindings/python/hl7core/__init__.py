from . import _core
from ._core import Batch, Extractor, kind_names, new_batch, schema_json
from .canonical import canonical_text, fnv1a64
from .session import (INT64_MIN, Error, Hl7CoreWarning, KindBatch, KindInfo, MessageError, MessageRecords, Outcome,
                      Outputs, Profile, ProfileError, Report, Session, format_time, load_profile, parse_message)

__all__ = ["Batch", "Extractor", "Rows", "new_batch", "kind_names", "schema_json", "canonical_text", "fnv1a64",
           "HAS_EXTRAS_TABLE", "HAS_EXTRAS_EPOCH", "INT64_MIN", "Error", "Hl7CoreWarning", "KindBatch", "KindInfo", "MessageError", "MessageRecords", "Outcome",
           "Outputs", "Profile", "ProfileError", "Report", "Session", "format_time", "load_profile",
           "parse_message"]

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
# frugal: ISS-181 - feature detection: Batch.extras_table / Batch.extras_numbers (bulk selection and numeric decode of extras entries)
HAS_EXTRAS_TABLE = hasattr(_core.Batch, "extras_table") and hasattr(_core.Batch, "extras_numbers")
HAS_EXTRAS_EPOCH = hasattr(_core.Batch, "extras_epoch_ns")  # frugal: ISS-181 - Batch.extras_epoch_ns (bulk records-rule timestamp decode)
ABI_VERSION = _core.ABI_VERSION
try:
    from importlib.metadata import version as _v
    __version__ = _v("hl7core")
except Exception:  # not installed (source tree)
    __version__ = "0+unknown"
