from . import _core
from ._core import Batch, Extractor, new_batch, record_names, schema_json
from .canonical import canonical_text, fnv1a64
from .session import (INT64_MIN, Error, Hl7CoreWarning, KindBatch, KindInfo, MessageError, MessageRecords, Outcome,
                      Outputs, Profile, ProfileError, Records, Report, Session, format_time, load_profile, parse_message)

__all__ = ["Batch", "Extractor", "new_batch", "record_names", "schema_json", "canonical_text", "fnv1a64",
           "HAS_EXTRAS_TABLE", "INT64_MIN", "Error", "Hl7CoreWarning", "KindBatch", "KindInfo", "MessageError", "MessageRecords",
           "Outcome", "Records",
           "Outputs", "Profile", "ProfileError", "Report", "Session", "format_time", "load_profile",
           "parse_message"]

# frugal: REQ-069 - the extension must match the C ABI it was built against.
def _check_abi():
    if _core.abi_version() != _core.ABI_VERSION:
        raise ImportError(f"hl7core C ABI mismatch: library {_core.abi_version()}, headers {_core.ABI_VERSION}")


_check_abi()
# frugal: ISS-181 - feature detection: Batch.extras_table (bulk selection of extras entries). The benchmark number / timestamp
# decode of extras entries is hl7core.bench.extras_numbers / extras_epoch_ns (ISS-193).
HAS_EXTRAS_TABLE = hasattr(_core.Batch, "extras_table")
ABI_VERSION = _core.ABI_VERSION
try:
    from importlib.metadata import version as _v
    __version__ = _v("hl7core")
except Exception:  # not installed (source tree)
    __version__ = "0+unknown"
