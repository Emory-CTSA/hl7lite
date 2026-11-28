from . import _core
from ._core import Batch, Message, ParsePlanExtractor, ValidationReport, Validator, new_batch, record_names, schema_json
from .session import (INT64_MIN, AdtPosition, Error, Hl7CoreWarning, KindInfo, MessageError, MessageRecords, Outcome,
                      Outputs, Site, SiteError, StoreError, Records, Report, Session, format_time, load_site, parse_message)

_core.MessageError = MessageError  # frugal: ISS-433  Message(...) raises it(code) for a rejected message

__all__ = ["Batch", "Message", "ParsePlanExtractor", "ValidationReport", "Validator", "new_batch", "record_names", "schema_json",
           "INT64_MIN", "AdtPosition", "Error", "Hl7CoreWarning", "KindInfo", "MessageError", "MessageRecords", "StoreError",
           "Outcome", "Records",
           "Outputs", "Site", "SiteError", "Report", "Session", "format_time", "load_site",
           "parse_message"]

# frugal: REQ-069 - the extension must match the C ABI it was built against.
def _check_abi():
    if _core.abi_version() != _core.ABI_VERSION:
        raise ImportError(f"hl7core C ABI mismatch: library {_core.abi_version()}, headers {_core.ABI_VERSION}")


_check_abi()
ABI_VERSION = _core.ABI_VERSION
try:
    from importlib.metadata import version as _v
    __version__ = _v("hl7core")
except Exception:  # not installed (source tree): the version the build was configured with (ISS-495)
    __version__ = _core.VERSION
