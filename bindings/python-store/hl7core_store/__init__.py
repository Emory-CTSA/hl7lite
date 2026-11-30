"""hl7core-store: the hl7core ADT store adapters (REQ-084, DES-059, ISS-561; docs/HL7CORE_PY.md 3.7). Import them as
`hl7core.store` (which re-exports this package); `pip install hl7core[store]` installs it, pinned to the same hl7core version.

DuckDBStore(path), SQLiteStore(path, busy_timeout_ms=10000), their base Store, and HAS_DUCKDB / HAS_SQLITE (the engines this build
has). The extension _store links the hl7store adapters and libduckdb / libsqlite3 (bundled in hl7core_store.libs by auditwheel),
never hl7core's library: a Session reaches a store only through its C ABI table (hl7c_adt_store), so at import the C ABI version
_store was compiled for must equal the running hl7core._core's, else ImportError with both numbers.
"""
# frugal: ISS-561
from hl7core import _core


def _check_abi(store_abi: int, core_abi: int) -> None:
    """ImportError unless the C ABI this package was compiled for (`store_abi`) is the running hl7core's (`core_abi`)."""
    if store_abi != core_abi:
        raise ImportError(f"hl7core-store was built for hl7core C ABI {store_abi}, but the installed hl7core has C ABI {core_abi}: "
                          "install matching versions (pip install hl7core[store])")


from . import _store  # noqa: E402

_check_abi(_store.ABI_VERSION, _core.abi_version())

from ._store import HAS_DUCKDB, HAS_SQLITE, DuckDBStore, SQLiteStore, Store  # noqa: E402

try:
    from importlib.metadata import version as _v
    __version__ = _v("hl7core-store")
except Exception:  # not installed (the dev tree's staged copy): the version the build was configured with
    __version__ = _store.VERSION

ABI_VERSION = _store.ABI_VERSION
__all__ = ["DuckDBStore", "SQLiteStore", "Store", "HAS_DUCKDB", "HAS_SQLITE", "ABI_VERSION"]
