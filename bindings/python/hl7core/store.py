"""hl7core ADT store adapters (REQ-084, DES-059; docs/HL7CORE_PY.md 3.7): where a Session keeps its ADT state across restarts
(Session.attach_adt_store, adt_checkpoint, adt_load, adt_position).

DuckDBStore(path): feeds in one process (one session per feed thread share one store object; DuckDB lets one process read and
write a file). SQLiteStore(path, busy_timeout_ms=10000): feeds in separate processes (WAL mode: one writer at a time, concurrent
readers; each process opens its own store on the shared file). The file is created on first open and closed when the last
reference goes (an attached Session holds one). Opening fails with hl7core.StoreError.

The extension hl7core._store is built with the CMake option HL7CORE_BUILD_STORE (on in the dev preset; each engine only when its
library is found); HAS_DUCKDB / HAS_SQLITE say which engines this build has.
"""
# frugal: REQ-084
try:
    from ._store import HAS_DUCKDB, HAS_SQLITE, DuckDBStore, SQLiteStore, Store
except ImportError as e:  # a build without HL7CORE_BUILD_STORE (the default wheel)
    raise ImportError("hl7core.store: this hl7core was built without the ADT store adapters (CMake option HL7CORE_BUILD_STORE; "
                      f"docs/HL7CORE_PY.md 3.7): {e}") from e

__all__ = ["DuckDBStore", "SQLiteStore", "Store", "HAS_DUCKDB", "HAS_SQLITE"]
