"""hl7core ADT store adapters (REQ-084, DES-059; docs/HL7CORE_PY.md 3.7): where a Session keeps its ADT state across restarts
(Session.attach_adt_store, adt_checkpoint, adt_load, adt_position).

DuckDBStore(path): feeds in one process (one session per feed thread share one store object; DuckDB lets one process read and
write a file). SQLiteStore(path, busy_timeout_ms=10000): feeds in separate processes (WAL mode: one writer at a time, concurrent
readers; each process opens its own store on the shared file). The file is created on first open and closed by close() or
when the last reference goes (an attached Session holds one). Opening fails with hl7core.StoreError.

close(): closes the database now; idempotent; raises hl7core.Error while a Session still has the store attached (detach with
Session.attach_adt_store(None), or drop the Session). A closed store raises hl7core.Error on attach (`closed` says which).
A store is a context manager: `with DuckDBStore(path) as st:` closes it at the end of the block.

The adapters are the separate distribution hl7core-store (module hl7core_store, ISS-561: libduckdb and libsqlite3 bundled, pinned
to this hl7core version): `pip install hl7core[store]` installs it, and this module re-exports it. Without it, importing this
module raises ImportError. HAS_DUCKDB / HAS_SQLITE say which engines the installed build has.
"""
# frugal: REQ-084
# frugal: ISS-561  re-export hl7core_store; only a missing hl7core_store itself is "not installed" (an ABI mismatch or a broken
# install raises its own ImportError)
try:
    from hl7core_store import HAS_DUCKDB, HAS_SQLITE, DuckDBStore, SQLiteStore, Store
except ModuleNotFoundError as e:
    if e.name != "hl7core_store":
        raise
    raise ImportError("hl7core.store needs the hl7core-store package (the ADT store adapters, DuckDB and SQLite): "
                      "pip install hl7core[store] (docs/HL7CORE_PY.md 3.7)") from e

__all__ = ["DuckDBStore", "SQLiteStore", "Store", "HAS_DUCKDB", "HAS_SQLITE"]
