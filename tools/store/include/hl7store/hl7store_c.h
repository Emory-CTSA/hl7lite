/* hl7store C face (REQ-084, DES-059; plan .frugal/plans/concurrent-humming-giraffe.md, step 5): opens a DuckDB or SQLite ADT store
 * (hl7store::DuckDbAdtStore, SqliteAdtStore; hl7store/adt_store.hpp) and fills an hl7c_adt_store table (hl7core/cabi/hl7core_c.h,
 * ABI 10) whose callbacks drive it, so a C caller, or a binding built over the C ABI only, attaches it with
 * hl7c_session_attach_adt_store. Part of the optional hl7store library (option HL7CORE_BUILD_STORE); each engine is there only when
 * its library was found at build time (hl7store_has_duckdb / hl7store_has_sqlite).
 *
 *   hl7c_adt_store t;  hl7store_handle* h = NULL;
 *   hl7c_status st = hl7store_open_sqlite("adt.db", -1, 0, &t, &h);   // st.code != HL7C_OK: hl7store_last_error() says why
 *   hl7c_session_attach_adt_store(s, &t, "feed-a", -1, HL7C_ADT_WRITER, 1000);
 *   ...
 *   hl7c_session_attach_adt_store(s, NULL, NULL, 0, 0, 0);   // detach (or free the session) before
 *   hl7store_close(h);
 *
 * The table's ctx is the handle: it stays valid until hl7store_close, which the caller calls only after every session using the
 * table detached it or was freed. One handle may serve sessions on several threads (the engines lock; a save in progress is kept
 * per thread).
 * Errors: the open calls return an hl7c_status (HL7C_E_ARG, position = the argument ordinal: 0 path, 3 out, 4 h; HL7C_E_STORE,
 * position -1: the engine refused the file, or this build has no such engine; HL7C_E_NOMEM). A callback that fails returns
 * HL7C_E_STORE (a database error), HL7C_E_NOMEM or HL7C_E_INTERNAL, which the hl7c_session_* call that reached it reports as
 * HL7C_E_STORE with position = that code. In both cases hl7store_last_error gives the message (the callback's name first for a
 * callback, e.g. "put_merge: database is locked").
 * frugal: REQ-084
 */
#ifndef HL7STORE_C_H
#define HL7STORE_C_H

#include <stdint.h>

#include "hl7core/cabi/hl7core_c.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct hl7store_handle hl7store_handle;

/* 1 when this build has the engine's adapter, else 0 */
int32_t hl7store_has_duckdb(void);
int32_t hl7store_has_sqlite(void);

/* path: a database file (created on first open; DuckDB also takes ":memory:"); len < 0: NUL-terminated. On HL7C_OK *h is the new
 * handle and *out the table to attach (out->ctx = *h); on failure *h is NULL and *out is zeroed. */
hl7c_status hl7store_open_duckdb(const char* path, int64_t len, hl7c_adt_store* out, hl7store_handle** h);
/* busy_timeout_ms: how long a write waits for another process's write lock (<= 0: 10000) */
hl7c_status hl7store_open_sqlite(const char* path, int64_t len, int32_t busy_timeout_ms, hl7c_adt_store* out, hl7store_handle** h);
/* Closes the database; NULL is a no-op. No session may still use the handle's table. */
void hl7store_close(hl7store_handle* h);

/* The message of the last failed hl7store call (an open or a callback) on the calling thread, NUL-terminated; "" after a call that
 * succeeded. Valid until the next hl7store call on this thread. len may be NULL. */
const char* hl7store_last_error(int64_t* len);
/* The name of the failed call hl7store_last_error describes: a callback ("save_begin", "put_group", "put_placement", "put_top",
 * "put_time", "save_end", "load", "find_group", "put_merge", "put_closed", "find_closed", "rollback_closed", "rollback_groups") or
 * "open_duckdb" / "open_sqlite"; ""
 * when the last call succeeded. A find_group or find_closed failure during hl7c_session_add rolls the message back; a put_merge,
 * put_closed or save failure there comes after the commit; a rollback_closed or rollback_groups failure fails
 * hl7c_session_adt_load. */
const char* hl7store_last_callback(void);

#ifdef __cplusplus
}
#endif

#endif /* HL7STORE_C_H */
