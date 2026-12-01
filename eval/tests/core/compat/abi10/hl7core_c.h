/* hl7core plain-C ABI (DES-013, REQ-027). Struct-of-arrays access to record batches.
 *
 * Ownership: a batch owns all of its memory until hl7c_batch_free; every pointer in an hl7c_span stays
 * valid until then and nothing is transferred to the caller. Data is host byte order.
 * Errors (one style, ABI 6): every call that can fail returns an hl7c_status {code, position}; code is an hl7c_result,
 * position the offending argument ordinal, record, column, child or message index (or -1); it is never text taken from
 * input. hl7c_session_add / hl7c_session_add_many report a message's own problems (rejects, counted errors) in its
 * hl7c_outcome, not in the status. The calls that return a value directly cannot fail: version, schema text, free,
 * reset, and the plain getters below (a NULL handle gives 0 or "").
 * Column addressing: `col` is a top-level column; `child` is -1 for the column itself, else the index of
 * one of its child columns (list<T>: child 0 is the item column; extras: children 0..6 are
 * segment, set_id, field, repetition, component, subcomponent, raw).
 * Buffers per column (ptr NULL and len 0 where a buffer does not apply):
 *   validity: LSB-first bitmap, bit set = present; only for nullable top-level columns
 *   data:     fixed scalar -> len values of elem_size bytes; string/bytes -> arena, len bytes
 *   offsets:  string/bytes/list/extras -> len = values+1 int64 (byte offsets into the arena, or item
 *             indexes into the child column)
 */
#ifndef HL7CORE_C_H
#define HL7CORE_C_H

#include <stddef.h>
#include <stdint.h>

#include "hl7core/generated/records/hl7core_schema.h"   /* frugal: ISS-384 resolves with only -I<prefix>/include */

#ifdef __cplusplus
extern "C" {
#endif

#if defined(_WIN32) && defined(HL7C_BUILDING_SHARED) /* building libhl7core-c (DLL) */
#define HL7C_API __declspec(dllexport)
#elif defined(_WIN32) && defined(HL7C_SHARED) /* consumer of the DLL (set by hl7core::hl7core_c_shared) */
#define HL7C_API __declspec(dllimport)
#elif defined(_WIN32) /* static hl7core_c */
#define HL7C_API
#else
#define HL7C_API __attribute__((visibility("default")))
#endif

/* HL7C_DEPRECATED(msg) goes before HL7C_API: a deprecated function stays in the ABI until the next bump (ISS-409). */
#if defined(__cplusplus) && __cplusplus >= 201402L
#define HL7C_DEPRECATED(msg) [[deprecated(msg)]]
#elif defined(__GNUC__) || defined(__clang__)
#define HL7C_DEPRECATED(msg) __attribute__((deprecated(msg)))
#elif defined(_MSC_VER)
#define HL7C_DEPRECATED(msg) __declspec(deprecated(msg))
#else
#define HL7C_DEPRECATED(msg)
#endif

#define HL7C_ABI_VERSION 10   /* frugal: ISS-208, ISS-369, ISS-506, REQ-084 */
/* 2: plan extractor (hl7c_extractor_*), hl7c_batch_create_columns; 3: item kinds, dictionary options;
   4: legacy rows (hl7c_rows_*, hl7c_extract_message); 5: bed-centric sessions (hl7c_profile_*, hl7c_session_*,
   hl7c_split_buffer; ISS-132); 6: legacy rows and the five legacy records removed, records renamed (hl7c_record),
   one name enumeration (hl7c_enum_name), one counter enumeration, hl7c_session_add_many, one take() form;
   7: hl7c_profile* -> hl7c_site*, hl7c_extractor_* -> hl7c_parse_plan_extractor_*, the site (multi-output) extractor
   (hl7c_parse_plan_extractor_open, _store_outputs; ISS-358, ISS-368);
   8: hl7c_split_buffer, HL7C_SPLIT_* and HL7C_ENUM_SPLIT removed (ISS-409); HL7C_NO_EXTRAS (ISS-405); the message handle
   hl7c_message_* (REQ-077, ISS-432); hl7c_validate_* (REQ-076, DES-058); coding_* site error names removed (ISS-403);
   9: record patient_to_bed -> visit_to_bed (record_version 4: start_time_ns, prior_visit_id, change 4),
   HL7C_SESSION_NO_PATIENT_TO_BED -> HL7C_SESSION_NO_VISIT_TO_BED, hl7c_outcome.patient_to_bed -> visit_to_bed, counters
   patient_to_bed.* -> visit_to_bed.* (ISS-506); every record's visit_id follows options.visit_id_sources (ISS-507);
   10: the ADT store (hl7c_adt_store, hl7c_session_attach_adt_store, _adt_save, _adt_load, _adt_position,
   _set_adt_closed_window and the site-extractor forms), HL7C_E_STORE (REQ-084, DES-059); the fold stream in the checkpoint
   (hl7c_adt_time, put_time, hl7c_adt_meta.time_last; ISS-551); hl7c_format_time (ISS-556); the merge-group cap
   (hl7c_session_set_adt_max_groups and the site-extractor form), counters adt_state.evictions, adt_state.reloads (ISS-552)
   (docs/ABI_CHANGES.md) */

typedef enum hl7c_result {
  HL7C_OK = 0,
  HL7C_E_ARG = 1,      /* null pointer; position = argument ordinal */
  HL7C_E_RANGE = 2,    /* record, column, child or index out of range; position = that index */
  HL7C_E_NOMEM = 3,
  HL7C_E_INTERNAL = 4,
  HL7C_E_SITE = 5,     /* site JSON rejected; position = -1 */
  HL7C_E_PARSE = 6,    /* message rejected by parse(); position = byte offset */
  HL7C_E_BINDING = 7,  /* extractor bindings do not cover the batch columns; position = the column */
  HL7C_E_STORE = 8     /* ABI 10: the attached ADT store failed (hl7c_adt_store); position = the code its callback returned, or -1
                          (its checkpoint was rejected); see "ADT store" below */
} hl7c_result;

typedef struct hl7c_status {
  int32_t code;        /* hl7c_result */
  int64_t position;
} hl7c_status;

typedef struct hl7c_batch hl7c_batch;

typedef struct hl7c_span {
  const void* ptr;
  int64_t len;
  int32_t elem_size;
} hl7c_span;

typedef struct hl7c_column_desc {
  const char* name;     /* valid for the life of the library */
  int32_t type;         /* hl7c_type */
  int32_t elem_type;    /* element type for HL7C_T_LIST, else equal to type */
  int32_t nullable;
  int32_t is_list;      /* HL7C_T_LIST or HL7C_T_EXTRAS */
  int32_t child_count;
  int32_t elem_width;   /* bytes per value for fixed scalars, else 0 */
} hl7c_column_desc;

/* frugal: REQ-027 */
HL7C_API int32_t hl7c_abi_version(void);
/* The schema.json text (not necessarily NUL-terminated beyond *len; it is NUL-terminated in practice). */
HL7C_API const char* hl7c_schema_json(int64_t* len);

/* Names of the ABI's enumerations (static text, valid for the life of the library): index 0.. until NULL. NULL for an
 * unknown group or an index out of range. A plain value-return getter, like hl7c_site_name: value-return getters
 * are exempt from the one-status-style rule (every fallible call that can fail for another reason returns hl7c_status).
 * Every group is contiguous from 0 and non-empty except HL7C_ENUM_TIME, which has retired slots (see there): for it a
 * NULL below the group's last name is a gap, not the end. Groups 2..7 are ABI 6 additive (ISS-225), 8..9 too (ISS-232), 10..11 (ISS-242).
 * Group 5 is retired at ABI 8 (was HL7C_ENUM_SPLIT; ISS-409): every index gives NULL. */
typedef enum hl7c_enum_group {
  HL7C_ENUM_RECORD = 0,        /* hl7c_record: record names (HL7C_RECORD_COUNT of them) */
  HL7C_ENUM_SESSION_ERROR = 1, /* session error codes of hl7c_outcome.error (HL7C_SESSION_OK, HL7C_SESSION_UTF8, ...) */
  HL7C_ENUM_SITE_ERROR = 2,    /* hl7c_site_error.code (SiteErr) */
  HL7C_ENUM_TYPE = 3,          /* hl7c_type: column type names ("int32", "list", "extras", ...) */
  HL7C_ENUM_ITEM_KIND = 4,     /* extractor item kinds: 0 "none", then HL7C_ITEM_* (1 "dict_obx3" .. 5 "partition_key",
                                  6 "text", 7 "fill" (not bindable), 8 "row_ordinal" .. 11 "record_length") */
  HL7C_ENUM_TAKE = 6,          /* the fixed outputs of hl7c_session_take after the bed kinds: adt_event, visit_to_bed,
                                  message_unrouted, message_error (HL7C_SESSION_TAKE_FIXED of them) */
  HL7C_ENUM_TIME = 7,          /* time error codes (TimeErr, the dt err_class and session time.* names), values 0..9;
                                  slots 7 and 8 are retired (ISS-119) and return NULL while 9 "no_zone" is a name: the one
                                  group with a gap. 0 is "ok" (never counted). */
  HL7C_ENUM_SN_COMPARATOR = 8, /* SN.1 comparator codes of an SN column group (not an HL7 numbered table): the text by code,
                                  0 "" (none), 1 "<", 2 "<=", 3 "=", 4 ">=", 5 ">", 6 "<>" */
  HL7C_ENUM_SN_SEPARATOR = 9,  /* SN.3 separator/suffix codes: 0 "" (none; an empty SN.3 is stored null), 1 "-", 2 "+",
                                  3 "/", 4 ".", 5 ":" */
  HL7C_ENUM_WARN = 10,         /* the per-message warning counts of hl7c_outcome.warn (HL7C_WARN_COUNT of them): 0 "dropped_no_pid",
                                  1 "pid_conflict", 2 "no_period", 3 "unknown" (unknown kind), 4 "errors" (rejects),
                                  5 "ed_value", 6 "rp_value" (errors.ed_value / errors.rp_value: OBX values of type ED / RP,
                                  not decoded; ISS-570, ABI 10) */
  HL7C_ENUM_FAMILY = 11,       /* hl7c_kind_info.family: 0 "bed", 1 "adt", 2 "patient" */
  HL7C_ENUM_VALIDATE = 12,     /* hl7c_validate_issue.code names (ABI 8): 0 "unknown_version" .. 14 "bad_cq" */
  HL7C_ENUM_PARSE_ERROR = 13   /* hl7c_message_error codes (ABI 8): 0 "ok", "empty", "not_msh", "msh_too_short", "bad_separators",
                                  "too_large" */
} hl7c_enum_group;
HL7C_API const char* hl7c_enum_name(hl7c_enum_group group, uint32_t index);

HL7C_API hl7c_status hl7c_batch_create(int32_t record, hl7c_batch** out); /* empty batch of an hl7c_record */
HL7C_API void hl7c_batch_free(hl7c_batch* b); /* NULL is a no-op */

HL7C_API int64_t hl7c_batch_row_count(const hl7c_batch* b);
HL7C_API int32_t hl7c_batch_column_count(const hl7c_batch* b);
HL7C_API hl7c_status hl7c_column_info(const hl7c_batch* b, int32_t col, int32_t child, hl7c_column_desc* out);
HL7C_API hl7c_status hl7c_column_validity(const hl7c_batch* b, int32_t col, hl7c_span* out);
HL7C_API hl7c_status hl7c_column_data(const hl7c_batch* b, int32_t col, int32_t child, hl7c_span* out);
HL7C_API hl7c_status hl7c_column_offsets(const hl7c_batch* b, int32_t col, int32_t child, hl7c_span* out);

/* ---- Plan extractor (REQ-067, DES-041; docs/EXTRACT_WIRING.md) ----
 * A custom batch is a column table (hl7c_column_spec); the last-bound extras column has type HL7C_T_EXTRAS.
 * An extractor owns its site (time zone), a message buffer and a cumulative report. Bind (segment, field)
 * to `ncols` consecutive columns of the batch, bind the extras column, then store messages. Every column of
 * the batch must be covered by exactly one binding or be the extras column (checked at store time:
 * HL7C_E_BINDING, position = the first uncovered column). hl7c_parse_plan_extractor_store appends the row(s) and ends them. */
typedef struct hl7c_parse_plan_extractor hl7c_parse_plan_extractor;

typedef struct hl7c_column_spec {
  const char* name;     /* copied */
  int32_t type;         /* hl7c_type */
  int32_t elem_type;    /* element type for HL7C_T_LIST, else equal to type */
  int32_t nullable;
} hl7c_column_spec;

HL7C_API hl7c_status hl7c_batch_create_columns(const hl7c_column_spec* cols, int32_t n, hl7c_batch** out);

/* site_json NULL: UTC. len < 0: NUL-terminated. HL7C_E_SITE when the site JSON is rejected. */
HL7C_API hl7c_status hl7c_parse_plan_extractor_create(const char* site_json, int64_t len, hl7c_parse_plan_extractor** out);
HL7C_API void hl7c_parse_plan_extractor_free(hl7c_parse_plan_extractor* e); /* NULL is a no-op */
/* segment: 1..4 ASCII characters (e.g. "OBX"); field: 1-based HL7 field number; plan entries take column groups in order. */
HL7C_API hl7c_status hl7c_parse_plan_extractor_bind(hl7c_parse_plan_extractor* e, const char* segment, int32_t field, int32_t col, int32_t ncols);
/* Item kinds (ISS-108, = ParsePlanExtractor::StoreBinding::Kind). PARTITION_KEY: ncols 4 = code groups for MSH-9.1 (0076), MSH-9.2 (0003);
 * DICT_*: ncols 1, a nullable uint16 column = dictionary index of the whole field text (0 absent, 1 full -> text, 2+ position). */
#define HL7C_ITEM_DICT_OBX3 1
#define HL7C_ITEM_DICT_OBX6 2
#define HL7C_ITEM_DICT_MSH3 3
#define HL7C_ITEM_DICT_MSH4 4
#define HL7C_ITEM_PARTITION_KEY 5
/* Row metadata (ABI 6 additive; frugal: ISS-283): ncols 1, written for every row of a store call. ROW_ORDINAL (int32): 0.. per call;
 * ROW_SEGMENT (int32): the row's segment index, -1 for a row with no segment; RECORD_OFFSET (int64): the call's source_offset;
 * RECORD_LENGTH (int32): the call's len. Another column type: HL7C_E_BINDING at the column. 6 "text" and 7 "fill" are named by
 * HL7C_ENUM_ITEM_KIND but not bindable (HL7C_E_RANGE, position = kind). */
#define HL7C_ITEM_ROW_ORDINAL 8
#define HL7C_ITEM_ROW_SEGMENT 9
#define HL7C_ITEM_RECORD_OFFSET 10
#define HL7C_ITEM_RECORD_LENGTH 11
HL7C_API hl7c_status hl7c_parse_plan_extractor_bind_kind(hl7c_parse_plan_extractor* e, int32_t kind, int32_t col, int32_t ncols);
/* Dictionary options, OFF by default: bit 0 OBX-3, 1 OBX-6, 2 MSH-3, 3 MSH-4. Dictionaries persist across messages until cleared. */
HL7C_API hl7c_status hl7c_parse_plan_extractor_set_dictionaries(hl7c_parse_plan_extractor* e, int32_t flags);
HL7C_API void hl7c_parse_plan_extractor_clear_dictionaries(hl7c_parse_plan_extractor* e);
/* Text of dictionary entry `index` of a HL7C_ITEM_DICT_* kind; *text valid until the next store or clear; out of range -> *len 0. */
HL7C_API hl7c_status hl7c_parse_plan_extractor_dictionary_text(hl7c_parse_plan_extractor* e, int32_t kind, uint32_t index, const char** text, int64_t* len);
/* D5 (ISS-405, ABI 8): set_extras(e, HL7C_NO_EXTRAS): the binding has no extras column; every batch column must be covered by an
 * item (else HL7C_E_BINDING, position = the column); undecoded parts, unbound fields and further occurrences of a used binding
 * (ISS-441) are counted in `undecoded`, not stored (value counts per ISS-278). Any other negative col: HL7C_E_RANGE. set_extras never called: store -> HL7C_E_BINDING, position -1. */
#define HL7C_NO_EXTRAS (-1)
HL7C_API hl7c_status hl7c_parse_plan_extractor_set_extras(hl7c_parse_plan_extractor* e, int32_t col);
/* One row per message (row_segment NULL) or one row per occurrence of row_segment (e.g. "OBX"; a message without it gives one row),
 * with the record's byte offset in its source, written to HL7C_ITEM_RECORD_OFFSET. len > INT32_MAX with HL7C_ITEM_RECORD_LENGTH bound: HL7C_E_RANGE,
 * position 3. ABI 6 additive. frugal: ISS-283
 * Row segment "OBX" (ISS-440): a field bound on OBR is taken per row from the row's nearest preceding OBR (null before any OBR; with no
 * OBX the first OBR); fields of other segments are message level (the first occurrence, repeated on every row). */
HL7C_API hl7c_status hl7c_parse_plan_extractor_store(hl7c_parse_plan_extractor* e, hl7c_batch* b, const char* msg, int64_t len, const char* row_segment,
                                          int64_t source_offset);
/* The cumulative counters by name, one enumeration like hl7c_session_counter: counter i (0.. until HL7C_E_RANGE, position = i)
 * as "key" or "group.key" = value, in this order: records, rows, typed, extras, undecoded, escaped_names, dict_full (text-dictionary
 * overflows), then numbers.{bad,first_too_wide_index,first_too_wide_pos,rounded,too_wide} (first_too_wide_index: batch row of the first
 * message with a too_wide value, -1 none; first_too_wide_pos: byte offset of its field in that message, -1 none), then (ISS-271,
 * additive) bad_utf8 (string cells with invalid UTF-8 under untrusted text, stored null or empty), first_bad_utf8_index and
 * first_bad_utf8_pos (as the first_too_wide pair, -1 none), then (ISS-269, additive) time.<name> for every nonzero time counter
 * (the hl7c_session_counter time group: TimeErr names, gap_shifted, fold_second, fold_*), sorted by name, then (ISS-570, ABI 10)
 * ed_value and rp_value (OBX segments with a bound OBX-5 whose OBX-2 is ED / RP: the value is not decoded, stored as before).
 * *name is valid until the next store, reset_report or counter call
 * that rebuilds the list. Added in ABI 6 (additive). */
HL7C_API hl7c_status hl7c_parse_plan_extractor_counter(const hl7c_parse_plan_extractor* e, int32_t i, const char** name, int64_t* value);
HL7C_API void hl7c_parse_plan_extractor_reset_report(hl7c_parse_plan_extractor* e);
/* Fold anomaly debug sink (ISS-269, additive in ABI 6): fn(user, line) once per counted fold anomaly of the extractor's own time
 * stream, during the store call that counts it; line (NUL-terminated, valid only during the call) names the counter, the message
 * (batch row) and the field, never a time value (docs/DESIGN.md). fn NULL: off (the default). NULL e: HL7C_E_ARG position 0. */
HL7C_API hl7c_status hl7c_parse_plan_extractor_set_debug_log(hl7c_parse_plan_extractor* e, void (*fn)(void* user, const char* line), void* user);

/* ---- Bed-centric sessions (ABI 5, renamed at ABI 6; ISS-132, REQ-068; hl7core/parse/session.hpp, docs/HL7CORE_PY.md) ----
 * A site handle is immutable and may be shared by any number of sessions and threads; a session holds its own reference,
 * so the site may be freed first. A session (message buffer, recipe resolver, DST fold stream, batches, report) is used
 * by one thread at a time. Message kinds come from the site `dispatch` + `kinds` blocks, by name; no site literal here.
 * Outputs of hl7c_session_take: the bed kinds (records numeric_sample, alarm, waveform_segment; the association
 * bed_to_observation), then adt_event, visit_to_bed, message_unrouted and message_error. Nothing is merged or joined.
 * Timestamps are int64 UTC epoch ns; a null value has its validity bit clear (its data slot is 0, not a sentinel). */
typedef struct hl7c_site hl7c_site;
typedef struct hl7c_session hl7c_session;

typedef struct hl7c_site_error {   /* detail of an HL7C_E_SITE status */
  int32_t code;        /* SiteErr value (0 ok) */
  const char* name;    /* its name, static text ("ok", "missing_key", ...) */
  int64_t offset;      /* json_syntax only: byte offset */
  char path[256];      /* JSON pointer of the offending node ("/kinds"), NUL-terminated, truncated to fit */
} hl7c_site_error;

#define HL7C_FAMILY_BED 0
#define HL7C_FAMILY_ADT 1
#define HL7C_FAMILY_PATIENT 2   /* reserved: counted delayed_kind, no rows */

typedef struct hl7c_kind_info {   /* a message kind of the site (`kinds.<k>`) */
  const char* name;     /* site kind name; valid for the life of the site handle */
  const char* record;   /* `kinds.<k>.record` (numeric_sample, alarm, waveform_segment, adt_event, lab_result) */
  int32_t family;       /* HL7C_FAMILY_* */
  int32_t record_id;    /* the hl7c_record of its batches, or -1 (patient family) */
} hl7c_kind_info;

/* Loads and validates a site JSON (len < 0: NUL-terminated); a site without a `kinds` block is rejected
 * (missing_key at /kinds). HL7C_E_SITE with *error filled (error may be NULL).
 * A CPU that lacks the instruction set this build was compiled for (ISS-406) makes this call, hl7c_session_create and the
 * parse-plan extractor create / open return HL7C_E_INTERNAL; hl7c_site_load then also fills error->name = "isa" and
 * error->path with the text ("needs x86-64-v3 (AVX2)"). */
HL7C_API hl7c_status hl7c_site_load(const char* json, int64_t len, hl7c_site** out, hl7c_site_error* error);
HL7C_API void hl7c_site_free(hl7c_site* p); /* NULL is a no-op */
HL7C_API const char* hl7c_site_name(const hl7c_site* p);  /* "" for NULL */
HL7C_API const char* hl7c_site_zone(const hl7c_site* p);  /* IANA zone, "" for none or a fixed offset */
/* frugal: ISS-245. Returns 1 and sets *minutes (-1439..1439, east of UTC positive) when the site's zone is a fixed offset;
 * 0 for a named zone, no zone, or NULL p / minutes (*minutes is set to 0 when non-NULL). Complements hl7c_site_zone. */
HL7C_API int32_t hl7c_site_fixed_offset(const hl7c_site* p, int32_t* minutes);
HL7C_API int32_t hl7c_site_kind_count(const hl7c_site* p);
HL7C_API hl7c_status hl7c_site_kind(const hl7c_site* p, int32_t i, hl7c_kind_info* out);

#define HL7C_SESSION_NO_VISIT_TO_BED 1  /* flags: no visit_to_bed observations */
#define HL7C_SESSION_NO_ADT 2             /* flags: no adt_event rows */
/* kinds: nkinds bed kind names to emit (NULL / 0: every bed kind of the site); HL7C_E_RANGE, position = the index of a
 * name that is not a bed kind of the site. */
HL7C_API hl7c_status hl7c_session_create(const hl7c_site* p, const char* const* kinds, int32_t nkinds, int32_t flags,
                                         hl7c_session** out);
/* frugal: ISS-450. As hl7c_session_create, with a message size limit: a message longer than max_message_bytes is rejected
 * as errors.too_large (one message_error row) before any parse. 0: the site's options.max_message_bytes (absent: no limit).
 * Argument positions as hl7c_session_create; out is position 5. (Additive within ABI 8.) */
HL7C_API hl7c_status hl7c_session_create_limited(const hl7c_site* p, const char* const* kinds, int32_t nkinds, int32_t flags,
                                                 uint64_t max_message_bytes, hl7c_session** out);
HL7C_API void hl7c_session_free(hl7c_session* s); /* NULL is a no-op */
HL7C_API int32_t hl7c_session_bed_count(const hl7c_session* s);   /* bed kinds emitted, site order; 0 for NULL */
/* *name = site kind name of bed output i (valid for the life of the session); HL7C_E_RANGE, position = i. */
HL7C_API hl7c_status hl7c_session_bed_kind(const hl7c_session* s, int32_t i, const char** name);

/* Session error codes (SessionErr; names: hl7c_enum_name(HL7C_ENUM_SESSION_ERROR, code)): 0 ok, 1..3, 11, 15 (too_large) and 18
 * rejects (nothing stored but one message_error row, the fold stream unchanged), the rest counted only (19, 20: ISS-570). */
#define HL7C_SESSION_OK 0
#define HL7C_SESSION_UTF8 1
#define HL7C_SESSION_PARSE 2
#define HL7C_SESSION_MULTIPLE_MSH 3
#define HL7C_SESSION_UNKNOWN_KIND 5  /* counted (and a message_unrouted row) */
#define HL7C_SESSION_MISSING_PID 11  /* ADT message without PID: a reject, like 1..3 */
#define HL7C_SESSION_ADT_CHAIN_LIMIT 18  /* ISS-523 (ABI 9 additive): an ID or bed text past the ADT state's hash probe bound (crafted
                                            collisions): a reject, the message rolled back */

#define HL7C_SESSION_ED_VALUE 19  /* ISS-570 (ABI 10): counted per stored OBX whose OBX-2 is ED (encapsulated data; base64 is not
                                     decoded, the value is stored as before) */
#define HL7C_SESSION_RP_VALUE 20  /* ISS-570 (ABI 10): counted per stored OBX whose OBX-2 is RP (reference pointer; not resolved) */

#define HL7C_WARN_COUNT 7 /* HL7C_ENUM_WARN names: dropped_no_pid, pid_conflict, no_period, unknown, errors, ed_value, rp_value */

typedef struct hl7c_outcome {
  const char* kind;        /* the message's kind name (not NUL-terminated); valid until the next add on the session */
  int64_t kind_len;
  const char* control_id;  /* MSH-10, same lifetime */
  int64_t control_id_len;
  int32_t error;           /* HL7C_SESSION_OK or a reject code */
  int64_t rows;            /* bed and adt_event rows stored (visit_to_bed rows not included) */
  int64_t visit_to_bed;  /* visit_to_bed rows stored (ISS-476: one per change of the visit-to-bed mapping, counter
                              visit_to_bed.rows; the observations are counter visit_to_bed.obs) */
  int64_t warn[HL7C_WARN_COUNT]; /* this message's warning counts, by HL7C_ENUM_WARN index (ISS-242) */
} hl7c_outcome;

/* source_offset: the message's byte offset in its source (column source_offset). out may be NULL. */
HL7C_API hl7c_status hl7c_session_add(hl7c_session* s, const char* msg, int64_t len, int64_t source_offset, hl7c_outcome* out);
/* n messages msgs[i] of lens[i] bytes in order, message i with source_offset offsets[i] (as hl7c_session_add; offsets NULL:
 * message i gets source_offset i); out: NULL or n outcomes (their pointers valid until the next add). A failure
 * (HL7C_E_NOMEM / HL7C_E_INTERNAL) has position = the message index; earlier messages stay added. */
HL7C_API hl7c_status hl7c_session_add_many(hl7c_session* s, const char* const* msgs, const size_t* lens,
                                           const int64_t* offsets, size_t n, hl7c_outcome* out);

/* hl7c_split_buffer and HL7C_SPLIT_* were removed at ABI 8 (ISS-409): buffer splitting is test and tool support
 * (hl7core/io/split.h, hl7io_split_buffer, in the source tree under tools/io). */
/* Starts a new DST fold-resolution stream (a new file); a session starts with none. */
HL7C_API void hl7c_session_reset_stream(hl7c_session* s);
/* frugal: ISS-479  Clears the ADT state (ISS-476, ABI 8 addition): the current visit-to-bed map and the merge aliases, so each
 * patient's next observation is a visit_to_bed start row. take, reset_stream and reset_report keep the state: it belongs to one
 * ordered stream of messages (one session per stream). NULL s: nothing. */
HL7C_API void hl7c_session_reset_adt_state(hl7c_session* s);
/* Moves the batches out: n must be bed_count + HL7C_SESSION_TAKE_FIXED, else HL7C_E_RANGE. out[i] for i < bed_count = the
 * batch of bed kind i, then adt_event, visit_to_bed, message_unrouted, message_error. Each is a new batch the caller
 * frees; the session starts new, empty ones. A freed batch's buffers go back to its session for a later take to reuse
 * (ISS-237); batches may be freed on any thread, before or after the session. */
#define HL7C_SESSION_TAKE_FIXED 4
HL7C_API hl7c_status hl7c_session_take(hl7c_session* s, hl7c_batch** out, int32_t n);

/* Cumulative counters until hl7c_session_reset_report (docs/HL7CORE_PY.md section 2, Report), one enumeration: counter i
 * (0.. until HL7C_E_RANGE, position = i) as "group.key" = value. Groups in this order, keys sorted within a group:
 *   messages (no group: add calls); numbers.{bad,empty,first_too_wide_index,first_too_wide_pos,rounded,too_wide} (float32
 *   rounding, too wide, not numeric, empty OBX-5 = null; first_too_wide_index: ordinal of the first message with a too_wide
 *   value since the last reset_report, first_too_wide_pos: byte offset of its OBX-5 field in that message, both -1 when
 *   none: ISS-223, ABI 6 additive); rows.<site kind>; errors.<session error name>; time.<time error name> (plus gap_shifted, fold_second, fold_*: ISS-269);
 *   visit_to_bed.{displaced,dropped_no_pid,end_by_bed,merge_conflict,null_pid,null_time,obs,pid_conflict,rows,stale,unchanged,
 *   unit_displaced} (ABI 9: renamed from patient_to_bed.*; null_pid is 0 since ISS-145; dropped_no_pid: an observation without a
 *   patient id from its own source, not stored; pid_conflict: PID-3 and OBX mrn both non-empty and different; ISS-476: obs counts
 *   the observations seen, rows the rows stored, one per change of the visit-to-bed mapping,
 *   unchanged/stale/displaced/merge_conflict/end_by_bed/unit_displaced as docs/HL7CORE_PY.md 3.7);
 *   bad_utf8 (no group: text cells with invalid UTF-8 stored as null, ISS-321, ABI 6 additive); adt_state.{aliases,beds,placements}
 *   (ISS-476, last: gauges of the ADT state after the last message; ISS-524 beds known; ISS-531 placements: open placements, was
 *   adt_state.patients). *name is valid until the next add, take or reset_report. */
HL7C_API hl7c_status hl7c_session_counter(const hl7c_session* s, int32_t i, const char** name, int64_t* value);
HL7C_API void hl7c_session_reset_report(hl7c_session* s);
/* Fold anomaly debug sink (ISS-269, additive in ABI 6): fn(user, line) once per counted fold anomaly, during the add call that
 * counts it (the message's successful end); line as hl7c_parse_plan_extractor_set_debug_log, the message named by its ordinal since
 * hl7c_session_reset_report. fn NULL: off (the default). NULL s: HL7C_E_ARG position 0. */
HL7C_API hl7c_status hl7c_session_set_debug_log(hl7c_session* s, void (*fn)(void* user, const char* line), void* user);

/* ---- Site (multi-output) extractor (ABI 7; ISS-358, docs/EXTRACT_WIRING.md) ----
 * The extractor of a site handle: one message goes into the caller's batches, one per output, with the rows the site layer
 * derives (what hl7c_session_add does into a session's own batches). The same handle type as the plan extractor;
 * hl7c_parse_plan_extractor_free, _counter (the keys of hl7c_session_counter), _reset_report and _set_debug_log serve both. A
 * plan-mode call (bind,bind_kind, set_dictionaries, dictionary_text, set_extras, store) on a site extractor and a site
 * call (output_*, store_outputs, reset_stream) on a plan extractor return HL7C_E_ARG, position 0.
 * outputs: n names of the outputs to emit, any order, none twice: the site's bed kinds and adt_event, visit_to_bed,
 * message_unrouted, message_error (the HL7C_ENUM_TAKE names). NULL / 0: every output in hl7c_session_take order. An unknown
 * or repeated name: HL7C_E_RANGE, position = its index. An output left out is not emitted (a bed kind, adt_event and
 * visit_to_bed rows are not derived; rejects and unrouted rows are counted but their rows are dropped). */
HL7C_API hl7c_status hl7c_parse_plan_extractor_open(const hl7c_site* site, const char* const* outputs, int32_t n,
                                                    hl7c_parse_plan_extractor** out);
HL7C_API int32_t hl7c_parse_plan_extractor_output_count(const hl7c_parse_plan_extractor* e);   /* 0 for NULL or a plan extractor */
/* *name = output i (valid for the life of e); HL7C_E_RANGE, position = i. */
HL7C_API hl7c_status hl7c_parse_plan_extractor_output_name(const hl7c_parse_plan_extractor* e, int32_t i, const char** name);
/* One message appended to batches[i] for output i (output_count batches, each of the output's record and none twice, else
 * HL7C_E_ARG position 4; the caller owns them and reads them with the hl7c_column_* calls). source_offset, rejects and *out as
 * hl7c_session_add (a reject is in out->error, not in the status; out may be NULL). */
HL7C_API hl7c_status hl7c_parse_plan_extractor_store_outputs(hl7c_parse_plan_extractor* e, const char* msg, int64_t len,
                                                             int64_t source_offset, hl7c_batch* const* batches, hl7c_outcome* out);
/* A new DST fold-resolution stream, as hl7c_session_reset_stream. */
HL7C_API hl7c_status hl7c_parse_plan_extractor_reset_stream(hl7c_parse_plan_extractor* e);
/* frugal: ISS-532  Clears the site extractor's ADT state, as hl7c_session_reset_adt_state (ABI 9 addition): the next observation of
 * each patient is a visit_to_bed start row. reset_stream keeps the state. HL7C_E_ARG: NULL e or no site. */
HL7C_API hl7c_status hl7c_parse_plan_extractor_reset_adt_state(hl7c_parse_plan_extractor* e);

/* ---- ADT store (ABI 10; frugal: REQ-084, DES-059; hl7core/parse/adt_snapshot.hpp, plan .frugal/plans/concurrent-humming-giraffe.md) ----
 * A session's ADT state (merge groups, open placements, the stale-rule times) and the position of its last committed message can be
 * kept in a store the caller implements, so a restarted process continues the stream: one checkpoint per feed, merge groups shared
 * by the feeds of a store (one writer sends them; readers look a new ID up), and each feed's closed stays (every session sends the
 * stays it closes; an A13 looks its stay up; owner 2026-11-29: closed stays live in the store only).
 * The store is a table of callbacks (hl7c_adt_store) any language can fill in. Conventions for every callback:
 *   - texts are bytes as pointer plus length (hl7c_text, or a pointer and an int64_t length), not NUL-terminated; ptr may be NULL
 *     when len is 0. A pointer handed to a callback is valid only during that call: copy what you keep.
 *   - it returns HL7C_OK (0) or a nonzero code of the store's choosing (an hl7c_result is advised). The library call that reached
 *     the store then returns HL7C_E_STORE with position = that code.
 *   - it is called synchronously, on the thread that called into the library; a store shared by sessions on several threads makes
 *     itself thread safe. It must not unwind through the library (no C++ exception, no longjmp).
 * Records (the fields of hl7core::AdtSnapshot; an optional time has a has_* flag; *_time_ns: int64 UTC epoch ns): */
typedef struct hl7c_text {
  const char* ptr;
  int64_t len;
} hl7c_text;

#define HL7C_ADT_PATIENT 1   /* group kinds (AdtSnapshot::Kind) */
#define HL7C_ADT_VISIT 2
#define HL7C_ADT_ACCOUNT 3
#define HL7C_ADT_WRITER 0    /* roles (AdtStoreRole): the one session per store that sends merge groups (put_merge) */
#define HL7C_ADT_READER 1    /* a session that looks an ID it does not know up (find_group) */

typedef struct hl7c_adt_position {   /* the last message the session committed */
  int32_t committed;      /* 0: none since the session started (or was loaded with none); the other fields are then 0 */
  int32_t has_msh_time;   /* MSH-7 parsed */
  int64_t source_offset;  /* the message's source_offset (hl7c_session_add) */
  int64_t msh_time_ns;    /* MSH-7 */
  hl7c_text control_id;   /* MSH-10 */
  uint64_t seq;           /* the feed's commit sequence: committed messages since the session started or loaded (the
                             checkpoint's count carries on); the closed-stay rows carry it, a load rolls the store back to it */
} hl7c_adt_position;

/* frugal: ISS-551  the fold stream (hl7core/parse/parsers/time_state.hpp; the DST fold window, DES-049): the message begun last on it,
 * so a resend of that message right after the restore is the no-op it is uninterrupted. present 0: none (the other fields 0). */
#define HL7C_ADT_LAST_HAVE 1         /* flags: MSH-7 parsed (an anchor) */
#define HL7C_ADT_LAST_NEAR 2         /* the anchor is near a fold window */
#define HL7C_ADT_LAST_FOLD 4         /* MSH-7 is an offset-less time inside a fold */
#define HL7C_ADT_LAST_PRE_HAVE 8     /* the sender's content flag before the message was taken (pre_ns, pre_s, PRE_SECOND) */
#define HL7C_ADT_LAST_PRE_SECOND 16
typedef struct hl7c_adt_time_last {
  int32_t present;
  int32_t outcome;        /* what the message's MSH-7 decided (0..9, TimeResolver::Anchor) */
  int32_t flags;          /* HL7C_ADT_LAST_* */
  int32_t fold_seconds;   /* the fold's length (FOLD) */
  hl7c_text msh3;         /* the sender (raw MSH-3, MSH-4), MSH-7 component 1 and MSH-10 as begun */
  hl7c_text msh4;
  hl7c_text msh7;
  hl7c_text msh10;
  int64_t a_ns;           /* the anchor, UTC ns */
  int64_t first_ns;       /* MSH-7's first occurrence (FOLD) */
  int64_t pre_ns;         /* the sender's content flag before the message (PRE_HAVE) */
  int64_t pre_s;
} hl7c_adt_time_last;

typedef struct hl7c_adt_meta {   /* a checkpoint's header: the library checks the first three on load */
  uint32_t format_version;           /* of the snapshot layout */
  uint32_t visit_id_source_count;
  uint64_t hash_rule;                /* the identity seed in effect */
  const uint8_t* visit_id_sources;   /* the site's options.visit_id_sources (0 PV1-19, 1 PID-18) */
  hl7c_adt_position position;        /* the resume position: the caller re-feeds the messages after it */
  hl7c_adt_time_last time_last;      /* frugal: ISS-551  the fold stream's message begun last */
} hl7c_adt_meta;

typedef struct hl7c_adt_group {   /* a merge group: the name rows carry and its other names */
  int32_t kind;              /* HL7C_ADT_PATIENT / _VISIT / _ACCOUNT */
  int32_t reserved;          /* 0 */
  hl7c_text surviving;
  const hl7c_text* aliases;
  int64_t alias_count;
} hl7c_adt_group;

typedef struct hl7c_adt_bed {   /* the bed recipe triple and PV1-3 as sent (raw empty: none) */
  hl7c_text hospital;
  hl7c_text unit;
  hl7c_text id;
  hl7c_text raw;
} hl7c_adt_bed;

typedef struct hl7c_adt_placement {   /* an open placement */
  hl7c_text visit;       /* the surviving visit ID (empty for a placeholder visit) */
  hl7c_text patient;     /* the surviving patient ID */
  hl7c_text account;     /* empty: none */
  hl7c_adt_bed bed;
  int64_t time_ns;       /* the time of the message that opened or last moved the stay */
  int32_t has_time;
  int32_t source;        /* 0 ADT message, 1 PID of a bed message, 2 vendor OBX (0..255) */
  int32_t placeholder;   /* the patient's placeholder visit (no visit ID) */
  int32_t indexed;       /* the bed index points to it (0: an A17 left it out of its bed) */
} hl7c_adt_placement;

typedef struct hl7c_adt_closed {   /* a closed-stay row (put_closed, find_closed; an A13 within the closed window reopens it) */
  hl7c_text visit;     /* the surviving visit ID (empty for a placeholder stay) */
  hl7c_text patient;   /* the surviving patient ID */
  hl7c_text account;   /* empty: none */
  hl7c_adt_bed bed;
  int64_t start_time_ns;   /* the stay's time when it closed */
  int64_t end_time_ns;     /* MSH-7 of the message that closed it (a tombstone: the reopened stay's) */
  int32_t has_start_time;
  int32_t source;
  int32_t placeholder;
  int32_t tombstone;       /* 1: an A13 reopened the key's stay (only placeholder, the key text, end_time_ns and seq are set) */
  uint64_t seq;            /* the commit sequence of the message that wrote the row (hl7c_adt_position.seq) */
} hl7c_adt_closed;

typedef struct hl7c_adt_top {   /* the stale rule's two newest message times of one source */
  int32_t source;   /* 0.. (the index; one record per source) */
  int32_t has_t1;
  int32_t has_t2;
  int32_t reserved;   /* 0 */
  int64_t t1;
  int64_t t2;
} hl7c_adt_top;

/* frugal: ISS-551  one sender's fold-stream state (DES-049 rules 3 and 5): what a restored session needs to resolve the DST fold window
 * as the uninterrupted one does (one record per sender, raw MSH-3 + MSH-4, at most once in a checkpoint) */
#define HL7C_ADT_TIME_ANCHORED 1         /* flags: the sender has MSH-7 history (last_ns, delay, gap meaningful) */
#define HL7C_ADT_TIME_STICKY 2           /* sticky in the fold window sticky_s (the clock walked back) */
#define HL7C_ADT_TIME_CONTENT_SECOND 4   /* rule 5: the last scanned message ended on the second occurrence */
typedef struct hl7c_adt_time {
  hl7c_text msh3;
  hl7c_text msh4;
  int32_t flags;          /* HL7C_ADT_TIME_* */
  int32_t reserved;       /* 0 */
  int64_t last_ns;        /* the sender's last anchor, UTC ns */
  int64_t sticky_s;       /* the fold window (transition, UTC s) */
  int64_t delay_ns;       /* the learned delay, -1: none */
  int64_t delay_at_ns;    /* the MSH-7 time it was learned at (it decays from there) */
  int64_t gap_ns;         /* the learned in-order gap, -1: none */
  int64_t gap_at_ns;
  int64_t content_ns;     /* rule 5: the latest start of the last scanned message */
  int64_t content_s;      /* its fold window (0: none) */
} hl7c_adt_time;

/* The library's side of load, find_group and find_closed: the store pushes records through it, each copied during the call. A sink callback
 * returns HL7C_OK, HL7C_E_ARG (a record the library rejects: an unknown kind, a source past 255, a negative length, a NULL text
 * with a length, a second meta) or HL7C_E_NOMEM; the store then stops and returns that code. The library remembers a failed sink
 * call: the load fails with it even if the store returns HL7C_OK (HL7C_E_NOMEM as HL7C_E_NOMEM, the others as HL7C_E_STORE). */
typedef struct hl7c_adt_sink {
  void* lib;   /* pass to each callback */
  int32_t (*meta)(void* lib, const hl7c_adt_meta* m);
  int32_t (*group)(void* lib, const hl7c_adt_group* g);
  int32_t (*placement)(void* lib, const hl7c_adt_placement* p);
  int32_t (*closed)(void* lib, const hl7c_adt_closed* c);   /* find_closed only */
  int32_t (*top)(void* lib, const hl7c_adt_top* t);
  int32_t (*time)(void* lib, const hl7c_adt_time* t);   /* frugal: ISS-551  load only */
} hl7c_adt_sink;

/* The store. size: sizeof(hl7c_adt_store) as the store's code was compiled (a later ABI may append callbacks; the library reads
 * only what size covers; less than the ABI 10 table: HL7C_E_ARG). Every callback is required (NULL: HL7C_E_ARG). The table is
 * copied at attach; ctx must stay valid until the store is detached or the handle freed.
 *   save (hl7c_session_adt_save, and checkpoint_every): save_begin(feed, meta, closed_before_ns), then put_group per merge group,
 *     put_placement per open placement, put_top per source, put_time per fold-stream sender (ISS-551), then save_end(ctx, 1). After a save_begin that returned HL7C_OK,
 *     save_end is called exactly once: with commit 0 when a put failed, and the store then discards the partial save (the feed's
 *     previous checkpoint stays); its return is ignored then. A committed save replaces the feed's checkpoint and drops the feed's
 *     closed stays whose end_time_ns is below closed_before_ns (INT64_MIN: none), in the same transaction: the bound is the newest
 *     message time minus the session's closed window, so the store needs no clock.
 *   load(feed, sink, &found): *found 0 when the feed has no checkpoint; else 1 and the checkpoint pushed through sink: meta first
 *     (exactly once), then its groups, placements, tops and time records in any order. found 1 without a meta: HL7C_E_STORE,
 *     position HL7C_E_ARG. The meta's time_last and the time records are kept with the checkpoint as given (the library checks a
 *     sender given twice and the outcome's range on load: HL7C_E_STORE, position -1).
 *   find_group(kind, text, sink, &found) (a reader, on a miss): *found 1 and the group of `text` (a surviving name or an alias of
 *     that kind) pushed with sink->group once; *found 0 when the store knows no group of it. found 1 without a group (or with
 *     two): HL7C_E_STORE, position HL7C_E_ARG.
 *   put_merge(feed, seq, kind, surviving, aliases, n) (the writer, after a committed message that merged): the whole group as it
 *     now is; the store replaces what it holds for these names (names that pointed to an old survivor of any of them follow to the
 *     new one). feed: the writer's; seq: the message's commit sequence (hl7c_adt_position.seq). The store keeps what each name
 *     pointed to before, versioned by (feed, seq), for rollback_groups; find_group gives the newest version.
 *   rollback_groups(feed, after_seq) (hl7c_session_adt_load, the writer only; readers never call it): the group changes the feed's
 *     put_merge calls with seq > after_seq made are undone, newest first (the shared groups as the loaded checkpoint left them,
 *     re-pointing included; the re-fed merges write the rest again). A committed save of the feed may drop that history at or
 *     below the checkpoint's seq.
 *   Closed stays (every session, whatever its role), rows versioned by commit sequence: one row per (feed, placeholder, key, seq),
 *   key = the visit text, or for a placeholder stay (no visit ID) its patient text; a key's current stay is its row with the
 *   highest seq, none when that row is a tombstone:
 *   put_closed(feed, c) (after a committed message that closed a stay, or reopened one: c->tombstone 1): the row of c's (placeholder,
 *     key, seq); a row of the same four is replaced.
 *   find_closed(feed, placeholder, key, sink, &found) (an A13 whose visit has no open placement): *found 1 and the key's current
 *     stay pushed with sink->closed once; *found 0 when there is none (no row, or a tombstone). found 1 without a row (or with
 *     two, or a tombstone): HL7C_E_STORE, position HL7C_E_ARG.
 *   rollback_closed(feed, after_seq) (hl7c_session_adt_load): the feed's rows with seq > after_seq go (the store as it was at the
 *     loaded checkpoint; the re-fed messages write the rest again). The save's prune (end_time_ns below the bound) drops a
 *     tombstone with its stay, as both carry the stay's end time. */
typedef struct hl7c_adt_store {
  uint32_t size;
  uint32_t reserved;   /* 0 */
  void* ctx;           /* passed to each callback */
  int32_t (*save_begin)(void* ctx, const char* feed, int64_t feed_len, const hl7c_adt_meta* meta, int64_t closed_before_ns);
  int32_t (*put_group)(void* ctx, const hl7c_adt_group* g);
  int32_t (*put_placement)(void* ctx, const hl7c_adt_placement* p);
  int32_t (*put_top)(void* ctx, const hl7c_adt_top* t);
  int32_t (*save_end)(void* ctx, int32_t commit);
  int32_t (*load)(void* ctx, const char* feed, int64_t feed_len, const hl7c_adt_sink* sink, int32_t* found);
  int32_t (*find_group)(void* ctx, int32_t kind, const char* text, int64_t text_len, const hl7c_adt_sink* sink, int32_t* found);
  int32_t (*put_merge)(void* ctx, const char* feed, int64_t feed_len, uint64_t seq, int32_t kind, const char* surviving,
                       int64_t surviving_len, const hl7c_text* aliases, int64_t alias_count);
  int32_t (*put_closed)(void* ctx, const char* feed, int64_t feed_len, const hl7c_adt_closed* c);
  int32_t (*find_closed)(void* ctx, const char* feed, int64_t feed_len, int32_t placeholder, const char* key, int64_t key_len,
                         const hl7c_adt_sink* sink, int32_t* found);
  int32_t (*rollback_closed)(void* ctx, const char* feed, int64_t feed_len, uint64_t after_seq);
  int32_t (*put_time)(void* ctx, const hl7c_adt_time* t);   /* frugal: ISS-551  save: one fold-stream sender */
  int32_t (*rollback_groups)(void* ctx, const char* feed, int64_t feed_len, uint64_t after_seq);   /* frugal: ISS-552 */
} hl7c_adt_store;

/* frugal: REQ-084  Attaches a store for the session's feed (Session::attach_adt_store): store NULL detaches (feed, role and checkpoint_every are
 * then ignored); a new attach replaces the previous store. feed: len < 0: NUL-terminated. role: HL7C_ADT_WRITER or HL7C_ADT_READER.
 * checkpoint_every: a save after every that many committed messages since the last save (0: none; adt_save and adt_load start
 * the count again). Between messages. HL7C_E_ARG positions: 0 s, 1 store (size, a NULL callback), 2 feed, 4 role.
 * Every role sends its feed's closed stays (put_closed after the commit) and an A13 whose visit has no open placement asks
 * find_closed once: a stay that closed within the closed window (hl7c_session_set_adt_closed_window, default 24 h of message time)
 * for the same surviving patient, in the same bed, is reopened with its original start (the A13's own row is unchanged) and a
 * tombstone row is put after the commit. With no store attached an A13 starts a new stay.
 * Errors from the store during hl7c_session_add (HL7C_E_STORE, position = the callback's code; *out is not written):
 *   - find_group (a reader) or find_closed failed: the message is rolled back (no rows, the ADT state and the report as before); it
 *     may be added again.
 *   - put_merge, put_closed or a checkpoint_every save failed (after the commit): the message is committed (its rows
 *     stored, the state moved on); the calls not sent are dropped (the next checkpoint carries the groups) and a checkpoint that was
 *     due is tried again at the next commit.
 * hl7c_session_add_many stops at such a message with HL7C_E_STORE, position = the message index (earlier messages stay added). */
HL7C_API hl7c_status hl7c_session_attach_adt_store(hl7c_session* s, const hl7c_adt_store* store, const char* feed, int64_t feed_len,
                                                   int32_t role, uint64_t checkpoint_every);
/* frugal: REQ-084  The closed window (SessionOptions::adt_closed_window_ns; owner 2026-11-29), ns of message time: an A13 reopens a
 * store's closed stay whose end is at most window_ns before the newest message time, and a save drops the feed's closed stays older
 * than that. Default 24 h (86400000000000). With or without a store attached; between messages. HL7C_E_ARG positions: 0 s,
 * 1 window_ns < 0. */
HL7C_API hl7c_status hl7c_session_set_adt_closed_window(hl7c_session* s, int64_t window_ns);
/* frugal: ISS-552  The merge-group cap (SessionOptions::adt_max_groups): with a store attached (either role), between messages the
 * least recently used merge groups the store holds are evicted down to max_groups, and a later message naming one of their IDs
 * reloads the whole group (find_group, either role); the rows equal those without a cap. Never evicted: a group an open placement
 * holds, a group whose put_merge failed, a reader's own merge, an imported checkpoint's group. 0 (default): no limit; with no store
 * attached nothing is evicted. Counters adt_state.evictions and adt_state.reloads (groups find_group gave). Between messages.
 * HL7C_E_ARG positions: 0 s, 1 max_groups < 0. */
HL7C_API hl7c_status hl7c_session_set_adt_max_groups(hl7c_session* s, int64_t max_groups);
/* A checkpoint now (Session::adt_checkpoint): the feed's save. No store attached: HL7C_E_ARG position 0. A failed save leaves the
 * session unchanged (HL7C_E_STORE). */
HL7C_API hl7c_status hl7c_session_adt_save(hl7c_session* s);
/* Loads the feed's checkpoint into the ADT state (Session::adt_load); *loaded (may be NULL) = 0 and the state unchanged when the
 * store has none. No store attached: HL7C_E_ARG position 0. A failed load callback: HL7C_E_STORE, the state unchanged. A checkpoint
 * the library rejects: HL7C_E_STORE position -1; the state is unchanged for another format_version, hash_rule or
 * visit_id_sources, and left cleared for an inconsistent one (nothing rolled back). After the import (or with no checkpoint) the
 * store's closed stays are rolled back to the session's commit sequence: rollback_closed(feed, position.seq), the checkpoint's seq
 * (0 for a session that has committed nothing and found no checkpoint: all the feed's rows go), then for a writer the merge
 * groups: rollback_groups(feed, position.seq) (ISS-552; readers never roll groups back); a failed rollback_closed or
 * rollback_groups is HL7C_E_STORE with the state already loaded (loading again repeats both). Between messages; then re-feed the
 * messages after hl7c_session_adt_position. */
HL7C_API hl7c_status hl7c_session_adt_load(hl7c_session* s, int32_t* loaded);
/* The position of the last committed message (after a load: the checkpoint's). out->control_id is valid until the next call on s.
 * It copies the ADT state once (a call for restarts, not per message). HL7C_E_ARG positions: 0 s, 1 out. */
HL7C_API hl7c_status hl7c_session_adt_position(const hl7c_session* s, hl7c_adt_position* out);
/* The same six on a site extractor (hl7c_parse_plan_extractor_open), as hl7c_parse_plan_extractor_reset_adt_state: HL7C_E_ARG
 * position 0 for NULL e or a plan extractor; hl7c_parse_plan_extractor_store_outputs reports store errors as hl7c_session_add. */
HL7C_API hl7c_status hl7c_parse_plan_extractor_attach_adt_store(hl7c_parse_plan_extractor* e, const hl7c_adt_store* store,
                                                                const char* feed, int64_t feed_len, int32_t role,
                                                                uint64_t checkpoint_every);
HL7C_API hl7c_status hl7c_parse_plan_extractor_set_adt_closed_window(hl7c_parse_plan_extractor* e, int64_t window_ns);
HL7C_API hl7c_status hl7c_parse_plan_extractor_set_adt_max_groups(hl7c_parse_plan_extractor* e, int64_t max_groups);   /* ISS-552 */
HL7C_API hl7c_status hl7c_parse_plan_extractor_adt_save(hl7c_parse_plan_extractor* e);
HL7C_API hl7c_status hl7c_parse_plan_extractor_adt_load(hl7c_parse_plan_extractor* e, int32_t* loaded);
HL7C_API hl7c_status hl7c_parse_plan_extractor_adt_position(const hl7c_parse_plan_extractor* e, hl7c_adt_position* out);

/* ---- Message (ABI 8; REQ-077, ISS-432) ----
 * A parsed index over the CALLER'S buffer: keep buf alive and unchanged until the next parse on this handle or its free; every
 * hl7c_span returned points into buf (elem_size 1). Absent (segment/field/part out of range): ptr NULL, len 0; present but
 * empty: ptr non-NULL, len 0. One thread parses at a time; const calls may run concurrently while no parse runs. A handle
 * reuses its index capacity across parses (no allocation in steady state). Argument positions are 0-based ordinals. */
typedef struct hl7c_message hl7c_message;
#define HL7C_MESSAGE_NO_ESCAPE_SCAN 1   /* parse flag: skip the escape and repetition scans (has_rep then true everywhere) */
HL7C_API hl7c_status hl7c_message_create(hl7c_message** out);   /* HL7C_E_INTERNAL on a CPU without the build's ISA (ISS-406) */
HL7C_API void hl7c_message_free(hl7c_message* m);                /* NULL is a no-op */
/* BOM / single MLLP frame stripped as parse(); HL7C_E_PARSE, position = byte offset (code: hl7c_message_error); unknown flag
 * bits: HL7C_E_ARG position 3; NULL buf: HL7C_E_ARG position 1; len < 0: HL7C_E_ARG position 2. A failed parse leaves the handle
 * empty (count 0). */
HL7C_API hl7c_status hl7c_message_parse(hl7c_message* m, const char* buf, int64_t len, int32_t flags);
HL7C_API int32_t hl7c_message_error(const hl7c_message* m);          /* Err of the last parse (0 ok; HL7C_ENUM_PARSE_ERROR); 0 for NULL */
HL7C_API int64_t hl7c_message_segment_count(const hl7c_message* m);  /* 0 for NULL / failed / never parsed */
HL7C_API hl7c_status hl7c_message_body(const hl7c_message* m, hl7c_span* out);   /* buf after BOM/MLLP removal; absent when empty */
/* seg out of range (incl. negative): absent, HL7C_OK. */
HL7C_API hl7c_status hl7c_message_segment_name(const hl7c_message* m, int64_t seg, hl7c_span* out);
/* name: 1..4 bytes, NUL-terminated (else HL7C_E_ARG position 1); from < 0: HL7C_E_RANGE, position = from; *index = -1 when none. */
HL7C_API hl7c_status hl7c_message_find_segment(const hl7c_message* m, const char* name, int64_t from, int64_t* index);
HL7C_API int32_t hl7c_message_field_count(const hl7c_message* m, int64_t seg);   /* HL7 numbering (MSH counts MSH-1); 0 out of range */
/* 1-based HL7 positions; 0 = whole at that level: field 0 = the whole segment (absent when rep, comp or sub is nonzero), rep 0 =
 * the whole field (all repetitions), comp 0 = the whole repetition, sub 0 = the whole component; a 0 level is not split, so the
 * next level splits the unsplit text. MSH-1 and MSH-2 are never split (rep/comp/sub <= 1: the field, > 1: absent). seg out of
 * range (incl. -1 from find_segment): absent, HL7C_OK. Negative field/rep/comp/sub: HL7C_E_RANGE, position = the value. Raw
 * text: no unescaping. With rep 0 the components cross repetitions: on `a^b~c^d`, comp 2 = `b~c` (rep 1, comp 2 = `b`); a profile
 * or binding source `SEG-N.2` means component 2 of the first repetition (`b`). */
HL7C_API hl7c_status hl7c_message_get(const hl7c_message* m, int64_t seg, int32_t field, int32_t rep, int32_t comp, int32_t sub,
                                      hl7c_span* out);

/* ---- Validation (ABI 8; REQ-076, DES-058) ----
 * A validator holds the built-in field-rule table; immutable, shared by any number of threads. It checks a parsed message
 * (hl7c_message_*): the parse stays outside the validation call. */
typedef struct hl7c_validator hl7c_validator;
typedef struct hl7c_validate_issue {   /* = hl7core::ValidationIssue (12 bytes) */
  uint32_t segment;   /* segment index */
  uint32_t offset;    /* byte offset into hl7c_message_body */
  uint16_t field;     /* HL7 field number (0: the segment) */
  uint8_t code;       /* HL7C_ENUM_VALIDATE */
  uint8_t reserved;
} hl7c_validate_issue;
#define HL7C_VALIDATE_ERROR 0
#define HL7C_VALIDATE_WARNING 1
HL7C_API hl7c_status hl7c_validate_create(hl7c_validator** out);   /* HL7C_E_INTERNAL on a CPU without the build's ISA (ISS-406) */
HL7C_API void hl7c_validate_free(hl7c_validator* v);                /* NULL is a no-op */
HL7C_API int32_t hl7c_validate_severity(int32_t code);              /* HL7C_VALIDATE_ERROR / _WARNING, -1 unknown */
/* counts[0..ncounts): issues per code (extra slots 0; codes >= ncounts not reported; counts NULL with ncounts 0 ok, else NULL:
 * HL7C_E_ARG position 2; ncounts < 0: HL7C_E_ARG position 3). Up to cap issues in message order into issues (NULL with cap 0 =
 * counts only; cap < 0 or NULL with cap > 0: HL7C_E_ARG position 4); *kept = issues written (kept may be NULL); truncated when
 * the sum of counts > *kept. m NULL or not successfully parsed: HL7C_E_ARG position 1. Never allocates. */
HL7C_API hl7c_status hl7c_validate_message(const hl7c_validator* v, const hl7c_message* m, uint64_t* counts, int32_t ncounts,
                                           hl7c_validate_issue* issues, int64_t cap, int64_t* kept);

/* ---- Time formatting (ABI 10; frugal: ISS-556; hl7core/parse/parsers/time_format.hpp) ----
 * Epoch ns (the timestamp_ns columns; INT64_MIN = null) to text with the zone rules parsing uses: the site's named zone (the tzdb
 * spans TimeParser reads), its fixed offset, or UTC.
 *   HL7C_TIME_ISO: YYYY-MM-DDTHH:MM:SS[.f] then Z (the UTC zone, a site with no zone, a fixed offset of 0) or +hh:mm
 *   HL7C_TIME_HL7: YYYYMMDDHHMMSS[.f]+hhmm
 * The fraction drops its trailing zeros (none when 0); the offset printed is floor(offset seconds / 60). */
#define HL7C_TIME_ISO 0
#define HL7C_TIME_HL7 1
#define HL7C_TIME_ZONE_SITE 0      /* the site's zone (site NULL: UTC) */
#define HL7C_TIME_ZONE_UTC 1
#define HL7C_TIME_TEXT_MAX 40      /* bytes one value takes at most: cap = n * HL7C_TIME_TEXT_MAX always suffices */
/* Value i's text is buf[offsets[i], offsets[i + 1]) (offsets: n + 1 entries, offsets[0] = 0, not NUL-terminated); a null value
 * gives an empty text (any other value's text is never empty). HL7C_E_ARG positions: 1 ns (NULL with n > 0), 2 n (< 0), 3 style,
 * 4 zone, 5 buf (NULL with cap > 0), 6 cap (< 0), 7 offsets. HL7C_E_RANGE, position = the first value whose text does not fit in
 * cap (offsets[0..position] and the texts before it are written). site may be shared by threads. */
HL7C_API hl7c_status hl7c_format_time(const hl7c_site* site, const int64_t* ns, int64_t n, int32_t style, int32_t zone, char* buf,
                                      int64_t cap, int64_t* offsets);

/* The parse-only scan calls (hl7c_scan_*) moved to the benchmark component hl7core_bench_c (ISS-184,
 * eval/benches/c/include/hl7core/eval/benches/c/scan_c.h); they are not part of this ABI. */

#ifdef __cplusplus
}
#endif

#endif
