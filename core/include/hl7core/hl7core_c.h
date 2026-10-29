/* hl7core plain-C ABI (DES-013, REQ-027). Struct-of-arrays access to record batches.
 *
 * Ownership: a batch owns all of its memory until hl7c_batch_free; every pointer in an hl7c_span stays
 * valid until then and nothing is transferred to the caller. Data is host byte order.
 * Errors: functions that can fail return an hl7c_status {code, position}. position is the offending
 * argument ordinal, kind, column or child index (or -1); it is never text taken from input.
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

#include "hl7core_schema.h"

#ifdef __cplusplus
extern "C" {
#endif

#if defined(_WIN32)
#define HL7C_API
#else
#define HL7C_API __attribute__((visibility("default")))
#endif

#define HL7C_ABI_VERSION 5   /* 2: plan extractor (hl7c_extractor_*), hl7c_batch_create_columns; 3: item kinds, dictionary options;
                                4: legacy rows (hl7c_rows_*, hl7c_extract_message);
                                5: bed-centric sessions (hl7c_profile_*, hl7c_session_*, hl7c_split_buffer; ISS-132);
                                   additive: message_unrouted/message_error take slots, patient_to_bed counters (ISS-145/146) */

typedef enum hl7c_code {
  HL7C_OK = 0,
  HL7C_E_ARG = 1,      /* null pointer; position = argument ordinal */
  HL7C_E_RANGE = 2,    /* kind, column or child out of range; position = that index */
  HL7C_E_NOMEM = 3,
  HL7C_E_INTERNAL = 4,
  HL7C_E_PROFILE = 5,  /* profile JSON rejected; position = -1 */
  HL7C_E_PARSE = 6,    /* message rejected by parse(); position = byte offset */
  HL7C_E_BINDING = 7   /* extractor bindings do not cover the batch columns; position = the column */
} hl7c_code;

typedef struct hl7c_status {
  int32_t code;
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
HL7C_API int32_t hl7c_kind_count(void);
HL7C_API const char* hl7c_kind_name(int32_t kind); /* NULL if out of range */

HL7C_API hl7c_status hl7c_batch_create(int32_t kind, hl7c_batch** out); /* empty batch */
HL7C_API hl7c_status hl7c_fixture_batch(int32_t kind, uint64_t seed, hl7c_batch** out);
HL7C_API void hl7c_batch_free(hl7c_batch* b); /* NULL is a no-op */

HL7C_API int64_t hl7c_batch_rows(const hl7c_batch* b);
HL7C_API int32_t hl7c_batch_column_count(const hl7c_batch* b);
HL7C_API hl7c_status hl7c_column_info(const hl7c_batch* b, int32_t col, int32_t child, hl7c_column_desc* out);
HL7C_API hl7c_status hl7c_column_validity(const hl7c_batch* b, int32_t col, hl7c_span* out);
HL7C_API hl7c_status hl7c_column_data(const hl7c_batch* b, int32_t col, int32_t child, hl7c_span* out);
HL7C_API hl7c_status hl7c_column_offsets(const hl7c_batch* b, int32_t col, int32_t child, hl7c_span* out);

/* ---- Plan extractor (REQ-067, DES-041; docs/EXTRACT_WIRING.md) ----
 * A custom batch is a column table (hl7c_column_spec); the last-bound extras column has type HL7C_T_EXTRAS.
 * An extractor owns its profile (time zone), a message buffer and a cumulative report. Bind (segment, field)
 * to `ncols` consecutive columns of the batch, bind the extras column, then store messages. Every column of
 * the batch must be covered by exactly one binding or be the extras column (checked at store time:
 * HL7C_E_BINDING, position = the first uncovered column). store_* appends the row(s) and ends them. */
typedef struct hl7c_extractor hl7c_extractor;

typedef struct hl7c_column_spec {
  const char* name;     /* copied */
  int32_t type;         /* hl7c_type */
  int32_t elem_type;    /* element type for HL7C_T_LIST, else equal to type */
  int32_t nullable;
} hl7c_column_spec;

typedef struct hl7c_report {   /* cumulative since create / hl7c_extractor_reset_report */
  int64_t records;             /* messages stored */
  int64_t rows;                /* rows appended */
  int64_t typed;               /* plan entries stored in typed columns */
  int64_t extras;              /* extras appended */
  int64_t rounded, too_wide, bad, undecoded, escaped_names;
  int32_t error;               /* too_wide > 0 */
  int64_t first_too_wide_index;   /* batch row of the first message with a too_wide value, -1 none */
  int64_t first_too_wide_pos;     /* byte offset of its field in that message */
} hl7c_report;

HL7C_API hl7c_status hl7c_batch_create_columns(const hl7c_column_spec* cols, int32_t n, hl7c_batch** out);

/* profile_json NULL: UTC. len < 0: NUL-terminated. */
HL7C_API hl7c_status hl7c_extractor_create(const char* profile_json, int64_t len, hl7c_extractor** out);
HL7C_API void hl7c_extractor_free(hl7c_extractor* e); /* NULL is a no-op */
/* segment: 1..4 ASCII characters (e.g. "OBX"); field: 1-based HL7 field number; plan entries take column groups in order. */
HL7C_API hl7c_status hl7c_extractor_bind(hl7c_extractor* e, const char* segment, int32_t field, int32_t col, int32_t ncols);
/* Item kinds (ISS-108, = PlanExtractor::StoreBinding::Kind). PARTITION_KEY: ncols 4 = code groups for MSH-9.1 (0076), MSH-9.2 (0003);
 * DICT_*: ncols 1, a nullable uint16 column = dictionary index of the whole field text (0 absent, 1 full -> text, 2+ position). */
#define HL7C_ITEM_DICT_OBX3 1
#define HL7C_ITEM_DICT_OBX6 2
#define HL7C_ITEM_DICT_MSH3 3
#define HL7C_ITEM_DICT_MSH4 4
#define HL7C_ITEM_PARTITION_KEY 5
HL7C_API hl7c_status hl7c_extractor_bind_kind(hl7c_extractor* e, int32_t kind, int32_t col, int32_t ncols);
/* Dictionary options, OFF by default: bit 0 OBX-3, 1 OBX-6, 2 MSH-3, 3 MSH-4. Dictionaries persist across messages until cleared. */
HL7C_API hl7c_status hl7c_extractor_set_dictionaries(hl7c_extractor* e, int32_t flags);
HL7C_API void hl7c_extractor_clear_dictionaries(hl7c_extractor* e);
/* Text of dictionary entry `index` of a HL7C_ITEM_DICT_* kind; *text valid until the next store or clear; out of range -> *len 0. */
HL7C_API hl7c_status hl7c_extractor_dictionary_text(hl7c_extractor* e, int32_t kind, uint32_t index, const char** text, int64_t* len);
HL7C_API hl7c_status hl7c_extractor_set_extras(hl7c_extractor* e, int32_t col);
/* One row per message. */
HL7C_API hl7c_status hl7c_extractor_store_message(hl7c_extractor* e, hl7c_batch* b, const char* msg, int64_t len);
/* One row per occurrence of row_segment (OBX); a message without it gives one row. */
HL7C_API hl7c_status hl7c_extractor_store_rows(hl7c_extractor* e, hl7c_batch* b, const char* msg, int64_t len, const char* row_segment);
HL7C_API hl7c_status hl7c_extractor_report(const hl7c_extractor* e, hl7c_report* out);
HL7C_API void hl7c_extractor_reset_report(hl7c_extractor* e);

/* ---- Legacy rows (ABI 4; ISS-107, REQ-068; hl7core/legacy_rows.hpp) ----
 * The rows of the pure-Python hl7lite extractor (to_row_dicts), one batch per kind (adt, vitals, alarm, waveform), with
 * the profile's recipes, dispatch and zone. Site content (signal types, channel types, ...) is set with hl7c_rows_option.
 * hl7c_extract_message appends a message's rows to batches[kind]; *error != 0 means the legacy code raised (or the case
 * is outside the parity claim) and no row was stored. */
typedef struct hl7c_rows hl7c_rows;
#define HL7C_ROWS_KIND_COUNT 4
#define HL7C_ROWS_PAT 4                         /* batch index of the pat_infos entries (get_pid_loc_mapping) */
#define HL7C_ROWS_BATCH_COUNT 5
#define HL7C_ROWS_OPT_SIGNAL_TYPE 1             /* key: an allowed OBR-4.2 value */
#define HL7C_ROWS_OPT_CHANNEL_TYPE 2            /* key: channel name, value: channel_type */
#define HL7C_ROWS_OPT_ORU_DEFAULT_TYPE 3        /* key: channel_type of an unmapped vitals/alarm channel */
#define HL7C_ROWS_OPT_WAVEFORM_DEFAULT_TYPE 4   /* key: channel_type of an unmapped waveform channel */
#define HL7C_ROWS_OPT_SAMPLE_PERIOD_MARKER 5    /* key: substring of the sample-period OBX name ("" = none) */
#define HL7C_ROWS_OPT_WAVEFORM_VALUE_TYPE 6     /* key: OBX-2 of the waveform sample OBX */
HL7C_API hl7c_status hl7c_rows_create(const char* profile_json, int64_t len, hl7c_rows** out); /* len < 0: NUL-terminated */
HL7C_API void hl7c_rows_free(hl7c_rows* r); /* NULL is a no-op */
HL7C_API hl7c_status hl7c_rows_option(hl7c_rows* r, int32_t option, const char* key, const char* value);
HL7C_API const char* hl7c_rows_kind_name(int32_t kind);  /* NULL if out of range */
HL7C_API const char* hl7c_rows_error_name(int32_t error); /* NULL if out of range */
/* empty batch in the layout of a kind, or of the pat_infos entries (HL7C_ROWS_PAT) */
HL7C_API hl7c_status hl7c_rows_batch_create(int32_t kind, hl7c_batch** out);
/* batches: HL7C_ROWS_BATCH_COUNT batches from hl7c_rows_batch_create, index = kind, then HL7C_ROWS_PAT (may be NULL: no
 * pat_infos); HL7C_E_BINDING, position = index, for a batch of another layout. kind: -1 or the dispatched kind; error: 0
 * or a reason; rows: rows appended to batches[kind] (pat_infos: 1 entry, 2 for vitals). */
HL7C_API hl7c_status hl7c_extract_message(hl7c_rows* r, hl7c_batch* const* batches, const char* msg, int64_t len,
                                          int32_t* kind, int32_t* error, int64_t* rows);

/* ---- Bed-centric sessions (ABI 5; ISS-132, REQ-068; hl7core/bed_rows.hpp, docs/HL7CORE_PY.md) ----
 * A profile handle is immutable and may be shared by any number of sessions and threads; a session holds its own reference,
 * so the profile may be freed first. A session (message buffer, recipe resolver, DST fold stream, batches, report) is used
 * by one thread at a time. Kinds come from the profile `dispatch` + `kinds` blocks, by name; no site literal here.
 * Outputs of hl7c_session_take: the bed kinds (generated kinds bed_numeric_sample, bed_alarm, bed_waveform_segment; the
 * association bed_to_observation), then patient_adt_event, then patient_to_bed, then (ISS-146) message_unrouted and
 * message_error. Nothing is merged or joined.
 * Timestamps are int64 UTC epoch ns; a null value has its validity bit clear (its data slot is 0, not a sentinel). */
typedef struct hl7c_profile hl7c_profile;
typedef struct hl7c_session hl7c_session;

typedef struct hl7c_profile_error {
  int32_t code;        /* ProfileErr value (0 ok) */
  const char* name;    /* its name, static text ("ok", "missing_key", ...) */
  int64_t offset;      /* json_syntax only: byte offset */
  char path[256];      /* JSON pointer of the offending node ("/kinds"), NUL-terminated, truncated to fit */
} hl7c_profile_error;

#define HL7C_FAMILY_BED 0
#define HL7C_FAMILY_ADT 1
#define HL7C_FAMILY_PATIENT 2   /* reserved: counted delayed_kind, no rows */

typedef struct hl7c_kind_info {
  const char* name;     /* profile kind name; valid for the life of the profile handle */
  const char* output;   /* `kinds.<k>.output` (numeric_sample, alarm, waveform_segment, adt_event, lab_result) */
  int32_t family;       /* HL7C_FAMILY_* */
  int32_t schema_kind;  /* the generated hl7c_kind of its batches, or -1 (patient family) */
} hl7c_kind_info;

/* Loads and validates a profile JSON (len < 0: NUL-terminated); a profile without a `kinds` block is rejected
 * (missing_key at /kinds). HL7C_E_PROFILE with *error filled (error may be NULL). */
HL7C_API hl7c_status hl7c_profile_load(const char* json, int64_t len, hl7c_profile** out, hl7c_profile_error* error);
HL7C_API void hl7c_profile_free(hl7c_profile* p); /* NULL is a no-op */
HL7C_API const char* hl7c_profile_name(const hl7c_profile* p);  /* "" for NULL */
HL7C_API const char* hl7c_profile_zone(const hl7c_profile* p);  /* IANA zone, "" for none or a fixed offset */
HL7C_API int32_t hl7c_profile_kind_count(const hl7c_profile* p);
HL7C_API hl7c_status hl7c_profile_kind(const hl7c_profile* p, int32_t i, hl7c_kind_info* out);

#define HL7C_SESSION_NO_PATIENT_TO_BED 1  /* flags: no patient_to_bed observations */
#define HL7C_SESSION_NO_ADT 2             /* flags: no patient_adt_event rows */
/* kinds: nkinds bed kind names to emit (NULL / 0: every bed kind of the profile); HL7C_E_RANGE, position = the index of a
 * name that is not a bed kind of the profile. */
HL7C_API hl7c_status hl7c_session_create(const hl7c_profile* p, const char* const* kinds, int32_t nkinds, int32_t flags,
                                         hl7c_session** out);
HL7C_API void hl7c_session_free(hl7c_session* s); /* NULL is a no-op */
HL7C_API int32_t hl7c_session_bed_count(const hl7c_session* s);              /* bed kinds emitted, profile order */
HL7C_API const char* hl7c_session_bed_kind(const hl7c_session* s, int32_t i); /* its profile kind name, NULL out of range */

/* Bed error codes (BedErr): 0 ok, 1..3 rejects (nothing stored, the fold stream unchanged), the rest counted only. */
#define HL7C_BED_OK 0
#define HL7C_BED_UTF8 1
#define HL7C_BED_PARSE 2
#define HL7C_BED_MULTIPLE_MSH 3
#define HL7C_BED_MISSING_PID 11 /* ADT message without PID: a reject, like 1..3 (ABI 5 additive) */
HL7C_API int32_t hl7c_bed_error_count(void);
HL7C_API const char* hl7c_bed_error_name(int32_t error); /* NULL if out of range */

typedef struct hl7c_outcome {
  const char* kind;        /* the message's kind name (not NUL-terminated); valid until the next add on the session */
  int64_t kind_len;
  const char* control_id;  /* MSH-10, same lifetime */
  int64_t control_id_len;
  int32_t error;           /* HL7C_BED_OK or a reject code */
  int64_t rows;            /* bed and adt_event rows stored (patient_to_bed observations not included) */
} hl7c_outcome;

/* source_offset: the message's byte offset in its source (column source_offset). out may be NULL. */
HL7C_API hl7c_status hl7c_session_add(hl7c_session* s, const char* msg, int64_t len, int64_t source_offset, hl7c_outcome* out);

#define HL7C_SPLIT_AUTO 0   /* MLLP when the buffer holds a 0x0B start block, else MSH */
#define HL7C_SPLIT_BLANK 1  /* records between runs of two or more line terminators (corpus.hpp RecordSplitter) */
#define HL7C_SPLIT_MLLP 2   /* frames 0x0B ... 0x1C [0x0D]; bytes outside frames are ignored */
#define HL7C_SPLIT_MSH 3    /* a new message at every "MSH" that starts the buffer or a line; CR/LF trimmed at both ends */
/* Message spans of a whole-file buffer: up to cap (offset, length) pairs into offsets/lengths (either may be NULL with
 * cap 0 to count); *n = the number of messages (may exceed cap). Empty pieces are dropped. */
HL7C_API hl7c_status hl7c_split_buffer(const char* buf, int64_t len, int32_t split, int64_t* offsets, int64_t* lengths,
                                       int64_t cap, int64_t* n);
/* Splits buf and adds every message with its offset; *messages = messages added (may be NULL). */
HL7C_API hl7c_status hl7c_session_add_buffer(hl7c_session* s, const char* buf, int64_t len, int32_t split, int64_t* messages);
/* Starts a new DST fold-resolution stream (a new file); a session starts with none. */
HL7C_API void hl7c_session_reset_stream(hl7c_session* s);
/* Moves the batches out: out[i] for i < bed_count = the batch of hl7c_session_bed_kind(i), out[bed_count] = patient_adt_event,
 * out[bed_count + 1] = patient_to_bed; n must be bed_count + 2 or (ABI 5 additive, ISS-146) bed_count + 4: then also
 * out[bed_count + 2] = message_unrouted and out[bed_count + 3] = message_error (with bed_count + 2 those two are discarded),
 * else HL7C_E_RANGE. Each is a new batch the caller frees; the session starts new, empty ones. */
#define HL7C_SESSION_TAKE_MESSAGES 2  /* the extra batches: n = bed_count + 2 + HL7C_SESSION_TAKE_MESSAGES */
#define HL7C_BED_UNKNOWN_KIND 5       /* counted (and a message_unrouted row); ABI 5 additive */
HL7C_API hl7c_status hl7c_session_take(hl7c_session* s, hl7c_batch** out, int32_t n);

/* Cumulative counters until hl7c_session_reset_report (docs/HL7CORE_PY.md section 2, Report). */
typedef struct hl7c_session_report {
  int64_t messages;                              /* add calls */
  int64_t rounded, too_wide, bad, empty;         /* numbers: float32 rounding, too wide, not numeric, empty OBX-5 (null) */
  int64_t p2b_obs, p2b_null_pid, p2b_null_time;  /* patient_to_bed: observations, of them null patient_id / null time_ns */
} hl7c_session_report;
#define HL7C_COUNTERS_ROWS 0    /* rows stored by profile kind name */
#define HL7C_COUNTERS_ERRORS 1  /* by bed error name (rejects and counted problems) */
#define HL7C_COUNTERS_TIME 2    /* by time error name, plus gap_shifted, fold_second */
/* patient_to_bed (ABI 5 additive, ISS-145): obs, null_pid (0 since ISS-145), null_time, dropped_no_pid (an observation
 * without a patient id from its own source: not stored), pid_conflict (PID-3 and OBX mrn both non-empty and different) */
#define HL7C_COUNTERS_PATIENT_TO_BED 3
HL7C_API hl7c_status hl7c_session_get_report(const hl7c_session* s, hl7c_session_report* out);
HL7C_API int32_t hl7c_session_counter_count(const hl7c_session* s, int32_t group); /* 0 for NULL or a bad group */
/* Named counter i of a group, sorted by name; *name valid until the next add or reset_report. */
HL7C_API hl7c_status hl7c_session_counter(const hl7c_session* s, int32_t group, int32_t i, const char** name, int64_t* value);
HL7C_API void hl7c_session_reset_report(hl7c_session* s);

/* ---- Scan (ABI 5 additive, ISS-157): parse only, no rows, no session. Each message is parsed into one reused Message and
 * walked; counts are aggregated over the call (no per-message result). A message that does not parse is counted in errors
 * and in nothing else. */
#define HL7C_SCAN_TOKENIZE 0 /* segments, OBX segments, values = 1 + the '~' and '^' bytes of each non-empty OBX-5 */
#define HL7C_SCAN_EXTRACT 1  /* also: OBX-5 numbers decoded (OBX-2 NM or NA, float32), the repetition sizes of other OBX-5, the
                              * field sizes of PID, PV1 and OBR, all summed into sink */
typedef struct hl7c_scan_counts {
  int64_t messages;  /* messages scanned */
  int64_t errors;    /* of them, not parsed */
  int64_t segments, obx, values;
  int64_t numbers;   /* extract: OBX-5 numbers decoded (parsed tokens) */
  double sink;       /* extract: sum of the decoded numbers and of the sizes above; 0 for tokenize */
} hl7c_scan_counts;
/* n messages msgs[i] of lens[i] bytes; *out is overwritten. */
HL7C_API hl7c_status hl7c_scan_messages(const char* const* msgs, const int64_t* lens, int64_t n, int32_t mode,
                                        hl7c_scan_counts* out);
/* A whole-file buffer split as hl7c_split_buffer, then scanned as hl7c_scan_messages. */
HL7C_API hl7c_status hl7c_scan_buffer(const char* buf, int64_t len, int32_t split, int32_t mode, hl7c_scan_counts* out);

#ifdef __cplusplus
}
#endif

#endif
