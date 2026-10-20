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

#define HL7C_ABI_VERSION 1

typedef enum hl7c_code {
  HL7C_OK = 0,
  HL7C_E_ARG = 1,      /* null pointer; position = argument ordinal */
  HL7C_E_RANGE = 2,    /* kind, column or child out of range; position = that index */
  HL7C_E_NOMEM = 3,
  HL7C_E_INTERNAL = 4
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

#ifdef __cplusplus
}
#endif

#endif
