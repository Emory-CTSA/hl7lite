/* Plain-C canonical JSON-lines writer (DES-012) over hl7core_c.h only, header-only for the C test clients.
 * Same rules as hl7core/canonical.hpp and eval/tests/support/python/hl7core_testing/canonical.py; the same code as c_abi_test.c's writer,
 * factored out for eval/tests/core/c/conformance_client.c (R26). */
#ifndef HL7CORE_TESTS_CANON_WRITER_H
#define HL7CORE_TESTS_CANON_WRITER_H

#include <inttypes.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "hl7core/cabi/hl7core_c.h"

static void cw_die(const char* what, hl7c_status s) {
  fprintf(stderr, "canon_writer: %s: code %d position %" PRId64 "\n", what, (int)s.code, s.position);
  exit(2);
}
#define CW_CHECK(call) do { hl7c_status s_ = (call); if (s_.code) cw_die(#call, s_); } while (0)

typedef struct { char* p; size_t n, cap; } cw_buf;

static void cw_put(cw_buf* b, const char* s, size_t n) {
  if (b->n + n > b->cap) {
    b->cap = (b->n + n) * 2 + 64;
    b->p = realloc(b->p, b->cap);
    if (!b->p) { fputs("canon_writer: out of memory\n", stderr); exit(2); }
  }
  memcpy(b->p + b->n, s, n);
  b->n += n;
}
static void cw_puts(cw_buf* b, const char* s) { cw_put(b, s, strlen(s)); }
static void cw_putc(cw_buf* b, char c) { cw_put(b, &c, 1); }
static void cw_put_i64(cw_buf* b, int64_t v) { char t[32]; int n = snprintf(t, sizeof t, "%" PRId64, v); cw_put(b, t, (size_t)n); }

static const char CW_HEX[] = "0123456789abcdef";
static void cw_put_hex(cw_buf* b, uint64_t v, int digits) {
  for (int s = (digits - 1) * 4; s >= 0; s -= 4) cw_putc(b, CW_HEX[(v >> s) & 0xF]);
}
static void cw_put_uesc(cw_buf* b, uint32_t u) { cw_puts(b, "\\u"); cw_put_hex(b, u, 4); }

typedef struct { hl7c_column_desc d; hl7c_span data, offs; } cw_col;

static void cw_load_col(const hl7c_batch* bt, int32_t col, int32_t child, cw_col* c) {
  CW_CHECK(hl7c_column_info(bt, col, child, &c->d));
  CW_CHECK(hl7c_column_data(bt, col, child, &c->data));
  CW_CHECK(hl7c_column_offsets(bt, col, child, &c->offs));
}

static void cw_write_str(cw_buf* b, const uint8_t* p, const uint8_t* end) {
  cw_putc(b, '"');
  while (p < end) {
    uint32_t cp = *p; int n = 1;
    if (cp >= 0xF0) { n = 4; cp &= 0x07; } else if (cp >= 0xE0) { n = 3; cp &= 0x0F; } else if (cp >= 0xC0) { n = 2; cp &= 0x1F; }
    for (int i = 1; i < n; ++i) cp = (cp << 6) | (p[i] & 0x3F);
    p += n;
    if (cp == '"' || cp == '\\') { cw_putc(b, '\\'); cw_putc(b, (char)cp); }
    else if (cp >= 0x20 && cp <= 0x7e) cw_putc(b, (char)cp);
    else if (cp < 0x10000) cw_put_uesc(b, cp);
    else { cp -= 0x10000; cw_put_uesc(b, 0xD800 + (cp >> 10)); cw_put_uesc(b, 0xDC00 + (cp & 0x3FF)); }
  }
  cw_putc(b, '"');
}

static void cw_write_scalar(cw_buf* b, const cw_col* c, int64_t i) {
  const unsigned char* base = (const unsigned char*)c->data.ptr;
  switch (c->d.type) {
    case HL7C_T_BOOL: cw_puts(b, base[i] ? "true" : "false"); break;
    case HL7C_T_INT8: { int8_t v; memcpy(&v, base + i, 1); cw_put_i64(b, v); break; }
    case HL7C_T_INT16: { int16_t v; memcpy(&v, base + i * 2, 2); cw_put_i64(b, v); break; }
    case HL7C_T_UINT8: cw_put_i64(b, base[i]); break;
    case HL7C_T_UINT16: { uint16_t v; memcpy(&v, base + i * 2, 2); cw_put_i64(b, v); break; }
    case HL7C_T_INT32: { int32_t v; memcpy(&v, base + i * 4, 4); cw_put_i64(b, v); break; }
    case HL7C_T_UINT32: { uint32_t v; memcpy(&v, base + i * 4, 4); cw_put_i64(b, v); break; }
    case HL7C_T_INT64: case HL7C_T_TIMESTAMP_NS: { int64_t v; memcpy(&v, base + i * 8, 8); cw_put_i64(b, v); break; }
    case HL7C_T_FLOAT32: case HL7C_T_FLOAT64: {
      double d;
      if (c->d.type == HL7C_T_FLOAT32) { float f; memcpy(&f, base + i * 4, 4); d = (double)f; }
      else memcpy(&d, base + i * 8, 8);
      uint64_t bits;
      if (d != d) bits = UINT64_C(0x7ff8000000000000); else memcpy(&bits, &d, 8);
      cw_putc(b, '"'); cw_put_hex(b, bits, 16); cw_putc(b, '"');
      break;
    }
    default: {  /* string, bytes */
      const int64_t* off = (const int64_t*)c->offs.ptr;
      const uint8_t* s = base + off[i];
      const uint8_t* e = base + off[i + 1];
      if (c->d.type == HL7C_T_STRING) cw_write_str(b, s, e);
      else { cw_putc(b, '"'); for (; s < e; ++s) { cw_putc(b, CW_HEX[*s >> 4]); cw_putc(b, CW_HEX[*s & 0xF]); } cw_putc(b, '"'); }
    }
  }
}

/* Appends the canonical text of every row of bt. */
static void cw_write_batch(cw_buf* out, const hl7c_batch* bt) {
  const int64_t rows = hl7c_batch_row_count(bt);
  const int32_t ncols = hl7c_batch_column_count(bt);
  for (int64_t r = 0; r < rows; ++r) {
    cw_putc(out, '{');
    for (int32_t ci = 0; ci < ncols; ++ci) {
      cw_col c; hl7c_span val;
      cw_load_col(bt, ci, -1, &c);
      CW_CHECK(hl7c_column_validity(bt, ci, &val));
      if (ci) cw_putc(out, ',');
      cw_putc(out, '"'); cw_puts(out, c.d.name); cw_puts(out, "\":");
      if (c.d.nullable && !((((const uint8_t*)val.ptr)[r / 8] >> (r % 8)) & 1)) {
        cw_puts(out, "null");
      } else if (c.d.type == HL7C_T_LIST || c.d.type == HL7C_T_EXTRAS) {
        const int64_t* off = (const int64_t*)c.offs.ptr;
        cw_col kids[8];
        for (int32_t k = 0; k < c.d.child_count && k < 8; ++k) cw_load_col(bt, ci, k, &kids[k]);
        cw_putc(out, '[');
        for (int64_t i = off[r]; i < off[r + 1]; ++i) {
          if (i != off[r]) cw_putc(out, ',');
          if (c.d.type == HL7C_T_LIST) {
            cw_write_scalar(out, &kids[0], i);
          } else {
            cw_putc(out, '{');
            for (int32_t k = 0; k < c.d.child_count && k < 8; ++k) {
              if (k) cw_putc(out, ',');
              cw_putc(out, '"'); cw_puts(out, kids[k].d.name); cw_puts(out, "\":");
              cw_write_scalar(out, &kids[k], i);
            }
            cw_putc(out, '}');
          }
        }
        cw_putc(out, ']');
      } else {
        cw_write_scalar(out, &c, r);
      }
    }
    cw_puts(out, "}\n");
  }
}

static uint64_t cw_fnv1a64(const char* p, size_t n) {
  uint64_t h = UINT64_C(0xcbf29ce484222325);
  for (size_t i = 0; i < n; ++i) { h ^= (unsigned char)p[i]; h *= UINT64_C(0x100000001b3); }
  return h;
}

#endif
