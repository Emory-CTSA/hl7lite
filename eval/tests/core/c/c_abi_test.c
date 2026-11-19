/* Plain C11 consumer of hl7core_c.h (no C++ headers). Obtains a fixture batch ONLY through the C ABI,
 * writes its own canonical JSON-lines (DES-012) to a file and prints "<kind> <seed> <digest>".
 * usage: c_abi_test KIND SEED OUTFILE
 */
#include <inttypes.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "hl7core/cabi/hl7core_c.h"
#include "hl7core/testing/fixtures_c.h"

static void die(const char* what, hl7c_status s) {
  fprintf(stderr, "c_abi_test: %s: code %d position %" PRId64 "\n", what, (int)s.code, s.position);
  exit(2);
}
#define CHECK(call) do { hl7c_status s_ = (call); if (s_.code) die(#call, s_); } while (0)

typedef struct { char* p; size_t n, cap; } buf_t;

static void put(buf_t* b, const char* s, size_t n) {
  if (b->n + n > b->cap) {
    b->cap = (b->n + n) * 2 + 64;
    b->p = realloc(b->p, b->cap);
    if (!b->p) { fputs("c_abi_test: out of memory\n", stderr); exit(2); }
  }
  memcpy(b->p + b->n, s, n);
  b->n += n;
}
static void puts_(buf_t* b, const char* s) { put(b, s, strlen(s)); }
static void putc_(buf_t* b, char c) { put(b, &c, 1); }
static void put_i64(buf_t* b, int64_t v) { char t[32]; int n = snprintf(t, sizeof t, "%" PRId64, v); put(b, t, (size_t)n); }

static const char HEX[] = "0123456789abcdef";
static void put_hex(buf_t* b, uint64_t v, int digits) {
  for (int s = (digits - 1) * 4; s >= 0; s -= 4) putc_(b, HEX[(v >> s) & 0xF]);
}
static void put_uesc(buf_t* b, uint32_t u) { puts_(b, "\\u"); put_hex(b, u, 4); }

/* One column (top-level or child) with its buffers. */
typedef struct { hl7c_column_desc d; hl7c_span data, offs; } col_t;

static void load_col(const hl7c_batch* bt, int32_t col, int32_t child, col_t* c) {
  CHECK(hl7c_column_info(bt, col, child, &c->d));
  CHECK(hl7c_column_data(bt, col, child, &c->data));
  CHECK(hl7c_column_offsets(bt, col, child, &c->offs));
}

static void write_str(buf_t* b, const uint8_t* p, const uint8_t* end) {
  putc_(b, '"');
  while (p < end) {
    uint32_t cp = *p; int n = 1;
    if (cp >= 0xF0) { n = 4; cp &= 0x07; } else if (cp >= 0xE0) { n = 3; cp &= 0x0F; } else if (cp >= 0xC0) { n = 2; cp &= 0x1F; }
    for (int i = 1; i < n; ++i) cp = (cp << 6) | (p[i] & 0x3F);
    p += n;
    if (cp == '"' || cp == '\\') { putc_(b, '\\'); putc_(b, (char)cp); }
    else if (cp >= 0x20 && cp <= 0x7e) putc_(b, (char)cp);
    else if (cp < 0x10000) put_uesc(b, cp);
    else { cp -= 0x10000; put_uesc(b, 0xD800 + (cp >> 10)); put_uesc(b, 0xDC00 + (cp & 0x3FF)); }
  }
  putc_(b, '"');
}

static void write_scalar(buf_t* b, const col_t* c, int64_t i) {
  const unsigned char* base = (const unsigned char*)c->data.ptr;
  switch (c->d.type) {
    case HL7C_T_BOOL: puts_(b, base[i] ? "true" : "false"); break;
    case HL7C_T_INT8: { int8_t v; memcpy(&v, base + i, 1); put_i64(b, v); break; }
    case HL7C_T_INT16: { int16_t v; memcpy(&v, base + i * 2, 2); put_i64(b, v); break; }
    case HL7C_T_UINT8: put_i64(b, base[i]); break;
    case HL7C_T_UINT16: { uint16_t v; memcpy(&v, base + i * 2, 2); put_i64(b, v); break; }
    case HL7C_T_INT32: { int32_t v; memcpy(&v, base + i * 4, 4); put_i64(b, v); break; }
    case HL7C_T_UINT32: { uint32_t v; memcpy(&v, base + i * 4, 4); put_i64(b, v); break; }
    case HL7C_T_INT64: case HL7C_T_TIMESTAMP_NS: { int64_t v; memcpy(&v, base + i * 8, 8); put_i64(b, v); break; }
    case HL7C_T_FLOAT32: case HL7C_T_FLOAT64: {
      double d;
      if (c->d.type == HL7C_T_FLOAT32) { float f; memcpy(&f, base + i * 4, 4); d = (double)f; }
      else memcpy(&d, base + i * 8, 8);
      uint64_t bits;
      if (d != d) bits = UINT64_C(0x7ff8000000000000); else memcpy(&bits, &d, 8);
      putc_(b, '"'); put_hex(b, bits, 16); putc_(b, '"');
      break;
    }
    default: {  /* string, bytes */
      const int64_t* off = (const int64_t*)c->offs.ptr;
      const uint8_t* s = base + off[i];
      const uint8_t* e = base + off[i + 1];
      if (c->d.type == HL7C_T_STRING) write_str(b, s, e);
      else { putc_(b, '"'); for (; s < e; ++s) { putc_(b, HEX[*s >> 4]); putc_(b, HEX[*s & 0xF]); } putc_(b, '"'); }
    }
  }
}

static uint64_t fnv1a64(const buf_t* b) {
  uint64_t h = UINT64_C(0xcbf29ce484222325);
  for (size_t i = 0; i < b->n; ++i) { h ^= (unsigned char)b->p[i]; h *= UINT64_C(0x100000001b3); }
  return h;
}

/* frugal: verifies REQ-035 */
/* frugal: verifies ISS-182 */
/* frugal: verifies REQ-027 */
int main(int argc, char** argv) {
  if (argc != 4) { fputs("usage: c_abi_test KIND SEED OUTFILE\n", stderr); return 2; }
  if (hl7c_abi_version() != HL7C_ABI_VERSION) { fputs("c_abi_test: ABI version mismatch\n", stderr); return 2; }
  int32_t kind = -1;
  const char* rn = NULL;
  for (uint32_t k = 0; (rn = hl7c_enum_name(HL7C_ENUM_RECORD, k)) != NULL; ++k)
    if (strcmp(rn, argv[1]) == 0) kind = (int32_t)k;
  if (kind < 0) { fprintf(stderr, "c_abi_test: unknown kind\n"); return 2; }
  uint64_t seed = strtoull(argv[2], NULL, 10);

  hl7c_batch* bt = NULL;
  CHECK(hl7c_fixture_batch(kind, seed, &bt));
  int64_t rows = hl7c_batch_row_count(bt);
  int32_t ncols = hl7c_batch_column_count(bt);

  buf_t out = {0};
  for (int64_t r = 0; r < rows; ++r) {
    putc_(&out, '{');
    for (int32_t ci = 0; ci < ncols; ++ci) {
      col_t c; hl7c_span val;
      load_col(bt, ci, -1, &c);
      CHECK(hl7c_column_validity(bt, ci, &val));
      if (ci) putc_(&out, ',');
      putc_(&out, '"'); puts_(&out, c.d.name); puts_(&out, "\":");
      if (c.d.nullable && !((((const uint8_t*)val.ptr)[r / 8] >> (r % 8)) & 1)) {
        puts_(&out, "null");
      } else if (c.d.type == HL7C_T_LIST || c.d.type == HL7C_T_EXTRAS) {
        const int64_t* off = (const int64_t*)c.offs.ptr;
        col_t kids[8];
        for (int32_t k = 0; k < c.d.child_count; ++k) load_col(bt, ci, k, &kids[k]);
        putc_(&out, '[');
        for (int64_t i = off[r]; i < off[r + 1]; ++i) {
          if (i != off[r]) putc_(&out, ',');
          if (c.d.type == HL7C_T_LIST) {
            write_scalar(&out, &kids[0], i);
          } else {
            putc_(&out, '{');
            for (int32_t k = 0; k < c.d.child_count; ++k) {
              if (k) putc_(&out, ',');
              putc_(&out, '"'); puts_(&out, kids[k].d.name); puts_(&out, "\":");
              write_scalar(&out, &kids[k], i);
            }
            putc_(&out, '}');
          }
        }
        putc_(&out, ']');
      } else {
        write_scalar(&out, &c, r);
      }
    }
    puts_(&out, "}\n");
  }

  FILE* f = fopen(argv[3], "wb");
  if (!f || fwrite(out.p, 1, out.n, f) != out.n || fclose(f) != 0) { fputs("c_abi_test: cannot write output\n", stderr); return 2; }
  printf("%s %s %016" PRIx64 "\n", argv[1], argv[2], fnv1a64(&out));
  free(out.p);
  hl7c_batch_free(bt);
  return 0;
}
