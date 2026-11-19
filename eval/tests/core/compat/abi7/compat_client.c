/* Minimal "old client" of the pinned ABI 7 header (ISS-186, ISS-369). Compiled against eval/tests/core/compat/abi7/hl7core_c.h ONLY
 * (the live include directory is not on its include path; see the __has_include guard) and linked against the CURRENT
 * libhl7core_c. It exercises the flows an ABI 7 client uses and asserts the results the live tests (capi_test.cpp) assert, on
 * the .hl7 files of eval/tests/python/fixtures; it does not use hl7core_testing or hl7core_bench_c.
 *
 * usage: compat_client run PROFILE_JSON FIXTURES_DIR   run the flows (exit 0 = all hold)
 *        compat_client layout                          print sizeof/alignof/offsetof of the pinned structs (snapshot format);
 *                                                      abi_surface_test compat compares them with the live layout
 * The struct table below is frozen with the baseline: a pinned header never changes, so neither does it.
 */
#if defined(__has_include)
#if __has_include(<hl7core/cabi/hl7core_c.h>)
#error "the live include directory is visible: the compat client must see only the pinned header"
#endif
#endif

#include <inttypes.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "hl7core_c.h"

static int g_fail = 0;
#define EXPECT(cond) do { if (!(cond)) { fprintf(stderr, "compat_client: FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); ++g_fail; } } while (0)
#define OK(call) do { hl7c_status s_ = (call); if (s_.code) { fprintf(stderr, "compat_client: FAIL %s:%d: %s -> code %d position %" PRId64 "\n", __FILE__, __LINE__, #call, (int)s_.code, s_.position); ++g_fail; } } while (0)
#define CODE(call, want) do { hl7c_status s_ = (call); if (s_.code != (want)) { fprintf(stderr, "compat_client: FAIL %s:%d: %s -> code %d, want %d\n", __FILE__, __LINE__, #call, (int)s_.code, (int)(want)); ++g_fail; } } while (0)

static char* slurp_path(const char* path, int64_t* len) {
  FILE* f = fopen(path, "rb");
  if (!f) { fprintf(stderr, "compat_client: cannot open %s\n", path); exit(2); }
  fseek(f, 0, SEEK_END);
  long n = ftell(f);
  fseek(f, 0, SEEK_SET);
  char* p = (char*)malloc((size_t)n + 1);
  if (!p || fread(p, 1, (size_t)n, f) != (size_t)n) { fprintf(stderr, "compat_client: cannot read %s\n", path); exit(2); }
  fclose(f);
  p[n] = 0;
  *len = n;
  return p;
}
static char* slurp(const char* dir, const char* name, int64_t* len) {
  char path[1024];
  snprintf(path, sizeof path, "%s/%s", dir, name);
  return slurp_path(path, len);
}

/* counter "group.key" (or "messages") of the one enumeration, 0 when absent; *n = the number of counters */
static int64_t counter(const hl7c_session* s, const char* name, int32_t* n) {
  int64_t out = 0;
  int32_t i = 0;
  for (;; ++i) {
    const char* nm = NULL;
    int64_t v = 0;
    hl7c_status st = hl7c_session_counter(s, i, &nm, &v);
    if (st.code == HL7C_E_RANGE) { EXPECT(st.position == i); break; }
    OK(st);
    if (st.code) break;
    if (nm && strcmp(nm, name) == 0) out = v;
  }
  if (n) *n = i;
  return out;
}

/* identity, schema, record and bed error names */
static void flow_identity(void) {
  EXPECT(hl7c_abi_version() == HL7C_ABI_VERSION);
  int64_t n = 0;
  const char* js = hl7c_schema_json(&n);
  EXPECT(js && js[0] == '{' && n == (int64_t)strlen(js));
  const char* nm = NULL;
  uint32_t r = 0;
  while (hl7c_enum_name(HL7C_ENUM_RECORD, r) != NULL) ++r;
  EXPECT(r >= (uint32_t)HL7C_RECORD_COUNT);   /* the live library may add records (additive); an old client knows its own */
  nm = hl7c_enum_name(HL7C_ENUM_RECORD, 0);
  EXPECT(nm && strcmp(nm, "adt_event") == 0);
  EXPECT(hl7c_enum_name(HL7C_ENUM_RECORD, UINT32_MAX) == NULL);
  nm = hl7c_enum_name(HL7C_ENUM_SESSION_ERROR, HL7C_SESSION_PARSE);
  EXPECT(nm && strcmp(nm, "parse") == 0);
  EXPECT(hl7c_enum_name((hl7c_enum_group)99, 0) == NULL);
}

/* error codes carry positions; batch access (info, data, offsets, validity) on an empty and a session-built batch */
static void flow_errors_and_empty_batch(void) {
  EXPECT(HL7C_OK == 0 && HL7C_E_ARG == 1 && HL7C_E_RANGE == 2 && HL7C_E_BINDING == 7);
  CODE(hl7c_batch_create(0, NULL), HL7C_E_ARG);
  hl7c_batch_free(NULL);
  hl7c_batch* b = NULL;
  CODE(hl7c_batch_create(999, &b), HL7C_E_RANGE);
  EXPECT(b == NULL);
  OK(hl7c_batch_create(HL7C_RECORD_ALARM, &b));
  EXPECT(hl7c_batch_row_count(b) == 0);
  hl7c_span sp;
  OK(hl7c_column_offsets(b, 2, -1, &sp));   /* control_id: string, rows + 1 == 1 */
  EXPECT(sp.len == 1);
  hl7c_column_desc d;
  CODE(hl7c_column_info(b, hl7c_batch_column_count(b), -1, &d), HL7C_E_RANGE);
  CODE(hl7c_column_info(b, 0, -1, NULL), HL7C_E_ARG);
  CODE(hl7c_column_info(NULL, 0, -1, &d), HL7C_E_ARG);
  hl7c_batch_free(b);
}

/* One named extractor counter (hl7c_parse_plan_extractor_counter), or -999 when absent. */
static int64_t ext_counter(const hl7c_parse_plan_extractor* e, const char* key) {
  for (int32_t i = 0;; ++i) {
    const char* nm;
    int64_t v;
    if (hl7c_parse_plan_extractor_counter(e, i, &nm, &v).code != HL7C_OK) return -999;
    if (strcmp(nm, key) == 0) return v;
  }
}

/* profile + session flows on eval/tests/python/fixtures (the live "c abi" session tests) */
static void flow_session(const char* profile, int64_t plen, const char* dir) {
  hl7c_site_error pe;
  hl7c_site* p = NULL;
  CODE(hl7c_site_load("{\"profile_format\":1,\"name\":\"t\"}", -1, &p, &pe), HL7C_E_SITE);
  EXPECT(p == NULL && strcmp(pe.name, "missing_key") == 0 && strcmp(pe.path, "/kinds") == 0);
  CODE(hl7c_site_load(NULL, -1, &p, NULL), HL7C_E_ARG);
  OK(hl7c_site_load(profile, plen, &p, &pe));
  EXPECT(p && strcmp(hl7c_site_name(p), "emory") == 0 && strcmp(hl7c_site_zone(p), "America/New_York") == 0);
  int32_t nk = hl7c_site_kind_count(p), beds = 0, adt = 0;
  for (int32_t i = 0; i < nk; ++i) {
    hl7c_kind_info k;
    OK(hl7c_site_kind(p, i, &k));
    if (k.family == HL7C_FAMILY_BED) ++beds;
    if (strcmp(k.name, "adt") == 0 && k.family == HL7C_FAMILY_ADT && k.record_id == HL7C_RECORD_ADT_EVENT &&
        strcmp(k.record, "adt_event") == 0)
      ++adt;
  }
  EXPECT(beds == 3 && adt == 1);
  hl7c_kind_info ki;
  CODE(hl7c_site_kind(p, nk, &ki), HL7C_E_RANGE);

  hl7c_session* s = NULL;
  const char* badk[] = {"vitals", "adt"};
  CODE(hl7c_session_create(p, badk, 2, 0, &s), HL7C_E_RANGE);
  const char* one[] = {"vitals"};
  OK(hl7c_session_create(p, one, 1, 0, &s));
  const char* bk = NULL;
  EXPECT(hl7c_session_bed_count(s) == 1);
  OK(hl7c_session_bed_kind(s, 0, &bk));
  EXPECT(bk && strcmp(bk, "vitals") == 0);
  CODE(hl7c_session_bed_kind(s, 1, &bk), HL7C_E_RANGE);
  hl7c_site_free(p);   /* the session holds its own reference */
  int64_t vlen = 0;
  char* v = slurp(dir, "vitals.hl7", &vlen);
  hl7c_outcome o;
  OK(hl7c_session_add(s, v, vlen, 7, &o));
  EXPECT(o.kind_len == 6 && memcmp(o.kind, "vitals", 6) == 0);
  EXPECT(o.control_id_len == 7 && memcmp(o.control_id, "SYNVIT1", 7) == 0);
  EXPECT(o.error == HL7C_SESSION_OK && o.rows == 2 && o.patient_to_bed == 1);
  hl7c_batch* few[1];
  CODE(hl7c_session_take(s, NULL, 1 + HL7C_SESSION_TAKE_FIXED), HL7C_E_ARG);
  CODE(hl7c_session_take(s, few, 1), HL7C_E_RANGE);
  hl7c_batch* t[1 + HL7C_SESSION_TAKE_FIXED];
  OK(hl7c_session_take(s, t, 1 + HL7C_SESSION_TAKE_FIXED));
  EXPECT(hl7c_batch_row_count(t[0]) == 2 && hl7c_batch_row_count(t[1]) == 0 && hl7c_batch_row_count(t[2]) == 1);

  /* batch column access on the taken vitals batch: info, data, offsets, validity */
  int32_t nc = hl7c_batch_column_count(t[0]);
  EXPECT(nc > 0);
  int strings = 0, nullable = 0;
  for (int32_t c = 0; c < nc; ++c) {
    hl7c_column_desc d;
    hl7c_span data, offs, val;
    OK(hl7c_column_info(t[0], c, -1, &d));
    OK(hl7c_column_data(t[0], c, -1, &data));
    OK(hl7c_column_offsets(t[0], c, -1, &offs));
    OK(hl7c_column_validity(t[0], c, &val));
    EXPECT(d.name && d.name[0]);
    if (d.type == HL7C_T_STRING) { ++strings; EXPECT(offs.len == 3); }
    else if (d.is_list) EXPECT(offs.len == 3 && d.child_count > 0);
    else if (d.elem_width > 0) EXPECT(data.len == 2 && data.elem_size == d.elem_width);
    if (d.nullable) { ++nullable; EXPECT(val.ptr && val.len >= 1); }
    else EXPECT(val.ptr == NULL && val.len == 0);
  }
  EXPECT(strings > 0 && nullable > 0);
  { hl7c_column_desc d; hl7c_span sp; hl7c_batch* xb = NULL;   /* an extras column: a list with 7 children */
    const hl7c_column_spec xs[] = {{"id", HL7C_T_STRING, HL7C_T_STRING, 0}, {"extras", HL7C_T_EXTRAS, HL7C_T_EXTRAS, 0}};
    OK(hl7c_batch_create_columns(xs, 2, &xb));
    OK(hl7c_column_info(xb, 1, -1, &d));
    EXPECT(strcmp(d.name, "extras") == 0 && d.type == HL7C_T_EXTRAS && d.is_list == 1 && d.child_count == 7);
    CODE(hl7c_column_info(xb, 0, 99, &d), HL7C_E_RANGE);
    CODE(hl7c_column_data(xb, -1, -1, &sp), HL7C_E_RANGE);
    hl7c_batch_free(xb); }
  for (int i = 0; i < 1 + HL7C_SESSION_TAKE_FIXED; ++i) hl7c_batch_free(t[i]);
  hl7c_session_free(s);
  free(v);

  /* split + add_many, counters, take, resets */
  OK(hl7c_site_load(profile, plen, &p, NULL));
  OK(hl7c_session_create(p, NULL, 0, 0, &s));
  EXPECT(hl7c_session_bed_count(s) == 3);
  int64_t clen = 0, nm = 0, off[8], len[8];
  char* corpus = slurp(dir, "corpus_lf.hl7", &clen);
  OK(hl7c_split_buffer(corpus, clen, HL7C_SPLIT_AUTO, off, len, 8, &nm));
  EXPECT(nm == 5);
  const char* msgs[8];
  size_t lens[8];
  for (int i = 0; i < 5; ++i) { msgs[i] = corpus + off[i]; lens[i] = (size_t)len[i]; }
  hl7c_outcome oc[5];
  OK(hl7c_session_add_many(s, msgs, lens, NULL, 5, oc));
  /* caller offsets (off[]: the byte offsets from split) on a second session; same outcomes */
  {
    hl7c_session* s2 = NULL;
    hl7c_outcome oc2[5];
    OK(hl7c_session_create(p, NULL, 0, 0, &s2));
    OK(hl7c_session_add_many(s2, msgs, lens, off, 5, oc2));
    for (int i = 0; i < 5; ++i) EXPECT(oc2[i].error == oc[i].error && oc2[i].rows == oc[i].rows);
    hl7c_session_free(s2);
  }
  int64_t p2b = 0;
  for (int i = 0; i < 5; ++i) { EXPECT(oc[i].error == HL7C_SESSION_OK); p2b += oc[i].patient_to_bed; }
  const char* junk = "XYZ|nope";
  OK(hl7c_session_add(s, junk, (int64_t)strlen(junk), 0, &o));
  EXPECT(o.error == HL7C_SESSION_PARSE);
  int32_t ncounters = 0;
  EXPECT(counter(s, "messages", &ncounters) == 6 && ncounters > 10);
  EXPECT(counter(s, "patient_to_bed.obs", NULL) == p2b && p2b >= 2);
  EXPECT(counter(s, "errors.parse", NULL) == 1);
  EXPECT(counter(s, "rows.adt", NULL) == 1 && counter(s, "rows.vitals", NULL) > 0);
  { const char* cn = NULL; int64_t val = 0;
    CODE(hl7c_session_counter(s, -1, &cn, &val), HL7C_E_RANGE);
    CODE(hl7c_session_counter(s, 0, NULL, &val), HL7C_E_ARG); }
  int32_t nb = hl7c_session_bed_count(s);
  hl7c_batch* tk[3 + HL7C_SESSION_TAKE_FIXED];
  CODE(hl7c_session_take(s, tk, nb + 2), HL7C_E_RANGE);   /* the ABI 5 short form is gone */
  OK(hl7c_session_take(s, tk, nb + HL7C_SESSION_TAKE_FIXED));
  int64_t bed_rows = 0;
  for (int i = 0; i < nb; ++i) bed_rows += hl7c_batch_row_count(tk[i]);
  EXPECT(bed_rows == counter(s, "rows.vitals", NULL) + counter(s, "rows.alarm", NULL) + counter(s, "rows.waveform", NULL));
  EXPECT(hl7c_batch_row_count(tk[nb]) == 1 && hl7c_batch_row_count(tk[nb + 1]) == p2b);
  EXPECT(hl7c_batch_row_count(tk[nb + 3]) == 1);   /* message_error: the XYZ message */
  for (int i = 0; i < nb + HL7C_SESSION_TAKE_FIXED; ++i) hl7c_batch_free(tk[i]);
  hl7c_session_reset_report(s);
  hl7c_session_reset_stream(s);
  EXPECT(counter(s, "messages", NULL) == 0 && counter(s, "errors.parse", NULL) == 0);
  hl7c_session_free(s);
  hl7c_site_free(p);
  hl7c_session_free(NULL);
  hl7c_site_free(NULL);
  free(corpus);
}

/* The site extractor (ABI 7, ISS-358): two of the outputs, a message into caller batches, plan-mode calls refused */
static void flow_site_extractor(const char* profile, int64_t plen, const char* dir) {
  hl7c_site* p = NULL;
  OK(hl7c_site_load(profile, plen, &p, NULL));
  hl7c_parse_plan_extractor* e = NULL;
  const char* bad[] = {"vitals", "nope"};
  CODE(hl7c_parse_plan_extractor_open(p, bad, 2, &e), HL7C_E_RANGE);
  const char* want[] = {"patient_to_bed", "vitals"};
  OK(hl7c_parse_plan_extractor_open(p, want, 2, &e));
  hl7c_site_free(p);   /* the extractor holds its own reference */
  EXPECT(hl7c_parse_plan_extractor_output_count(e) == 2);
  const char* nm = NULL;
  OK(hl7c_parse_plan_extractor_output_name(e, 0, &nm));
  EXPECT(strcmp(nm, "patient_to_bed") == 0);
  CODE(hl7c_parse_plan_extractor_output_name(e, 2, &nm), HL7C_E_RANGE);
  CODE(hl7c_parse_plan_extractor_set_extras(e, 0), HL7C_E_ARG);   /* a plan call on a site extractor */
  hl7c_batch* b[2] = {NULL, NULL};
  OK(hl7c_batch_create(HL7C_RECORD_PATIENT_TO_BED, &b[0]));
  OK(hl7c_batch_create(HL7C_RECORD_NUMERIC_SAMPLE, &b[1]));
  int64_t vlen = 0;
  char* v = slurp(dir, "vitals.hl7", &vlen);
  hl7c_outcome o;
  OK(hl7c_parse_plan_extractor_store_outputs(e, v, vlen, 7, b, &o));
  EXPECT(o.error == HL7C_SESSION_OK && o.rows == 2 && o.patient_to_bed == 1);
  EXPECT(hl7c_batch_row_count(b[0]) == 1 && hl7c_batch_row_count(b[1]) == 2);
  EXPECT(hl7c_parse_plan_extractor_reset_stream(e).code == HL7C_OK);
  const char* cn = NULL;
  int64_t cv = -1;
  OK(hl7c_parse_plan_extractor_counter(e, 0, &cn, &cv));
  EXPECT(strcmp(cn, "messages") == 0 && cv == 1);
  hl7c_parse_plan_extractor_reset_report(e);
  OK(hl7c_parse_plan_extractor_counter(e, 0, &cn, &cv));
  EXPECT(cv == 0);
  hl7c_batch_free(b[0]);
  hl7c_batch_free(b[1]);
  hl7c_parse_plan_extractor_free(e);
  free(v);
}

/* split_buffer modes, same inputs as the live test */
static void flow_split(void) {
  const char* a = "MSH|^~\\&|A\rPID|1\r";
  const char* b = "MSH|^~\\&|B\rOBX|1\r";
  char buf[256];
  int64_t off[4], len[4], n = 0;
  snprintf(buf, sizeof buf, "%s%s", a, b);
  OK(hl7c_split_buffer(buf, (int64_t)strlen(buf), HL7C_SPLIT_MSH, off, len, 4, &n));
  EXPECT(n == 2 && off[0] == 0 && len[0] == (int64_t)strlen("MSH|^~\\&|A\rPID|1") && memcmp(buf + off[1], "MSH|^~\\&|B", 10) == 0);
  OK(hl7c_split_buffer(buf, (int64_t)strlen(buf), HL7C_SPLIT_BLANK, NULL, NULL, 0, &n));
  EXPECT(n == 1);   /* no blank line: one record */
  snprintf(buf, sizeof buf, "%s\n\n  \n%s", a, b);
  OK(hl7c_split_buffer(buf, (int64_t)strlen(buf), HL7C_SPLIT_AUTO, NULL, NULL, 0, &n));
  EXPECT(n == 2);
  snprintf(buf, sizeof buf, "\x0b%s\x1c\rjunk\x0b%s\x1c\r", a, b);
  OK(hl7c_split_buffer(buf, (int64_t)strlen(buf), HL7C_SPLIT_MLLP, NULL, NULL, 0, &n));
  EXPECT(n == 2);
  OK(hl7c_split_buffer(buf, (int64_t)strlen(buf), HL7C_SPLIT_AUTO, NULL, NULL, 0, &n));
  EXPECT(n == 2);
  OK(hl7c_split_buffer("", 0, HL7C_SPLIT_AUTO, NULL, NULL, 0, &n));
  EXPECT(n == 0);
  CODE(hl7c_split_buffer(a, 1, 99, NULL, NULL, 0, &n), HL7C_E_RANGE);
  CODE(hl7c_split_buffer(a, 1, 0, NULL, NULL, 1, &n), HL7C_E_ARG);
}

/* plan extractor: create/bind/store/counter (the live "c abi extractor" test) */
static void flow_extractor(void) {
  static const char msg[] =
      "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rPID|1||123||N^M||19800203|F\r"
      "OBX|1|NM|X||72.5|bpm\rOBX|2|ST|X||hello\\F\\world||\rOBX|3|NM|Y||80|mg~x\rZXY|1|a^b|c~d\r";
  const int64_t mlen = (int64_t)sizeof msg - 1;
  const hl7c_column_spec cols[] = {{"value", HL7C_T_FLOAT32, HL7C_T_FLOAT32, 1}, {"t", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, 1},
                                   {"p", HL7C_T_UINT8, HL7C_T_UINT8, 1}, {"z", HL7C_T_INT16, HL7C_T_INT16, 1},
                                   {"ex", HL7C_T_EXTRAS, HL7C_T_EXTRAS, 0}};
  hl7c_parse_plan_extractor* e = NULL;
  CODE(hl7c_parse_plan_extractor_create("{", -1, &e), HL7C_E_SITE);
  OK(hl7c_parse_plan_extractor_create(NULL, -1, &e));
  OK(hl7c_parse_plan_extractor_bind(e, "OBX", 5, 0, 1));
  OK(hl7c_parse_plan_extractor_bind(e, "MSH", 7, 1, 3));
  CODE(hl7c_parse_plan_extractor_bind(e, "TOOLONG", 7, 1, 3), HL7C_E_ARG);
  OK(hl7c_parse_plan_extractor_set_extras(e, 4));
  for (int rows = 0; rows < 2; ++rows) {
    hl7c_batch* b = NULL;
    OK(hl7c_batch_create_columns(cols, 5, &b));
    OK(hl7c_parse_plan_extractor_store(e, b, msg, mlen, rows ? "OBX" : NULL, 0));
    EXPECT(hl7c_batch_row_count(b) == (rows ? 3 : 1));
    hl7c_span d, v, o;
    OK(hl7c_column_data(b, 0, -1, &d));
    OK(hl7c_column_validity(b, 0, &v));
    EXPECT(d.elem_size == 4 && d.len == hl7c_batch_row_count(b) && v.ptr);
    float f0 = 0;
    memcpy(&f0, d.ptr, 4);
    if (rows) {
      EXPECT(f0 == 72.5f);
      EXPECT((((const uint8_t*)v.ptr)[0] & 1) && !((((const uint8_t*)v.ptr)[0] >> 1) & 1) && ((((const uint8_t*)v.ptr)[0] >> 2) & 1));   /* "hello" is null */
    }
    OK(hl7c_column_offsets(b, 4, -1, &o));
    EXPECT(o.len == hl7c_batch_row_count(b) + 1);
    EXPECT(ext_counter(e, "rows") == hl7c_batch_row_count(b) && ext_counter(e, "undecoded") > 0 && ext_counter(e, "records") == 1);
    hl7c_parse_plan_extractor_reset_report(e);
    EXPECT(ext_counter(e, "records") == 0 && ext_counter(e, "rows") == 0);
    hl7c_batch_free(b);
  }
  hl7c_batch* b = NULL;
  const hl7c_column_spec wide[] = {cols[0], cols[1], cols[2], cols[3], cols[4], {"extra_col", HL7C_T_FLOAT32, HL7C_T_FLOAT32, 1}};
  OK(hl7c_batch_create_columns(wide, 6, &b));
  hl7c_status st = hl7c_parse_plan_extractor_store(e, b, msg, mlen, NULL, 0);
  EXPECT(st.code == HL7C_E_BINDING && st.position == 5);
  hl7c_batch_free(b);
  OK(hl7c_batch_create_columns(cols, 5, &b));
  CODE(hl7c_parse_plan_extractor_store(e, b, "not hl7", 7, NULL, 0), HL7C_E_PARSE);
  CODE(hl7c_parse_plan_extractor_store(NULL, b, "x", 1, NULL, 0), HL7C_E_ARG);
  EXPECT(hl7c_batch_row_count(b) == 0);
  hl7c_batch_free(b);
  hl7c_parse_plan_extractor_free(e);
  hl7c_parse_plan_extractor_free(NULL);

  /* item kinds and dictionaries (ABI 3) */
  const hl7c_column_spec kc[] = {{"k0", HL7C_T_UINT16, HL7C_T_UINT16, 1}, {"k1", HL7C_T_UINT16, HL7C_T_UINT16, 1},
                                 {"k2", HL7C_T_UINT16, HL7C_T_UINT16, 1}, {"k3", HL7C_T_UINT16, HL7C_T_UINT16, 1},
                                 {"d_msh3", HL7C_T_UINT16, HL7C_T_UINT16, 1}, {"ex", HL7C_T_EXTRAS, HL7C_T_EXTRAS, 0}};
  OK(hl7c_parse_plan_extractor_create(NULL, -1, &e));
  OK(hl7c_parse_plan_extractor_bind_kind(e, HL7C_ITEM_PARTITION_KEY, 0, 4));
  OK(hl7c_parse_plan_extractor_bind_kind(e, HL7C_ITEM_DICT_MSH3, 4, 1));
  CODE(hl7c_parse_plan_extractor_bind_kind(e, 0, 0, 1), HL7C_E_RANGE);
  CODE(hl7c_parse_plan_extractor_set_dictionaries(e, 16), HL7C_E_RANGE);
  OK(hl7c_parse_plan_extractor_set_extras(e, 5));
  OK(hl7c_parse_plan_extractor_set_dictionaries(e, 4));   /* MSH-3 */
  OK(hl7c_batch_create_columns(kc, 6, &b));
  OK(hl7c_parse_plan_extractor_store(e, b, msg, mlen, NULL, 0));
  const char* text = NULL;
  int64_t tl = 0;
  OK(hl7c_parse_plan_extractor_dictionary_text(e, HL7C_ITEM_DICT_MSH3, 2, &text, &tl));
  EXPECT(tl == 3 && memcmp(text, "APP", 3) == 0);
  hl7c_parse_plan_extractor_clear_dictionaries(e);
  hl7c_batch_free(b);
  hl7c_parse_plan_extractor_free(e);
}

#define STRUCT_LAYOUT(S) printf("layout " #S " = size %zu align %zu\n", sizeof(S), _Alignof(S))
#define FIELD(S, f) printf("offset " #S "." #f " = %zu\n", offsetof(S, f))
static void print_layout(void) {
  STRUCT_LAYOUT(hl7c_status); FIELD(hl7c_status, code); FIELD(hl7c_status, position);
  STRUCT_LAYOUT(hl7c_span); FIELD(hl7c_span, ptr); FIELD(hl7c_span, len); FIELD(hl7c_span, elem_size);
  STRUCT_LAYOUT(hl7c_column_desc); FIELD(hl7c_column_desc, name); FIELD(hl7c_column_desc, type); FIELD(hl7c_column_desc, elem_type);
  FIELD(hl7c_column_desc, nullable); FIELD(hl7c_column_desc, is_list); FIELD(hl7c_column_desc, child_count); FIELD(hl7c_column_desc, elem_width);
  STRUCT_LAYOUT(hl7c_column_spec); FIELD(hl7c_column_spec, name); FIELD(hl7c_column_spec, type); FIELD(hl7c_column_spec, elem_type);
  FIELD(hl7c_column_spec, nullable);
  STRUCT_LAYOUT(hl7c_site_error); FIELD(hl7c_site_error, code); FIELD(hl7c_site_error, name); FIELD(hl7c_site_error, offset);
  FIELD(hl7c_site_error, path);
  STRUCT_LAYOUT(hl7c_kind_info); FIELD(hl7c_kind_info, name); FIELD(hl7c_kind_info, record); FIELD(hl7c_kind_info, family);
  FIELD(hl7c_kind_info, record_id);
  STRUCT_LAYOUT(hl7c_outcome); FIELD(hl7c_outcome, kind); FIELD(hl7c_outcome, kind_len); FIELD(hl7c_outcome, control_id);
  FIELD(hl7c_outcome, control_id_len); FIELD(hl7c_outcome, error); FIELD(hl7c_outcome, rows); FIELD(hl7c_outcome, patient_to_bed); FIELD(hl7c_outcome, warn);
}

/* frugal: verifies ISS-186 */
/* frugal: verifies ISS-208 */
int main(int argc, char** argv) {
  if (argc == 2 && strcmp(argv[1], "layout") == 0) { print_layout(); return 0; }
  if (argc != 4 || strcmp(argv[1], "run") != 0) { fputs("usage: compat_client run PROFILE_JSON FIXTURES_DIR | layout\n", stderr); return 2; }
  int64_t plen = 0;
  char* profile = slurp_path(argv[2], &plen);
  flow_identity();
  flow_errors_and_empty_batch();
  flow_session(profile, plen, argv[3]);
  flow_site_extractor(profile, plen, argv[3]);
  flow_split();
  flow_extractor();
  free(profile);
  if (g_fail) { fprintf(stderr, "compat_client: %d check(s) failed\n", g_fail); return 1; }
  printf("compat_client: ok (pinned ABI %d against library ABI %d)\n", HL7C_ABI_VERSION, (int)hl7c_abi_version());
  return 0;
}
