/* Minimal "old client" of the pinned ABI 10 header (ISS-186; ABI 10: REQ-084, the ADT store). Compiled against
 * eval/tests/core/compat/abi10/hl7core_c.h ONLY (the live include directory is not on its include path; see the __has_include
 * guard) and linked against the CURRENT libhl7core_c. It exercises the flows an ABI 10 client uses (the ABI 9 flows plus an ADT
 * store written in C) and asserts the results the live tests (capi_test.cpp) assert, on the .hl7 files of
 * eval/tests/fixtures; it does not use hl7core_testing or hl7core_bench_c (it splits a corpus itself: the ABI has no splitter).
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

/* The client's own corpus splitter (ABI 10 has none): a message starts at every "MSH" that starts the buffer or a line; CR and LF
 * trimmed at both ends, empty pieces dropped. Up to cap spans; returns the count. */
static int64_t split_msh(const char* buf, int64_t len, int64_t* off, int64_t* ln, int64_t cap) {
  int64_t n = 0, start = -1;
  for (int64_t i = 0; i <= len; ++i) {
    const int at_msh = i + 3 <= len && (i == 0 || buf[i - 1] == '\r' || buf[i - 1] == '\n') && memcmp(buf + i, "MSH", 3) == 0;
    if (i < len && !at_msh) continue;
    if (start >= 0) {
      int64_t e = i;
      while (e > start && (buf[e - 1] == '\r' || buf[e - 1] == '\n')) --e;
      if (e > start) {
        if (n < cap) { off[n] = start; ln[n] = e - start; }
        ++n;
      }
    }
    start = i;
  }
  return n;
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
  EXPECT(HL7C_OK == 0 && HL7C_E_ARG == 1 && HL7C_E_RANGE == 2 && HL7C_E_BINDING == 7 && HL7C_E_STORE == 8);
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

/* profile + session flows on eval/tests/fixtures (the live "c abi" session tests) */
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
  EXPECT(o.error == HL7C_SESSION_OK && o.rows == 2 && o.visit_to_bed == 1);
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

  /* the client's split + add_many, counters, take, resets */
  OK(hl7c_site_load(profile, plen, &p, NULL));
  OK(hl7c_session_create(p, NULL, 0, 0, &s));
  EXPECT(hl7c_session_bed_count(s) == 3);
  int64_t clen = 0, nm = 0, off[8], len[8];
  char* corpus = slurp(dir, "corpus_lf.hl7", &clen);
  nm = split_msh(corpus, clen, off, len, 8);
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
  int64_t v2b = 0;
  for (int i = 0; i < 5; ++i) { EXPECT(oc[i].error == HL7C_SESSION_OK); v2b += oc[i].visit_to_bed; }
  const char* junk = "XYZ|nope";
  OK(hl7c_session_add(s, junk, (int64_t)strlen(junk), 0, &o));
  EXPECT(o.error == HL7C_SESSION_PARSE);
  int32_t ncounters = 0;
  EXPECT(counter(s, "messages", &ncounters) == 6 && ncounters > 10);
  /* ISS-476: visit_to_bed rows are changes; outcome.visit_to_bed = rows */
  EXPECT(counter(s, "visit_to_bed.rows", NULL) == v2b && v2b >= 1 && counter(s, "visit_to_bed.obs", NULL) >= 2);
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
  EXPECT(hl7c_batch_row_count(tk[nb]) == 1 && hl7c_batch_row_count(tk[nb + 1]) == v2b);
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
  const char* want[] = {"visit_to_bed", "vitals"};
  OK(hl7c_parse_plan_extractor_open(p, want, 2, &e));
  hl7c_site_free(p);   /* the extractor holds its own reference */
  EXPECT(hl7c_parse_plan_extractor_output_count(e) == 2);
  const char* nm = NULL;
  OK(hl7c_parse_plan_extractor_output_name(e, 0, &nm));
  EXPECT(strcmp(nm, "visit_to_bed") == 0);
  CODE(hl7c_parse_plan_extractor_output_name(e, 2, &nm), HL7C_E_RANGE);
  CODE(hl7c_parse_plan_extractor_set_extras(e, 0), HL7C_E_ARG);   /* a plan call on a site extractor */
  hl7c_batch* b[2] = {NULL, NULL};
  OK(hl7c_batch_create(HL7C_RECORD_VISIT_TO_BED, &b[0]));
  OK(hl7c_batch_create(HL7C_RECORD_NUMERIC_SAMPLE, &b[1]));
  int64_t vlen = 0;
  char* v = slurp(dir, "vitals.hl7", &vlen);
  hl7c_outcome o;
  OK(hl7c_parse_plan_extractor_store_outputs(e, v, vlen, 7, b, &o));
  EXPECT(o.error == HL7C_SESSION_OK && o.rows == 2 && o.visit_to_bed == 1);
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

/* text of a span ("" when absent) compared with want; absent spans compare equal to NULL want only */
static int span_is(hl7c_span s, const char* want) {
  if (!want) return s.ptr == NULL && s.len == 0;
  return s.ptr != NULL && s.len == (int64_t)strlen(want) && memcmp(s.ptr, want, (size_t)s.len) == 0;
}

/* The message handle (ABI 8, REQ-077): parse, names, find, get by 0 = whole rule, absent vs empty, errors, reuse */
static void flow_message(void) {
  static const char text[] = "MSH|^~\\&|A|B\rPID|1||X1^^^H~Y2&s\rOBX|1|NM|X||72.5\r";
  const int64_t n = (int64_t)sizeof text - 1;
  hl7c_message* m = NULL;
  CODE(hl7c_message_create(NULL), HL7C_E_ARG);
  OK(hl7c_message_create(&m));
  EXPECT(hl7c_message_segment_count(m) == 0);
  CODE(hl7c_message_parse(m, NULL, 1, 0), HL7C_E_ARG);
  CODE(hl7c_message_parse(m, text, n, 8), HL7C_E_ARG);
  OK(hl7c_message_parse(m, text, n, 0));
  EXPECT(hl7c_message_segment_count(m) == 3 && hl7c_message_error(m) == 0);
  hl7c_span s;
  OK(hl7c_message_body(m, &s));
  EXPECT(s.ptr == text && s.len == n);
  OK(hl7c_message_segment_name(m, 1, &s));
  EXPECT(span_is(s, "PID"));
  int64_t idx = -2;
  OK(hl7c_message_find_segment(m, "OBX", 0, &idx));
  EXPECT(idx == 2);
  OK(hl7c_message_find_segment(m, "ZZZ", 0, &idx));
  EXPECT(idx == -1);
  CODE(hl7c_message_find_segment(m, "TOOLONG", 0, &idx), HL7C_E_ARG);
  EXPECT(hl7c_message_field_count(m, 0) == 4 && hl7c_message_field_count(m, 2) == 5);
  OK(hl7c_message_get(m, 1, 3, 2, 1, 2, &s));
  EXPECT(span_is(s, "s"));
  OK(hl7c_message_get(m, 1, 3, 1, 4, 0, &s));
  EXPECT(span_is(s, "H"));
  OK(hl7c_message_get(m, 1, 3, 1, 2, 0, &s));
  EXPECT(span_is(s, ""));                      /* present, empty */
  OK(hl7c_message_get(m, 1, 3, 3, 0, 0, &s));
  EXPECT(span_is(s, NULL));                    /* absent */
  OK(hl7c_message_get(m, 0, 2, 0, 0, 0, &s));
  EXPECT(span_is(s, "^~\\&"));                 /* MSH-2 unsplit */
  OK(hl7c_message_get(m, 2, 0, 0, 0, 0, &s));
  EXPECT(span_is(s, "OBX|1|NM|X||72.5"));
  OK(hl7c_message_get(m, -1, 1, 0, 0, 0, &s));
  EXPECT(span_is(s, NULL));
  CODE(hl7c_message_get(m, 0, -1, 0, 0, 0, &s), HL7C_E_RANGE);
  CODE(hl7c_message_parse(m, "PID|1", 5, 0), HL7C_E_PARSE);
  EXPECT(hl7c_message_segment_count(m) == 0);
  { const char* en = hl7c_enum_name(HL7C_ENUM_PARSE_ERROR, (uint32_t)hl7c_message_error(m));
    EXPECT(en && strcmp(en, "not_msh") == 0); }
  OK(hl7c_message_parse(m, text, n, HL7C_MESSAGE_NO_ESCAPE_SCAN));
  OK(hl7c_message_get(m, 1, 3, 2, 1, 0, &s));
  EXPECT(span_is(s, "Y2&s"));
  hl7c_message_free(m);
  hl7c_message_free(NULL);
}

/* Validation (ABI 8, REQ-076): counts, bounded issues, severity and names; four bad NM values and a PV1 without PV1-2 */
static void flow_validate(void) {
  static const char text[] = "MSH|^~\\&|APP|FAC|APP2|FAC2|20240101120000||ADT^A01|MSG1|P|2.5.1\rPV1|1|\r"
                             "OBX|1|NM|3^N||a||||||F\rOBX|2|NM|3^N||b||||||F\rOBX|3|NM|3^N||c||||||F\rOBX|4|NM|3^N||d||||||F";
  hl7c_validator* v = NULL;
  hl7c_message* m = NULL;
  OK(hl7c_validate_create(&v));
  OK(hl7c_message_create(&m));
  CODE(hl7c_validate_message(v, m, NULL, 0, NULL, 0, NULL), HL7C_E_ARG);   /* not parsed */
  OK(hl7c_message_parse(m, text, (int64_t)sizeof text - 1, 0));
  uint64_t counts[16];
  hl7c_validate_issue is[2];
  int64_t kept = -1;
  OK(hl7c_validate_message(v, m, counts, 16, is, 2, &kept));
  uint64_t sum = 0;
  for (int i = 0; i < 16; ++i) sum += counts[i];
  EXPECT(kept == 2 && sum == 5 && counts[15] == 0);
  EXPECT(is[0].segment < is[1].segment);
  { const char* nm = hl7c_enum_name(HL7C_ENUM_VALIDATE, 8);
    EXPECT(nm && strcmp(nm, "bad_nm") == 0 && counts[8] == 4); }
  EXPECT(hl7c_validate_severity(8) == HL7C_VALIDATE_ERROR && hl7c_validate_severity(4) == HL7C_VALIDATE_WARNING);
  EXPECT(hl7c_validate_severity(99) == -1);
  hl7c_message_free(m);
  hl7c_validate_free(v);
}

/* D5 (ABI 8, ISS-405): HL7C_NO_EXTRAS stores into a batch without an extras column; a gap is HL7C_E_BINDING at the column */
static void flow_no_extras(void) {
  static const char msg[] = "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rPID|1||123\rOBX|1|NM|X||72.5|bpm\r";
  const hl7c_column_spec cols[] = {{"value", HL7C_T_FLOAT32, HL7C_T_FLOAT32, 1}, {"pid", HL7C_T_STRING, HL7C_T_STRING, 1}};
  hl7c_parse_plan_extractor* e = NULL;
  hl7c_batch* b = NULL;
  OK(hl7c_parse_plan_extractor_create(NULL, -1, &e));
  OK(hl7c_batch_create_columns(cols, 2, &b));
  OK(hl7c_parse_plan_extractor_bind(e, "OBX", 5, 0, 1));
  hl7c_status st = hl7c_parse_plan_extractor_store(e, b, msg, (int64_t)sizeof msg - 1, NULL, 0);
  EXPECT(st.code == HL7C_E_BINDING && st.position == -1);   /* set_extras never called */
  CODE(hl7c_parse_plan_extractor_set_extras(e, -2), HL7C_E_RANGE);
  OK(hl7c_parse_plan_extractor_set_extras(e, HL7C_NO_EXTRAS));
  st = hl7c_parse_plan_extractor_store(e, b, msg, (int64_t)sizeof msg - 1, NULL, 0);
  EXPECT(st.code == HL7C_E_BINDING && st.position == 1);
  OK(hl7c_parse_plan_extractor_bind(e, "PID", 3, 1, 1));
  OK(hl7c_parse_plan_extractor_store(e, b, msg, (int64_t)sizeof msg - 1, NULL, 0));
  EXPECT(hl7c_batch_row_count(b) == 1 && ext_counter(e, "extras") == 0);
  hl7c_batch_free(b);
  hl7c_parse_plan_extractor_free(e);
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

/* The ADT store (ABI 10, REQ-084): a minimal store in C. One checkpoint, its texts copied into a pool (a save_begin starts it
 * again; save_end keeps it on commit); merges counted; find_group a miss, or a chosen failure code; closed stays counted (put,
 * removal), find_closed a miss; the save's prune bound kept. */
typedef struct cstore {
  char pool[8192];
  size_t used;
  hl7c_text aliases[64];
  int naliases;
  int has_ck;
  hl7c_adt_meta meta;
  uint8_t vis[8];
  hl7c_adt_group groups[8];
  hl7c_adt_placement places[8];
  hl7c_adt_top tops[8];
  hl7c_adt_time times[8];   /* the fold-stream senders (ISS-551) */
  int ng, np, nt, nti;
  int saves, puts, finds, loads, cputs, cfinds, rollbacks, grollbacks;
  uint64_t last_seq, rolled_to, merge_seq, grolled_to;
  int64_t bound;
  int32_t fail_find;
} cstore;

static int keep(cstore* st, hl7c_text* t) {   /* t now points into the pool; 0 when it is full */
  if (t->len < 0 || st->used + (size_t)t->len > sizeof st->pool) return 0;
  if (t->len) memcpy(st->pool + st->used, t->ptr, (size_t)t->len);
  t->ptr = st->pool + st->used;
  st->used += (size_t)t->len;
  return 1;
}
static int keep_bed(cstore* st, hl7c_adt_bed* b) { return keep(st, &b->hospital) && keep(st, &b->unit) && keep(st, &b->id) && keep(st, &b->raw); }

static int32_t cs_save_begin(void* ctx, const char* feed, int64_t feed_len, const hl7c_adt_meta* m, int64_t closed_before_ns) {
  cstore* st = (cstore*)ctx;
  (void)feed; (void)feed_len;
  st->bound = closed_before_ns;
  st->used = 0; st->naliases = 0; st->ng = st->np = st->nt = st->nti = 0; st->has_ck = 0;
  st->meta = *m;
  if (m->visit_id_source_count > sizeof st->vis) return HL7C_E_RANGE;
  if (m->visit_id_source_count) memcpy(st->vis, m->visit_id_sources, m->visit_id_source_count);
  st->meta.visit_id_sources = st->vis;
  hl7c_adt_time_last* l = &st->meta.time_last;
  return keep(st, &st->meta.position.control_id) && keep(st, &l->msh3) && keep(st, &l->msh4) && keep(st, &l->msh7) &&
                 keep(st, &l->msh10)
             ? HL7C_OK
             : HL7C_E_NOMEM;
}
static int32_t cs_put_time(void* ctx, const hl7c_adt_time* t) {
  cstore* st = (cstore*)ctx;
  if (st->nti == 8) return HL7C_E_NOMEM;
  hl7c_adt_time* x = &st->times[st->nti++];
  *x = *t;
  return keep(st, &x->msh3) && keep(st, &x->msh4) ? HL7C_OK : HL7C_E_NOMEM;
}
static int32_t cs_put_group(void* ctx, const hl7c_adt_group* g) {
  cstore* st = (cstore*)ctx;
  if (st->ng == 8 || st->naliases + g->alias_count > 64) return HL7C_E_NOMEM;
  hl7c_adt_group* x = &st->groups[st->ng++];
  *x = *g;
  x->aliases = st->aliases + st->naliases;
  for (int64_t i = 0; i < g->alias_count; ++i) {
    st->aliases[st->naliases] = g->aliases[i];
    if (!keep(st, &st->aliases[st->naliases++])) return HL7C_E_NOMEM;
  }
  return keep(st, &x->surviving) ? HL7C_OK : HL7C_E_NOMEM;
}
static int32_t cs_put_placement(void* ctx, const hl7c_adt_placement* p) {
  cstore* st = (cstore*)ctx;
  if (st->np == 8) return HL7C_E_NOMEM;
  hl7c_adt_placement* x = &st->places[st->np++];
  *x = *p;
  return keep(st, &x->visit) && keep(st, &x->patient) && keep(st, &x->account) && keep_bed(st, &x->bed) ? HL7C_OK : HL7C_E_NOMEM;
}
static int32_t cs_put_closed(void* ctx, const char* feed, int64_t feed_len, const hl7c_adt_closed* c) {
  cstore* st = (cstore*)ctx;
  (void)feed; (void)feed_len;
  if (c->end_time_ns == 0) return HL7C_E_ARG;
  ++st->cputs;
  st->last_seq = c->seq;
  return HL7C_OK;
}
static int32_t cs_find_closed(void* ctx, const char* feed, int64_t feed_len, int32_t placeholder, const char* key, int64_t key_len,
                              const hl7c_adt_sink* sink, int32_t* found) {
  cstore* st = (cstore*)ctx;
  (void)feed; (void)feed_len; (void)placeholder; (void)key; (void)key_len; (void)sink;
  ++st->cfinds;
  *found = 0;
  return HL7C_OK;
}
static int32_t cs_rollback_closed(void* ctx, const char* feed, int64_t feed_len, uint64_t after_seq) {
  cstore* st = (cstore*)ctx;
  (void)feed; (void)feed_len;
  ++st->rollbacks;
  st->rolled_to = after_seq;
  return HL7C_OK;
}
static int32_t cs_put_top(void* ctx, const hl7c_adt_top* t) {
  cstore* st = (cstore*)ctx;
  if (st->nt == 8) return HL7C_E_NOMEM;
  st->tops[st->nt++] = *t;
  return HL7C_OK;
}
static int32_t cs_save_end(void* ctx, int32_t commit) {
  cstore* st = (cstore*)ctx;
  st->has_ck = commit != 0;
  st->saves += commit != 0;
  return HL7C_OK;
}
static int32_t cs_load(void* ctx, const char* feed, int64_t feed_len, const hl7c_adt_sink* sink, int32_t* found) {
  cstore* st = (cstore*)ctx;
  int32_t rc;
  (void)feed; (void)feed_len;
  ++st->loads;
  *found = st->has_ck;
  if (!st->has_ck) return HL7C_OK;
  if ((rc = sink->meta(sink->lib, &st->meta))) return rc;
  for (int i = 0; i < st->ng; ++i) if ((rc = sink->group(sink->lib, &st->groups[i]))) return rc;
  for (int i = 0; i < st->np; ++i) if ((rc = sink->placement(sink->lib, &st->places[i]))) return rc;
  for (int i = 0; i < st->nt; ++i) if ((rc = sink->top(sink->lib, &st->tops[i]))) return rc;
  for (int i = 0; i < st->nti; ++i) if ((rc = sink->time(sink->lib, &st->times[i]))) return rc;
  return HL7C_OK;
}
static int32_t cs_find_group(void* ctx, int32_t kind, const char* text, int64_t text_len, const hl7c_adt_sink* sink, int32_t* found) {
  cstore* st = (cstore*)ctx;
  (void)kind; (void)text; (void)text_len; (void)sink;
  ++st->finds;
  *found = 0;
  return st->fail_find;
}
static int32_t cs_put_merge(void* ctx, const char* feed, int64_t feed_len, uint64_t seq, int32_t kind, const char* surviving,
                            int64_t surviving_len, const hl7c_text* aliases, int64_t n) {
  cstore* st = (cstore*)ctx;
  (void)feed; (void)feed_len; (void)kind; (void)surviving; (void)surviving_len; (void)aliases; (void)n;
  ++st->puts;
  st->merge_seq = seq;
  return HL7C_OK;
}
static int32_t cs_rollback_groups(void* ctx, const char* feed, int64_t feed_len, uint64_t after_seq) {   /* ISS-552 */
  cstore* st = (cstore*)ctx;
  (void)feed; (void)feed_len;
  ++st->grollbacks;
  st->grolled_to = after_seq;
  return HL7C_OK;
}

/* a writer session saves a checkpoint, a reader session loads it and goes on with the same rows; a failing find_group is
 * HL7C_E_STORE with its code; NULL detaches */
static void flow_adt_store(const char* profile, int64_t plen) {
  static const char a01[] = "MSH|^~\\&|A|F|R|R|202401020300-0500||ADT^A01|C1|P|2.6\rEVN|A01|202401020300-0500\rPID|1||P1^^^^MR\r"
                            "PV1|1|I|EUH-4TN-T434||||||||||||||||V1\r";
  static const char a40[] = "MSH|^~\\&|A|F|R|R|202401020310-0500||ADT^A40|C2|P|2.6\rEVN|A40|202401020310-0500\rPID|1||P1^^^^MR\r"
                            "MRG|P0^^^^MR\r";
  static const char a08[] = "MSH|^~\\&|A|F|R|R|202401020320-0500||ADT^A08|C3|P|2.6\rEVN|A08|202401020320-0500\rPID|1||P0^^^^MR\r"
                            "PV1|1|I|EUH-4TN-T434||||||||||||||||V1\r";
  static const char a01b[] = "MSH|^~\\&|A|F|R|R|202401020330-0500||ADT^A01|C4|P|2.6\rEVN|A01|202401020330-0500\rPID|1||P5^^^^MR\r"
                             "PV1|1|I|EUH-4TN-T435||||||||||||||||V5\r";
  static const char a03b[] = "MSH|^~\\&|A|F|R|R|202401020340-0500||ADT^A03|C5|P|2.6\rEVN|A03|202401020340-0500\rPID|1||P5^^^^MR\r"
                             "PV1|1|I|||||||||||||||||V5\r";
  static const char a13b[] = "MSH|^~\\&|A|F|R|R|202401020350-0500||ADT^A13|C6|P|2.6\rEVN|A13|202401020350-0500\rPID|1||P5^^^^MR\r"
                             "PV1|1|I|EUH-4TN-T435||||||||||||||||V5\r";
  hl7c_site* p = NULL;
  hl7c_session *a = NULL, *b = NULL;
  OK(hl7c_site_load(profile, plen, &p, NULL));
  OK(hl7c_session_create(p, NULL, 0, 0, &a));
  OK(hl7c_session_create(p, NULL, 0, 0, &b));
  cstore* st = (cstore*)calloc(1, sizeof *st);
  if (!st) { fputs("compat_client: out of memory\n", stderr); exit(2); }
  hl7c_adt_store t = {sizeof t,    0,       st,           cs_save_begin, cs_put_group,   cs_put_placement, cs_put_top,
                      cs_save_end, cs_load, cs_find_group, cs_put_merge, cs_put_closed, cs_find_closed, cs_rollback_closed,
                      cs_put_time,  cs_rollback_groups};
  CODE(hl7c_session_set_adt_closed_window(a, -1), HL7C_E_ARG);
  OK(hl7c_session_set_adt_closed_window(a, 86400000000000LL));
  CODE(hl7c_session_set_adt_max_groups(a, -1), HL7C_E_ARG);   /* ISS-552: 0 keeps every group (the flow below unchanged) */
  OK(hl7c_session_set_adt_max_groups(a, 0));
  OK(hl7c_session_attach_adt_store(a, &t, "feed", -1, HL7C_ADT_WRITER, 0));
  hl7c_outcome oa, ob;
  OK(hl7c_session_add(a, a01, (int64_t)sizeof a01 - 1, 10, &oa));
  OK(hl7c_session_add(a, a40, (int64_t)sizeof a40 - 1, 20, &oa));
  EXPECT(st->puts == 1 && st->finds == 0 && st->merge_seq == 2);   /* put_merge carries the commit seq (ISS-552) */
  OK(hl7c_session_adt_save(a));
  EXPECT(st->saves == 1 && st->ng == 1 && st->np == 1);
  /* the fold stream (ISS-551): one sender (A|F, anchored), the message begun last (C2) */
  EXPECT(st->nti == 1 && st->times[0].msh3.len == 1 && memcmp(st->times[0].msh3.ptr, "A", 1) == 0 &&
         st->times[0].flags == HL7C_ADT_TIME_ANCHORED);
  EXPECT(st->meta.time_last.present == 1 && st->meta.time_last.msh10.len == 2 && memcmp(st->meta.time_last.msh10.ptr, "C2", 2) == 0);
  OK(hl7c_session_attach_adt_store(b, &t, "feed", 4, HL7C_ADT_READER, 0));
  int32_t loaded = 0;
  OK(hl7c_session_adt_load(b, &loaded));
  EXPECT(loaded == 1 && st->loads == 1 && st->rollbacks == 1 && st->rolled_to == 2);   /* back to the checkpoint's seq */
  EXPECT(st->grollbacks == 0);   /* a reader never rolls the groups back (ISS-552) */
  hl7c_adt_position pos;
  OK(hl7c_session_adt_position(b, &pos));
  EXPECT(pos.committed == 1 && pos.source_offset == 20 && pos.control_id.len == 2 && memcmp(pos.control_id.ptr, "C2", 2) == 0 &&
         pos.seq == 2);
  OK(hl7c_session_add(a, a08, (int64_t)sizeof a08 - 1, 30, &oa));
  OK(hl7c_session_add(b, a08, (int64_t)sizeof a08 - 1, 30, &ob));
  EXPECT(oa.visit_to_bed == 0 && ob.visit_to_bed == 0);   /* the alias P0 in P1's bed: unchanged in both */
  st->fail_find = 9;
  CODE(hl7c_session_add(b, a01b, (int64_t)sizeof a01b - 1, 40, &ob), HL7C_E_STORE);   /* P5 is new to the reader: rolled back */
  st->fail_find = 0;
  OK(hl7c_session_add(b, a01b, (int64_t)sizeof a01b - 1, 40, &ob));
  EXPECT(ob.visit_to_bed == 1);
  OK(hl7c_session_add(b, a03b, (int64_t)sizeof a03b - 1, 50, &ob));   /* a reader sends its closed stay too */
  EXPECT(st->cputs == 1 && st->last_seq == 5);   /* the reader's 5th committed message (2 loaded, then 3) */
  OK(hl7c_session_add(b, a13b, (int64_t)sizeof a13b - 1, 60, &ob));   /* the A13 asks once; a miss: a new stay */
  EXPECT(st->cfinds == 1 && st->cputs == 1 && ob.visit_to_bed == 1);
  OK(hl7c_session_adt_save(b));
  EXPECT(st->bound != 0);
  OK(hl7c_session_adt_load(a, &loaded));   /* the writer's load: groups back to the checkpoint's seq too (ISS-552) */
  EXPECT(loaded == 1 && st->grollbacks == 1 && st->grolled_to == st->meta.position.seq);
  OK(hl7c_session_attach_adt_store(a, NULL, NULL, 0, 0, 0));
  CODE(hl7c_session_adt_save(a), HL7C_E_ARG);
  hl7c_session_free(a);
  hl7c_session_free(b);
  free(st);
  /* hl7c_format_time (ABI 10, ISS-556): the site zone, UTC, a null value */
  {
    const int64_t ns[2] = {946746000000000000LL, INT64_MIN};
    char buf[2 * HL7C_TIME_TEXT_MAX];
    int64_t off[3];
    OK(hl7c_format_time(p, ns, 2, HL7C_TIME_ISO, HL7C_TIME_ZONE_SITE, buf, (int64_t)sizeof buf, off));
    EXPECT(off[1] == 25 && memcmp(buf, "2000-01-01T12:00:00-05:00", 25) == 0 && off[2] == off[1]);
    OK(hl7c_format_time(p, ns, 1, HL7C_TIME_HL7, HL7C_TIME_ZONE_UTC, buf, (int64_t)sizeof buf, off));
    EXPECT(off[1] == 19 && memcmp(buf, "20000101170000+0000", 19) == 0);
  }
  hl7c_site_free(p);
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
  FIELD(hl7c_outcome, control_id_len); FIELD(hl7c_outcome, error); FIELD(hl7c_outcome, rows); FIELD(hl7c_outcome, visit_to_bed); FIELD(hl7c_outcome, warn);
  STRUCT_LAYOUT(hl7c_validate_issue); FIELD(hl7c_validate_issue, segment); FIELD(hl7c_validate_issue, offset);
  FIELD(hl7c_validate_issue, field); FIELD(hl7c_validate_issue, code); FIELD(hl7c_validate_issue, reserved);
  STRUCT_LAYOUT(hl7c_text); FIELD(hl7c_text, ptr); FIELD(hl7c_text, len);
  STRUCT_LAYOUT(hl7c_adt_position); FIELD(hl7c_adt_position, committed); FIELD(hl7c_adt_position, has_msh_time);
  FIELD(hl7c_adt_position, source_offset); FIELD(hl7c_adt_position, msh_time_ns); FIELD(hl7c_adt_position, control_id);
  FIELD(hl7c_adt_position, seq);
  STRUCT_LAYOUT(hl7c_adt_meta); FIELD(hl7c_adt_meta, format_version); FIELD(hl7c_adt_meta, visit_id_source_count);
  FIELD(hl7c_adt_meta, hash_rule); FIELD(hl7c_adt_meta, visit_id_sources); FIELD(hl7c_adt_meta, position);
  FIELD(hl7c_adt_meta, time_last);
  STRUCT_LAYOUT(hl7c_adt_time_last); FIELD(hl7c_adt_time_last, present); FIELD(hl7c_adt_time_last, outcome);
  FIELD(hl7c_adt_time_last, flags); FIELD(hl7c_adt_time_last, fold_seconds); FIELD(hl7c_adt_time_last, msh3);
  FIELD(hl7c_adt_time_last, msh4); FIELD(hl7c_adt_time_last, msh7); FIELD(hl7c_adt_time_last, msh10); FIELD(hl7c_adt_time_last, a_ns);
  FIELD(hl7c_adt_time_last, first_ns); FIELD(hl7c_adt_time_last, pre_ns); FIELD(hl7c_adt_time_last, pre_s);
  STRUCT_LAYOUT(hl7c_adt_time); FIELD(hl7c_adt_time, msh3); FIELD(hl7c_adt_time, msh4); FIELD(hl7c_adt_time, flags);
  FIELD(hl7c_adt_time, reserved); FIELD(hl7c_adt_time, last_ns); FIELD(hl7c_adt_time, sticky_s); FIELD(hl7c_adt_time, delay_ns);
  FIELD(hl7c_adt_time, delay_at_ns); FIELD(hl7c_adt_time, gap_ns); FIELD(hl7c_adt_time, gap_at_ns); FIELD(hl7c_adt_time, content_ns);
  FIELD(hl7c_adt_time, content_s);
  STRUCT_LAYOUT(hl7c_adt_group); FIELD(hl7c_adt_group, kind); FIELD(hl7c_adt_group, reserved); FIELD(hl7c_adt_group, surviving);
  FIELD(hl7c_adt_group, aliases); FIELD(hl7c_adt_group, alias_count);
  STRUCT_LAYOUT(hl7c_adt_bed); FIELD(hl7c_adt_bed, hospital); FIELD(hl7c_adt_bed, unit); FIELD(hl7c_adt_bed, id); FIELD(hl7c_adt_bed, raw);
  STRUCT_LAYOUT(hl7c_adt_placement); FIELD(hl7c_adt_placement, visit); FIELD(hl7c_adt_placement, patient);
  FIELD(hl7c_adt_placement, account); FIELD(hl7c_adt_placement, bed); FIELD(hl7c_adt_placement, time_ns);
  FIELD(hl7c_adt_placement, has_time); FIELD(hl7c_adt_placement, source); FIELD(hl7c_adt_placement, placeholder);
  FIELD(hl7c_adt_placement, indexed);
  STRUCT_LAYOUT(hl7c_adt_closed); FIELD(hl7c_adt_closed, visit); FIELD(hl7c_adt_closed, patient); FIELD(hl7c_adt_closed, account);
  FIELD(hl7c_adt_closed, bed); FIELD(hl7c_adt_closed, start_time_ns); FIELD(hl7c_adt_closed, end_time_ns);
  FIELD(hl7c_adt_closed, has_start_time); FIELD(hl7c_adt_closed, source); FIELD(hl7c_adt_closed, placeholder);
  FIELD(hl7c_adt_closed, tombstone); FIELD(hl7c_adt_closed, seq);
  STRUCT_LAYOUT(hl7c_adt_top); FIELD(hl7c_adt_top, source); FIELD(hl7c_adt_top, has_t1); FIELD(hl7c_adt_top, has_t2);
  FIELD(hl7c_adt_top, reserved); FIELD(hl7c_adt_top, t1); FIELD(hl7c_adt_top, t2);
  STRUCT_LAYOUT(hl7c_adt_sink); FIELD(hl7c_adt_sink, lib); FIELD(hl7c_adt_sink, meta); FIELD(hl7c_adt_sink, group);
  FIELD(hl7c_adt_sink, placement); FIELD(hl7c_adt_sink, closed); FIELD(hl7c_adt_sink, top); FIELD(hl7c_adt_sink, time);
  STRUCT_LAYOUT(hl7c_adt_store); FIELD(hl7c_adt_store, size); FIELD(hl7c_adt_store, reserved); FIELD(hl7c_adt_store, ctx);
  FIELD(hl7c_adt_store, save_begin); FIELD(hl7c_adt_store, put_group); FIELD(hl7c_adt_store, put_placement);
  FIELD(hl7c_adt_store, put_top); FIELD(hl7c_adt_store, save_end); FIELD(hl7c_adt_store, load);
  FIELD(hl7c_adt_store, find_group); FIELD(hl7c_adt_store, put_merge); FIELD(hl7c_adt_store, put_closed);
  FIELD(hl7c_adt_store, find_closed); FIELD(hl7c_adt_store, rollback_closed); FIELD(hl7c_adt_store, put_time);
  FIELD(hl7c_adt_store, rollback_groups);
}

/* frugal: verifies ISS-186 */
/* frugal: verifies ISS-208 */
/* frugal: verifies REQ-077, REQ-076, ISS-405 */
/* frugal: verifies REQ-084 */
int main(int argc, char** argv) {
  if (argc == 2 && strcmp(argv[1], "layout") == 0) { print_layout(); return 0; }
  if (argc != 4 || strcmp(argv[1], "run") != 0) { fputs("usage: compat_client run PROFILE_JSON FIXTURES_DIR | layout\n", stderr); return 2; }
  int64_t plen = 0;
  char* profile = slurp_path(argv[2], &plen);
  flow_identity();
  flow_errors_and_empty_batch();
  flow_session(profile, plen, argv[3]);
  flow_site_extractor(profile, plen, argv[3]);
  flow_message();
  flow_validate();
  flow_no_extras();
  flow_extractor();
  flow_adt_store(profile, plen);
  free(profile);
  if (g_fail) { fprintf(stderr, "compat_client: %d check(s) failed\n", g_fail); return 1; }
  printf("compat_client: ok (pinned ABI %d against library ABI %d)\n", HL7C_ABI_VERSION, (int)hl7c_abi_version());
  return 0;
}
