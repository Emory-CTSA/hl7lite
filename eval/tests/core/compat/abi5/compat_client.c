/* Minimal "old client" of the pinned ABI 5 header (ISS-186). Compiled against eval/tests/core/compat/abi5/hl7core_c.h ONLY (the live
 * include directory is not on its include path; see the __has_include guard) and linked against the CURRENT libhl7core_c.
 * It exercises the flows an older client uses and asserts the results the live tests (capi_test.cpp, legacy_rows_test.cpp) assert,
 * on the .hl7 files of eval/tests/python/fixtures; it does not use hl7core_testing or hl7core_bench_c.
 *
 * usage: compat_client run PROFILE_JSON FIXTURES_DIR   run the flows (exit 0 = all hold)
 *        compat_client layout                          print sizeof/alignof/offsetof of the pinned structs (snapshot format);
 *                                                      abi_surface_test compat compares them with the live layout
 * The struct table below is frozen with the baseline: a pinned header never changes, so neither does it.
 */
#if defined(__has_include)
#if __has_include(<hl7core/hl7core_c.h>)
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

static int64_t counter(const hl7c_session* s, int32_t group, const char* name) {
  for (int32_t i = 0, n = hl7c_session_counter_count(s, group); i < n; ++i) {
    const char* nm = NULL;
    int64_t v = 0;
    OK(hl7c_session_counter(s, group, i, &nm, &v));
    if (nm && strcmp(nm, name) == 0) return v;
  }
  return 0;
}

/* identity, schema, kinds */
static void flow_identity(void) {
  EXPECT(hl7c_abi_version() == HL7C_ABI_VERSION);
  int64_t n = 0;
  const char* js = hl7c_schema_json(&n);
  EXPECT(js && js[0] == '{' && n == (int64_t)strlen(js));
  EXPECT(hl7c_kind_count() >= HL7C_KIND_COUNT);   /* the live library may add kinds (additive); an old client knows its own */
  EXPECT(hl7c_kind_name(0) && strcmp(hl7c_kind_name(0), "adt_event") == 0);
  EXPECT(hl7c_kind_name(-1) == NULL);
  EXPECT(hl7c_kind_name(hl7c_kind_count()) == NULL);
}

/* error codes carry positions; batch access (info, data, offsets, validity) on an empty and a session-built batch */
static void flow_errors_and_empty_batch(void) {
  EXPECT(HL7C_OK == 0 && HL7C_E_ARG == 1 && HL7C_E_RANGE == 2 && HL7C_E_BINDING == 7);
  CODE(hl7c_batch_create(0, NULL), HL7C_E_ARG);
  hl7c_batch_free(NULL);
  hl7c_batch* b = NULL;
  CODE(hl7c_batch_create(999, &b), HL7C_E_RANGE);
  EXPECT(b == NULL);
  OK(hl7c_batch_create(HL7C_KIND_ALARM, &b));
  EXPECT(hl7c_batch_rows(b) == 0);
  hl7c_span sp;
  OK(hl7c_column_offsets(b, 2, -1, &sp));   /* control_id: string, rows + 1 == 1 */
  EXPECT(sp.len == 1);
  hl7c_column_desc d;
  CODE(hl7c_column_info(b, hl7c_batch_column_count(b), -1, &d), HL7C_E_RANGE);
  CODE(hl7c_column_info(b, 0, -1, NULL), HL7C_E_ARG);
  CODE(hl7c_column_info(NULL, 0, -1, &d), HL7C_E_ARG);
  hl7c_batch_free(b);
}

/* profile + session flows on eval/tests/python/fixtures (the live "c abi 5" tests) */
static void flow_session(const char* profile, int64_t plen, const char* dir) {
  hl7c_profile_error pe;
  hl7c_profile* p = NULL;
  CODE(hl7c_profile_load("{\"profile_format\":1,\"name\":\"t\"}", -1, &p, &pe), HL7C_E_PROFILE);
  EXPECT(p == NULL && strcmp(pe.name, "missing_key") == 0 && strcmp(pe.path, "/kinds") == 0);
  CODE(hl7c_profile_load(NULL, -1, &p, NULL), HL7C_E_ARG);
  OK(hl7c_profile_load(profile, plen, &p, &pe));
  EXPECT(p && strcmp(hl7c_profile_name(p), "emory") == 0 && strcmp(hl7c_profile_zone(p), "America/New_York") == 0);
  int32_t nk = hl7c_profile_kind_count(p), beds = 0, adt = 0;
  for (int32_t i = 0; i < nk; ++i) {
    hl7c_kind_info k;
    OK(hl7c_profile_kind(p, i, &k));
    if (k.family == HL7C_FAMILY_BED) ++beds;
    if (strcmp(k.name, "adt") == 0 && k.family == HL7C_FAMILY_ADT && k.schema_kind == HL7C_KIND_PATIENT_ADT_EVENT) ++adt;
  }
  EXPECT(beds == 3 && adt == 1);
  hl7c_kind_info ki;
  CODE(hl7c_profile_kind(p, nk, &ki), HL7C_E_RANGE);

  hl7c_session* s = NULL;
  const char* badk[] = {"vitals", "adt"};
  CODE(hl7c_session_create(p, badk, 2, 0, &s), HL7C_E_RANGE);
  const char* one[] = {"vitals"};
  OK(hl7c_session_create(p, one, 1, 0, &s));
  EXPECT(hl7c_session_bed_count(s) == 1 && strcmp(hl7c_session_bed_kind(s, 0), "vitals") == 0 && hl7c_session_bed_kind(s, 1) == NULL);
  hl7c_profile_free(p);   /* the session holds its own reference */
  int64_t vlen = 0;
  char* v = slurp(dir, "vitals.hl7", &vlen);
  hl7c_outcome o;
  OK(hl7c_session_add(s, v, vlen, 7, &o));
  EXPECT(o.kind_len == 6 && memcmp(o.kind, "vitals", 6) == 0);
  EXPECT(o.control_id_len == 7 && memcmp(o.control_id, "SYNVIT1", 7) == 0);
  EXPECT(o.error == HL7C_BED_OK && o.rows == 2);
  hl7c_batch* few[1];
  CODE(hl7c_session_take(s, NULL, 3), HL7C_E_ARG);
  CODE(hl7c_session_take(s, few, 1), HL7C_E_RANGE);
  hl7c_batch* t[3];   /* bed_count + 2: the form every ABI 5 client knows */
  OK(hl7c_session_take(s, t, 3));
  EXPECT(hl7c_batch_rows(t[0]) == 2 && hl7c_batch_rows(t[1]) == 0 && hl7c_batch_rows(t[2]) == 1);

  /* batch column access on the taken vitals batch: info, data, offsets, validity */
  int32_t nc = hl7c_batch_column_count(t[0]);
  EXPECT(nc > 0);
  int strings = 0, lists = 0, nullable = 0;
  for (int32_t c = 0; c < nc; ++c) {
    hl7c_column_desc d;
    hl7c_span data, offs, val;
    OK(hl7c_column_info(t[0], c, -1, &d));
    OK(hl7c_column_data(t[0], c, -1, &data));
    OK(hl7c_column_offsets(t[0], c, -1, &offs));
    OK(hl7c_column_validity(t[0], c, &val));
    EXPECT(d.name && d.name[0]);
    if (d.type == HL7C_T_STRING) { ++strings; EXPECT(offs.len == 3); }
    else if (d.is_list) { ++lists; EXPECT(offs.len == 3 && d.child_count > 0); }
    else if (d.elem_width > 0) EXPECT(data.len == 2 && data.elem_size == d.elem_width);
    if (d.nullable) { ++nullable; EXPECT(val.ptr && val.len >= 1); }
    else EXPECT(val.ptr == NULL && val.len == 0);
  }
  EXPECT(strings > 0 && nullable > 0);
  { hl7c_column_desc d; hl7c_span sp; hl7c_batch* ab = NULL;   /* adt_event: the last column is extras, a list with 7 children */
    OK(hl7c_batch_create(HL7C_KIND_ADT_EVENT, &ab));
    OK(hl7c_column_info(ab, hl7c_batch_column_count(ab) - 1, -1, &d));
    EXPECT(strcmp(d.name, "extras") == 0 && d.type == HL7C_T_EXTRAS && d.is_list == 1 && d.child_count == 7);
    CODE(hl7c_column_info(ab, 0, 99, &d), HL7C_E_RANGE);
    CODE(hl7c_column_data(ab, -1, -1, &sp), HL7C_E_RANGE);
    hl7c_batch_free(ab); }
  for (int i = 0; i < 3; ++i) hl7c_batch_free(t[i]);
  hl7c_session_free(s);
  free(v);

  /* add_buffer, counters, take with the extra message slots, resets */
  OK(hl7c_profile_load(profile, plen, &p, NULL));
  OK(hl7c_session_create(p, NULL, 0, 0, &s));
  EXPECT(hl7c_session_bed_count(s) == 3);
  int64_t clen = 0, added = 0;
  char* corpus = slurp(dir, "corpus_lf.hl7", &clen);
  OK(hl7c_session_add_buffer(s, corpus, clen, HL7C_SPLIT_AUTO, &added));
  EXPECT(added == 5);
  const char* junk = "XYZ|nope";
  OK(hl7c_session_add(s, junk, (int64_t)strlen(junk), 0, &o));
  EXPECT(o.error == HL7C_BED_PARSE && strcmp(hl7c_bed_error_name(o.error), "parse") == 0);
  EXPECT(hl7c_bed_error_name(hl7c_bed_error_count()) == NULL);
  hl7c_session_report r;
  OK(hl7c_session_get_report(s, &r));
  EXPECT(r.messages == 6 && r.p2b_obs >= 2);
  EXPECT(counter(s, HL7C_COUNTERS_ERRORS, "parse") == 1);
  EXPECT(counter(s, HL7C_COUNTERS_ROWS, "adt") == 1 && counter(s, HL7C_COUNTERS_ROWS, "vitals") > 0);
  EXPECT(hl7c_session_counter_count(s, HL7C_COUNTERS_PATIENT_TO_BED) == 5);
  { const char* nm = NULL; int64_t val = 0;
    CODE(hl7c_session_counter(s, 9, 0, &nm, &val), HL7C_E_RANGE);
    EXPECT(hl7c_session_counter_count(s, 9) == 0); }
  int32_t nb = hl7c_session_bed_count(s);
  hl7c_batch* tk[3 + 2 + HL7C_SESSION_TAKE_MESSAGES];
  OK(hl7c_session_take(s, tk, nb + 2 + HL7C_SESSION_TAKE_MESSAGES));
  int64_t bed_rows = 0;
  for (int i = 0; i < nb; ++i) bed_rows += hl7c_batch_rows(tk[i]);
  EXPECT(bed_rows == counter(s, HL7C_COUNTERS_ROWS, "vitals") + counter(s, HL7C_COUNTERS_ROWS, "alarm") + counter(s, HL7C_COUNTERS_ROWS, "waveform"));
  EXPECT(hl7c_batch_rows(tk[nb]) == 1 && hl7c_batch_rows(tk[nb + 1]) == r.p2b_obs);
  EXPECT(hl7c_batch_rows(tk[nb + 3]) == 1);   /* message_error: the XYZ message */
  for (int i = 0; i < nb + 4; ++i) hl7c_batch_free(tk[i]);
  hl7c_session_reset_report(s);
  hl7c_session_reset_stream(s);
  OK(hl7c_session_get_report(s, &r));
  EXPECT(r.messages == 0 && hl7c_session_counter_count(s, HL7C_COUNTERS_ERRORS) == 0);
  hl7c_session_free(s);
  hl7c_profile_free(p);
  hl7c_session_free(NULL);
  hl7c_profile_free(NULL);
  free(corpus);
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

/* plan extractor: create/bind/store_message/store_rows/report (the live "c abi extractor" test) */
static void flow_extractor(void) {
  static const char msg[] =
      "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rPID|1||123||N^M||19800203|F\r"
      "OBX|1|NM|X||72.5|bpm\rOBX|2|ST|X||hello\\F\\world||\rOBX|3|NM|Y||80|mg~x\rZXY|1|a^b|c~d\r";
  const int64_t mlen = (int64_t)sizeof msg - 1;
  const hl7c_column_spec cols[] = {{"value", HL7C_T_FLOAT32, HL7C_T_FLOAT32, 1}, {"t", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, 1},
                                   {"p", HL7C_T_UINT8, HL7C_T_UINT8, 1}, {"z", HL7C_T_INT16, HL7C_T_INT16, 1},
                                   {"ex", HL7C_T_EXTRAS, HL7C_T_EXTRAS, 0}};
  hl7c_extractor* e = NULL;
  CODE(hl7c_extractor_create("{", -1, &e), HL7C_E_PROFILE);
  OK(hl7c_extractor_create(NULL, -1, &e));
  OK(hl7c_extractor_bind(e, "OBX", 5, 0, 1));
  OK(hl7c_extractor_bind(e, "MSH", 7, 1, 3));
  CODE(hl7c_extractor_bind(e, "TOOLONG", 7, 1, 3), HL7C_E_ARG);
  OK(hl7c_extractor_set_extras(e, 4));
  for (int rows = 0; rows < 2; ++rows) {
    hl7c_batch* b = NULL;
    OK(hl7c_batch_create_columns(cols, 5, &b));
    if (rows) OK(hl7c_extractor_store_rows(e, b, msg, mlen, "OBX"));
    else OK(hl7c_extractor_store_message(e, b, msg, mlen));
    EXPECT(hl7c_batch_rows(b) == (rows ? 3 : 1));
    hl7c_span d, v, o;
    OK(hl7c_column_data(b, 0, -1, &d));
    OK(hl7c_column_validity(b, 0, &v));
    EXPECT(d.elem_size == 4 && d.len == hl7c_batch_rows(b) && v.ptr);
    float f0 = 0;
    memcpy(&f0, d.ptr, 4);
    if (rows) {
      EXPECT(f0 == 72.5f);
      EXPECT((((const uint8_t*)v.ptr)[0] & 1) && !((((const uint8_t*)v.ptr)[0] >> 1) & 1) && ((((const uint8_t*)v.ptr)[0] >> 2) & 1));   /* "hello" is null */
    }
    OK(hl7c_column_offsets(b, 4, -1, &o));
    EXPECT(o.len == hl7c_batch_rows(b) + 1);
    hl7c_report r;
    OK(hl7c_extractor_report(e, &r));
    EXPECT(r.rows == hl7c_batch_rows(b) && r.undecoded > 0 && r.records == 1);
    hl7c_extractor_reset_report(e);
    OK(hl7c_extractor_report(e, &r));
    EXPECT(r.records == 0 && r.rows == 0);
    hl7c_batch_free(b);
  }
  hl7c_batch* b = NULL;
  const hl7c_column_spec wide[] = {cols[0], cols[1], cols[2], cols[3], cols[4], {"extra_col", HL7C_T_FLOAT32, HL7C_T_FLOAT32, 1}};
  OK(hl7c_batch_create_columns(wide, 6, &b));
  hl7c_status st = hl7c_extractor_store_message(e, b, msg, mlen);
  EXPECT(st.code == HL7C_E_BINDING && st.position == 5);
  hl7c_batch_free(b);
  OK(hl7c_batch_create_columns(cols, 5, &b));
  CODE(hl7c_extractor_store_message(e, b, "not hl7", 7), HL7C_E_PARSE);
  CODE(hl7c_extractor_store_message(NULL, b, "x", 1), HL7C_E_ARG);
  EXPECT(hl7c_batch_rows(b) == 0);
  hl7c_batch_free(b);
  hl7c_extractor_free(e);
  hl7c_extractor_free(NULL);

  /* item kinds and dictionaries (ABI 3) */
  const hl7c_column_spec kc[] = {{"k0", HL7C_T_UINT16, HL7C_T_UINT16, 1}, {"k1", HL7C_T_UINT16, HL7C_T_UINT16, 1},
                                 {"k2", HL7C_T_UINT16, HL7C_T_UINT16, 1}, {"k3", HL7C_T_UINT16, HL7C_T_UINT16, 1},
                                 {"d_msh3", HL7C_T_UINT16, HL7C_T_UINT16, 1}, {"ex", HL7C_T_EXTRAS, HL7C_T_EXTRAS, 0}};
  OK(hl7c_extractor_create(NULL, -1, &e));
  OK(hl7c_extractor_bind_kind(e, HL7C_ITEM_PARTITION_KEY, 0, 4));
  OK(hl7c_extractor_bind_kind(e, HL7C_ITEM_DICT_MSH3, 4, 1));
  CODE(hl7c_extractor_bind_kind(e, 0, 0, 1), HL7C_E_RANGE);
  CODE(hl7c_extractor_set_dictionaries(e, 16), HL7C_E_RANGE);
  OK(hl7c_extractor_set_extras(e, 5));
  OK(hl7c_extractor_set_dictionaries(e, 4));   /* MSH-3 */
  OK(hl7c_batch_create_columns(kc, 6, &b));
  OK(hl7c_extractor_store_message(e, b, msg, mlen));
  const char* text = NULL;
  int64_t tl = 0;
  OK(hl7c_extractor_dictionary_text(e, HL7C_ITEM_DICT_MSH3, 2, &text, &tl));
  EXPECT(tl == 3 && memcmp(text, "APP", 3) == 0);
  hl7c_extractor_clear_dictionaries(e);
  hl7c_batch_free(b);
  hl7c_extractor_free(e);
}

/* legacy rows (ABI 4) */
static void flow_rows(const char* profile, int64_t plen, const char* dir) {
  hl7c_rows* r = NULL;
  CODE(hl7c_rows_create("{}", 2, &r), HL7C_E_PROFILE);
  EXPECT(r == NULL);
  OK(hl7c_rows_create(profile, plen, &r));
  CODE(hl7c_rows_option(r, 99, "x", ""), HL7C_E_RANGE);
  OK(hl7c_rows_option(r, HL7C_ROWS_OPT_SIGNAL_TYPE, "monitoring of patient", NULL));
  hl7c_batch* bs[HL7C_ROWS_BATCH_COUNT];
  for (int32_t k = 0; k < HL7C_ROWS_BATCH_COUNT; ++k) OK(hl7c_rows_batch_create(k, &bs[k]));
  int32_t kind = 0, error = 0;
  int64_t rows = 0, vlen = 0;
  char* v = slurp(dir, "vitals.hl7", &vlen);
  OK(hl7c_extract_message(r, bs, v, vlen, &kind, &error, &rows));
  EXPECT(kind == 1 && error == 0 && rows == 2);
  EXPECT(hl7c_batch_rows(bs[1]) == 2 && hl7c_batch_rows(bs[HL7C_ROWS_PAT]) == 2);
  hl7c_batch* tmp = bs[0];
  bs[0] = bs[1]; bs[1] = tmp;
  CODE(hl7c_extract_message(r, bs, v, vlen, &kind, &error, &rows), HL7C_E_BINDING);
  EXPECT(strcmp(hl7c_rows_kind_name(3), "waveform") == 0 && hl7c_rows_kind_name(4) == NULL);
  for (int32_t k = 0; k < HL7C_ROWS_BATCH_COUNT; ++k) hl7c_batch_free(bs[k]);
  hl7c_rows_free(r);
  free(v);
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
  STRUCT_LAYOUT(hl7c_report); FIELD(hl7c_report, records); FIELD(hl7c_report, rows); FIELD(hl7c_report, typed); FIELD(hl7c_report, extras);
  FIELD(hl7c_report, rounded); FIELD(hl7c_report, too_wide); FIELD(hl7c_report, bad); FIELD(hl7c_report, undecoded);
  FIELD(hl7c_report, escaped_names); FIELD(hl7c_report, error); FIELD(hl7c_report, first_too_wide_index); FIELD(hl7c_report, first_too_wide_pos);
  STRUCT_LAYOUT(hl7c_profile_error); FIELD(hl7c_profile_error, code); FIELD(hl7c_profile_error, name); FIELD(hl7c_profile_error, offset);
  FIELD(hl7c_profile_error, path);
  STRUCT_LAYOUT(hl7c_kind_info); FIELD(hl7c_kind_info, name); FIELD(hl7c_kind_info, output); FIELD(hl7c_kind_info, family);
  FIELD(hl7c_kind_info, schema_kind);
  STRUCT_LAYOUT(hl7c_outcome); FIELD(hl7c_outcome, kind); FIELD(hl7c_outcome, kind_len); FIELD(hl7c_outcome, control_id);
  FIELD(hl7c_outcome, control_id_len); FIELD(hl7c_outcome, error); FIELD(hl7c_outcome, rows);
  STRUCT_LAYOUT(hl7c_session_report); FIELD(hl7c_session_report, messages); FIELD(hl7c_session_report, rounded);
  FIELD(hl7c_session_report, too_wide); FIELD(hl7c_session_report, bad); FIELD(hl7c_session_report, empty);
  FIELD(hl7c_session_report, p2b_obs); FIELD(hl7c_session_report, p2b_null_pid); FIELD(hl7c_session_report, p2b_null_time);
}

/* frugal: verifies ISS-186 */
int main(int argc, char** argv) {
  if (argc == 2 && strcmp(argv[1], "layout") == 0) { print_layout(); return 0; }
  if (argc != 4 || strcmp(argv[1], "run") != 0) { fputs("usage: compat_client run PROFILE_JSON FIXTURES_DIR | layout\n", stderr); return 2; }
  int64_t plen = 0;
  char* profile = slurp_path(argv[2], &plen);
  flow_identity();
  flow_errors_and_empty_batch();
  flow_session(profile, plen, argv[3]);
  flow_split();
  flow_extractor();
  flow_rows(profile, plen, argv[3]);
  free(profile);
  if (g_fail) { fprintf(stderr, "compat_client: %d check(s) failed\n", g_fail); return 1; }
  printf("compat_client: ok (pinned ABI %d against library ABI %d)\n", HL7C_ABI_VERSION, (int)hl7c_abi_version());
  return 0;
}
