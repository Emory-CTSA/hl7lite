/* Three-layer conformance suite (R26): the plain-C runner. Uses only hl7core_c.h (profile, session, extractor, batch and
 * column calls); writes OUTDIR/session.canon and OUTDIR/extract.canon by the protocol of
 * eval/tests/core/conformance/conformance_test.cpp and prints "session <digest>" / "extract <digest>". eval/tests/core/c/conformance.cmake
 * compares the files with eval/tests/fixtures/conformance/expected.
 * usage: conformance_client PROFILE_JSON OUTDIR EXPECTED_DIR|- FIXTURE.hl7...   (fixtures in file-name order; the ctest
 * script globs them; "-" skips the comparison)
 */
#include "canon_writer.h"

static char* slurp(const char* path, size_t* n) {
  FILE* f = fopen(path, "rb");
  if (!f) { fprintf(stderr, "conformance_client: cannot read %s\n", path); exit(2); }
  cw_buf b = {0};
  char t[4096];
  size_t k;
  while ((k = fread(t, 1, sizeof t, f)) > 0) cw_put(&b, t, k);
  fclose(f);
  cw_putc(&b, '\0');
  *n = b.n - 1;
  return b.p;
}

static const char* base_name(const char* p) {
  const char* s = p;
  for (const char* q = p; *q; ++q)
    if (*q == '/' || *q == '\\') s = q + 1;
  return s;
}

/* CRLF / LF -> CR, trailing CRs dropped (in place). */
static size_t to_message(char* m, size_t n) {
  size_t w = 0;
  for (size_t i = 0; i < n; ++i) {
    if (m[i] == '\r' && i + 1 < n && m[i + 1] == '\n') continue;
    m[w++] = m[i] == '\n' ? '\r' : m[i];
  }
  while (w > 0 && m[w - 1] == '\r') --w;
  return w;
}

static void put_kv(cw_buf* b, const char* k, int64_t v) { cw_putc(b, ' '); cw_puts(b, k); cw_putc(b, '='); cw_put_i64(b, v); }

static void take_line(cw_buf* out, const char* label, const hl7c_batch* bt) {
  cw_puts(out, "# take "); cw_puts(out, label); put_kv(out, "rows", hl7c_batch_row_count(bt)); cw_putc(out, '\n');
  cw_write_batch(out, bt);
}

static void write_file(const char* dir, const char* name, const cw_buf* b) {
  char path[4096];
  snprintf(path, sizeof path, "%s/%s", dir, name);
  FILE* f = fopen(path, "wb");
  if (!f || fwrite(b->p, 1, b->n, f) != b->n || fclose(f) != 0) { fprintf(stderr, "conformance_client: cannot write %s\n", path); exit(2); }
}

/* ISS-214: hl7c_batch_create (empty batch of a generated kind) and the bed error names from plain C. */
/* frugal: ISS-214 */
static void abi_extras(const hl7c_batch* message_error) {
  int32_t kind = -1;
  const char* rn = NULL;
  for (uint32_t k = 0; (rn = hl7c_enum_name(HL7C_ENUM_RECORD, k)) != NULL; ++k)
    if (strcmp(rn, "message_error") == 0) kind = (int32_t)k;
  if (kind < 0) { fputs("conformance_client: no message_error kind\n", stderr); exit(1); }
  hl7c_batch* e = NULL;
  CW_CHECK(hl7c_batch_create(kind, &e));   /* frugal: ISS-214 */
  if (hl7c_batch_row_count(e) != 0 || hl7c_batch_column_count(e) != hl7c_batch_column_count(message_error)) {
    fputs("conformance_client: hl7c_batch_create: not an empty message_error batch\n", stderr);
    exit(1);
  }
  for (int32_t c = 0; c < hl7c_batch_column_count(e); ++c) {
    hl7c_column_desc a, b;
    CW_CHECK(hl7c_column_info(e, c, -1, &a));
    CW_CHECK(hl7c_column_info(message_error, c, -1, &b));
    if (strcmp(a.name, b.name) != 0 || a.type != b.type || a.nullable != b.nullable) {
      fprintf(stderr, "conformance_client: hl7c_batch_create: column %d differs from the session's\n", (int)c);
      exit(1);
    }
  }
  cw_buf empty = {0};
  cw_write_batch(&empty, e);
  hl7c_batch_free(e);
  hl7c_batch* bad = NULL;
  if (empty.n != 0 || hl7c_batch_create(-1, &bad).code != HL7C_E_RANGE || bad != NULL ||
      hl7c_batch_create(HL7C_RECORD_COUNT, &bad).code != HL7C_E_RANGE || hl7c_batch_create(0, NULL).code != HL7C_E_ARG) {
    fputs("conformance_client: hl7c_batch_create: range / argument checks failed\n", stderr);
    exit(1);
  }
  free(empty.p);
  /* hl7c_enum_name: names for 0.. until NULL; NULL for (uint32_t)-1 and for an unknown group */
  /* ISS-225: every group up to the last is contiguous from 0 and non-empty; HL7C_ENUM_TIME alone has a gap
   * (retired slots 7 and 8 -> NULL, 9 "no_zone") */
  for (int g = HL7C_ENUM_RECORD; g <= HL7C_ENUM_PARSE_ERROR; ++g) {  /* ISS-242: through the last group */
    uint32_t n = 0, names = 0, nulls = 0;
    const char* nm;
    if (g == 5) {  /* ABI 8: 5 retired (was SPLIT, ISS-409) */
      if (hl7c_enum_name((hl7c_enum_group)g, 0) != NULL) { fputs("conformance_client: hl7c_enum_name: retired group not NULL\n", stderr); exit(1); }
      continue;
    }
    for (; n < 64; ++n) {
      nm = hl7c_enum_name((hl7c_enum_group)g, n);
      if (!nm) { if (g == HL7C_ENUM_TIME && n < 10) { ++nulls; continue; } break; }
      if (nm[0] == '\0' && g != HL7C_ENUM_SN_COMPARATOR && g != HL7C_ENUM_SN_SEPARATOR) {  /* the SN tables name code 0 "" */ fputs("conformance_client: hl7c_enum_name: empty name\n", stderr); exit(1); }
      ++names;
    }
    if (names < 1 || n >= 64 || hl7c_enum_name((hl7c_enum_group)g, UINT32_MAX) != NULL ||
        (g == HL7C_ENUM_RECORD && n != (uint32_t)HL7C_RECORD_COUNT) ||
        (g == HL7C_ENUM_TAKE && n != (uint32_t)HL7C_SESSION_TAKE_FIXED) ||
        (g == HL7C_ENUM_ITEM_KIND && n != 12) || (g == HL7C_ENUM_SITE_ERROR && n != 20) || (g == HL7C_ENUM_PARSE_ERROR && n != 6) || (g == HL7C_ENUM_VALIDATE && n != 15) ||
        (g == HL7C_ENUM_SN_COMPARATOR && n != 7) || (g == HL7C_ENUM_SN_SEPARATOR && n != 6) ||
        (g == HL7C_ENUM_WARN && n != (uint32_t)HL7C_WARN_COUNT) || (g == HL7C_ENUM_FAMILY && n != 3) ||
        (g == HL7C_ENUM_TIME && (n != 10 || nulls != 2 || hl7c_enum_name(HL7C_ENUM_TIME, 7) || hl7c_enum_name(HL7C_ENUM_TIME, 8) ||
                                 !hl7c_enum_name(HL7C_ENUM_TIME, 9))) ||
        (g != HL7C_ENUM_TIME && nulls != 0)) {
      fputs("conformance_client: hl7c_enum_name: bad range\n", stderr);
      exit(1);
    }
  }
  if (hl7c_enum_name((hl7c_enum_group)99, 0) != NULL) {
    fputs("conformance_client: hl7c_enum_name: unknown group not NULL\n", stderr);
    exit(1);
  }
}

static void run_session(const char* profile_path, int nfx, char** fx, char** msgs, size_t* lens, cw_buf* out) {
  size_t plen;
  char* pj = slurp(profile_path, &plen);
  hl7c_site* p = NULL;
  hl7c_site_error pe;
  CW_CHECK(hl7c_site_load(pj, (int64_t)plen, &p, &pe));
  free(pj);
  hl7c_session* s = NULL;
  CW_CHECK(hl7c_session_create(p, NULL, 0, 0, &s));
  hl7c_site_free(p);   /* the session holds its own reference */
  /* one hl7c_session_add_many call: message i gets source_offset i (= the protocol's file index) */
  hl7c_outcome* oc = calloc((size_t)nfx, sizeof *oc);
  if (!oc) exit(2);
  CW_CHECK(hl7c_session_add_many(s, (const char* const*)msgs, lens, NULL, (size_t)nfx, oc));   /* frugal: ISS-208 */
  for (int i = 0; i < nfx; ++i) {
    const hl7c_outcome o = oc[i];
    const char* en = hl7c_enum_name(HL7C_ENUM_SESSION_ERROR, (uint32_t)o.error);
    if (!en) { fputs("conformance_client: no bed error name\n", stderr); exit(1); }
    cw_puts(out, "# add "); cw_puts(out, base_name(fx[i]));
    cw_puts(out, " kind="); cw_put(out, o.kind, (size_t)o.kind_len);
    cw_puts(out, " error="); cw_puts(out, en);
    put_kv(out, "rows", o.rows);
    cw_puts(out, " cid="); cw_put(out, o.control_id, (size_t)o.control_id_len);
    cw_putc(out, '\n');
  }
  free(oc);
  const int32_t nbed = hl7c_session_bed_count(s);
  const int32_t n = nbed + HL7C_SESSION_TAKE_FIXED;
  hl7c_batch** bs = calloc((size_t)n, sizeof *bs);
  if (!bs) exit(2);
  CW_CHECK(hl7c_session_take(s, bs, n));
  for (int32_t i = 0; i < n; ++i) {
    const char* label = i < nbed ? NULL : hl7c_enum_name(HL7C_ENUM_TAKE, (uint32_t)(i - nbed));   /* frugal: ISS-225 */
    if (i < nbed) CW_CHECK(hl7c_session_bed_kind(s, i, &label));
    take_line(out, label, bs[i]);
  }
  abi_extras(bs[n - 1]);
  for (int32_t i = 0; i < n; ++i) hl7c_batch_free(bs[i]);
  free(bs);
  /* the one counter enumeration -> "# report" (messages, numbers.*) and one line per group, keys in enumeration order */
  static const char* const rep[] = {"messages", "numbers.rounded", "numbers.too_wide", "numbers.bad", "numbers.empty",
                                    "numbers.first_too_wide_index", "numbers.first_too_wide_pos"};   /* ISS-223 */
  cw_puts(out, "# report");
  for (int k = 0; k < 7; ++k) {
    const char* name = NULL;
    int64_t v = 0;
    int32_t i = 0;
    int found = 0;
    while (!found && hl7c_session_counter(s, i++, &name, &v).code == HL7C_OK) found = strcmp(name, rep[k]) == 0;
    if (!found) { fprintf(stderr, "conformance_client: no counter %s\n", rep[k]); exit(1); }
    put_kv(out, strchr(rep[k], '.') ? strchr(rep[k], '.') + 1 : rep[k], v);
  }
  cw_putc(out, '\n');
  static const char* const groups[] = {"rows", "errors", "time", "patient_to_bed"};
  for (int g = 0; g < 4; ++g) {
    const size_t gl = strlen(groups[g]);
    cw_puts(out, "# "); cw_puts(out, groups[g]);
    const char* name = NULL;
    int64_t v = 0;
    hl7c_status st;
    int32_t i = 0;
    while ((st = hl7c_session_counter(s, i, &name, &v)).code == HL7C_OK) {
      if (strncmp(name, groups[g], gl) == 0 && name[gl] == '.') put_kv(out, name + gl + 1, v);
      ++i;
    }
    if (st.code != HL7C_E_RANGE || st.position != i) { fputs("conformance_client: hl7c_session_counter: bad end\n", stderr); exit(1); }
    cw_putc(out, '\n');
  }
  hl7c_session_free(s);
}

static void run_extract(int nfx, char** fx, char** msgs, size_t* lens, cw_buf* out) {
  /* the fixed binding set of conformance_test.cpp */
  const hl7c_column_spec cols[] = {
      {"msh7_ts", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, 1}, {"msh7_digits", HL7C_T_UINT8, HL7C_T_UINT8, 1},
      {"msh7_zone", HL7C_T_INT16, HL7C_T_INT16, 1},             {"obx2_code", HL7C_T_UINT8, HL7C_T_UINT8, 1},
      {"obx2_raw", HL7C_T_STRING, HL7C_T_STRING, 1},            {"obx3_dict", HL7C_T_UINT16, HL7C_T_UINT16, 1},
      {"value", HL7C_T_FLOAT32, HL7C_T_FLOAT32, 1},             {"extras", HL7C_T_EXTRAS, HL7C_T_EXTRAS, 0}};
  hl7c_parse_plan_extractor* e = NULL;
  CW_CHECK(hl7c_parse_plan_extractor_create(NULL, -1, &e));
  CW_CHECK(hl7c_parse_plan_extractor_set_dictionaries(e, 1));
  CW_CHECK(hl7c_parse_plan_extractor_bind(e, "MSH", 7, 0, 3));
  CW_CHECK(hl7c_parse_plan_extractor_bind(e, "OBX", 2, 3, 2));
  CW_CHECK(hl7c_parse_plan_extractor_bind_kind(e, HL7C_ITEM_DICT_OBX3, 5, 1));
  CW_CHECK(hl7c_parse_plan_extractor_bind(e, "OBX", 5, 6, 1));
  CW_CHECK(hl7c_parse_plan_extractor_set_extras(e, 7));
  for (int i = 0; i < nfx; ++i) {
    hl7c_batch* b = NULL;
    CW_CHECK(hl7c_batch_create_columns(cols, 8, &b));
    const hl7c_status st = hl7c_parse_plan_extractor_store(e, b, msgs[i], (int64_t)lens[i], "OBX", 0);
    cw_puts(out, "# store "); cw_puts(out, base_name(fx[i]));
    put_kv(out, "code", st.code); put_kv(out, "rows", hl7c_batch_row_count(b));
    cw_putc(out, '\n');
    cw_write_batch(out, b);
    hl7c_batch_free(b);
  }
  cw_puts(out, "# report");
  {
    static const char* const keys[] = {"records", "rows", "typed", "extras", "numbers.rounded", "numbers.too_wide", "numbers.bad",
                                       "undecoded", "escaped_names"};
    for (size_t k = 0; k < sizeof keys / sizeof keys[0]; ++k) {
      int64_t v = 0;
      for (int32_t c = 0;; ++c) {
        const char* nm; int64_t cv;
        CW_CHECK(hl7c_parse_plan_extractor_counter(e, c, &nm, &cv));
        if (strcmp(nm, keys[k]) == 0) { v = cv; break; }
      }
      put_kv(out, strchr(keys[k], '.') ? strchr(keys[k], '.') + 1 : keys[k], v);
    }
  }
  cw_puts(out, "\n# dict_obx3");
  for (uint32_t i = 2;; ++i) {
    const char* t; int64_t n;
    CW_CHECK(hl7c_parse_plan_extractor_dictionary_text(e, HL7C_ITEM_DICT_OBX3, i, &t, &n));
    if (n == 0) break;
    cw_putc(out, ' '); cw_put_i64(out, (int64_t)i); cw_putc(out, '='); cw_put(out, t, (size_t)n);
  }
  cw_putc(out, '\n');
  hl7c_parse_plan_extractor_free(e);
}

/* 0 when got equals the file EXPECTED/name, else prints the first differing line and returns 1. */
static int compare(const char* dir, const char* name, const cw_buf* got) {
  char path[4096];
  snprintf(path, sizeof path, "%s/%s", dir, name);
  size_t nw;
  char* want = slurp(path, &nw);
  int rc = 0;
  if (nw != got->n || memcmp(want, got->p, nw) != 0) {
    size_t i = 0, ls = 0, line = 1;
    while (i < nw && i < got->n && want[i] == got->p[i]) {
      if (want[i] == '\n') { ++line; ls = i + 1; }
      ++i;
    }
    size_t we = ls, ge = ls;
    while (we < nw && want[we] != '\n') ++we;
    while (ge < got->n && got->p[ge] != '\n') ++ge;
    printf("%s: C output differs from %s at line %zu\n  want: %.*s\n  got:  %.*s\n", name, path, line,
           (int)(we - ls), ls < nw ? want + ls : "", (int)(ge - ls), ls < got->n ? got->p + ls : "");
    rc = 1;
  }
  free(want);
  return rc;
}

/* 0 when EXPECTED/digests.txt has "<name> <digest>". */
static int check_digest(const char* dir, const char* name, uint64_t d) {
  char path[4096], line[256];
  snprintf(path, sizeof path, "%s/digests.txt", dir);
  snprintf(line, sizeof line, "%s %016" PRIx64 "\n", name, d);
  size_t n;
  char* t = slurp(path, &n);
  const int rc = strstr(t, line) ? 0 : 1;
  if (rc) printf("digest mismatch: '%s %016" PRIx64 "' not in %s\n", name, d, path);
  free(t);
  return rc;
}

/* frugal: verifies REQ-069 */
/* frugal: verifies ISS-214 */
/* frugal: verifies ISS-242 (enum groups through FAMILY) */
int main(int argc, char** argv) {
  if (argc < 5) { fputs("usage: conformance_client PROFILE_JSON OUTDIR EXPECTED_DIR|- FIXTURE.hl7...\n", stderr); return 2; }
  if (hl7c_abi_version() != HL7C_ABI_VERSION) { fputs("conformance_client: ABI version mismatch\n", stderr); return 2; }
  const char* expected = argv[3];
  const int nfx = argc - 4;
  char** fx = argv + 4;
  char** msgs = calloc((size_t)nfx, sizeof *msgs);
  size_t* lens = calloc((size_t)nfx, sizeof *lens);
  if (!msgs || !lens) return 2;
  for (int i = 0; i < nfx; ++i) {
    size_t n;
    msgs[i] = slurp(fx[i], &n);
    lens[i] = to_message(msgs[i], n);
  }
  cw_buf ses = {0}, ext = {0};
  run_session(argv[1], nfx, fx, msgs, lens, &ses);
  run_extract(nfx, fx, msgs, lens, &ext);
  write_file(argv[2], "session.canon", &ses);
  write_file(argv[2], "extract.canon", &ext);
  const uint64_t ds = cw_fnv1a64(ses.p, ses.n), de = cw_fnv1a64(ext.p, ext.n);
  printf("session %016" PRIx64 "\nextract %016" PRIx64 "\n", ds, de);
  int rc = 0;
  if (strcmp(expected, "-") != 0) {
    rc |= compare(expected, "session.canon", &ses);
    rc |= compare(expected, "extract.canon", &ext);
    rc |= check_digest(expected, "session", ds);
    rc |= check_digest(expected, "extract", de);
  }
  for (int i = 0; i < nfx; ++i) free(msgs[i]);
  free(msgs); free(lens); free(ses.p); free(ext.p);
  return rc;
}
