/* ISS-219 (R23): pure-C reference for glue_bench.py. Same messages (hl7io_split_buffer BLANK, first N), same per-message
 * work as the glues: "single" = hl7c_session_add with an outcome; "group" = one hl7c_session_add_many call with outcomes
 * (ABI 6; the outcome carries the per-message patient_to_bed count add_list reads); "take" = hl7c_session_take of all
 * batches (free untimed). Fresh session per repeat.
 * usage: c_ref PROFILE CORPUS N REPEATS  ->  one line: single_us=.. group_us=.. take_us=.. messages=..  (us per message) */
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

#include "hl7core/cabi/hl7core_c.h"
#include "hl7core/io/split.h"   /* ISS-409: hl7io_split_buffer (tools/io), exported by the glue library beside hl7c_* */

static char* slurp(const char* path, long* n) {
  FILE* f = fopen(path, "rb");
  if (!f) return NULL;
  fseek(f, 0, SEEK_END);
  *n = ftell(f);
  fseek(f, 0, SEEK_SET);
  char* b = malloc((size_t)*n + 1);
  if (b && fread(b, 1, (size_t)*n, f) != (size_t)*n) { free(b); b = NULL; }
  fclose(f);
  return b;
}

static double now(void) {
  struct timespec t;
  clock_gettime(CLOCK_MONOTONIC, &t);
  return (double)t.tv_sec + 1e-9 * (double)t.tv_nsec;
}

static void die(const char* what, hl7c_status s) {
  if (s.code) { fprintf(stderr, "c_ref: %s: code %d position %lld\n", what, s.code, (long long)s.position); exit(2); }
}

static void split_or_die(int32_t rc) {
  if (rc) { fprintf(stderr, "c_ref: split: code %d\n", (int)rc); exit(2); }
}

/* mode 0: one add per message; mode 1: one add_many for all n (source_offset = index in both) */
static void add_all(hl7c_session* s, int mode, const char* const* msgs, const size_t* lens, int64_t n, hl7c_outcome* oc) {
  if (mode == 1) {
    die("add_many", hl7c_session_add_many(s, msgs, lens, NULL, (size_t)n, oc));
    return;
  }
  for (int64_t i = 0; i < n; ++i) die("add", hl7c_session_add(s, msgs[i], (int64_t)lens[i], i, oc));
}

int main(int argc, char** argv) {
  if (argc != 5) { fprintf(stderr, "usage: c_ref PROFILE CORPUS N REPEATS\n"); return 2; }
  long plen = 0, blen = 0;
  char* prof = slurp(argv[1], &plen);
  char* buf = slurp(argv[2], &blen);
  if (!prof || !buf) { fprintf(stderr, "c_ref: cannot read inputs\n"); return 2; }
  int64_t want = atoll(argv[3]), total = 0;
  const int reps = atoi(argv[4]);
  split_or_die(hl7io_split_buffer(buf, blen, HL7IO_SPLIT_BLANK, NULL, NULL, 0, &total, NULL));
  int64_t* off = malloc(sizeof(int64_t) * (size_t)(total ? total : 1));
  int64_t* len = malloc(sizeof(int64_t) * (size_t)(total ? total : 1));
  split_or_die(hl7io_split_buffer(buf, blen, HL7IO_SPLIT_BLANK, off, len, total, &total, NULL));
  const int64_t n = want < total ? want : total;
  const char** msgs = malloc(sizeof(char*) * (size_t)(n ? n : 1));
  const char** tiny_msgs = malloc(sizeof(char*) * (size_t)(n ? n : 1));
  size_t* lens = malloc(sizeof(size_t) * (size_t)(n ? n : 1));
  size_t* tiny_lens = malloc(sizeof(size_t) * (size_t)(n ? n : 1));
  hl7c_outcome* oc = malloc(sizeof(hl7c_outcome) * (size_t)(n ? n : 1));
  for (int64_t i = 0; i < n; ++i) {
    msgs[i] = buf + off[i];
    lens[i] = (size_t)len[i];
    tiny_msgs[i] = "X";
    tiny_lens[i] = 1;
  }
  hl7c_site* p = NULL;
  hl7c_site_error pe;
  die("profile", hl7c_site_load(prof, plen, &p, &pe));
  double best[3] = {1e30, 1e30, 1e30};
  for (int r = 0; r < reps; ++r) {
    for (int mode = 0; mode < 2; ++mode) {
      hl7c_session* s = NULL;
      die("session", hl7c_session_create(p, NULL, 0, 0, &s));
      double t0 = now();
      add_all(s, mode, msgs, lens, n, oc);
      double t1 = now();
      if (t1 - t0 < best[mode]) best[mode] = t1 - t0;
      if (mode == 1) {
        const int32_t nb = hl7c_session_bed_count(s) + HL7C_SESSION_TAKE_FIXED;
        hl7c_batch* out[64];
        double t2 = now();
        die("take", hl7c_session_take(s, out, nb));
        double t3 = now();  /* free not timed: the Python glues free when the views die, outside the timed take() */
        for (int32_t k = 0; k < nb; ++k) hl7c_batch_free(out[k]);
        if (t3 - t2 < best[2]) best[2] = t3 - t2;
      }
      hl7c_session_free(s);
    }
  }
  /* Isolated call cost: a 1-byte message "X" is a parse reject (nothing stored), so the C work is near zero. */
  double tiny[2] = {1e30, 1e30};
  for (int r = 0; r < reps; ++r) {
    for (int mode = 0; mode < 2; ++mode) {
      hl7c_session* s = NULL;
      die("session", hl7c_session_create(p, NULL, 0, 0, &s));
      double t0 = now();
      add_all(s, mode, tiny_msgs, tiny_lens, n, oc);
      double t1 = now();
      if (t1 - t0 < tiny[mode]) tiny[mode] = t1 - t0;
      hl7c_session_free(s);
    }
  }
  printf("single_us=%.4f group_us=%.4f take_us=%.4f tiny_single_us=%.4f tiny_group_us=%.4f messages=%lld\n",
         1e6 * best[0] / (double)n, 1e6 * best[1] / (double)n, 1e6 * best[2] / (double)n, 1e6 * tiny[0] / (double)n,
         1e6 * tiny[1] / (double)n, (long long)n);
  hl7c_site_free(p);
  free(oc); free(tiny_lens); free(lens); free(tiny_msgs); free(msgs);
  free(off); free(len); free(buf); free(prof);
  return 0;
}
