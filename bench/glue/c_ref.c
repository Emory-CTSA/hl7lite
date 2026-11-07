/* ISS-219 (R23): pure-C reference for glue_bench.py. Same messages (hl7c_split_buffer BLANK, first N), same per-message
 * work as the glues: "single" = hl7c_session_add with an outcome; "group" = add + hl7c_session_get_report (the per-message
 * patient_to_bed delta add_list reads); "take" = hl7c_session_take of all batches (free untimed). Fresh session per repeat.
 * usage: c_ref PROFILE CORPUS N REPEATS  ->  one line: single_us=.. group_us=.. take_us=.. messages=..  (us per message) */
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

#include "hl7core_c.h"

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

int main(int argc, char** argv) {
  if (argc != 5) { fprintf(stderr, "usage: c_ref PROFILE CORPUS N REPEATS\n"); return 2; }
  long plen = 0, blen = 0;
  char* prof = slurp(argv[1], &plen);
  char* buf = slurp(argv[2], &blen);
  if (!prof || !buf) { fprintf(stderr, "c_ref: cannot read inputs\n"); return 2; }
  int64_t want = atoll(argv[3]), total = 0;
  const int reps = atoi(argv[4]);
  die("split", hl7c_split_buffer(buf, blen, HL7C_SPLIT_BLANK, NULL, NULL, 0, &total));
  int64_t* off = malloc(sizeof(int64_t) * (size_t)total);
  int64_t* len = malloc(sizeof(int64_t) * (size_t)total);
  die("split", hl7c_split_buffer(buf, blen, HL7C_SPLIT_BLANK, off, len, total, &total));
  const int64_t n = want < total ? want : total;
  hl7c_profile* p = NULL;
  hl7c_profile_error pe;
  die("profile", hl7c_profile_load(prof, plen, &p, &pe));
  double best[3] = {1e30, 1e30, 1e30};
  for (int r = 0; r < reps; ++r) {
    for (int mode = 0; mode < 2; ++mode) {
      hl7c_session* s = NULL;
      die("session", hl7c_session_create(p, NULL, 0, 0, &s));
      hl7c_outcome o;
      hl7c_session_report rep;
      double t0 = now();
      for (int64_t i = 0; i < n; ++i) {
        die("add", hl7c_session_add(s, buf + off[i], len[i], i, &o));
        if (mode == 1) die("report", hl7c_session_get_report(s, &rep));
      }
      double t1 = now();
      if (t1 - t0 < best[mode]) best[mode] = t1 - t0;
      if (mode == 1) {
        const int32_t nb = hl7c_session_bed_count(s) + 2 + HL7C_SESSION_TAKE_MESSAGES;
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
      hl7c_outcome o;
      hl7c_session_report rep;
      double t0 = now();
      for (int64_t i = 0; i < n; ++i) {
        die("add", hl7c_session_add(s, "X", 1, i, &o));
        if (mode == 1) die("report", hl7c_session_get_report(s, &rep));
      }
      double t1 = now();
      if (t1 - t0 < tiny[mode]) tiny[mode] = t1 - t0;
      hl7c_session_free(s);
    }
  }
  printf("single_us=%.4f group_us=%.4f take_us=%.4f tiny_single_us=%.4f tiny_group_us=%.4f messages=%lld\n",
         1e6 * best[0] / (double)n, 1e6 * best[1] / (double)n, 1e6 * best[2] / (double)n, 1e6 * tiny[0] / (double)n,
         1e6 * tiny[1] / (double)n, (long long)n);
  hl7c_profile_free(p);
  free(off); free(len); free(buf); free(prof);
  return 0;
}
