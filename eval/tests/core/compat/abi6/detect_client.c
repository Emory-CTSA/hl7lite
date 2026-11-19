/* Feature detection of a client built against the LIVE header, run against an OLDER library (ISS-186; docs/ABI_CHANGES.md,
 * "Compatibility test"), ABI 6 baseline. The documented pattern, in the order a client applies it:
 *   1. hl7c_abi_version() missing -> not an hl7core library; below the version the client needs -> refuse or fall back.
 *   2. an item added without a bump is detected by symbol presence (dlsym / GetProcAddress) before the first call
 *      (here: hl7c_session_add_many missing -> one hl7c_session_add per message);
 *   3. a behavior added to an existing function is detected by its documented error and retried in the old form
 *      (here: an hl7c_enum_name group the library does not know -> NULL -> the client does without it).
 * No older library binary is guaranteed to exist, so this runs the pattern against the stand-ins built from older_lib_shim.c.
 * usage: detect_client SHIM_ABI5 SHIM_ABI6_OLD SHIM_ABI6_CURRENT NOT_HL7CORE
 */
#include <dlfcn.h>
#include <stdio.h>
#include <string.h>

#include "hl7core/hl7core_c.h"

typedef int32_t (*abi_fn)(void);
typedef hl7c_status (*take_fn)(hl7c_session*, hl7c_batch**, int32_t);
typedef int32_t (*count_fn)(const hl7c_session*);
typedef const char* (*enum_fn)(hl7c_enum_group, uint32_t);
typedef hl7c_status (*add_fn)(hl7c_session*, const char*, int64_t, int64_t, hl7c_outcome*);
typedef hl7c_status (*many_fn)(hl7c_session*, const char* const*, const size_t*, const int64_t*, size_t, hl7c_outcome*);

/* dlsym returns an object pointer; the POSIX-sanctioned conversion to a function pointer avoids -Wpedantic */
#define SYM(type, h, name) sym_as_##type(dlsym((h), (name)))
#define DEF_SYM(type) static type sym_as_##type(void* p) { type f; memcpy(&f, &p, sizeof f); return f; }
DEF_SYM(abi_fn) DEF_SYM(take_fn) DEF_SYM(count_fn) DEF_SYM(enum_fn) DEF_SYM(add_fn) DEF_SYM(many_fn)

typedef struct {
  int ok;              /* usable at all */
  int abi;
  int sessions;        /* the ABI 6 session calls are there and take() accepts bed_count + HL7C_SESSION_TAKE_FIXED */
  int add_many;        /* step 2: the batch add is present (else one add per message) */
  int session_error_names; /* step 3: the HL7C_ENUM_SESSION_ERROR group is known (else HL7C_E_ARG: no names) */
  int added;           /* messages added through whichever path was detected */
} caps_t;

/* frugal: ISS-186 */
/* frugal: ISS-208 */
static caps_t detect(void* h, int need_abi) {
  caps_t c = {0, 0, 0, 0, 0, 0};
  abi_fn av = SYM(abi_fn, h, "hl7c_abi_version");
  if (!av) return c;                      /* step 1: not hl7core */
  c.abi = av();
  if (c.abi < need_abi) return c;         /* step 1: too old for this client */
  c.ok = 1;
  take_fn take = SYM(take_fn, h, "hl7c_session_take");
  count_fn nb = SYM(count_fn, h, "hl7c_session_bed_count");
  add_fn add = SYM(add_fn, h, "hl7c_session_add");
  many_fn many = SYM(many_fn, h, "hl7c_session_add_many");   /* step 2 */
  enum_fn en = SYM(enum_fn, h, "hl7c_enum_name");
  if (take && nb && add && en) {
    hl7c_batch* out[16];
    c.sessions = take(NULL, out, nb(NULL) + HL7C_SESSION_TAKE_FIXED).code == HL7C_OK;
    const char* msgs[3] = {"MSH|a", "MSH|b", "MSH|c"};
    const size_t lens[3] = {5, 5, 5};
    hl7c_outcome oc[3];
    c.add_many = many != NULL;
    if (many) {
      if (many(NULL, msgs, lens, NULL, 3, oc).code == HL7C_OK) c.added = 3;
    } else {
      for (int i = 0; i < 3; ++i) c.added += add(NULL, msgs[i], (int64_t)lens[i], i, &oc[i]).code == HL7C_OK;
    }
    c.session_error_names = en(HL7C_ENUM_SESSION_ERROR, 0) != NULL;   /* step 3: unknown group -> NULL */
  }
  return c;
}

static int g_fail = 0;
#define EXPECT(cond) do { if (!(cond)) { fprintf(stderr, "detect_client: FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); ++g_fail; } } while (0)

/* frugal: verifies ISS-186 */
int main(int argc, char** argv) {
  if (argc != 5) { fputs("usage: detect_client SHIM_ABI5 SHIM_ABI6_OLD SHIM_ABI6_CURRENT NOT_HL7CORE\n", stderr); return 2; }
  void* h[4];
  for (int i = 0; i < 4; ++i) {
    h[i] = dlopen(argv[i + 1], RTLD_NOW | RTLD_LOCAL);
    if (!h[i]) { fprintf(stderr, "detect_client: %s\n", dlerror()); return 2; }
  }
  caps_t a5 = detect(h[0], 6), old6 = detect(h[1], 6), cur6 = detect(h[2], 6), none = detect(h[3], 6);
  EXPECT(!a5.ok && a5.abi == 5);                                                   /* below the needed version: refused */
  EXPECT(old6.ok && old6.abi == 6 && old6.sessions);                              /* the one take() form */
  EXPECT(!old6.add_many && old6.added == 3);                                       /* missing additive symbol: per-message add */
  EXPECT(!old6.session_error_names);                                                   /* unknown group: documented NULL */
  EXPECT(cur6.ok && cur6.sessions && cur6.add_many && cur6.added == 3 && cur6.session_error_names);
  EXPECT(!none.ok && none.abi == 0);                                               /* no hl7c_abi_version: refused */
  EXPECT(HL7C_ABI_VERSION >= 6);
  for (int i = 0; i < 4; ++i) dlclose(h[i]);
  if (g_fail) return 1;
  puts("detect_client: ok (abi5 refused, old abi6 falls back to add / no group, current abi6 uses add_many, non-hl7core refused)");
  return 0;
}
