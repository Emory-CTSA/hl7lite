/* Feature detection of a client built against the LIVE header, run against an OLDER library (ISS-186; docs/ABI_CHANGES.md,
 * "Compatibility test"). The documented pattern, in the order a client applies it:
 *   1. hl7c_abi_version() missing -> not an hl7core library; below the version the client needs -> refuse or fall back.
 *   2. an item added without a bump is detected by symbol presence (dlsym / GetProcAddress) before the first call;
 *   3. a behavior added to an existing function is detected by its documented error (HL7C_E_RANGE) and retried in the old form.
 * No older library binary is guaranteed to exist, so this runs the pattern against the stand-ins built from older_lib_shim.c.
 * usage: detect_client SHIM_ABI4 SHIM_ABI5_OLD SHIM_ABI5_CURRENT NOT_HL7CORE
 */
#include <dlfcn.h>
#include <stdio.h>
#include <string.h>

#include "hl7core/hl7core_c.h"

typedef int32_t (*abi_fn)(void);
typedef hl7c_status (*take_fn)(hl7c_session*, hl7c_batch**, int32_t);
typedef int32_t (*count_fn)(const hl7c_session*);

/* dlsym returns an object pointer; the POSIX-sanctioned conversion to a function pointer avoids -Wpedantic */
#define SYM(type, h, name) sym_as_##type(dlsym((h), (name)))
#define DEF_SYM(type) static type sym_as_##type(void* p) { type f; memcpy(&f, &p, sizeof f); return f; }
DEF_SYM(abi_fn) DEF_SYM(take_fn) DEF_SYM(count_fn)

typedef struct {
  int ok;                 /* usable at all */
  int abi;
  int has_dictionary_text;   /* additive function present */
  int take_with_messages;    /* 1: bed_count + 4 accepted, 0: fell back to bed_count + 2 */
  int sessions;
} caps_t;

/* frugal: ISS-186 */
static caps_t detect(void* h, int need_abi) {
  caps_t c = {0, 0, 0, 0, 0};
  abi_fn av = SYM(abi_fn, h, "hl7c_abi_version");
  if (!av) return c;                      /* step 1: not hl7core */
  c.abi = av();
  if (c.abi < 4) return c;
  c.ok = 1;
  c.has_dictionary_text = dlsym(h, "hl7c_extractor_dictionary_text") != NULL;   /* step 2 */
  c.sessions = c.abi >= need_abi && dlsym(h, "hl7c_session_take") && dlsym(h, "hl7c_session_bed_count");
  if (c.sessions) {                       /* step 3 */
    take_fn take = SYM(take_fn, h, "hl7c_session_take");
    count_fn nb = SYM(count_fn, h, "hl7c_session_bed_count");
    hl7c_batch* out[16];
    int32_t n = nb(NULL);   /* a real client probes with its own session; the stand-ins ignore it */
    c.take_with_messages = take(NULL, out, n + 2 + HL7C_SESSION_TAKE_MESSAGES).code == HL7C_OK;
    if (!c.take_with_messages && take(NULL, out, n + 2).code != HL7C_OK) c.sessions = 0;
  }
  return c;
}

static int g_fail = 0;
#define EXPECT(cond) do { if (!(cond)) { fprintf(stderr, "detect_client: FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); ++g_fail; } } while (0)

/* frugal: verifies ISS-186 */
int main(int argc, char** argv) {
  if (argc != 5) { fputs("usage: detect_client SHIM_ABI4 SHIM_ABI5_OLD SHIM_ABI5_CURRENT NOT_HL7CORE\n", stderr); return 2; }
  void* h[4];
  for (int i = 0; i < 4; ++i) {
    h[i] = dlopen(argv[i + 1], RTLD_NOW | RTLD_LOCAL);
    if (!h[i]) { fprintf(stderr, "detect_client: %s\n", dlerror()); return 2; }
  }
  caps_t a4 = detect(h[0], 5), old5 = detect(h[1], 5), cur5 = detect(h[2], 5), none = detect(h[3], 5);
  EXPECT(a4.ok && a4.abi == 4 && !a4.sessions);                                    /* below the needed version: no session API */
  EXPECT(old5.ok && old5.abi == 5 && old5.sessions && !old5.has_dictionary_text);  /* missing additive symbol, old take form */
  EXPECT(old5.take_with_messages == 0);                                            /* E_RANGE -> bed_count + 2 fallback */
  EXPECT(cur5.ok && cur5.sessions && cur5.take_with_messages == 1);                /* the new form is used when accepted */
  EXPECT(!none.ok && none.abi == 0);                                               /* no hl7c_abi_version: refused */
  EXPECT(HL7C_ABI_VERSION >= 5);
  for (int i = 0; i < 4; ++i) dlclose(h[i]);
  if (g_fail) return 1;
  puts("detect_client: ok (abi4 refused, old abi5 falls back, current abi5 uses the new form, non-hl7core refused)");
  return 0;
}
