/* Feature detection of a client built against the LIVE header, run against an OLDER library (ISS-186; docs/ABI_CHANGES.md,
 * "Compatibility test"), ABI 8 baseline. The documented pattern, in the order a client applies it:
 *   1. hl7c_abi_version() missing -> not an hl7core library; below the version the client needs -> refuse or fall back.
 *   2. an item added without a bump is detected by symbol presence (dlsym / GetProcAddress) before the first call
 *      (none yet in ABI 8: the message and validate calls are the version's own).
 * ABI 8 removed hl7c_split_buffer and changed enum groups, so a client of the live header refuses an ABI 7 library at step 1.
 * No older library binary is guaranteed to exist, so this runs the pattern against the stand-ins built from older_lib_shim.c.
 * usage: detect_client SHIM_ABI7 SHIM_ABI8 NOT_HL7CORE
 */
#include <dlfcn.h>
#include <stdio.h>
#include <string.h>

#include "hl7core/cabi/hl7core_c.h"

typedef int32_t (*abi_fn)(void);
typedef int32_t (*severity_fn)(int32_t);

/* dlsym returns an object pointer; the POSIX-sanctioned conversion to a function pointer avoids -Wpedantic */
#define SYM(type, h, name) sym_as_##type(dlsym((h), (name)))
#define DEF_SYM(type) static type sym_as_##type(void* p) { type f; memcpy(&f, &p, sizeof f); return f; }
DEF_SYM(abi_fn) DEF_SYM(severity_fn)

typedef struct {
  int ok;        /* usable at all */
  int abi;
  int message;   /* the ABI 8 message handle is there */
  int validate;  /* the ABI 8 validation calls are there */
} caps_t;

/* frugal: ISS-186 */
static caps_t detect(void* h, int need_abi) {
  caps_t c = {0, 0, 0, 0};
  abi_fn av = SYM(abi_fn, h, "hl7c_abi_version");
  if (!av) return c;                      /* step 1: not hl7core */
  c.abi = av();
  if (c.abi < need_abi) return c;         /* step 1: too old for this client */
  c.ok = 1;
  c.message = dlsym(h, "hl7c_message_create") != NULL;
  severity_fn sv = SYM(severity_fn, h, "hl7c_validate_severity");
  c.validate = sv && sv(1) == HL7C_VALIDATE_WARNING;
  return c;
}

static int g_fail = 0;
#define EXPECT(cond) do { if (!(cond)) { fprintf(stderr, "detect_client: FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); ++g_fail; } } while (0)

/* frugal: verifies ISS-186 */
int main(int argc, char** argv) {
  if (argc != 4) { fputs("usage: detect_client SHIM_ABI7 SHIM_ABI8 NOT_HL7CORE\n", stderr); return 2; }
  void* h[3];
  for (int i = 0; i < 3; ++i) {
    h[i] = dlopen(argv[i + 1], RTLD_NOW | RTLD_LOCAL);
    if (!h[i]) { fprintf(stderr, "detect_client: %s\n", dlerror()); return 2; }
  }
  caps_t a7 = detect(h[0], 8), a8 = detect(h[1], 8), none = detect(h[2], 8);
  EXPECT(!a7.ok && a7.abi == 7 && !a7.message);                                 /* an ABI 7 library: refused */
  EXPECT(dlsym(h[0], "hl7c_split_buffer") != NULL && dlsym(h[0], "hl7c_message_create") == NULL);   /* it has the old call */
  EXPECT(a8.ok && a8.abi == 8 && a8.message && a8.validate);
  EXPECT(dlsym(h[1], "hl7c_split_buffer") == NULL);                            /* ... and an ABI 8 library not */
  EXPECT(!none.ok && none.abi == 0);                                           /* no hl7c_abi_version: refused */
  EXPECT(HL7C_ABI_VERSION >= 8);
  for (int i = 0; i < 3; ++i) dlclose(h[i]);
  if (g_fail) return 1;
  puts("detect_client: ok (abi7 refused, abi8 has message and validate, non-hl7core refused)");
  return 0;
}
