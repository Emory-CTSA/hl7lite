/* Feature detection of a client built against the LIVE header, run against an OLDER library (ISS-186, ISS-369; docs/ABI_CHANGES.md,
 * "Compatibility test"), ABI 7 baseline. The documented pattern, in the order a client applies it:
 *   1. hl7c_abi_version() missing -> not an hl7core library; below the version the client needs -> refuse or fall back.
 *   2. an item added without a bump is detected by symbol presence (dlsym / GetProcAddress) before the first call
 *      (none yet in ABI 7: the site extractor calls are the version's own).
 * ABI 7 renamed every hl7c_profile* / hl7c_extractor_* call, so a client of the live header cannot use an ABI 6 library at all: it
 * is refused at step 1, and the old names are absent from an ABI 7 library.
 * No older library binary is guaranteed to exist, so this runs the pattern against the stand-ins built from older_lib_shim.c.
 * usage: detect_client SHIM_ABI6 SHIM_ABI7 NOT_HL7CORE
 */
#include <dlfcn.h>
#include <stdio.h>
#include <string.h>

#include "hl7core/cabi/hl7core_c.h"

typedef int32_t (*abi_fn)(void);
typedef int32_t (*count_fn)(const hl7c_parse_plan_extractor*);

/* dlsym returns an object pointer; the POSIX-sanctioned conversion to a function pointer avoids -Wpedantic */
#define SYM(type, h, name) sym_as_##type(dlsym((h), (name)))
#define DEF_SYM(type) static type sym_as_##type(void* p) { type f; memcpy(&f, &p, sizeof f); return f; }
DEF_SYM(abi_fn) DEF_SYM(count_fn)

typedef struct {
  int ok;              /* usable at all */
  int abi;
  int site_extractor;  /* the ABI 7 site extractor calls are there */
} caps_t;

/* frugal: ISS-186, ISS-369 */
static caps_t detect(void* h, int need_abi) {
  caps_t c = {0, 0, 0};
  abi_fn av = SYM(abi_fn, h, "hl7c_abi_version");
  if (!av) return c;                      /* step 1: not hl7core */
  c.abi = av();
  if (c.abi < need_abi) return c;         /* step 1: too old for this client */
  c.ok = 1;
  count_fn oc = SYM(count_fn, h, "hl7c_parse_plan_extractor_output_count");
  c.site_extractor = oc && oc(NULL) == 0;
  return c;
}

static int g_fail = 0;
#define EXPECT(cond) do { if (!(cond)) { fprintf(stderr, "detect_client: FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); ++g_fail; } } while (0)

/* frugal: verifies ISS-186, ISS-369 */
int main(int argc, char** argv) {
  if (argc != 4) { fputs("usage: detect_client SHIM_ABI6 SHIM_ABI7 NOT_HL7CORE\n", stderr); return 2; }
  void* h[3];
  for (int i = 0; i < 3; ++i) {
    h[i] = dlopen(argv[i + 1], RTLD_NOW | RTLD_LOCAL);
    if (!h[i]) { fprintf(stderr, "detect_client: %s\n", dlerror()); return 2; }
  }
  caps_t a6 = detect(h[0], 7), a7 = detect(h[1], 7), none = detect(h[2], 7);
  EXPECT(!a6.ok && a6.abi == 6 && !a6.site_extractor);                        /* an ABI 6 library: refused */
  EXPECT(dlsym(h[0], "hl7c_profile_kind_count") != NULL && dlsym(h[0], "hl7c_site_kind_count") == NULL);   /* it has the old names */
  EXPECT(a7.ok && a7.abi == 7 && a7.site_extractor);
  EXPECT(dlsym(h[1], "hl7c_profile_kind_count") == NULL);                    /* ... and an ABI 7 library only the new ones */
  EXPECT(!none.ok && none.abi == 0);                                         /* no hl7c_abi_version: refused */
  EXPECT(HL7C_ABI_VERSION >= 7);
  for (int i = 0; i < 3; ++i) dlclose(h[i]);
  if (g_fail) return 1;
  puts("detect_client: ok (abi6 refused, abi7 uses the site extractor, non-hl7core refused)");
  return 0;
}
