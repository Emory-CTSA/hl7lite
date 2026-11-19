/* ctest abi_version_configured_matches_library: the ABI version CMake parsed from hl7core_c.h (argv[1], HL7C_LIVE_ABI) must
 * equal hl7c_abi_version() of the built library. Guards the parse that selects the current compat baseline (ISS-208: the
 * old regex `[0-9]+` matched the 7 of HL7C, so every baseline looked current). */
#include <stdio.h>
#include <stdlib.h>

#include "hl7core/cabi/hl7core_c.h"

/* frugal: verifies REQ-069 */
int main(int argc, char** argv) {
  if (argc != 2 || argv[1][0] == '\0') { fputs("abi_version_check: usage: abi_version_check CONFIGURED_ABI (empty: parse failed)\n", stderr); return 2; }
  char* end = NULL;
  const long configured = strtol(argv[1], &end, 10);
  const int32_t lib = hl7c_abi_version();
  if (*end != '\0' || configured != (long)lib) {
    fprintf(stderr, "abi_version_check: configured ABI '%s' != library ABI %d\n", argv[1], (int)lib);
    return 1;
  }
  printf("abi_version_check: ok (ABI %d)\n", (int)lib);
  return 0;
}
