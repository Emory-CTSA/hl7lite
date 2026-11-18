/* Clean-install consumer (REQ-069): find_package(hl7core) + the C ABI only. */
#include <stdio.h>
#include "hl7core/cabi/hl7core_c.h"

int main(void) {
  int64_t n = 0;
  const char* js = hl7c_schema_json(&n);
  if (hl7c_abi_version() != HL7C_ABI_VERSION) { puts("abi mismatch"); return 1; }
  if (!js || n <= 0) { puts("empty schema"); return 1; }
  printf("abi=%d records=%d schema_bytes=%lld\n", (int)hl7c_abi_version(), (int)HL7C_RECORD_COUNT, (long long)n);
  return 0;
}
