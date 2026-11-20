/* Benchmark / diagnostic scan hooks (ISS-184; formerly hl7core_c.h, ISS-157, ISS-166, ISS-180). Parse only, no rows, no
 * session; counts are aggregated over the call. Built on the public C++ parse API and hl7core::split_buffer (tools/io): not part of the
 * hl7core C ABI and not installed. Link hl7core_bench_c. Return codes are hl7c_status of hl7core_c.h.
 * Each message is parsed into one reused Message and walked; a message that does not parse is counted in errors and in
 * nothing else. */
#ifndef HL7CORE_BENCH_SCAN_C_H
#define HL7CORE_BENCH_SCAN_C_H

#include <stdint.h>

#include "hl7core/cabi/hl7core_c.h"

#ifdef __cplusplus
extern "C" {
#endif

#define HL7C_SCAN_TOKENIZE 0 /* segments, OBX segments, values = 1 + the '~' and '^' bytes of each non-empty OBX-5 */
#define HL7C_SCAN_EXTRACT 1  /* also: OBX-5 numbers decoded (OBX-2 NM or NA, float32), the repetition sizes of other OBX-5, the
                              * field sizes of PID, PV1 and OBR, all summed into sink */
#define HL7C_SCAN_TOKENIZE_PURE 2 /* count ONLY messages, errors and segments; obx, values, numbers and sink stay 0 */
typedef struct hl7c_scan_counts {
  int64_t messages;  /* messages scanned */
  int64_t errors;    /* of them, not parsed */
  int64_t segments, obx, values;
  int64_t numbers;   /* extract: OBX-5 numbers decoded (parsed tokens) */
  double sink;       /* extract: sum of the decoded numbers and of the sizes above; 0 for tokenize */
} hl7c_scan_counts;

/* n messages msgs[i] of lens[i] bytes; *out is overwritten. */
hl7c_status hl7c_scan_messages(const char* const* msgs, const int64_t* lens, int64_t n, int32_t mode, hl7c_scan_counts* out);
/* A whole-file buffer split as hl7core::split_buffer (split = the HL7IO_SPLIT_* values of hl7core/io/split.h), then scanned as hl7c_scan_messages. */
hl7c_status hl7c_scan_buffer(const char* buf, int64_t len, int32_t split, int32_t mode, hl7c_scan_counts* out);

#ifdef __cplusplus
}
#endif
#endif
