/* Test support, not part of the hl7core C ABI: seeded synthetic batch (REQ-035, REQ-022), ISS-182.
 * Links from hl7core_testing; the batch is released with hl7c_batch_free from hl7core_c.h. */
#ifndef HL7CORE_TESTING_FIXTURES_C_H
#define HL7CORE_TESTING_FIXTURES_C_H

#include "hl7core/cabi/hl7core_c.h"

#ifdef __cplusplus
extern "C" {
#endif

/* frugal: ISS-182 */
HL7C_API hl7c_status hl7c_fixture_batch(int32_t kind, uint64_t seed, hl7c_batch** out);

#ifdef __cplusplus
}
#endif
#endif
