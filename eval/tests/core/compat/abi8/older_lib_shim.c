/* Stand-in for an OLDER hl7core_c build (ISS-186), ABI 8 baseline. Built two ways with -DSHIM_ABI=N; it exports only what that
 * library would: hl7c_abi_version and, for ABI 8, hl7c_message_create and hl7c_validate_severity (calls added at ABI 8); for ABI 7
 * hl7c_split_buffer (removed at ABI 8, ISS-409) and hl7c_parse_plan_extractor_output_count. Compiled against the pinned header so
 * the ABI 8 signatures are the baseline's. */
#include "hl7core_c.h"

HL7C_API int32_t hl7c_abi_version(void) { return SHIM_ABI; }
#if SHIM_ABI >= 8
HL7C_API hl7c_status hl7c_message_create(hl7c_message** out) { hl7c_status s = {HL7C_E_INTERNAL, -1}; if (out) *out = NULL; return s; }
HL7C_API int32_t hl7c_validate_severity(int32_t code) { return code == 1 ? HL7C_VALIDATE_WARNING : HL7C_VALIDATE_ERROR; }
#else
HL7C_API int32_t hl7c_split_buffer(void) { return 0; }   /* the ABI 7 call; its signature is not in the pinned header */
HL7C_API int32_t hl7c_parse_plan_extractor_output_count(const hl7c_parse_plan_extractor* e) { (void)e; return 0; }
#endif
