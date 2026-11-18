/* Stand-in for an OLDER hl7core_c build (ISS-186, ISS-369), ABI 7 baseline. Built two ways with -DSHIM_ABI=N; it exports only what
 * that library would: hl7c_abi_version and, for ABI 7, hl7c_site_kind_count and hl7c_parse_plan_extractor_output_count (the
 * renamed and the added calls of ABI 7); for ABI 6 the call this one was named before the rename (hl7c_profile_kind_count).
 * Compiled against the pinned header so the ABI 7 signatures are the baseline's. */
#include "hl7core_c.h"

HL7C_API int32_t hl7c_abi_version(void) { return SHIM_ABI; }
#if SHIM_ABI >= 7
HL7C_API int32_t hl7c_site_kind_count(const hl7c_site* p) { (void)p; return 4; }
HL7C_API int32_t hl7c_parse_plan_extractor_output_count(const hl7c_parse_plan_extractor* e) { (void)e; return 0; }
#else
HL7C_API int32_t hl7c_profile_kind_count(const void* p) { (void)p; return 4; }
#endif
