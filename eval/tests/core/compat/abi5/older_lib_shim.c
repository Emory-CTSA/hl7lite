/* Stand-in for an OLDER hl7core_c build (ISS-186). Built three ways with -DSHIM_ABI=N -DSHIM_TAKE_SLOTS=0|1; it exports only what that
 * older library would: abi_version, kind_count and (ABI 5) the session calls, without the newer additive items (no
 * hl7c_extractor_dictionary_text; hl7c_session_take refuses the bed_count + 4 form with HL7C_E_RANGE unless SHIM_TAKE_SLOTS).
 * Compiled against the pinned header so its signatures are the baseline's. */
#include "hl7core_c.h"

HL7C_API int32_t hl7c_abi_version(void) { return SHIM_ABI; }
HL7C_API int32_t hl7c_kind_count(void) { return HL7C_KIND_COUNT; }
#if SHIM_ABI >= 5
HL7C_API int32_t hl7c_session_bed_count(const hl7c_session* s) { (void)s; return 3; }
HL7C_API hl7c_status hl7c_session_take(hl7c_session* s, hl7c_batch** out, int32_t n) {
  hl7c_status st = {HL7C_OK, -1};
  (void)s;
  if (n != 5 && !(SHIM_TAKE_SLOTS && n == 5 + HL7C_SESSION_TAKE_MESSAGES)) { st.code = HL7C_E_RANGE; return st; }
  for (int32_t i = 0; i < n; ++i) out[i] = (hl7c_batch*)0;
  return st;
}
#endif
