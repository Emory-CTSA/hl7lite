/* Stand-in for an OLDER hl7core_c build (ISS-186), ABI 10 baseline. Built two ways with -DSHIM_ABI=N; it exports only what that
 * library would: hl7c_abi_version, hl7c_message_create and hl7c_validate_severity (calls added at ABI 8 and kept) and, for ABI 10,
 * hl7c_session_attach_adt_store (the ADT store, REQ-084). Compiled against the pinned header so the signatures are the baseline's. */
#include "hl7core_c.h"

HL7C_API int32_t hl7c_abi_version(void) { return SHIM_ABI; }
HL7C_API hl7c_status hl7c_message_create(hl7c_message** out) { hl7c_status s = {HL7C_E_INTERNAL, -1}; if (out) *out = NULL; return s; }
HL7C_API int32_t hl7c_validate_severity(int32_t code) { return code == 1 ? HL7C_VALIDATE_WARNING : HL7C_VALIDATE_ERROR; }
#if SHIM_ABI >= 10
HL7C_API hl7c_status hl7c_session_attach_adt_store(hl7c_session* s, const hl7c_adt_store* store, const char* feed, int64_t feed_len,
                                                   int32_t role, uint64_t checkpoint_every) {
  hl7c_status r = {HL7C_E_ARG, 0};
  (void)s; (void)store; (void)feed; (void)feed_len; (void)role; (void)checkpoint_every;
  return r;
}
#endif
