/* Stand-in for an OLDER hl7core_c build (ISS-186), ABI 9 baseline. Built two ways with -DSHIM_ABI=N; it exports only what that
 * library would: hl7c_abi_version, hl7c_message_create and hl7c_validate_severity (calls added at ABI 8 and kept). ABI 9 added no
 * call (it renamed a record, a flag, an outcome field and a counter group), so an ABI 8 library differs only by its version.
 * Compiled against the pinned header so the signatures are the baseline's. */
#include "hl7core_c.h"

HL7C_API int32_t hl7c_abi_version(void) { return SHIM_ABI; }
HL7C_API hl7c_status hl7c_message_create(hl7c_message** out) { hl7c_status s = {HL7C_E_INTERNAL, -1}; if (out) *out = NULL; return s; }
HL7C_API int32_t hl7c_validate_severity(int32_t code) { return code == 1 ? HL7C_VALIDATE_WARNING : HL7C_VALIDATE_ERROR; }
