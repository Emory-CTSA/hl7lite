/* Stand-in for an OLDER hl7core_c build (ISS-186), ABI 6 baseline. Built three ways with -DSHIM_ABI=N -DSHIM_ADD_MANY=0|1
 * -DSHIM_GROUPS=G; it exports only what that library would: hl7c_abi_version and (ABI 6) hl7c_enum_name (groups below G;
 * NULL for a later group), hl7c_session_bed_count, hl7c_session_add, hl7c_session_take (n = 3 + HL7C_SESSION_TAKE_FIXED)
 * and, with SHIM_ADD_MANY, hl7c_session_add_many: the shape of an ABI 6 library built before a later additive call/group.
 * Compiled against the pinned header so its signatures are the baseline's. */
#include "hl7core_c.h"

HL7C_API int32_t hl7c_abi_version(void) { return SHIM_ABI; }
#if SHIM_ABI >= 6
static hl7c_status st(int32_t code, int64_t pos) {
  hl7c_status s;
  s.code = code;
  s.position = pos;
  return s;
}
HL7C_API const char* hl7c_enum_name(hl7c_enum_group group, uint32_t index) {
  static const char* const names[] = {"record", "session_error"};
  if ((int)group < 0 || (int)group >= SHIM_GROUPS || index != 0) return 0;
  return names[group];
}
HL7C_API int32_t hl7c_session_bed_count(const hl7c_session* s) { (void)s; return 3; }
HL7C_API hl7c_status hl7c_session_add(hl7c_session* s, const char* msg, int64_t len, int64_t source_offset, hl7c_outcome* out) {
  (void)s; (void)msg; (void)len; (void)source_offset;
  if (out) {
    out->kind = "x"; out->kind_len = 1; out->control_id = ""; out->control_id_len = 0;
    out->error = HL7C_SESSION_OK; out->rows = 1; out->patient_to_bed = 0;
  }
  return st(HL7C_OK, -1);
}
#if SHIM_ADD_MANY
HL7C_API hl7c_status hl7c_session_add_many(hl7c_session* s, const char* const* msgs, const size_t* lens,
                                           const int64_t* offsets, size_t n, hl7c_outcome* out) {
  for (size_t i = 0; i < n; ++i)
    hl7c_session_add(s, msgs[i], (int64_t)lens[i], offsets ? offsets[i] : (int64_t)i, out ? out + i : 0);
  return st(HL7C_OK, -1);
}
#endif
HL7C_API hl7c_status hl7c_session_take(hl7c_session* s, hl7c_batch** out, int32_t n) {
  (void)s;
  if (n != 3 + HL7C_SESSION_TAKE_FIXED) return st(HL7C_E_RANGE, n);
  for (int32_t i = 0; i < n; ++i) out[i] = (hl7c_batch*)0;
  return st(HL7C_OK, -1);
}
#endif
