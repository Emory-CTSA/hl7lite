// Cold definitions of the site types (ISS-402, Q6): declared in core/parse/include/hl7core/parse/site_types.hpp, kept out of
// session.cpp so that file holds only the per-message path.
#include <array>
#include <cstddef>
#include <string_view>

#include "hl7core/parse/site_types.hpp"

namespace hl7core {

// frugal: ISS-225
const char* session_err_name(SessionErr e) {
  static constexpr const char* kNames[] = {
#define HL7CORE_X(n, r) #n,
      HL7CORE_SESSION_ERRORS(HL7CORE_X)
#undef HL7CORE_X
  };
  static_assert(sizeof(kNames) / sizeof(kNames[0]) == static_cast<std::size_t>(kSessionErrCount));
  const auto i = static_cast<unsigned>(e);
  return i < static_cast<unsigned>(kSessionErrCount) ? kNames[i] : "?";
}

int record_id_for_name(std::string_view record) {
  if (record == "numeric_sample") return HL7C_RECORD_NUMERIC_SAMPLE;
  if (record == "alarm") return HL7C_RECORD_ALARM;
  if (record == "waveform_segment") return HL7C_RECORD_WAVEFORM_SEGMENT;
  if (record == "adt_event") return HL7C_RECORD_ADT_EVENT;
  return -1;
}

// frugal: ISS-225
const std::array<SessionFixedOutput, kSessionFixedOutputs>& SessionOutputs::fixed() {
  static const std::array<SessionFixedOutput, kSessionFixedOutputs> t{{{"adt_event", &SessionOutputs::adt_events},
                                                                        {"patient_to_bed", &SessionOutputs::patient_to_bed},
                                                                        {"message_unrouted", &SessionOutputs::message_unrouted},
                                                                        {"message_error", &SessionOutputs::message_error}}};
  return t;
}

}  // namespace hl7core
