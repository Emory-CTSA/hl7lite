// The one translation unit whose compile command carries the absolute source root.
#include "hl7core/testing/source_root.hpp"

#ifndef HL7CORE_SOURCE_ROOT
#error "HL7CORE_SOURCE_ROOT must be defined"
#endif

namespace hl7core_testing {
const std::string& source_root() {
  static const std::string root = HL7CORE_SOURCE_ROOT;
  return root;
}
}  // namespace hl7core_testing
