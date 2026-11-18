// The Python-side owner of a C batch, shared by hl7core._core and hl7core._testing (ISS-182) so a
// batch made by the test-support module is the same Python type.
#pragma once

#include "hl7core/cabi/hl7core_c.h"

namespace hl7py {

// frugal: DES-014
// frugal: REQ-035
// Owns the C batch; views hold a reference to this object as their numpy base, so buffers outlive it.
struct Batch {
  hl7c_batch* b = nullptr;
  Batch() = default;
  Batch(const Batch&) = delete;
  Batch& operator=(const Batch&) = delete;
  ~Batch() { hl7c_batch_free(b); }
};

}  // namespace hl7py
