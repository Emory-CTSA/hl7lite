#include "hl7core/testing/fixtures_c.h"

#include <new>

#include "../../src/batch_internal.hpp"
#include "hl7core/testing/fixtures.hpp"

// frugal: ISS-182
extern "C" hl7c_status hl7c_fixture_batch(int32_t kind, uint64_t seed, hl7c_batch** out) {
  if (!out) return {HL7C_E_ARG, 1};
  *out = nullptr;
  if (kind < 0 || kind >= HL7C_RECORD_COUNT) return {HL7C_E_RANGE, kind};
  try {
    *out = new hl7c_batch{hl7core::fixture_batch(kind, seed), {}};
  } catch (const std::bad_alloc&) {
    return {HL7C_E_NOMEM, -1};
  } catch (...) {
    return {HL7C_E_INTERNAL, -1};
  }
  return {HL7C_OK, -1};
}
