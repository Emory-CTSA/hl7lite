// Private layout of the opaque C handle hl7c_batch. Shared by c_api.cpp and the test-support shim
// (eval/tests/support); not installed.
#pragma once

#include <atomic>
#include <cstdint>
#include <deque>
#include <string>

#include "hl7core/parse/records/batch.hpp"
#include "hl7core/cabi/hl7core_c.h"

// frugal: ISS-416  a process-unique batch identity (never reused, unlike the batch's address)
inline std::uint64_t next_batch_id() {
  static std::atomic<std::uint64_t> n{0};
  return ++n;
}

// frugal: DES-013
struct hl7c_batch {
  hl7core::RecordBatch b;
  std::deque<std::string> names;   // column names of a custom batch (ColumnDesc holds pointers)
  std::uint64_t id = next_batch_id();   // frugal: ISS-416  the extractor's versioned binding is checked once per (version, batch id)
};
