// Private layout of the opaque C handle hl7c_batch. Shared by c_api.cpp and the test-support shim
// (eval/tests/support); not installed.
#pragma once

#include <deque>
#include <string>

#include "hl7core/parse/records/batch.hpp"
#include "hl7core/cabi/hl7core_c.h"

// frugal: DES-013
struct hl7c_batch {
  hl7core::RecordBatch b;
  std::deque<std::string> names;   // column names of a custom batch (ColumnDesc holds pointers)
};
