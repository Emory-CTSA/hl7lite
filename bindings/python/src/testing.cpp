// pybind11 module hl7core._testing: test support only (ISS-182), built when tests are enabled.
#include <pybind11/pybind11.h>

#include <memory>
#include <stdexcept>
#include <string>

#include "batch_handle.hpp"
#include "hl7core/testing/fixtures_c.h"

namespace py = pybind11;
using hl7py::Batch;

// frugal: ISS-182
PYBIND11_MODULE(_testing, m) {
  py::module_::import("hl7core._core");   // registers Batch
  m.def("fixture_batch", [](py::object kind, uint64_t seed) {
    int32_t k = -1;
    if (py::isinstance<py::str>(kind)) {
      std::string name = kind.cast<std::string>();
      const char* n = nullptr;
      for (uint32_t i = 0; (n = hl7c_enum_name(HL7C_ENUM_RECORD, i)) != nullptr; ++i)
        if (name == n) k = static_cast<int32_t>(i);
      if (k < 0) throw std::invalid_argument("unknown record: " + name);
    } else {
      k = kind.cast<int32_t>();
    }
    auto b = std::make_unique<Batch>();
    hl7c_status s = hl7c_fixture_batch(k, seed, &b->b);
    if (s.code)
      throw std::invalid_argument("fixture_batch: code " + std::to_string(s.code) + " position " +
                                  std::to_string(s.position));
    return b;
  }, py::arg("kind"), py::arg("seed"));
}
