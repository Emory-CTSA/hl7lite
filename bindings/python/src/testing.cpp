// pybind11 module hl7core._testing: test support only (ISS-182), built when tests are enabled.
#include <pybind11/numpy.h>
#include <pybind11/pybind11.h>

#include <memory>
#include <stdexcept>
#include <string>

#include "batch_handle.hpp"
#include "hl7core/io/split.h"   // C header only (CON-011): hl7core_split, tools/io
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
  // frugal: ISS-409
  // Message spans of a whole buffer (str as UTF-8, or bytes) on hl7io_split_buffer: (offsets, lengths, stats), the arrays written in place
  // with room for len/256+1 spans and a second call only when the buffer has more; stats = {ignored_bytes, unterminated_frames}.
  m.def("split_buffer", [](const py::object& buf, const std::string& split) {
    static const char* const kNames[] = {"auto", "blank", "mllp", "msh"};   // = HL7IO_SPLIT_*
    int32_t mode = -1;
    for (int32_t i = 0; i < 4; ++i)
      if (split == kNames[i]) mode = i;
    if (mode < 0) throw std::invalid_argument("split: auto | blank | mllp | msh, not " + split);
    const char* p = nullptr;
    Py_ssize_t size = 0;
    if (PyBytes_Check(buf.ptr())) {
      char* q = nullptr;
      if (PyBytes_AsStringAndSize(buf.ptr(), &q, &size) != 0) throw py::error_already_set();
      p = q;
    } else if (PyUnicode_Check(buf.ptr())) {
      p = PyUnicode_AsUTF8AndSize(buf.ptr(), &size);
      if (!p) throw py::error_already_set();
    } else {
      throw py::type_error("buffer: str or bytes expected");
    }
    int64_t cap = size / 256 + 1, n = 0;
    py::array_t<int64_t> off(cap), len(cap);
    hl7io_split_stats st{};
    int32_t rc = hl7io_split_buffer(p, size, mode, off.mutable_data(), len.mutable_data(), cap, &n, &st);
    if (rc == 0 && n > cap) {
      off = py::array_t<int64_t>(n);
      len = py::array_t<int64_t>(n);
      rc = hl7io_split_buffer(p, size, mode, off.mutable_data(), len.mutable_data(), n, &n, &st);
    }
    if (rc != 0) throw std::invalid_argument("split_buffer: code " + std::to_string(rc));
    off.resize({static_cast<py::ssize_t>(n)}, false);
    len.resize({static_cast<py::ssize_t>(n)}, false);
    py::dict stats;
    stats["ignored_bytes"] = st.ignored_bytes;
    stats["unterminated_frames"] = st.unterminated_frames;
    return py::make_tuple(off, len, stats);
  }, py::arg("buffer"), py::arg("split") = "auto");
}
