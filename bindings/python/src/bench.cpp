// pybind11 module hl7core._bench: benchmark / diagnostic scan hooks (ISS-184) over hl7core_bench_c. Built with the tests, the bench
// runner or the Python option; not installed. Shares nothing private with hl7core._core.
#include <pybind11/pybind11.h>

#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "hl7core/bench/scan_c.h"

namespace py = pybind11;

namespace {

void check(hl7c_status s, const char* what) {
  if (s.code)
    throw std::invalid_argument(std::string(what) + ": code " + std::to_string(s.code) + " position " +
                                std::to_string(s.position));
}

// Zero-copy view of a str (UTF-8) or bytes message; valid while `o` is alive and the GIL is held.
std::string_view msg_view(const py::handle& o) {
  if (PyBytes_Check(o.ptr())) {
    char* p = nullptr;
    Py_ssize_t n = 0;
    if (PyBytes_AsStringAndSize(o.ptr(), &p, &n) != 0) throw py::error_already_set();
    return {p, static_cast<std::size_t>(n)};
  }
  if (PyUnicode_Check(o.ptr())) {
    Py_ssize_t n = 0;
    const char* p = PyUnicode_AsUTF8AndSize(o.ptr(), &n);
    if (!p) throw py::error_already_set();
    return {p, static_cast<std::size_t>(n)};
  }
  throw py::type_error("message: str or bytes expected");
}

int32_t split_mode(const std::string& s) {
  if (s == "auto") return HL7C_SPLIT_AUTO;
  if (s == "blank") return HL7C_SPLIT_BLANK;
  if (s == "mllp") return HL7C_SPLIT_MLLP;
  if (s == "msh") return HL7C_SPLIT_MSH;
  throw std::invalid_argument("split: auto | blank | mllp | msh, not " + s);
}

int32_t scan_mode(const std::string& s) {
  if (s == "tokenize") return HL7C_SCAN_TOKENIZE;
  if (s == "extract") return HL7C_SCAN_EXTRACT;
  if (s == "tokenize-pure") return HL7C_SCAN_TOKENIZE_PURE;
  throw std::invalid_argument("mode: tokenize | extract | tokenize-pure, not " + s);
}

py::tuple scan_tuple(const hl7c_scan_counts& c) {
  return py::make_tuple(c.messages, c.errors, c.segments, c.obx, c.values, c.numbers, c.sink);
}

}  // namespace

// frugal: ISS-184
PYBIND11_MODULE(_bench, m) {
  m.doc() = "hl7core benchmark scan hooks (parse only, counts)";
  m.attr("SCAN_MODES") = py::make_tuple("tokenize", "extract", "tokenize-pure");
  // (messages, errors, segments, obx, values, numbers, sink) aggregated over a sequence of str/bytes; one C++ loop.
  m.def("scan", [](const py::sequence& msgs, const std::string& mode) {
    const int32_t md = scan_mode(mode);
    const auto n = static_cast<size_t>(py::len(msgs));
    std::vector<const char*> ptrs(n);
    std::vector<int64_t> lens(n);
    std::vector<py::object> hold(n);  // a non-list sequence may hand out new objects: keep them alive for the call
    for (size_t i = 0; i < n; ++i) {
      hold[i] = msgs[i];
      const std::string_view v = msg_view(hold[i]);
      ptrs[i] = v.data();
      lens[i] = static_cast<int64_t>(v.size());
    }
    hl7c_scan_counts c;
    check(hl7c_scan_messages(ptrs.data(), lens.data(), static_cast<int64_t>(n), md, &c), "scan");
    return scan_tuple(c);
  }, py::arg("messages"), py::arg("mode") = "tokenize");
  // One message without the sequence, holder and vector allocations (per-call overhead, bench/SPEC.md; ISS-166).
  m.def("scan_one", [](const py::object& msg, const std::string& mode) {
    const int32_t md = scan_mode(mode);
    const std::string_view v = msg_view(msg);
    const char* p = v.data();
    const int64_t len = static_cast<int64_t>(v.size());
    hl7c_scan_counts c;
    check(hl7c_scan_messages(&p, &len, 1, md, &c), "scan_one");
    return scan_tuple(c);
  }, py::arg("message"), py::arg("mode") = "tokenize");
  m.def("scan_buffer", [](const py::object& buf, const std::string& mode, const std::string& split) {
    const int32_t md = scan_mode(mode);
    const std::string_view v = msg_view(buf);
    hl7c_scan_counts c;
    check(hl7c_scan_buffer(v.data(), static_cast<int64_t>(v.size()), split_mode(split), md, &c), "scan_buffer");
    return scan_tuple(c);
  }, py::arg("buffer"), py::arg("mode") = "tokenize", py::arg("split") = "auto");
}
