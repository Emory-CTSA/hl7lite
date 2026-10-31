// pybind11 module hl7core._bench: benchmark / diagnostic scan hooks (ISS-184) over hl7core_bench_c. Built with the tests, the bench
// runner or the Python option; not installed. Shares nothing private with hl7core._core.
#include <pybind11/numpy.h>
#include <pybind11/pybind11.h>

#include <algorithm>
#include <cstring>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "batch_handle.hpp"
#include "extras_view.hpp"
#include "hl7core/bench/scan_c.h"
#include "hl7core/profile.hpp"
#include "hl7core/separators.hpp"
#include "hl7core/text.hpp"
#include "hl7core/time.hpp"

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

// frugal: ISS-193
// extras_numbers(batch, col, segment, field, comp="^", rep="~", row=-1) -> (values float64[P], tokens int)
// Thin wrapper over core's decode_numbers_f64 (the f64 engine): every entry of (segment, field) is decoded as an OBX-5 text with the
// single-ASCII separators comp / rep. `values` holds the numbers the engine parsed, in entry then token order; `tokens` counts every
// token including empty and non-numeric ones (count(rep) + count(comp) + 1 per entry). No rule or parser lives here.
py::tuple extras_numbers(py::object self, int col, const std::string& segment, int32_t field, const std::string& comp,
                         const std::string& rep, int64_t row) {
  if (comp.size() != 1 || rep.size() != 1 || static_cast<unsigned char>(comp[0]) >= 0x80 || static_cast<unsigned char>(rep[0]) >= 0x80)
    throw std::invalid_argument("extras_numbers: comp and rep must each be one ASCII character");
  const hl7py::ExtrasView v(self.cast<hl7py::Batch&>().b, col, row, "extras_numbers");
  hl7core::Separators seps;
  seps.comp = comp[0];
  seps.rep = rep[0];
  std::vector<double> vals;
  int64_t tokens = 0;
  for (int64_t i = v.lo; i < v.hi; ++i) {
    if (v.fld[i] != field || !v.seg_is(i, segment)) continue;
    const std::string_view t = v.raw(i);
    tokens += 1 + std::count(t.begin(), t.end(), comp[0]) + (rep[0] != comp[0] ? std::count(t.begin(), t.end(), rep[0]) : 0);
    const std::size_t at = vals.size();
    vals.resize(at + t.size() / 2 + 1);  // at most one number per token, and a token needs a separator or is the last
    hl7core::NumberCount c;
    const std::size_t n = hl7core::decode_numbers_f64(t, seps, vals.data() + at, vals.size() - at, c);
    vals.resize(at + n);
  }
  py::array_t<double> va(static_cast<py::ssize_t>(vals.size()));
  if (!vals.empty()) std::memcpy(va.mutable_data(), vals.data(), vals.size() * sizeof(double));
  return py::make_tuple(va, tokens);
}

// frugal: ISS-193
// extras_epoch_ns(batch, col, segment, field, row=-1) -> (set_ids int32[N], epoch_ns int64[N], status uint8[N])
// Thin wrapper over core's TimeParser (a profile without a tz block: UTC for offset-less text). One slot per entry of (segment, field),
// in entry order. status 1: parsed; 0: TimeParser error (epoch_ns 0), which includes an instant beyond int64 ns (years after 2262).
py::tuple extras_epoch_ns(py::object self, int col, const std::string& segment, int32_t field, int64_t row) {
  static const hl7core::TimeParser tp{hl7core::Profile{}};
  const hl7py::ExtrasView v(self.cast<hl7py::Batch&>().b, col, row, "extras_epoch_ns");
  std::vector<int32_t> ids;
  std::vector<int64_t> ns;
  std::vector<uint8_t> st;
  for (int64_t i = v.lo; i < v.hi; ++i) {
    if (v.fld[i] != field || !v.seg_is(i, segment)) continue;
    const hl7core::TimeValue r = tp.parse(v.raw(i));
    ids.push_back(v.sid[i]);
    ns.push_back(r.ok() ? r.utc_ns : 0);
    st.push_back(r.ok() ? 1 : 0);
  }
  py::array_t<int32_t> ia(static_cast<py::ssize_t>(ids.size()));
  py::array_t<int64_t> na(static_cast<py::ssize_t>(ns.size()));
  py::array_t<uint8_t> sa(static_cast<py::ssize_t>(st.size()));
  if (!ids.empty()) {
    std::memcpy(ia.mutable_data(), ids.data(), ids.size() * sizeof(int32_t));
    std::memcpy(na.mutable_data(), ns.data(), ns.size() * sizeof(int64_t));
    std::memcpy(sa.mutable_data(), st.data(), st.size());
  }
  return py::make_tuple(ia, na, sa);
}

}  // namespace

// frugal: ISS-184
PYBIND11_MODULE(_bench, m) {
  m.doc() = "hl7core benchmark scan hooks (parse only, counts)";
  py::module_::import("hl7core._core");  // registers Batch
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
  m.def("extras_numbers", &extras_numbers, py::arg("batch"), py::arg("col"), py::arg("segment"), py::arg("field"),
        py::arg("comp") = "^", py::arg("rep") = "~", py::arg("row") = -1);
  m.def("extras_epoch_ns", &extras_epoch_ns, py::arg("batch"), py::arg("col"), py::arg("segment"), py::arg("field"),
        py::arg("row") = -1);
}
