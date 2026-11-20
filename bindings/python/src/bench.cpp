// pybind11 module hl7core._bench: benchmark / diagnostic scan hooks (ISS-184) over hl7core_bench_c. Built with the tests, the bench
// runner or the Python option; not installed. Shares nothing private with hl7core._core.
#include <pybind11/numpy.h>
#include <pybind11/pybind11.h>

#include <algorithm>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "batch_handle.hpp"
#include "extras_view.hpp"
#include "hl7core/eval/benches/c/eq_c.h"
#include "hl7core/eval/benches/c/scan_c.h"
#include "hl7core/io/split.h"   // HL7IO_SPLIT_* (C header only)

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
  if (s == "auto") return HL7IO_SPLIT_AUTO;   // frugal: ISS-409  the tools/io values (= hl7c_scan_buffer's split)
  if (s == "blank") return HL7IO_SPLIT_BLANK;
  if (s == "mllp") return HL7IO_SPLIT_MLLP;
  if (s == "msh") return HL7IO_SPLIT_MSH;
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

PyObject* utf8_str(std::string_view v) {
  if (v.empty()) return PyUnicode_New(0, 0);
  PyObject* s = PyUnicode_DecodeUTF8(v.data(), static_cast<Py_ssize_t>(v.size()), "strict");
  if (!s) throw py::error_already_set();
  return s;
}

// frugal: ISS-241 (formerly Batch.extras_table, ISS-181)
// segment_field_table(batch, col, segment, fields=None, row=-1) -> (set_ids int32[R], fields int32[F], columns list[F] of list[R] of str)
// The entries of `segment` in an extras column pivoted into a table: one row per set_id present (ascending), one column per
// requested field number (in the given order; None = every field number present, ascending); a cell is the entry's raw text, "" when
// the segment instance has no non-empty entry for that field (extras hold only non-empty fields); a repeated entry: the last wins.
// With `fields` given, only a set_id that has an entry of one of them gets a row.
py::tuple segment_field_table(py::object self, int col, const std::string& segment, const py::object& fields, int64_t row) {
  const hl7py::ExtrasView v(self.cast<hl7py::Batch&>().b, col, row, "segment_field_table");
  std::vector<int64_t> hit;
  for (int64_t i = v.lo; i < v.hi; ++i)
    if (v.seg_is(i, segment)) hit.push_back(i);
  std::vector<int32_t> fl;
  if (fields.is_none()) {
    for (const int64_t i : hit) fl.push_back(v.fld[i]);
    std::sort(fl.begin(), fl.end());
    fl.erase(std::unique(fl.begin(), fl.end()), fl.end());
  } else {
    for (const auto& h : py::iter(fields)) fl.push_back(h.cast<int32_t>());
    // a row exists only for a segment instance that has an entry of a requested field
    hit.erase(std::remove_if(hit.begin(), hit.end(), [&](int64_t i) { return std::find(fl.begin(), fl.end(), v.fld[i]) == fl.end(); }),
              hit.end());
  }
  std::vector<int32_t> sids;
  for (const int64_t i : hit) sids.push_back(v.sid[i]);
  std::sort(sids.begin(), sids.end());
  sids.erase(std::unique(sids.begin(), sids.end()), sids.end());
  const size_t nr = sids.size(), nc = fl.size();
  std::vector<int64_t> cell(nr * nc, -1);
  for (const int64_t i : hit) {
    const auto ci = std::find(fl.begin(), fl.end(), v.fld[i]);
    if (ci == fl.end()) continue;
    const size_t ri = static_cast<size_t>(std::lower_bound(sids.begin(), sids.end(), v.sid[i]) - sids.begin());
    cell[static_cast<size_t>(ci - fl.begin()) * nr + ri] = i;
  }
  py::list cols(static_cast<size_t>(nc));
  for (size_t c = 0; c < nc; ++c) {
    py::list l(nr);
    for (size_t r = 0; r < nr; ++r) {
      const int64_t i = cell[c * nr + r];
      PyList_SET_ITEM(l.ptr(), static_cast<Py_ssize_t>(r), i < 0 ? PyUnicode_New(0, 0) : utf8_str(v.raw(i)));
    }
    PyList_SET_ITEM(cols.ptr(), static_cast<Py_ssize_t>(c), l.release().ptr());
  }
  py::array_t<int32_t> sa(static_cast<py::ssize_t>(nr)), fa(static_cast<py::ssize_t>(nc));
  if (nr) std::memcpy(sa.mutable_data(), sids.data(), nr * sizeof(int32_t));
  if (nc) std::memcpy(fa.mutable_data(), fl.data(), nc * sizeof(int32_t));
  return py::make_tuple(sa, fa, cols);
}

// frugal: ISS-193, ISS-289
// extras_numbers(batch, col, segment, field, comp="^", rep="~", row=-1) -> (values float64[P], tokens int)
// Every entry of (segment, field) is decoded as an OBX-5 text with the single-ASCII separators comp / rep by hl7cb_decode_f64 (the f64
// engine). `values` holds the numbers the engine parsed, in entry then token order; `tokens` counts every token including empty and
// non-numeric ones (count(rep) + count(comp) + 1 per entry). No rule or parser lives here.
py::tuple extras_numbers(py::object self, int col, const std::string& segment, int32_t field, const std::string& comp,
                         const std::string& rep, int64_t row) {
  if (comp.size() != 1 || rep.size() != 1 || static_cast<unsigned char>(comp[0]) >= 0x80 || static_cast<unsigned char>(rep[0]) >= 0x80)
    throw std::invalid_argument("extras_numbers: comp and rep must each be one ASCII character");
  const hl7py::ExtrasView v(self.cast<hl7py::Batch&>().b, col, row, "extras_numbers");
  std::vector<double> vals;
  int64_t tokens = 0;
  for (int64_t i = v.lo; i < v.hi; ++i) {
    if (v.fld[i] != field || !v.seg_is(i, segment)) continue;
    const std::string_view t = v.raw(i);
    tokens += 1 + std::count(t.begin(), t.end(), comp[0]) + (rep[0] != comp[0] ? std::count(t.begin(), t.end(), rep[0]) : 0);
    const std::size_t at = vals.size();
    vals.resize(at + t.size() / 2 + 1);  // at most one number per token, and a token needs a separator or is the last
    int64_t n = 0;
    check(hl7cb_decode_f64(t.data(), static_cast<int64_t>(t.size()), comp[0], rep[0], vals.data() + at,
                           static_cast<int64_t>(vals.size() - at), &n), "extras_numbers");
    vals.resize(at + static_cast<std::size_t>(n));
  }
  py::array_t<double> va(static_cast<py::ssize_t>(vals.size()));
  if (!vals.empty()) std::memcpy(va.mutable_data(), vals.data(), vals.size() * sizeof(double));
  return py::make_tuple(va, tokens);
}

// frugal: ISS-193, ISS-289
// extras_epoch_ns(batch, col, segment, field, row=-1) -> (set_ids int32[N], epoch_ns int64[N], status uint8[N])
// hl7cb_epoch_ns per entry of (segment, field), in entry order. status 1: parsed; 0: parse error (epoch_ns 0), which includes an
// instant beyond int64 ns (years after 2262).
py::tuple extras_epoch_ns(py::object self, int col, const std::string& segment, int32_t field, int64_t row) {
  const hl7py::ExtrasView v(self.cast<hl7py::Batch&>().b, col, row, "extras_epoch_ns");
  std::vector<int32_t> ids;
  std::vector<int64_t> ns;
  std::vector<uint8_t> st;
  for (int64_t i = v.lo; i < v.hi; ++i) {
    if (v.fld[i] != field || !v.seg_is(i, segment)) continue;
    const std::string_view t = v.raw(i);
    int64_t x = 0;
    int32_t ok = 0;
    check(hl7cb_epoch_ns(t.data(), static_cast<int64_t>(t.size()), &x, &ok), "extras_epoch_ns");
    ids.push_back(v.sid[i]);
    ns.push_back(x);
    st.push_back(ok ? 1 : 0);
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

// frugal: ISS-206, ISS-289
// EqExtract(profile_json).run(message) -> (touched, tokens, [values ndarray per decoded OBX-5, in message order])
// Over hl7cb_eq_*: the route of the C++ runner's process_eq (core parse, the profile's value_rules plan per OBX-5 of an OBX whose OBX-2
// is NM or NA, the plan's engine: f32 -> float32 array, f64 -> float64 array). touched = bytes of every PID/PV1/OBR field; tokens = 1 +
// count of '~' and '^' bytes per non-empty OBX-5. No rule, type decision or number parser lives here. A message that does not parse
// raises ValueError.
class EqExtract {
 public:
  explicit EqExtract(const std::string& profile_json) {
    const hl7c_status s = hl7cb_eq_open(profile_json.data(), static_cast<int64_t>(profile_json.size()), &h_);
    if (s.code) throw std::invalid_argument("profile: rejected");
  }
  ~EqExtract() { hl7cb_eq_close(h_); }
  EqExtract(const EqExtract&) = delete;
  EqExtract& operator=(const EqExtract&) = delete;
  py::tuple run(const py::object& message) {
    const std::string_view text = msg_view(message);
    uint64_t touched = 0;
    int64_t tokens = 0, na = 0;
    const hl7c_status s = hl7cb_eq_run(h_, text.data(), static_cast<int64_t>(text.size()), &touched, &tokens, &na);
    if (s.code == HL7C_E_PARSE) throw py::value_error("message does not parse");
    check(s, "eq_run");
    py::list arrays;
    for (int64_t i = 0; i < na; ++i) {
      int32_t kind = 0;
      const void* data = nullptr;
      int64_t n = 0;
      check(hl7cb_eq_array(h_, i, &kind, &data, &n), "eq_array");
      if (kind == HL7CB_EQ_F32) {
        py::array_t<float> a(static_cast<py::ssize_t>(n));
        if (n) std::memcpy(a.mutable_data(), data, static_cast<size_t>(n) * sizeof(float));
        arrays.append(std::move(a));
      } else {
        py::array_t<double> a(static_cast<py::ssize_t>(n));
        if (n) std::memcpy(a.mutable_data(), data, static_cast<size_t>(n) * sizeof(double));
        arrays.append(std::move(a));
      }
    }
    return py::make_tuple(touched, tokens, arrays);
  }

 private:
  hl7cb_eq* h_ = nullptr;
};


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
  // One message without the sequence, holder and vector allocations (per-call overhead, eval/benches/SPEC.md; ISS-166).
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
  py::class_<EqExtract>(m, "EqExtract").def(py::init<const std::string&>(), py::arg("profile_json"))
      .def("run", &EqExtract::run, py::arg("message"));
  m.def("extras_epoch_ns", &extras_epoch_ns, py::arg("batch"), py::arg("col"), py::arg("segment"), py::arg("field"),
        py::arg("row") = -1);
  // frugal: ISS-241
  m.def("segment_field_table", &segment_field_table, py::arg("batch"), py::arg("col"), py::arg("segment"),
        py::arg("fields") = py::none(), py::arg("row") = -1);
}
