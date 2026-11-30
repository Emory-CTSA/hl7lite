// nanobind module hl7core._bench: benchmark / diagnostic scan hooks (ISS-184) over hl7core_bench_c. Built with the tests, the bench
// runner or the Python option; not installed. Shares nothing private with hl7core._core (Batch is the shared type).
#include <nanobind/nanobind.h>
#include <nanobind/stl/string.h>

#include <algorithm>
#include <cstring>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "batch_handle.hpp"
#include "extras_view.hpp"
#include "hl7core/eval/benches/c/eq_c.h"
#include "hl7core/eval/benches/c/scan_c.h"
#include "hl7core/io/split.h"   // HL7IO_SPLIT_* (C header only)
#include "py_input.hpp"

namespace nb = nanobind;

namespace {

void check(hl7c_status s, const char* what) {
  if (s.code)
    throw std::invalid_argument(std::string(what) + ": code " + std::to_string(s.code) + " position " +
                                std::to_string(s.position));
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

nb::tuple scan_tuple(const hl7c_scan_counts& c) {
  return nb::make_tuple(c.messages, c.errors, c.segments, c.obx, c.values, c.numbers, c.sink);
}

PyObject* utf8_str(std::string_view v) {
  PyObject* s = PyUnicode_DecodeUTF8(v.empty() ? "" : v.data(), static_cast<Py_ssize_t>(v.size()), "strict");
  if (!s) throw nb::python_error();
  return s;
}

nb::list new_list(size_t n) {
  nb::list l = nb::steal<nb::list>(PyList_New(static_cast<Py_ssize_t>(n)));
  if (!l.is_valid()) throw nb::python_error();
  return l;
}

const hl7c_batch* batch_of(nb::handle self) { return nb::cast<hl7py::Batch&>(self).b; }

// frugal: ISS-241 (formerly Batch.extras_table, ISS-181)
// segment_field_table(batch, col, segment, fields=None, row=-1) -> (set_ids int32[R], fields int32[F], columns list[F] of list[R] of str)
// The entries of `segment` in an extras column pivoted into a table: one row per set_id present (ascending), one column per
// requested field number (in the given order; None = every field number present, ascending); a cell is the entry's raw text, "" when
// the segment instance has no non-empty entry for that field (extras hold only non-empty fields); a repeated entry: the last wins.
// With `fields` given, only a set_id that has an entry of one of them gets a row.
nb::tuple segment_field_table(nb::handle self, int col, const std::string& segment, nb::handle fields, int64_t row) {
  const hl7py::ExtrasView v(batch_of(self), col, row, "segment_field_table");
  std::vector<int64_t> hit;
  for (int64_t i = v.lo; i < v.hi; ++i)
    if (v.seg_is(i, segment)) hit.push_back(i);
  std::vector<int32_t> fl;
  if (fields.is_none()) {
    for (const int64_t i : hit) fl.push_back(v.fld[i]);
    std::sort(fl.begin(), fl.end());
    fl.erase(std::unique(fl.begin(), fl.end()), fl.end());
  } else {
    for (nb::handle h : fields) fl.push_back(nb::cast<int32_t>(h));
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
  nb::list cols = new_list(nc);
  for (size_t c = 0; c < nc; ++c) {
    nb::list l = new_list(nr);
    for (size_t r = 0; r < nr; ++r) {
      const int64_t i = cell[c * nr + r];
      PyList_SetItem(l.ptr(), static_cast<Py_ssize_t>(r), utf8_str(i < 0 ? std::string_view() : v.raw(i)));
    }
    PyList_SetItem(cols.ptr(), static_cast<Py_ssize_t>(c), l.release().ptr());
  }
  return nb::make_tuple(hl7py::owned_array(std::move(sids)), hl7py::owned_array(std::move(fl)), cols);
}

// frugal: ISS-193, ISS-289
// extras_numbers(batch, col, segment, field, comp="^", rep="~", row=-1) -> (values float64[P], tokens int)
// Every entry of (segment, field) is decoded as an OBX-5 text with the single-ASCII separators comp / rep by hl7cb_decode_f64 (the f64
// engine). `values` holds the numbers the engine parsed, in entry then token order; `tokens` counts every token including empty and
// non-numeric ones (count(rep) + count(comp) + 1 per entry). No rule or parser lives here.
nb::tuple extras_numbers(nb::handle self, int col, const std::string& segment, int32_t field, const std::string& comp,
                         const std::string& rep, int64_t row) {
  if (comp.size() != 1 || rep.size() != 1 || static_cast<unsigned char>(comp[0]) >= 0x80 || static_cast<unsigned char>(rep[0]) >= 0x80)
    throw std::invalid_argument("extras_numbers: comp and rep must each be one ASCII character");
  const hl7py::ExtrasView v(batch_of(self), col, row, "extras_numbers");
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
  return nb::make_tuple(hl7py::owned_array(std::move(vals)), tokens);
}

// frugal: ISS-193, ISS-289
// extras_epoch_ns(batch, col, segment, field, row=-1) -> (set_ids int32[N], epoch_ns int64[N], status uint8[N])
// hl7cb_epoch_ns per entry of (segment, field), in entry order. status 1: parsed; 0: parse error (epoch_ns 0), which includes an
// instant beyond int64 ns (years after 2262).
nb::tuple extras_epoch_ns(nb::handle self, int col, const std::string& segment, int32_t field, int64_t row) {
  const hl7py::ExtrasView v(batch_of(self), col, row, "extras_epoch_ns");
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
  return nb::make_tuple(hl7py::owned_array(std::move(ids)), hl7py::owned_array(std::move(ns)), hl7py::owned_array(std::move(st)));
}

// frugal: ISS-206, ISS-289, ISS-485
// EqExtract(profile_json).run(message) -> (touched, tokens, values float64[N] or None when the message decoded no number)
// Over hl7cb_eq_*: the route of the C++ runner's process_eq (core parse, the site's value_rules plan per OBX-5 of an OBX whose OBX-2
// is NM or NA, the plan's engine f32 or f64). `values` = every decoded number of the message in message then token order, one array
// per message (an f32 value widened to double, which is exact). touched = bytes of every PID/PV1/OBR field; tokens = 1 +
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
  nb::tuple run(nb::handle message) {
    const hl7py::PyInput text(message);
    uint64_t touched = 0;
    int64_t tokens = 0, na = 0;
    const hl7c_status s = hl7cb_eq_run(h_, text.data(), text.size(), &touched, &tokens, &na);
    if (s.code == HL7C_E_PARSE) throw nb::value_error("message does not parse");
    check(s, "eq_run");
    int64_t total = 0;
    for (int64_t i = 0; i < na; ++i) total += array(i).n;
    if (total == 0) return nb::make_tuple(touched, tokens, nb::none());
    std::vector<double> vals;
    vals.reserve(static_cast<std::size_t>(total));
    for (int64_t i = 0; i < na; ++i) {
      const Arr a = array(i);
      if (a.kind == HL7CB_EQ_F32) {
        const auto* p = static_cast<const float*>(a.data);
        vals.insert(vals.end(), p, p + a.n);   // float -> double is exact
      } else {
        const auto* p = static_cast<const double*>(a.data);
        vals.insert(vals.end(), p, p + a.n);
      }
    }
    return nb::make_tuple(touched, tokens, hl7py::owned_array(std::move(vals)));
  }

 private:
  struct Arr {
    int32_t kind = 0;
    const void* data = nullptr;
    int64_t n = 0;
  };
  Arr array(int64_t i) const {
    Arr a;
    check(hl7cb_eq_array(h_, i, &a.kind, &a.data, &a.n), "eq_array");
    return a;
  }
  hl7cb_eq* h_ = nullptr;
};

}  // namespace

// frugal: ISS-184
NB_MODULE(_bench, m) {
  nb::set_leak_warnings(false);
  m.doc() = "hl7core benchmark scan hooks (parse only, counts)";
  nb::module_::import_("hl7core._core");  // registers Batch
  m.attr("SCAN_MODES") = nb::make_tuple("tokenize", "extract", "tokenize-pure");
  // (messages, errors, segments, obx, values, numbers, sink) aggregated over a sequence of str/bytes; one C++ loop.
  m.def("scan", [](nb::sequence msgs, const std::string& mode) {
    const int32_t md = scan_mode(mode);
    const size_t n = nb::len(msgs);
    std::vector<const char*> ptrs(n);
    std::vector<int64_t> lens(n);
    std::vector<nb::object> hold(n);  // a non-list sequence may hand out new objects: keep them alive for the call
    std::vector<hl7py::PyInput> in;
    in.reserve(n);
    for (size_t i = 0; i < n; ++i) {
      hold[i] = msgs[i];
      in.emplace_back(hold[i]);
      ptrs[i] = in.back().data();
      lens[i] = in.back().size();
    }
    hl7c_scan_counts c;
    check(hl7c_scan_messages(ptrs.data(), lens.data(), static_cast<int64_t>(n), md, &c), "scan");
    return scan_tuple(c);
  }, nb::arg("messages"), nb::arg("mode") = "tokenize");
  // One message without the sequence, holder and vector allocations (per-call overhead, eval/benches/SPEC.md; ISS-166).
  m.def("scan_one", [](nb::handle msg, const std::string& mode) {
    const int32_t md = scan_mode(mode);
    const hl7py::PyInput v(msg);
    const char* p = v.data();
    const int64_t len = v.size();
    hl7c_scan_counts c;
    check(hl7c_scan_messages(&p, &len, 1, md, &c), "scan_one");
    return scan_tuple(c);
  }, nb::arg("message"), nb::arg("mode") = "tokenize");
  m.def("scan_buffer", [](nb::handle buf, const std::string& mode, const std::string& split) {
    const int32_t md = scan_mode(mode);
    const hl7py::PyInput v(buf);
    hl7c_scan_counts c;
    check(hl7c_scan_buffer(v.data(), v.size(), split_mode(split), md, &c), "scan_buffer");
    return scan_tuple(c);
  }, nb::arg("buffer"), nb::arg("mode") = "tokenize", nb::arg("split") = "auto");
  m.def("extras_numbers", &extras_numbers, nb::arg("batch"), nb::arg("col"), nb::arg("segment"), nb::arg("field"),
        nb::arg("comp") = "^", nb::arg("rep") = "~", nb::arg("row") = -1);
  nb::class_<EqExtract>(m, "EqExtract").def(nb::init<const std::string&>(), nb::arg("profile_json"))
      .def("run", &EqExtract::run, nb::lock_self(), nb::arg("message"));   // frugal: ISS-547  run refills the handle's arrays
  m.def("extras_epoch_ns", &extras_epoch_ns, nb::arg("batch"), nb::arg("col"), nb::arg("segment"), nb::arg("field"),
        nb::arg("row") = -1);
  // frugal: ISS-241
  m.def("segment_field_table", &segment_field_table, nb::arg("batch"), nb::arg("col"), nb::arg("segment"),
        nb::arg("fields") = nb::none(), nb::arg("row") = -1);
}
