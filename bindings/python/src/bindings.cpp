// pybind11 module hl7core._core: thin read-only view over the plain-C ABI (no copies, no I/O).
#include <pybind11/numpy.h>
#include <pybind11/pybind11.h>

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <cstring>
#include <map>
#include <memory>
#include <string_view>
#include <utility>
#include <vector>
#include <stdexcept>
#include <string>

#include "batch_handle.hpp"
#include "hl7core/cabi/hl7core_c.h"

namespace py = pybind11;

namespace {

void check(hl7c_status s, const char* what) {
  if (s.code)
    throw std::invalid_argument(std::string(what) + ": code " + std::to_string(s.code) + " position " +
                                std::to_string(s.position));
}

using hl7py::Batch;

py::dtype dtype_for(int32_t type) {
  switch (type) {
    case HL7C_T_BOOL: return py::dtype("uint8");
    case HL7C_T_INT8: return py::dtype("int8");
    case HL7C_T_INT16: return py::dtype("int16");
    case HL7C_T_UINT8: return py::dtype("uint8");
    case HL7C_T_UINT16: return py::dtype("uint16");
    case HL7C_T_INT32: return py::dtype("int32");
    case HL7C_T_UINT32: return py::dtype("uint32");   // frugal: ISS-212
    case HL7C_T_INT64:
    case HL7C_T_TIMESTAMP_NS: return py::dtype("int64");
    case HL7C_T_FLOAT32: return py::dtype("float32");
    case HL7C_T_FLOAT64: return py::dtype("float64");
    default: return py::dtype("uint8");  // string/bytes arenas, list/extras (empty)
  }
}

py::array view(py::object self, const py::dtype& dt, const hl7c_span& sp) {
  py::array a(dt, {static_cast<py::ssize_t>(sp.ptr ? sp.len : 0)}, {static_cast<py::ssize_t>(dt.itemsize())},
              sp.ptr, self);
  py::detail::array_proxy(a.ptr())->flags &= ~py::detail::npy_api::NPY_ARRAY_WRITEABLE_;
  return a;
}

// frugal: ISS-269  the fold debug sink of a Session / ParsePlanExtractor: logging.getLogger("hl7core").debug(line). The core calls it only
// inside add / store (the GIL is held: no call releases it), once per counted fold anomaly; a logging error never reaches the core.
void debug_sink(void* user, const char* line) {
  try {
    py::object s = py::reinterpret_steal<py::object>(PyUnicode_DecodeUTF8(line, static_cast<Py_ssize_t>(std::strlen(line)), "replace"));
    if (!s) throw py::error_already_set();
    (*static_cast<py::object*>(user))(s);
  } catch (py::error_already_set& e) {
    e.discard_as_unraisable("hl7core debug log");
  } catch (...) {
  }
}

// The bound `debug` of the "hl7core" logger (a module-level singleton); installed on every handle, so enabling the logger at DEBUG
// at any time turns the lines on. frugal: ISS-269
py::object debug_logger() { return py::module_::import("logging").attr("getLogger")("hl7core").attr("debug"); }

// frugal: REQ-067
struct ParsePlanExtractor {
  hl7c_parse_plan_extractor* e = nullptr;
  bool site = false;  // ISS-358: made by ParsePlanExtractor.open (outputs, store_outputs, the Session report shape)
  py::object debug;   // ISS-269: debug_sink's target (~ParsePlanExtractor frees e before the members go)
  ParsePlanExtractor() = default;
  ParsePlanExtractor(const ParsePlanExtractor&) = delete;
  ParsePlanExtractor& operator=(const ParsePlanExtractor&) = delete;
  ~ParsePlanExtractor() { hl7c_parse_plan_extractor_free(e); }
};

// Index of `name` in an hl7c_enum_name group (gaps allowed up to 64 slots), or -1. frugal: ISS-225
int32_t enum_index(hl7c_enum_group group, const std::string& name) {
  for (uint32_t i = 0; i < 64; ++i) {
    const char* n = hl7c_enum_name(group, i);
    if (n && name == n) return static_cast<int32_t>(i);
  }
  return -1;
}

int32_t type_from(const py::object& t) {
  if (!py::isinstance<py::str>(t)) return t.cast<int32_t>();
  const std::string n = t.cast<std::string>();
  const int32_t v = enum_index(HL7C_ENUM_TYPE, n);  // frugal: ISS-225  names from the ABI
  if (v >= 0) return v;
  throw std::invalid_argument("unknown column type: " + n);
}

std::string_view text_view(const py::object& o, std::string& hold) {
  if (py::isinstance<py::bytes>(o)) {
    hold = o.cast<std::string>();
  } else {
    hold = o.cast<std::string>();   // str: UTF-8
  }
  return hold;
}

const hl7c_batch* cb(py::object& self) { return self.cast<Batch&>().b; }

py::dict desc_dict(const hl7c_column_desc& d) {
  py::dict r;
  r["name"] = d.name; r["type"] = d.type; r["elem_type"] = d.elem_type; r["nullable"] = d.nullable != 0;
  r["is_list"] = d.is_list != 0; r["child_count"] = d.child_count; r["elem_width"] = d.elem_width;
  return r;
}

// frugal: ISS-138
// A string/bytes column (or extras child) -> list of str (UTF-8) / bytes in one C++ loop, None where a top-level nullable
// column's validity bit is clear: the per-value Python decode loop was the main cost of row materialization.
// text: decode a bytes column as UTF-8 str too (the extras children: their `raw` entries are str).
py::list column_strings(py::object& self, int col, int child, bool text) {
  const hl7c_batch* b = cb(self);
  hl7c_column_desc d;
  check(hl7c_column_info(b, col, child, &d), "strings");
  if (d.type != HL7C_T_STRING && d.type != HL7C_T_BYTES) throw std::invalid_argument("strings: not a string column");
  const bool as_bytes = d.type == HL7C_T_BYTES && !text;
  hl7c_span data{}, off{}, val{};
  check(hl7c_column_data(b, col, child, &data), "strings");
  check(hl7c_column_offsets(b, col, child, &off), "strings");
  const bool nullable = child < 0 && d.nullable;
  if (nullable) check(hl7c_column_validity(b, col, &val), "strings");
  const int64_t n = (off.ptr && off.len > 0) ? off.len - 1 : 0;
  const char* base = static_cast<const char*>(data.ptr);
  const auto* o = static_cast<const int64_t*>(off.ptr);
  const auto* vb = static_cast<const uint8_t*>(val.ptr);
  const int64_t vbits = val.ptr ? val.len * 8 : 0;
  py::list l(static_cast<size_t>(n));
  for (int64_t i = 0; i < n; ++i) {
    PyObject* s = nullptr;
    if (nullable && i < vbits && !((vb[i >> 3] >> (i & 7)) & 1)) {
      Py_INCREF(Py_None);
      s = Py_None;
    } else {
      const char* p = (base && o[i + 1] > o[i]) ? base + o[i] : "";
      const Py_ssize_t len = static_cast<Py_ssize_t>(o[i + 1] - o[i]);
      s = as_bytes ? PyBytes_FromStringAndSize(p, len) : PyUnicode_DecodeUTF8(p, len, "strict");
      if (!s) throw py::error_already_set();
    }
    PyList_SET_ITEM(l.ptr(), static_cast<Py_ssize_t>(i), s);
  }
  return l;
}

// frugal: ISS-132
// frugal: REQ-033
// ABI 5 profile handle: immutable, shared by every Session (any thread).
struct Site {
  hl7c_site* p = nullptr;
  Site() = default;
  Site(const Site&) = delete;
  Site& operator=(const Site&) = delete;
  ~Site() { hl7c_site_free(p); }
};

// frugal: ISS-132
// frugal: REQ-033
// ABI 5 session: one per thread (or stream); the GIL is held for every call (never released, Q27).
struct Session {
  hl7c_session* s = nullptr;
  py::object debug;   // ISS-269: debug_sink's target
  Session() = default;
  Session(const Session&) = delete;
  Session& operator=(const Session&) = delete;
  ~Session() { hl7c_session_free(s); }
};

// Zero-copy view of a str (UTF-8) or bytes-like message; valid while `o` is alive and the GIL is held.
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
  if (const int32_t v = enum_index(HL7C_ENUM_SPLIT, s); v >= 0) return v;  // frugal: ISS-225
  throw std::invalid_argument("split: auto | blank | mllp | msh, not " + s);
}

// Message spans of a buffer: one hl7c_split_buffer call with room for len/256+1 spans, a second (exact) call only when
// the buffer has more. frugal: ISS-240
// frugal: ISS-409  hl7c_split_buffer is deprecated (ABI 7, removed in ABI 8): _core.split_buffer and Session.add_buffer stay on it until
// then, the one intended in-tree caller besides the ABI tests; hl7core_testing has the replacements.
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wdeprecated-declarations"
#endif
void split_spans(std::string_view v, int32_t mode, std::vector<int64_t>& off, std::vector<int64_t>& len, const char* what) {
  const int64_t size = static_cast<int64_t>(v.size());
  const int64_t cap = size / 256 + 1;
  int64_t n = 0;
  off.resize(static_cast<size_t>(cap));
  len.resize(static_cast<size_t>(cap));
  check(hl7c_split_buffer(v.data(), size, mode, off.data(), len.data(), cap, &n), what);
  if (n > cap) {
    off.resize(static_cast<size_t>(n));
    len.resize(static_cast<size_t>(n));
    check(hl7c_split_buffer(v.data(), size, mode, off.data(), len.data(), n, &n), what);
  }
  off.resize(static_cast<size_t>(n));
  len.resize(static_cast<size_t>(n));
}
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

// The one counter enumeration (ABI 6) -> {messages, numbers{}, rows{}, errors{}, time{}, patient_to_bed{}}: "group.key"
// goes to d[group][key], a name without a group to d[name]. frugal: ISS-208
// frugal: ISS-358  counter(i, &name, &value) is hl7c_session_counter or, of a site extractor, hl7c_parse_plan_extractor_counter
template <class Counter>
py::dict report_of(Counter&& counter) {
  py::dict d;
  for (const char* g : {"numbers", "rows", "errors", "time", "patient_to_bed"}) d[g] = py::dict();
  for (int32_t i = 0;; ++i) {
    const char* n = nullptr;
    int64_t v = 0;
    const hl7c_status st = counter(i, &n, &v);
    if (st.code == HL7C_E_RANGE && st.position == i) break;
    check(st, "report");
    const std::string_view name(n);
    // frugal: ISS-223  numbers.first_too_wide_* are -1 in C when nothing was too wide; the Python report omits them then
    if (v == -1 && name.rfind("numbers.first_too_wide_", 0) == 0) continue;
    const auto dot = name.find('.');
    if (dot == std::string_view::npos) {
      d[py::str(n)] = v;
    } else {
      const py::str g(n, dot);
      if (!d.contains(g)) d[g] = py::dict();
      py::dict sub = d[g];
      sub[py::str(n + dot + 1)] = v;
    }
  }
  return d;
}

py::dict report(const hl7c_session* s) {
  return report_of([s](int32_t i, const char** n, int64_t* v) { return hl7c_session_counter(s, i, n, v); });
}

// -> (kind, error code, rows, control_id, warn counts (5-tuple, HL7C_ENUM_WARN order; ISS-242), None when all zero (ISS-294))
// frugal: ISS-358  Session.add's and ParsePlanExtractor.store_outputs' result
py::tuple outcome_tuple(const hl7c_outcome& o) {
  // frugal: ISS-294  None when every count is zero (Session.add maps it to a shared zero tuple): no tuple built per clean message
  py::object w = py::none();
  bool any = false;
  for (int i = 0; i < HL7C_WARN_COUNT; ++i) any = any || o.warn[i] != 0;
  if (any) {
    py::tuple t(HL7C_WARN_COUNT);
    for (int i = 0; i < HL7C_WARN_COUNT; ++i) t[static_cast<size_t>(i)] = o.warn[i];
    w = std::move(t);
  }
  return py::make_tuple(py::str(o.kind, static_cast<size_t>(o.kind_len)), o.error, o.rows,
                        py::str(o.control_id, static_cast<size_t>(o.control_id_len)), w);
}

py::list names(hl7c_enum_group group) {
  py::list l;
  for (uint32_t i = 0;; ++i) {
    const char* n = hl7c_enum_name(group, i);
    if (!n) break;
    l.append(n);
  }
  return l;
}

}  // namespace

PYBIND11_MODULE(_core, m) {
  m.doc() = "hl7core record core (read-only views over the C ABI)";
  if (hl7c_abi_version() != HL7C_ABI_VERSION) throw std::runtime_error("hl7core C ABI version mismatch");
  {  // frugal: ISS-406  hl7c_site_load checks the CPU first: a probe with unparsable JSON turns an unsupported CPU into ImportError, not SIGILL
    hl7c_site_error probe{};
    hl7c_site* s = nullptr;
    const hl7c_status st = hl7c_site_load("{", 1, &s, &probe);
    if (st.code == HL7C_E_INTERNAL && probe.path[0]) throw py::import_error(std::string("hl7core ") + probe.path);
    hl7c_site_free(s);
  }

  m.attr("ABI_VERSION") = HL7C_ABI_VERSION;  // frugal: REQ-069
  m.def("abi_version", [] { return hl7c_abi_version(); });

  m.def("schema_json", [] {
    int64_t n = 0;
    const char* p = hl7c_schema_json(&n);
    return std::string(p, static_cast<size_t>(n));
  });
  m.def("record_names", [] { return names(HL7C_ENUM_RECORD); });  // frugal: ISS-208  R22 (was kind_names)

  py::class_<Batch>(m, "Batch")
      .def_property_readonly("rows", [](Batch& s) { return hl7c_batch_row_count(s.b); })
      .def_property_readonly("column_count", [](Batch& s) { return hl7c_batch_column_count(s.b); })
      .def("column_info", [](Batch& s, int col, int child) {
        hl7c_column_desc d;
        check(hl7c_column_info(s.b, col, child, &d), "column_info");
        return desc_dict(d);
      }, py::arg("col"), py::arg("child") = -1)
      // frugal: ISS-138
      .def("column_infos", [](Batch& s) {  // every top-level column_info in one call
        py::list l;
        for (int32_t c = 0; c < hl7c_batch_column_count(s.b); ++c) {
          hl7c_column_desc d;
          check(hl7c_column_info(s.b, c, -1, &d), "column_infos");
          l.append(desc_dict(d));
        }
        return l;
      })
      .def("strings", [](py::object self, int col, int child, bool text) { return column_strings(self, col, child, text); },
           py::arg("col"), py::arg("child") = -1, py::arg("text") = false)
      .def("validity", [](py::object self, int col) {
        hl7c_span sp;
        check(hl7c_column_validity(cb(self), col, &sp), "validity");
        return view(self, py::dtype("uint8"), sp);
      })
      .def("data", [](py::object self, int col, int child) {
        hl7c_column_desc d;
        hl7c_span sp;
        check(hl7c_column_info(cb(self), col, child, &d), "data");
        check(hl7c_column_data(cb(self), col, child, &sp), "data");
        return view(self, dtype_for(d.type), sp);
      }, py::arg("col"), py::arg("child") = -1)
      .def("offsets", [](py::object self, int col, int child) {
        hl7c_span sp;
        check(hl7c_column_offsets(cb(self), col, child, &sp), "offsets");
        return view(self, py::dtype("int64"), sp);
      }, py::arg("col"), py::arg("child") = -1);

  // frugal: REQ-067
  // columns: list of (name, type[, nullable[, elem_type]]); type/elem_type are names ("float32", "list", "extras", ...) or hl7c_type ints.
  // frugal: ISS-358  a record name ("numeric_sample", "patient_to_bed", ...) instead: an empty batch of that record, an output batch of
  // ParsePlanExtractor.store_outputs
  m.def("new_batch", [](const py::object& columns) {
    if (py::isinstance<py::str>(columns)) {
      const std::string rec = columns.cast<std::string>();
      const int32_t r = enum_index(HL7C_ENUM_RECORD, rec);
      if (r < 0) throw std::invalid_argument("new_batch: unknown record: " + rec);
      auto rb = std::make_unique<Batch>();
      check(hl7c_batch_create(r, &rb->b), "new_batch");
      return rb;
    }
    std::vector<std::string> names;
    std::vector<hl7c_column_spec> specs;
    for (const auto& item : py::cast<py::list>(columns)) {
      py::tuple t = py::cast<py::tuple>(item);
      if (t.size() < 2 || t.size() > 4) throw std::invalid_argument("column spec: (name, type[, nullable[, elem_type]])");
      names.push_back(t[0].cast<std::string>());
      const int32_t ty = type_from(t[1]);
      const int32_t nullable = t.size() > 2 ? t[2].cast<bool>() : false;
      const int32_t elem = t.size() > 3 ? type_from(t[3]) : ty;
      specs.push_back({nullptr, ty, elem, nullable});
    }
    for (size_t i = 0; i < specs.size(); ++i) specs[i].name = names[i].c_str();
    auto b = std::make_unique<Batch>();
    check(hl7c_batch_create_columns(specs.data(), static_cast<int32_t>(specs.size()), &b->b), "new_batch");
    return b;
  }, py::arg("columns"));

  py::class_<ParsePlanExtractor>(m, "ParsePlanExtractor")
      .def(py::init([](py::object site_json) {
        auto x = std::make_unique<ParsePlanExtractor>();
        if (site_json.is_none()) {
          check(hl7c_parse_plan_extractor_create(nullptr, -1, &x->e), "ParsePlanExtractor");
        } else {
          const std::string js = site_json.cast<std::string>();
          check(hl7c_parse_plan_extractor_create(js.data(), static_cast<int64_t>(js.size()), &x->e), "ParsePlanExtractor");
        }
        x->debug = debug_logger();
        check(hl7c_parse_plan_extractor_set_debug_log(x->e, debug_sink, &x->debug), "ParsePlanExtractor");   // frugal: ISS-269
        return x;
      }), py::arg("site_json") = py::none())
      // frugal: ISS-358  the site extractor: site = a Site (or hl7core.Site), outputs = names or None (every output)
      .def_static("open", [](const py::object& site, const py::object& outputs) {
        const py::object raw = py::hasattr(site, "_raw") ? site.attr("_raw") : site;
        const auto p = raw.cast<std::shared_ptr<Site>>();
        std::vector<std::string> names;
        if (!outputs.is_none())
          for (const auto& k : outputs) names.push_back(k.cast<std::string>());
        std::vector<const char*> ptrs;
        for (const auto& n : names) ptrs.push_back(n.c_str());
        auto x = std::make_unique<ParsePlanExtractor>();
        const hl7c_status st = hl7c_parse_plan_extractor_open(p->p, ptrs.empty() ? nullptr : ptrs.data(), static_cast<int32_t>(ptrs.size()),
                                                              &x->e);
        if (st.code == HL7C_E_RANGE)
          throw std::invalid_argument("outputs: unknown or repeated output: " + names.at(static_cast<std::size_t>(st.position)));
        check(st, "ParsePlanExtractor.open");
        x->site = true;
        x->debug = debug_logger();
        check(hl7c_parse_plan_extractor_set_debug_log(x->e, debug_sink, &x->debug), "ParsePlanExtractor.open");
        return x;
      }, py::arg("site"), py::arg("outputs") = py::none())
      .def("outputs", [](const ParsePlanExtractor& s) {
        py::list l;
        for (int32_t i = 0; i < hl7c_parse_plan_extractor_output_count(s.e); ++i) {
          const char* n = nullptr;
          check(hl7c_parse_plan_extractor_output_name(s.e, i, &n), "outputs");
          l.append(n);
        }
        return l;
      })
      // batches: one Batch per output, in outputs() order, each of the output's record (new_batch("<record>")); -> Session.add's tuple
      .def("store_outputs", [](ParsePlanExtractor& s, const py::object& msg, const py::sequence& batches, int64_t source_offset) {
        const std::string_view v = msg_view(msg);
        std::vector<hl7c_batch*> bs;
        for (const auto& b : batches) bs.push_back(b.cast<Batch&>().b);
        if (static_cast<int32_t>(bs.size()) != hl7c_parse_plan_extractor_output_count(s.e))
          throw std::invalid_argument("store_outputs: one batch per output");
        hl7c_outcome o;
        check(hl7c_parse_plan_extractor_store_outputs(s.e, v.data(), static_cast<int64_t>(v.size()), source_offset, bs.data(), &o),
              "store_outputs");
        return outcome_tuple(o);
      }, py::arg("message"), py::arg("batches"), py::arg("source_offset") = 0)
      .def("reset_stream", [](ParsePlanExtractor& s) { check(hl7c_parse_plan_extractor_reset_stream(s.e), "reset_stream"); })
      .def("bind", [](ParsePlanExtractor& s, const std::string& segment, int field, int col, int ncols) {
        check(hl7c_parse_plan_extractor_bind(s.e, segment.c_str(), field, col, ncols), "bind");
      }, py::arg("segment"), py::arg("field"), py::arg("col"), py::arg("ncols") = 1)
      .def("bind_kind", [](ParsePlanExtractor& s, const std::string& kind, int col) {
        const int32_t k = enum_index(HL7C_ENUM_ITEM_KIND, kind);  // frugal: ISS-225  0 is "none": not bindable
        if (k > 0) {
          check(hl7c_parse_plan_extractor_bind_kind(s.e, k, col, k == HL7C_ITEM_PARTITION_KEY ? 4 : 1), "bind_kind");
          return;
        }
        throw std::invalid_argument("unknown item kind: " + kind);
      }, py::arg("kind"), py::arg("col"))
      .def("set_dictionaries", [](ParsePlanExtractor& s, bool obx3, bool obx6, bool msh3, bool msh4) {
        check(hl7c_parse_plan_extractor_set_dictionaries(s.e, (obx3 ? 1 : 0) | (obx6 ? 2 : 0) | (msh3 ? 4 : 0) | (msh4 ? 8 : 0)), "set_dictionaries");
      }, py::arg("obx3") = false, py::arg("obx6") = false, py::arg("msh3") = false, py::arg("msh4") = false)
      .def("clear_dictionaries", [](ParsePlanExtractor& s) { hl7c_parse_plan_extractor_clear_dictionaries(s.e); })
      .def("dictionary_text", [](ParsePlanExtractor& s, const std::string& kind, uint32_t index) {
        // "obx3" .. "msh4" = the dict_* item kinds without the prefix (frugal: ISS-225)
        const int32_t k = enum_index(HL7C_ENUM_ITEM_KIND, "dict_" + kind);
        if (k > 0) {
          const char* t = nullptr;
          int64_t n = 0;
          check(hl7c_parse_plan_extractor_dictionary_text(s.e, k, index, &t, &n), "dictionary_text");
          return std::string(t ? t : "", static_cast<size_t>(n));
        }
        throw std::invalid_argument("unknown dictionary: " + kind);
      }, py::arg("kind"), py::arg("index"))
      .def("set_extras", [](ParsePlanExtractor& s, int col) { check(hl7c_parse_plan_extractor_set_extras(s.e, col), "set_extras"); })
      // frugal: ISS-283  source_offset: the record's byte offset in its source (the record_offset item kind)
      .def("store_message", [](ParsePlanExtractor& s, Batch& b, const py::object& text, int64_t source_offset) {
        std::string hold;
        const auto v = text_view(text, hold);
        check(hl7c_parse_plan_extractor_store(s.e, b.b, v.data(), static_cast<int64_t>(v.size()), nullptr, source_offset), "store_message");
      }, py::arg("batch"), py::arg("message"), py::arg("source_offset") = 0)
      .def("store_rows", [](ParsePlanExtractor& s, Batch& b, const py::object& text, const std::string& row_segment, int64_t source_offset) {
        std::string hold;
        const auto v = text_view(text, hold);
        check(hl7c_parse_plan_extractor_store(s.e, b.b, v.data(), static_cast<int64_t>(v.size()), row_segment.c_str(), source_offset), "store_rows");
      }, py::arg("batch"), py::arg("message"), py::arg("row_segment") = "OBX", py::arg("source_offset") = 0)
      .def("report", [](ParsePlanExtractor& s) -> py::dict {
        if (s.site) {   // frugal: ISS-358  the Session.report shape
          const hl7c_parse_plan_extractor* e = s.e;
          return report_of([e](int32_t i, const char** n, int64_t* v) { return hl7c_parse_plan_extractor_counter(e, i, n, v); });
        }
        // frugal: ISS-224  from the named-counter enumeration; "numbers." keys lose the prefix, error = too_wide > 0;
        // frugal: ISS-269  "time.<name>" goes to d["time"][name] (nonzero only), as Session.report()
        py::dict d, time;
        d["time"] = time;
        int64_t too_wide = 0;
        for (int32_t i = 0;; ++i) {
          const char* n = nullptr;
          int64_t v = 0;
          const hl7c_status st = hl7c_parse_plan_extractor_counter(s.e, i, &n, &v);
          if (st.code == HL7C_E_RANGE && st.position == i) break;
          check(st, "report");
          std::string_view name(n);
          if (name.rfind("time.", 0) == 0) {
            name.remove_prefix(5);
            time[py::str(name.data(), name.size())] = v;
            continue;
          }
          if (name.rfind("numbers.", 0) == 0) name.remove_prefix(8);
          if (name == "too_wide") too_wide = v;
          d[py::str(name.data(), name.size())] = v;
        }
        d["error"] = too_wide > 0;
        return d;
      })
      .def("reset_report", [](ParsePlanExtractor& s) { hl7c_parse_plan_extractor_reset_report(s.e); });

  // frugal: ISS-132
  // ABI 5 (bed-centric outputs). site_load(json) -> (Site | None, error name, path, offset); the Python layer
  // (hl7core.session) raises SiteError from it.
  py::class_<Site, std::shared_ptr<Site>>(m, "Site")
      .def_property_readonly("name", [](const Site& s) { return std::string(hl7c_site_name(s.p)); })
      .def_property_readonly("zone", [](const Site& s) { return std::string(hl7c_site_zone(s.p)); })
      // frugal: ISS-245. Minutes east of UTC for a fixed-offset zone, else None.
      .def_property_readonly("fixed_offset", [](const Site& s) -> py::object {
        int32_t m = 0;
        if (!hl7c_site_fixed_offset(s.p, &m)) return py::none();
        return py::int_(m);
      })
      .def("kinds", [](const Site& s) {
        py::list l;
        for (int32_t i = 0; i < hl7c_site_kind_count(s.p); ++i) {
          hl7c_kind_info k;
          check(hl7c_site_kind(s.p, i, &k), "kinds");
          const char* fam = hl7c_enum_name(HL7C_ENUM_FAMILY, static_cast<uint32_t>(k.family));  // frugal: ISS-242
          if (!fam) throw std::runtime_error("kinds: unknown family");
          l.append(py::make_tuple(k.name, k.record, fam, k.record_id));
        }
        return l;
      });
  m.def("site_load", [](const std::string& js) -> py::tuple {
    auto p = std::make_shared<Site>();
    hl7c_site_error e;
    const hl7c_status st = hl7c_site_load(js.data(), static_cast<int64_t>(js.size()), &p->p, &e);
    if (st.code == HL7C_E_SITE) return py::make_tuple(py::none(), std::string(e.name), std::string(e.path), e.offset);
    check(st, "site_load");
    return py::make_tuple(py::cast(p), std::string("ok"), std::string(), int64_t{0});
  }, py::arg("json"));
  m.def("session_error_names", [] { return names(HL7C_ENUM_SESSION_ERROR); });
  // frugal: ISS-225  the other groups of hl7c_enum_name
  m.def("site_error_names", [] { return names(HL7C_ENUM_SITE_ERROR); });
  m.def("type_names", [] { return names(HL7C_ENUM_TYPE); });
  m.def("item_kind_names", [] { return names(HL7C_ENUM_ITEM_KIND); });
  m.def("split_names", [] { return names(HL7C_ENUM_SPLIT); });
  m.def("take_names", [] { return names(HL7C_ENUM_TAKE); });
  m.def("warn_names", [] { return names(HL7C_ENUM_WARN); });  // frugal: ISS-242
  // frugal: ISS-232  SN code tables: the text by code (0 = "")
  m.def("sn_comparator_names", [] { return names(HL7C_ENUM_SN_COMPARATOR); });
  m.def("sn_separator_names", [] { return names(HL7C_ENUM_SN_SEPARATOR); });
  m.def("time_error_names", [] {  // index = TimeErr value; None for the retired slots 7 and 8
    py::list l;
    for (uint32_t i = 0; i < 64; ++i) {
      const char* n = hl7c_enum_name(HL7C_ENUM_TIME, i);
      if (n) l.append(n);
      else if (i < 10) l.append(py::none());
      else break;
    }
    return l;
  });
  m.def("split_buffer", [](const py::object& buf, const std::string& split) {  // frugal: ISS-240
    std::vector<int64_t> off, len;
    split_spans(msg_view(buf), split_mode(split), off, len, "split_buffer");
    return py::make_tuple(py::array_t<int64_t>(static_cast<py::ssize_t>(off.size()), off.data()),
                          py::array_t<int64_t>(static_cast<py::ssize_t>(len.size()), len.data()));
  }, py::arg("buffer"), py::arg("split") = "auto");

  // frugal: ISS-132
  // frugal: REQ-033
  py::class_<Session>(m, "Session")
      .def(py::init([](const std::shared_ptr<Site>& p, const py::object& kinds, bool patient_to_bed, bool adt) {
        std::vector<std::string> names;
        if (!kinds.is_none())
          for (const auto& k : kinds) names.push_back(k.cast<std::string>());
        std::vector<const char*> ptrs;
        for (const auto& n : names) ptrs.push_back(n.c_str());
        const int32_t flags = (patient_to_bed ? 0 : HL7C_SESSION_NO_PATIENT_TO_BED) | (adt ? 0 : HL7C_SESSION_NO_ADT);
        auto x = std::make_unique<Session>();
        const hl7c_status st = hl7c_session_create(p->p, ptrs.empty() ? nullptr : ptrs.data(), static_cast<int32_t>(ptrs.size()),
                                                   flags, &x->s);
        if (st.code == HL7C_E_RANGE)
          throw std::invalid_argument("kinds: not a bed kind of the profile: " + names.at(static_cast<std::size_t>(st.position)));
        check(st, "Session");
        x->debug = debug_logger();
        check(hl7c_session_set_debug_log(x->s, debug_sink, &x->debug), "Session");   // frugal: ISS-269
        return x;
      }), py::arg("site"), py::arg("kinds") = py::none(), py::arg("patient_to_bed") = true, py::arg("adt") = true)
      .def("bed_kinds", [](const Session& s) {
        py::list l;
        for (int32_t i = 0; i < hl7c_session_bed_count(s.s); ++i) {
          const char* n = nullptr;
          check(hl7c_session_bed_kind(s.s, i, &n), "bed_kinds");
          l.append(n);
        }
        return l;
      })
      // -> outcome_tuple
      .def("add", [](Session& s, const py::object& msg, int64_t source_offset) {
        const std::string_view v = msg_view(msg);
        hl7c_outcome o;
        check(hl7c_session_add(s.s, v.data(), static_cast<int64_t>(v.size()), source_offset, &o), "add");
        return outcome_tuple(o);
      }, py::arg("message"), py::arg("source_offset") = 0)
      // frugal: ISS-138
      // Batch add: messages (sequence of str/bytes), source_offsets (sequence of int, or None = message index + base) ->
      // (kinds [str], errors [int], rows [int], patient_to_bed rows [int], control_ids [str], warn counts int64 (n, 5)); one C++ loop, no per-message
      // Python call; the patient_to_bed count comes from each hl7c_outcome (ABI 6), so a caller can split taken rows by message.
      .def("add_list", [](Session& s, const py::sequence& msgs, const py::object& offsets, int64_t base) {
        const auto n = static_cast<size_t>(py::len(msgs));
        py::sequence offs;
        const bool have_offs = !offsets.is_none();
        if (have_offs) {
          offs = py::reinterpret_borrow<py::sequence>(offsets);
          if (static_cast<size_t>(py::len(offs)) != n) throw std::invalid_argument("add_list: one source offset per message");
        }
        // one hl7c_session_add_many call with the real offsets; keep each item alive while its view is in use
        std::vector<py::object> keep(n);
        std::vector<const char*> ptrs(n);
        std::vector<size_t> lens(n);
        std::vector<int64_t> sos(n);
        for (size_t i = 0; i < n; ++i) {
          keep[i] = msgs[i];
          const std::string_view v = msg_view(keep[i]);
          ptrs[i] = v.data();
          lens[i] = v.size();
          sos[i] = have_offs ? offs[i].cast<int64_t>() : base + static_cast<int64_t>(i);
        }
        std::vector<hl7c_outcome> oc(n);
        check(hl7c_session_add_many(s.s, ptrs.data(), lens.data(), sos.data(), n, oc.data()), "add_list");
        py::list kinds(n), errors(n), rows(n), p2b(n), cids(n);
        py::array_t<int64_t> warn({static_cast<py::ssize_t>(n), static_cast<py::ssize_t>(HL7C_WARN_COUNT)});  // frugal: ISS-242
        int64_t* wp = warn.mutable_data();
        for (size_t i = 0; i < n; ++i) {
          const hl7c_outcome& o = oc[i];
          for (int j = 0; j < HL7C_WARN_COUNT; ++j) wp[i * HL7C_WARN_COUNT + static_cast<size_t>(j)] = o.warn[j];
          kinds[i] = py::str(o.kind, static_cast<size_t>(o.kind_len));
          errors[i] = o.error;
          rows[i] = o.rows;
          p2b[i] = o.patient_to_bed;
          cids[i] = py::str(o.control_id, static_cast<size_t>(o.control_id_len));
        }
        return py::make_tuple(kinds, errors, rows, p2b, cids, warn);
      }, py::arg("messages"), py::arg("source_offsets") = py::none(), py::arg("base") = 0)
      // split once, then one hl7c_session_add_many with the byte offsets (hl7c_session_add_buffer is gone at ABI 6, R17) -> (n, summed warn counts)
      .def("add_buffer", [](Session& s, const py::object& buf, const std::string& split) {  // frugal: ISS-240
        const std::string_view v = msg_view(buf);
        std::vector<int64_t> off, len;
        split_spans(v, split_mode(split), off, len, "add_buffer");
        const size_t n = off.size();
        std::vector<const char*> ptrs(n);
        std::vector<size_t> lens(n);
        for (size_t i = 0; i < n; ++i) {
          ptrs[i] = v.data() + off[i];
          lens[i] = static_cast<size_t>(len[i]);
        }
        std::vector<hl7c_outcome> oc(n);  // frugal: ISS-242  the summed warn counts
        check(hl7c_session_add_many(s.s, ptrs.data(), lens.data(), off.data(), n, oc.data()), "add_buffer");
        py::tuple w(HL7C_WARN_COUNT);
        for (int j = 0; j < HL7C_WARN_COUNT; ++j) {
          int64_t sum = 0;
          for (const hl7c_outcome& o : oc) sum += o.warn[j];
          w[static_cast<size_t>(j)] = sum;
        }
        return py::make_tuple(static_cast<int64_t>(n), w);
      }, py::arg("buffer"), py::arg("split") = "auto")
      .def("reset_stream", [](Session& s) { hl7c_session_reset_stream(s.s); })
      // -> [Batch] : bed kinds (bed_kinds() order), then adt_event, patient_to_bed, message_unrouted, message_error
      .def("take", [](Session& s) {
        const int32_t n = hl7c_session_bed_count(s.s) + HL7C_SESSION_TAKE_FIXED;  // frugal: ISS-208
        std::vector<hl7c_batch*> out(static_cast<size_t>(n), nullptr);
        check(hl7c_session_take(s.s, out.data(), n), "take");
        std::vector<std::unique_ptr<Batch>> own;
        for (hl7c_batch* b : out) {
          own.push_back(std::make_unique<Batch>());
          own.back()->b = b;
        }
        py::list l;
        for (auto& b : own) l.append(py::cast(std::move(b)));
        return l;
      })
      // frugal: ISS-145: patient_to_bed{obs, null_pid, null_time, dropped_no_pid, pid_conflict}
      .def("report", [](const Session& s) { return report(s.s); })
      .def("reset_report", [](Session& s) { hl7c_session_reset_report(s.s); });
}
