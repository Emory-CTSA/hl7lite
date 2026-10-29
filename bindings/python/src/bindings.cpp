// pybind11 module hl7core._core: thin read-only view over the plain-C ABI (no copies, no I/O).
#include <pybind11/numpy.h>
#include <pybind11/pybind11.h>

#include <memory>
#include <string_view>
#include <utility>
#include <vector>
#include <stdexcept>
#include <string>

#include "hl7core/hl7core_c.h"

namespace py = pybind11;

namespace {

void check(hl7c_status s, const char* what) {
  if (s.code)
    throw std::invalid_argument(std::string(what) + ": code " + std::to_string(s.code) + " position " +
                                std::to_string(s.position));
}

// frugal: DES-014
// frugal: REQ-035
// Owns the C batch; views hold a reference to this object as their numpy base, so buffers outlive it.
struct Batch {
  hl7c_batch* b = nullptr;
  Batch() = default;
  Batch(const Batch&) = delete;
  Batch& operator=(const Batch&) = delete;
  ~Batch() { hl7c_batch_free(b); }
};

py::dtype dtype_for(int32_t type) {
  switch (type) {
    case HL7C_T_BOOL: return py::dtype("uint8");
    case HL7C_T_INT8: return py::dtype("int8");
    case HL7C_T_INT16: return py::dtype("int16");
    case HL7C_T_UINT8: return py::dtype("uint8");
    case HL7C_T_UINT16: return py::dtype("uint16");
    case HL7C_T_INT32: return py::dtype("int32");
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

// frugal: REQ-067
struct Extractor {
  hl7c_extractor* e = nullptr;
  Extractor() = default;
  Extractor(const Extractor&) = delete;
  Extractor& operator=(const Extractor&) = delete;
  ~Extractor() { hl7c_extractor_free(e); }
};

// frugal: REQ-068
struct Rows {
  hl7c_rows* r = nullptr;
  Rows() = default;
  Rows(const Rows&) = delete;
  Rows& operator=(const Rows&) = delete;
  ~Rows() { hl7c_rows_free(r); }
};

int32_t type_from(const py::object& t) {
  if (!py::isinstance<py::str>(t)) return t.cast<int32_t>();
  static const std::pair<const char*, int32_t> names[] = {
      {"bool", HL7C_T_BOOL}, {"int8", HL7C_T_INT8}, {"int16", HL7C_T_INT16}, {"int32", HL7C_T_INT32}, {"int64", HL7C_T_INT64},
      {"float32", HL7C_T_FLOAT32}, {"float64", HL7C_T_FLOAT64}, {"string", HL7C_T_STRING}, {"bytes", HL7C_T_BYTES},
      {"timestamp_ns", HL7C_T_TIMESTAMP_NS}, {"list", HL7C_T_LIST}, {"extras", HL7C_T_EXTRAS}, {"uint8", HL7C_T_UINT8},
      {"uint16", HL7C_T_UINT16}};
  const std::string n = t.cast<std::string>();
  for (const auto& p : names)
    if (n == p.first) return p.second;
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
struct Profile {
  hl7c_profile* p = nullptr;
  Profile() = default;
  Profile(const Profile&) = delete;
  Profile& operator=(const Profile&) = delete;
  ~Profile() { hl7c_profile_free(p); }
};

// frugal: ISS-132
// frugal: REQ-033
// ABI 5 session: one per thread (or stream); the GIL is held for every call (never released, Q27).
struct Session {
  hl7c_session* s = nullptr;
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
  if (s == "auto") return HL7C_SPLIT_AUTO;
  if (s == "blank") return HL7C_SPLIT_BLANK;
  if (s == "mllp") return HL7C_SPLIT_MLLP;
  if (s == "msh") return HL7C_SPLIT_MSH;
  throw std::invalid_argument("split: auto | blank | mllp | msh, not " + s);
}

// frugal: ISS-157
int32_t scan_mode(const std::string& s) {
  if (s == "tokenize") return HL7C_SCAN_TOKENIZE;
  if (s == "extract") return HL7C_SCAN_EXTRACT;
  throw std::invalid_argument("mode: tokenize | extract, not " + s);
}

py::tuple scan_tuple(const hl7c_scan_counts& c) {
  return py::make_tuple(c.messages, c.errors, c.segments, c.obx, c.values, c.numbers, c.sink);
}

py::dict counters(const hl7c_session* s, int32_t group) {
  py::dict d;
  for (int32_t i = 0; i < hl7c_session_counter_count(s, group); ++i) {
    const char* n = nullptr;
    int64_t v = 0;
    check(hl7c_session_counter(s, group, i, &n, &v), "report");
    d[n] = v;
  }
  return d;
}

}  // namespace

PYBIND11_MODULE(_core, m) {
  m.doc() = "hl7core record core (read-only views over the C ABI)";
  if (hl7c_abi_version() != HL7C_ABI_VERSION) throw std::runtime_error("hl7core C ABI version mismatch");

  m.attr("ABI_VERSION") = HL7C_ABI_VERSION;  // frugal: REQ-069
  m.def("abi_version", [] { return hl7c_abi_version(); });

  m.def("schema_json", [] {
    int64_t n = 0;
    const char* p = hl7c_schema_json(&n);
    return std::string(p, static_cast<size_t>(n));
  });
  m.def("kind_names", [] {
    py::list l;
    for (int32_t k = 0; k < hl7c_kind_count(); ++k) l.append(hl7c_kind_name(k));
    return l;
  });

  py::class_<Batch>(m, "Batch")
      .def_property_readonly("rows", [](Batch& s) { return hl7c_batch_rows(s.b); })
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
  m.def("new_batch", [](const py::list& columns) {
    std::vector<std::string> names;
    std::vector<hl7c_column_spec> specs;
    for (const auto& item : columns) {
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

  py::class_<Extractor>(m, "Extractor")
      .def(py::init([](py::object profile_json) {
        auto x = std::make_unique<Extractor>();
        if (profile_json.is_none()) {
          check(hl7c_extractor_create(nullptr, -1, &x->e), "Extractor");
        } else {
          const std::string js = profile_json.cast<std::string>();
          check(hl7c_extractor_create(js.data(), static_cast<int64_t>(js.size()), &x->e), "Extractor");
        }
        return x;
      }), py::arg("profile_json") = py::none())
      .def("bind", [](Extractor& s, const std::string& segment, int field, int col, int ncols) {
        check(hl7c_extractor_bind(s.e, segment.c_str(), field, col, ncols), "bind");
      }, py::arg("segment"), py::arg("field"), py::arg("col"), py::arg("ncols") = 1)
      .def("bind_kind", [](Extractor& s, const std::string& kind, int col) {
        static const std::pair<const char*, int> kinds[] = {{"dict_obx3", HL7C_ITEM_DICT_OBX3}, {"dict_obx6", HL7C_ITEM_DICT_OBX6},
            {"dict_msh3", HL7C_ITEM_DICT_MSH3}, {"dict_msh4", HL7C_ITEM_DICT_MSH4}, {"partition_key", HL7C_ITEM_PARTITION_KEY}};
        for (const auto& k : kinds)
          if (kind == k.first) {
            check(hl7c_extractor_bind_kind(s.e, k.second, col, k.second == HL7C_ITEM_PARTITION_KEY ? 4 : 1), "bind_kind");
            return;
          }
        throw std::invalid_argument("unknown item kind: " + kind);
      }, py::arg("kind"), py::arg("col"))
      .def("set_dictionaries", [](Extractor& s, bool obx3, bool obx6, bool msh3, bool msh4) {
        check(hl7c_extractor_set_dictionaries(s.e, (obx3 ? 1 : 0) | (obx6 ? 2 : 0) | (msh3 ? 4 : 0) | (msh4 ? 8 : 0)), "set_dictionaries");
      }, py::arg("obx3") = false, py::arg("obx6") = false, py::arg("msh3") = false, py::arg("msh4") = false)
      .def("clear_dictionaries", [](Extractor& s) { hl7c_extractor_clear_dictionaries(s.e); })
      .def("dictionary_text", [](Extractor& s, const std::string& kind, uint32_t index) {
        static const std::pair<const char*, int> kinds[] = {{"obx3", HL7C_ITEM_DICT_OBX3}, {"obx6", HL7C_ITEM_DICT_OBX6},
                                                            {"msh3", HL7C_ITEM_DICT_MSH3}, {"msh4", HL7C_ITEM_DICT_MSH4}};
        for (const auto& k : kinds)
          if (kind == k.first) {
            const char* t = nullptr;
            int64_t n = 0;
            check(hl7c_extractor_dictionary_text(s.e, k.second, index, &t, &n), "dictionary_text");
            return std::string(t ? t : "", static_cast<size_t>(n));
          }
        throw std::invalid_argument("unknown dictionary: " + kind);
      }, py::arg("kind"), py::arg("index"))
      .def("set_extras", [](Extractor& s, int col) { check(hl7c_extractor_set_extras(s.e, col), "set_extras"); })
      .def("store_message", [](Extractor& s, Batch& b, const py::object& text) {
        std::string hold;
        const auto v = text_view(text, hold);
        check(hl7c_extractor_store_message(s.e, b.b, v.data(), static_cast<int64_t>(v.size())), "store_message");
      }, py::arg("batch"), py::arg("message"))
      .def("store_rows", [](Extractor& s, Batch& b, const py::object& text, const std::string& row_segment) {
        std::string hold;
        const auto v = text_view(text, hold);
        check(hl7c_extractor_store_rows(s.e, b.b, v.data(), static_cast<int64_t>(v.size()), row_segment.c_str()), "store_rows");
      }, py::arg("batch"), py::arg("message"), py::arg("row_segment") = "OBX")
      .def("report", [](Extractor& s) {
        hl7c_report r;
        check(hl7c_extractor_report(s.e, &r), "report");
        py::dict d;
        d["records"] = r.records; d["rows"] = r.rows; d["typed"] = r.typed; d["extras"] = r.extras;
        d["rounded"] = r.rounded; d["too_wide"] = r.too_wide; d["bad"] = r.bad; d["undecoded"] = r.undecoded;
        d["escaped_names"] = r.escaped_names; d["error"] = r.error != 0;
        d["first_too_wide_index"] = r.first_too_wide_index; d["first_too_wide_pos"] = r.first_too_wide_pos;
        return d;
      })
      .def("reset_report", [](Extractor& s) { hl7c_extractor_reset_report(s.e); });

  // frugal: REQ-068
  // Legacy rows (ABI 4): Rows(profile_json); option(name, key, value=""); new_batches() -> [Batch] by kind;
  // extract(batches, message) -> (kind, error, rows); kind -1 / error 0 as in hl7c_extract_message.
  py::class_<Rows>(m, "Rows")
      .def(py::init([](const std::string& profile_json) {
        auto x = std::make_unique<Rows>();
        check(hl7c_rows_create(profile_json.data(), static_cast<int64_t>(profile_json.size()), &x->r), "Rows");
        return x;
      }), py::arg("profile_json"))
      .def("option", [](Rows& s, const std::string& name, const std::string& key, const std::string& value) {
        static const std::pair<const char*, int> opts[] = {
            {"signal_type", HL7C_ROWS_OPT_SIGNAL_TYPE}, {"channel_type", HL7C_ROWS_OPT_CHANNEL_TYPE},
            {"oru_default_type", HL7C_ROWS_OPT_ORU_DEFAULT_TYPE}, {"waveform_default_type", HL7C_ROWS_OPT_WAVEFORM_DEFAULT_TYPE},
            {"sample_period_marker", HL7C_ROWS_OPT_SAMPLE_PERIOD_MARKER}, {"waveform_value_type", HL7C_ROWS_OPT_WAVEFORM_VALUE_TYPE}};
        for (const auto& o : opts)
          if (name == o.first) {
            check(hl7c_rows_option(s.r, o.second, key.c_str(), value.c_str()), "option");
            return;
          }
        throw std::invalid_argument("unknown rows option: " + name);
      }, py::arg("name"), py::arg("key"), py::arg("value") = "")
      .def_static("kind_names", [] {
        py::list l;
        for (int32_t k = 0; k < HL7C_ROWS_KIND_COUNT; ++k) l.append(hl7c_rows_kind_name(k));
        return l;
      })
      .def_static("error_name", [](int32_t e) {
        const char* n = hl7c_rows_error_name(e);
        if (!n) throw std::invalid_argument("unknown rows error");
        return std::string(n);
      })
      .def("new_batches", [](Rows&) {
        py::list l;
        for (int32_t k = 0; k < HL7C_ROWS_BATCH_COUNT; ++k) {
          auto b = std::make_unique<Batch>();
          check(hl7c_rows_batch_create(k, &b->b), "new_batches");
          l.append(py::cast(std::move(b)));
        }
        return l;
      })
      .def("extract", [](Rows& s, const py::list& batches, const py::object& text) {
        if (py::len(batches) != HL7C_ROWS_BATCH_COUNT) throw std::invalid_argument("extract: one batch per kind, then pat_infos");
        hl7c_batch* bs[HL7C_ROWS_BATCH_COUNT];
        for (int32_t k = 0; k < HL7C_ROWS_BATCH_COUNT; ++k) bs[k] = batches[static_cast<size_t>(k)].cast<Batch&>().b;
        std::string hold;
        const auto v = text_view(text, hold);
        int32_t kind = -1, error = 0;
        int64_t rows = 0;
        check(hl7c_extract_message(s.r, bs, v.data(), static_cast<int64_t>(v.size()), &kind, &error, &rows), "extract");
        return py::make_tuple(kind, error, rows);
      }, py::arg("batches"), py::arg("message"));

  // frugal: ISS-132
  // ABI 5 (bed-centric outputs). profile_load(json) -> (Profile | None, error name, path, offset); the Python layer
  // (hl7core.session) raises ProfileError from it.
  py::class_<Profile, std::shared_ptr<Profile>>(m, "Profile")
      .def_property_readonly("name", [](const Profile& s) { return std::string(hl7c_profile_name(s.p)); })
      .def_property_readonly("zone", [](const Profile& s) { return std::string(hl7c_profile_zone(s.p)); })
      .def("kinds", [](const Profile& s) {
        py::list l;
        for (int32_t i = 0; i < hl7c_profile_kind_count(s.p); ++i) {
          hl7c_kind_info k;
          check(hl7c_profile_kind(s.p, i, &k), "kinds");
          static const char* fam[] = {"bed", "adt", "patient"};
          l.append(py::make_tuple(k.name, k.output, fam[k.family], k.schema_kind));
        }
        return l;
      });
  m.def("profile_load", [](const std::string& js) -> py::tuple {
    auto p = std::make_shared<Profile>();
    hl7c_profile_error e;
    const hl7c_status st = hl7c_profile_load(js.data(), static_cast<int64_t>(js.size()), &p->p, &e);
    if (st.code == HL7C_E_PROFILE) return py::make_tuple(py::none(), std::string(e.name), std::string(e.path), e.offset);
    check(st, "profile_load");
    return py::make_tuple(py::cast(p), std::string("ok"), std::string(), int64_t{0});
  }, py::arg("json"));
  m.def("bed_error_names", [] {
    py::list l;
    for (int32_t e = 0; e < hl7c_bed_error_count(); ++e) l.append(hl7c_bed_error_name(e));
    return l;
  });
  m.def("split_buffer", [](const py::object& buf, const std::string& split) {
    const std::string_view v = msg_view(buf);
    const int32_t mode = split_mode(split);
    int64_t n = 0;
    check(hl7c_split_buffer(v.data(), static_cast<int64_t>(v.size()), mode, nullptr, nullptr, 0, &n), "split_buffer");
    py::array_t<int64_t> off(n), len(n);
    check(hl7c_split_buffer(v.data(), static_cast<int64_t>(v.size()), mode, off.mutable_data(), len.mutable_data(), n, &n),
          "split_buffer");
    return py::make_tuple(off, len);
  }, py::arg("buffer"), py::arg("split") = "auto");

  // frugal: ISS-157
  // frugal: REQ-033
  // Parse-only scan, no rows: messages (sequence of str/bytes) or one whole-file buffer -> (messages, errors, segments, obx,
  // values, numbers, sink) aggregated over the call; one C++ loop, no per-message Python object. Views are valid while the
  // sequence is alive (the GIL is held for the call).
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
  m.def("scan_buffer", [](const py::object& buf, const std::string& mode, const std::string& split) {
    const int32_t md = scan_mode(mode);
    const std::string_view v = msg_view(buf);
    hl7c_scan_counts c;
    check(hl7c_scan_buffer(v.data(), static_cast<int64_t>(v.size()), split_mode(split), md, &c), "scan_buffer");
    return scan_tuple(c);
  }, py::arg("buffer"), py::arg("mode") = "tokenize", py::arg("split") = "auto");

  // frugal: ISS-132
  // frugal: REQ-033
  py::class_<Session>(m, "Session")
      .def(py::init([](const std::shared_ptr<Profile>& p, const py::object& kinds, bool patient_to_bed, bool adt) {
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
        return x;
      }), py::arg("profile"), py::arg("kinds") = py::none(), py::arg("patient_to_bed") = true, py::arg("adt") = true)
      .def("bed_kinds", [](const Session& s) {
        py::list l;
        for (int32_t i = 0; i < hl7c_session_bed_count(s.s); ++i) l.append(hl7c_session_bed_kind(s.s, i));
        return l;
      })
      // -> (kind, error code, rows, control_id)
      .def("add", [](Session& s, const py::object& msg, int64_t source_offset) {
        const std::string_view v = msg_view(msg);
        hl7c_outcome o;
        check(hl7c_session_add(s.s, v.data(), static_cast<int64_t>(v.size()), source_offset, &o), "add");
        return py::make_tuple(py::str(o.kind, static_cast<size_t>(o.kind_len)), o.error, o.rows,
                              py::str(o.control_id, static_cast<size_t>(o.control_id_len)));
      }, py::arg("message"), py::arg("source_offset") = 0)
      // frugal: ISS-138
      // Batch add: messages (sequence of str/bytes), source_offsets (sequence of int, or None = message index + base) ->
      // (kinds [str], errors [int], rows [int], patient_to_bed rows [int], control_ids [str]); one C++ loop, no per-message
      // Python call; the patient_to_bed count is the report's obs delta, so a caller can split taken rows by message.
      .def("add_list", [](Session& s, const py::sequence& msgs, const py::object& offsets, int64_t base) {
        const auto n = static_cast<size_t>(py::len(msgs));
        py::sequence offs;
        const bool have_offs = !offsets.is_none();
        if (have_offs) {
          offs = py::reinterpret_borrow<py::sequence>(offsets);
          if (static_cast<size_t>(py::len(offs)) != n) throw std::invalid_argument("add_list: one source offset per message");
        }
        py::list kinds(n), errors(n), rows(n), p2b(n), cids(n);
        hl7c_session_report r;
        check(hl7c_session_get_report(s.s, &r), "add_list");
        int64_t obs = r.p2b_obs;
        for (size_t i = 0; i < n; ++i) {
          const py::object m = msgs[i];
          const std::string_view v = msg_view(m);
          const int64_t so = have_offs ? offs[i].cast<int64_t>() : base + static_cast<int64_t>(i);
          hl7c_outcome o;
          check(hl7c_session_add(s.s, v.data(), static_cast<int64_t>(v.size()), so, &o), "add_list");
          check(hl7c_session_get_report(s.s, &r), "add_list");
          kinds[i] = py::str(o.kind, static_cast<size_t>(o.kind_len));
          errors[i] = o.error;
          rows[i] = o.rows;
          p2b[i] = r.p2b_obs - obs;
          obs = r.p2b_obs;
          cids[i] = py::str(o.control_id, static_cast<size_t>(o.control_id_len));
        }
        return py::make_tuple(kinds, errors, rows, p2b, cids);
      }, py::arg("messages"), py::arg("source_offsets") = py::none(), py::arg("base") = 0)
      .def("add_buffer", [](Session& s, const py::object& buf, const std::string& split) {
        const std::string_view v = msg_view(buf);
        int64_t n = 0;
        check(hl7c_session_add_buffer(s.s, v.data(), static_cast<int64_t>(v.size()), split_mode(split), &n), "add_buffer");
        return n;
      }, py::arg("buffer"), py::arg("split") = "auto")
      .def("reset_stream", [](Session& s) { hl7c_session_reset_stream(s.s); })
      // -> [Batch] : bed kinds (bed_kinds() order), then patient_adt_event, patient_to_bed, message_unrouted, message_error
      .def("take", [](Session& s) {
        const int32_t n = hl7c_session_bed_count(s.s) + 2 + HL7C_SESSION_TAKE_MESSAGES;  // frugal: ISS-146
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
      .def("report", [](const Session& s) {
        hl7c_session_report r;
        check(hl7c_session_get_report(s.s, &r), "report");
        py::dict d, num;
        d["messages"] = r.messages;
        d["rows"] = counters(s.s, HL7C_COUNTERS_ROWS);
        d["errors"] = counters(s.s, HL7C_COUNTERS_ERRORS);
        d["time"] = counters(s.s, HL7C_COUNTERS_TIME);
        num["rounded"] = r.rounded; num["too_wide"] = r.too_wide; num["bad"] = r.bad; num["empty"] = r.empty;
        d["numbers"] = num;
        // frugal: ISS-145: obs, null_pid, null_time, dropped_no_pid, pid_conflict
        d["patient_to_bed"] = counters(s.s, HL7C_COUNTERS_PATIENT_TO_BED);
        return d;
      })
      .def("reset_report", [](Session& s) { hl7c_session_reset_report(s.s); });

  m.def("fixture_batch", [](py::object kind, uint64_t seed) {
    int32_t k = -1;
    if (py::isinstance<py::str>(kind)) {
      std::string name = kind.cast<std::string>();
      for (int32_t i = 0; i < hl7c_kind_count(); ++i)
        if (name == hl7c_kind_name(i)) k = i;
      if (k < 0) throw std::invalid_argument("unknown kind: " + name);
    } else {
      k = kind.cast<int32_t>();
    }
    auto b = std::make_unique<Batch>();
    check(hl7c_fixture_batch(k, seed, &b->b), "fixture_batch");
    return b;
  }, py::arg("kind"), py::arg("seed"));
}
