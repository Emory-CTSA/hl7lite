// nanobind module hl7core._core: thin read-only view over the plain-C ABI (no copies, no I/O).
#include <nanobind/nanobind.h>
#include <nanobind/ndarray.h>
#include <nanobind/stl/string.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <memory>
#include <new>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "batch_handle.hpp"
#include "hl7core/cabi/hl7core_c.h"
#include "py_input.hpp"

namespace nb = nanobind;

namespace {

void check(hl7c_status s, const char* what) {
  if (s.code)
    throw std::invalid_argument(std::string(what) + ": code " + std::to_string(s.code) + " position " +
                                std::to_string(s.position));
}

using hl7py::Batch;
using hl7py::PyInput;

nb::dlpack::dtype dtype_for(int32_t type) {
  switch (type) {
    case HL7C_T_INT8: return nb::dtype<int8_t>();
    case HL7C_T_INT16: return nb::dtype<int16_t>();
    case HL7C_T_UINT16: return nb::dtype<uint16_t>();
    case HL7C_T_INT32: return nb::dtype<int32_t>();
    case HL7C_T_UINT32: return nb::dtype<uint32_t>();   // frugal: ISS-212
    case HL7C_T_INT64:
    case HL7C_T_TIMESTAMP_NS: return nb::dtype<int64_t>();
    case HL7C_T_FLOAT32: return nb::dtype<float>();
    case HL7C_T_FLOAT64: return nb::dtype<double>();
    default: return nb::dtype<uint8_t>();  // bool, uint8, string/bytes arenas, list/extras (empty)
  }
}

using RoArray = nb::ndarray<nb::numpy, nb::ro, nb::ndim<1>>;
const uint8_t kEmpty = 0;

// frugal: ISS-390
// S2: a zero-copy read-only view of a batch buffer. Its owner is a capsule holding a strong reference to the Batch and counting one
// export (Batch.exports) until the array, and everything that holds it, is gone; a store into the batch is refused meanwhile. An
// absent buffer (NULL span) is an empty read-only array that counts nothing.
struct ViewHold {
  PyObject* self;
  Batch* b;
};

nb::object view(nb::handle self, Batch& b, nb::dlpack::dtype dt, const hl7c_span& sp) {
  const size_t shape[1] = {static_cast<size_t>(sp.ptr ? sp.len : 0)};
  if (!sp.ptr) return RoArray(&kEmpty, 1, shape, self, nullptr, dt).cast();   // an owner keeps nanobind from copying (writable)
  b.add_export();   // frugal: ISS-547  atomic; BufferError while a store into the batch runs on another thread
  ViewHold* h = nullptr;
  nb::capsule owner;
  try {
    h = new ViewHold{self.ptr(), &b};
    owner = nb::capsule(h, [](void* p) noexcept {
      auto* v = static_cast<ViewHold*>(p);
      v->b->drop_export();
      Py_DECREF(v->self);
      delete v;
    });
  } catch (...) {
    delete h;
    b.drop_export();
    throw;
  }
  Py_INCREF(self.ptr());
  return RoArray(sp.ptr, 1, shape, owner, nullptr, dt).cast();
}

using hl7py::ReadScope;
using hl7py::StoreClaim;

// frugal: ISS-547  hl7c_batch_row_count etc. under a ReadScope
int64_t batch_rows(Batch& s) {
  const ReadScope read(s);
  return hl7c_batch_row_count(s.b);
}

// frugal: ISS-269  the fold debug sink of a Session / ParsePlanExtractor: logging.getLogger("hl7core").debug(line). The core calls it only
// inside add / store (the GIL is held: no call releases it), once per counted fold anomaly; a logging error never reaches the core.
void debug_sink(void* user, const char* line) {
  try {
    nb::object s = nb::steal(PyUnicode_DecodeUTF8(line, static_cast<Py_ssize_t>(std::strlen(line)), "replace"));
    if (!s.is_valid()) throw nb::python_error();
    (*static_cast<nb::object*>(user))(s);
  } catch (nb::python_error& e) {
    e.discard_as_unraisable("hl7core debug log");
  } catch (...) {
  }
}

// The bound `debug` of the "hl7core" logger (a module-level singleton); installed on every handle, so enabling the logger at DEBUG
// at any time turns the lines on. frugal: ISS-269
nb::object debug_logger() { return nb::module_::import_("logging").attr("getLogger")("hl7core").attr("debug"); }

// frugal: REQ-067
struct ParsePlanExtractor {
  hl7c_parse_plan_extractor* e = nullptr;
  bool site = false;  // ISS-358: made by ParsePlanExtractor.open (outputs, store_outputs, the Session report shape)
  nb::object debug;   // ISS-269: debug_sink's target (~ParsePlanExtractor frees e before the members go)
  ParsePlanExtractor() = default;
  ParsePlanExtractor(const ParsePlanExtractor&) = delete;
  ParsePlanExtractor& operator=(const ParsePlanExtractor&) = delete;
  ~ParsePlanExtractor() { hl7c_parse_plan_extractor_free(e); }
  // ISS-463: inside a store_*; a logging handler (the debug sink) re-entering this extractor raises
  // frugal: ISS-547  atomic and taken by every call that reads or changes the C extractor: a second thread calling into the same
  // extractor at the same time raises the busy RuntimeError instead of racing (one extractor per thread; docs/HL7CORE_PY.md 2, Threads)
  mutable std::atomic<bool> busy{false};
  struct Busy {       // frugal: ISS-463  RAII busy flag; the constructor raises if already busy
    const ParsePlanExtractor& x;
    explicit Busy(const ParsePlanExtractor& p) : x(p) {
      if (x.busy.exchange(true, std::memory_order_acquire))
        throw std::runtime_error("ParsePlanExtractor is busy: no call on it from inside store (e.g. a logging handler) or from "
                                 "another thread at the same time");
    }
    ~Busy() { x.busy.store(false, std::memory_order_release); }
    Busy(const Busy&) = delete;
    Busy& operator=(const Busy&) = delete;
  };
  Busy claim() const { return Busy(*this); }   // frugal: ISS-547  every call holds it (was check_idle)
  void install_debug(const char* what) {   // frugal: ISS-269
    debug = debug_logger();
    check(hl7c_parse_plan_extractor_set_debug_log(e, debug_sink, &debug), what);
  }
};

// Index of `name` in an hl7c_enum_name group (gaps allowed up to 64 slots), or -1. frugal: ISS-225
int32_t enum_index(hl7c_enum_group group, const std::string& name) {
  for (uint32_t i = 0; i < 64; ++i) {
    const char* n = hl7c_enum_name(group, i);
    if (n && name == n) return static_cast<int32_t>(i);
  }
  return -1;
}

int32_t type_from(nb::handle t) {
  if (!nb::isinstance<nb::str>(t)) return nb::cast<int32_t>(t);
  const std::string n = nb::cast<std::string>(t);
  const int32_t v = enum_index(HL7C_ENUM_TYPE, n);  // frugal: ISS-225  names from the ABI
  if (v >= 0) return v;
  throw std::invalid_argument("unknown column type: " + n);
}

nb::dict desc_dict(const hl7c_column_desc& d) {
  nb::dict r;
  r["name"] = d.name; r["type"] = d.type; r["elem_type"] = d.elem_type; r["nullable"] = d.nullable != 0;
  r["is_list"] = d.is_list != 0; r["child_count"] = d.child_count; r["elem_width"] = d.elem_width;
  return r;
}

// frugal: ISS-138
// A string/bytes column (or extras child) -> list of str (UTF-8) / bytes in one C++ loop, None where a top-level nullable
// column's validity bit is clear: the per-value Python decode loop was the main cost of row materialization.
// text: decode a bytes column as UTF-8 str too (the extras children: their `raw` entries are str). A copy: counts an export only
// while it runs (frugal: ISS-547  ReadScope: no store into the batch from another thread meanwhile).
nb::list column_strings(Batch& self, int col, int child, bool text) {
  const ReadScope read(self);
  const hl7c_batch* b = self.b;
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
  nb::list l = nb::steal<nb::list>(PyList_New(static_cast<Py_ssize_t>(n)));
  if (!l.is_valid()) throw nb::python_error();
  for (int64_t i = 0; i < n; ++i) {
    PyObject* s = nullptr;
    if (nullable && i < vbits && !((vb[i >> 3] >> (i & 7)) & 1)) {
      s = Py_None;
      Py_INCREF(s);
    } else {
      const char* p = (base && o[i + 1] > o[i]) ? base + o[i] : "";
      const Py_ssize_t len = static_cast<Py_ssize_t>(o[i + 1] - o[i]);
      s = as_bytes ? PyBytes_FromStringAndSize(p, len) : PyUnicode_DecodeUTF8(p, len, "replace");   // frugal: ISS-467
      if (!s) throw nb::python_error();
    }
    PyList_SetItem(l.ptr(), static_cast<Py_ssize_t>(i), s);   // steals s (limited API: no PyList_SET_ITEM)
  }
  return l;
}

// frugal: ISS-132
// frugal: REQ-033
// ABI 5 site handle: immutable, shared by every Session (any thread); a C session keeps its own reference. frugal: ISS-547  no
// lock: every method only reads the immutable C site (also on a free-threaded CPython).
struct Site {
  hl7c_site* p = nullptr;
  Site() = default;
  Site(const Site&) = delete;
  Site& operator=(const Site&) = delete;
  ~Site() { hl7c_site_free(p); }
};

// frugal: ISS-132
// frugal: REQ-033
// ABI 5 session: one per thread (or stream); the GIL is held for every call (never released, Q27). frugal: ISS-547  on a
// free-threaded CPython there is no GIL: the atomic busy flag turns a second thread's concurrent call into RuntimeError.
struct Session {
  hl7c_session* s = nullptr;
  nb::object debug;   // ISS-269: debug_sink's target
  nb::object store;   // frugal: REQ-084  the attached ADT store (its table's ctx lives as long as it); ~Session frees s first
  // ISS-463: inside add / add_list; a logging handler (the debug sink) re-entering this Session raises
  // frugal: ISS-547  atomic and taken by every call that reads or changes the C session: a second thread calling into the same
  // Session at the same time raises the busy RuntimeError instead of racing (one Session per thread; docs/HL7CORE_PY.md 2, Threads)
  mutable std::atomic<bool> busy{false};
  Session() = default;
  Session(const Session&) = delete;
  Session& operator=(const Session&) = delete;
  ~Session() {
    hl7c_session_free(s);
    release_store();
  }
  // frugal: REQ-084  tell the attached store this session no longer uses it (Store.close counts attached sessions); never raises
  void release_store() noexcept {
    if (store.is_valid() && !store.is_none() && nb::hasattr(store, "_detach")) {
      try {
        store.attr("_detach")();
      } catch (nb::python_error& e) {
        e.discard_as_unraisable("hl7core Session: detaching the ADT store");
      } catch (...) {
      }
    }
    store = nb::none();
  }
  // frugal: ISS-463  RAII busy flag; the constructor raises if the Session is already busy
  struct Busy {
    const Session& s;
    explicit Busy(const Session& x) : s(x) {
      if (s.busy.exchange(true, std::memory_order_acquire))
        throw std::runtime_error("Session is busy: no call on it from inside add (e.g. a logging handler) or from another thread "
                                 "at the same time");
    }
    ~Busy() { s.busy.store(false, std::memory_order_release); }
    Busy(const Busy&) = delete;
    Busy& operator=(const Busy&) = delete;
  };
  Busy claim() const { return Busy(*this); }   // frugal: ISS-547  every call holds it (was check_idle)
};

// The one counter enumeration (ABI 6) -> {messages, numbers{}, rows{}, errors{}, time{}, visit_to_bed{}}: "group.key"
// goes to d[group][key], a name without a group to d[name]. frugal: ISS-208
// frugal: ISS-358  counter(i, &name, &value) is hl7c_session_counter or, of a site extractor, hl7c_parse_plan_extractor_counter
template <class Counter>
nb::dict report_of(Counter&& counter) {
  nb::dict d;
  for (const char* g : {"numbers", "rows", "errors", "time", "visit_to_bed"}) d[g] = nb::dict();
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
      d[nb::str(n)] = v;
    } else {
      const nb::str g(n, dot);
      if (!d.contains(g)) d[g] = nb::dict();
      nb::dict sub = nb::borrow<nb::dict>(d[g]);
      sub[nb::str(n + dot + 1)] = v;
    }
  }
  return d;
}

nb::dict report(const hl7c_session* s) {
  return report_of([s](int32_t i, const char** n, int64_t* v) { return hl7c_session_counter(s, i, n, v); });
}

// -> (kind, error code, rows, control_id, warn counts (7-tuple, HL7C_ENUM_WARN order; ISS-242, ISS-570), None when all zero (ISS-294))
// frugal: ISS-358  Session.add's and ParsePlanExtractor.store_outputs' result
nb::tuple outcome_tuple(const hl7c_outcome& o) {
  // frugal: ISS-294  None when every count is zero (Session.add maps it to a shared zero tuple): no tuple built per clean message
  nb::object w = nb::none();
  bool any = false;
  for (int i = 0; i < HL7C_WARN_COUNT; ++i) any = any || o.warn[i] != 0;
  static_assert(HL7C_WARN_COUNT == 7, "outcome_tuple: one warn count per HL7C_ENUM_WARN name");   // frugal: ISS-570  + ed_value, rp_value
  if (any) w = nb::make_tuple(o.warn[0], o.warn[1], o.warn[2], o.warn[3], o.warn[4], o.warn[5], o.warn[6]);
  return nb::make_tuple(nb::str(o.kind, static_cast<size_t>(o.kind_len)), o.error, o.rows,
                        nb::str(o.control_id, static_cast<size_t>(o.control_id_len)), w);
}

nb::list names(hl7c_enum_group group) {
  nb::list l;
  for (uint32_t i = 0;; ++i) {
    const char* n = hl7c_enum_name(group, i);
    if (!n) break;
    l.append(n);
  }
  return l;
}

std::vector<std::string> str_list(nb::handle seq) {
  std::vector<std::string> out;
  if (!seq.is_none())
    for (nb::handle k : seq) out.push_back(nb::cast<std::string>(k));
  return out;
}

[[noreturn]] void raise_message_error(int32_t code) {
  const char* n = hl7c_enum_name(HL7C_ENUM_PARSE_ERROR, static_cast<uint32_t>(code));
  const std::string name = n ? n : "unknown";
  nb::object cls;
  try {
    nb::object c = nb::module_::import_("hl7core._core").attr("MessageError");   // set by hl7core/__init__.py
    cls = c;
  } catch (nb::python_error&) {
    cls = nb::borrow(reinterpret_cast<PyObject*>(PyExc_ValueError));   // before the package set it
  }
  nb::object exc = cls(name, "", code);   // frugal: ISS-472  .name, .control_id, .code (the HL7C int)
  PyErr_SetObject(reinterpret_cast<PyObject*>(Py_TYPE(exc.ptr())), exc.ptr());
  throw nb::python_error();
}

// frugal: ISS-433
// A parsed message handle over the caller's buffer. `in` keeps the Py_buffer (bytearray: no resize) and `src` the source object until
// the next parse or dealloc; spans are byte offsets into the input (the UTF-8 bytes for str).
struct Message {
  hl7c_message* m = nullptr;
  std::unique_ptr<PyInput> in;
  nb::object src;

  Message() { check(hl7c_message_create(&m), "Message"); }
  ~Message() { hl7c_message_free(m); }
  Message(const Message&) = delete;
  Message& operator=(const Message&) = delete;

  void parse(nb::handle data, bool escape_scan) {
    auto next = std::make_unique<PyInput>(data);   // a non-buffer argument throws here: the handle and its input stay as they were
    const hl7c_status st = hl7c_message_parse(m, next->data(), next->size(), escape_scan ? 0 : HL7C_MESSAGE_NO_ESCAPE_SCAN);
    if (st.code != HL7C_OK) {   // frugal: ISS-473  a failed parse leaves the C handle empty: hold neither the old nor the new input
      in.reset();
      src = nb::none();
      if (st.code == HL7C_E_PARSE) raise_message_error(hl7c_message_error(m));
      check(st, "parse");
    }
    in = std::move(next);
    src = nb::borrow(data);
  }
  // offset of `p` in the input
  int64_t off(const void* p) const { return static_cast<const char*>(p) - in->data(); }
};

// Policy cap of Validator.validate(max_issues): the issue list is allocated up front, so an unbounded request is an unbounded
// allocation. 2^20 issues is a fixed memory budget (about 16-24 MiB of hl7c_validate_issue), far above the issue count of any
// real message (an issue needs a field, so a message holds at most one per few bytes, and the C ABI's uint32 offsets limit a
// message to 4 GiB anyway); a larger request is clamped and warned (Hl7CoreWarning), not refused.
constexpr int64_t kValidatorMaxIssuesCap = int64_t{1} << 20;

// frugal: ISS-433
struct Validator {
  hl7c_validator* v = nullptr;
  int32_t nc = 0;   // frugal: ISS-456  number of code names, counted once
  Validator() {
    check(hl7c_validate_create(&v), "Validator");
    while (hl7c_enum_name(HL7C_ENUM_VALIDATE, static_cast<uint32_t>(nc))) ++nc;
  }
  ~Validator() { hl7c_validate_free(v); }
  Validator(const Validator&) = delete;
  Validator& operator=(const Validator&) = delete;
};

// frugal: REQ-076
struct ValidationReport {
  std::vector<uint64_t> counts;                 // per HL7C_ENUM_VALIDATE code
  std::vector<hl7c_validate_issue> issues;      // first max_issues, message order
  int64_t base = 0;                             // offset of the message body in the input
  int64_t errors = 0, warnings = 0;
  bool truncated = false;
};

// frugal: REQ-084  the hl7c_adt_store table of an ADT store object (hl7core.store.DuckDBStore, SQLiteStore, or any object with an
// `_hl7c_adt_store` capsule named "hl7c_adt_store" that stays valid while the object lives)
const hl7c_adt_store* store_table(nb::handle store) {
  // getattr, not hasattr: the property's own error (a closed store: hl7core.Error) must reach the caller
  nb::object c = nb::steal(PyObject_GetAttrString(store.ptr(), "_hl7c_adt_store"));
  if (!c.is_valid()) {
    if (!PyErr_ExceptionMatches(PyExc_AttributeError)) throw nb::python_error();
    PyErr_Clear();
    throw nb::type_error("attach_adt_store: an ADT store expected (hl7core.store.DuckDBStore or SQLiteStore)");
  }
  void* t = PyCapsule_GetPointer(c.ptr(), "hl7c_adt_store");
  if (!t) throw nb::python_error();
  return static_cast<const hl7c_adt_store*>(t);
}

// frugal: REQ-084  HL7C_E_STORE -> hl7core.StoreError. code: the callback's code (None: not known, add_list); committed (add, add_list):
// the store's last_callback says which call failed: find_group (a reader, before the message) rolled the message back, any other
// came after the commit; None when the store does not say. detail: the store's last_error.
// outcomes (add_list): the raw add_list tuple of the messages before the failed one (session.py makes it an Outcomes).
[[noreturn]] void raise_store_error(const char* what, nb::handle store, nb::object code, bool per_message, nb::object index,
                                    nb::object outcomes = nb::none()) {
  std::string detail;
  nb::object committed = nb::none();
  if (store.is_valid() && !store.is_none()) {
    if (nb::hasattr(store, "last_error")) detail = nb::cast<std::string>(nb::str(store.attr("last_error")));
    if (per_message && nb::hasattr(store, "last_callback")) {
      const std::string cb = nb::cast<std::string>(nb::str(store.attr("last_callback")));
      if (!cb.empty()) committed = nb::bool_(cb != "find_group");
    }
  }
  std::string msg = std::string(what) + ": the ADT store failed";
  if (!code.is_none()) msg += " (code " + nb::cast<std::string>(nb::str(code)) + ")";
  if (!detail.empty()) msg += ": " + detail;
  if (!committed.is_none()) msg += nb::cast<bool>(committed) ? "; the message was committed" : "; the message was rolled back";
  nb::object cls = nb::module_::import_("hl7core.session").attr("StoreError");
  nb::object exc = cls(msg, nb::arg("code") = code, nb::arg("committed") = committed, nb::arg("index") = index,
                       nb::arg("detail") = detail, nb::arg("outcomes") = outcomes);
  PyErr_SetObject(reinterpret_cast<PyObject*>(Py_TYPE(exc.ptr())), exc.ptr());
  throw nb::python_error();
}

}  // namespace

// frugal: ISS-390  the nanobind module (was pybind11): S2 export counting, I7 zero-copy input, abi3
NB_MODULE(_core, m) {
  nb::set_leak_warnings(false);
  m.doc() = "hl7core record core (read-only views over the C ABI)";
  if (hl7c_abi_version() != HL7C_ABI_VERSION) throw std::runtime_error("hl7core C ABI version mismatch");
  {  // frugal: ISS-406  hl7c_site_load checks the CPU first: a probe with unparsable JSON turns an unsupported CPU into ImportError, not SIGILL
    hl7c_site_error probe{};
    hl7c_site* s = nullptr;
    const hl7c_status st = hl7c_site_load("{", 1, &s, &probe);
    hl7c_site_free(s);
    if (st.code == HL7C_E_INTERNAL && probe.path[0]) throw std::runtime_error(std::string("hl7core ") + probe.path);  // -> ImportError
  }

  m.attr("ABI_VERSION") = HL7C_ABI_VERSION;  // frugal: REQ-069
  m.attr("VERSION") = HL7CORE_VERSION;  // frugal: ISS-495  CMake PROJECT_VERSION, for a build without dist metadata
  m.def("abi_version", [] { return hl7c_abi_version(); });

  m.def("schema_json", [] {
    int64_t n = 0;
    const char* p = hl7c_schema_json(&n);
    return std::string(p, static_cast<size_t>(n));
  });
  m.def("record_names", [] { return names(HL7C_ENUM_RECORD); });  // frugal: ISS-208  R22 (was kind_names)

  nb::class_<Batch>(m, "Batch")
      .def_prop_ro("rows", &batch_rows)
      // the column schema (count, column_info) is fixed when the batch is made: read without a ReadScope
      .def_prop_ro("column_count", [](const Batch& s) { return hl7c_batch_column_count(s.b); })
      .def_prop_ro("exports", [](const Batch& s) { return s.live_views(); })   // frugal: ISS-390  live views (tests)
      .def("column_info", [](const Batch& s, int col, int child) {
        hl7c_column_desc d;
        check(hl7c_column_info(s.b, col, child, &d), "column_info");
        return desc_dict(d);
      }, nb::arg("col"), nb::arg("child") = -1)
      // frugal: ISS-138
      .def("column_infos", [](const Batch& s) {  // every top-level column_info in one call
        nb::list l;
        for (int32_t c = 0; c < hl7c_batch_column_count(s.b); ++c) {
          hl7c_column_desc d;
          check(hl7c_column_info(s.b, c, -1, &d), "column_infos");
          l.append(desc_dict(d));
        }
        return l;
      })
      // frugal: ISS-543  every top-level column's buffers in one call: (validity, offsets, data) per column, None where the column has
      // none: validity only if nullable; offsets for string/bytes/list/extras; data(col) (list: data(col, 0); extras: None)
      .def("buffers", [](nb::handle self) {
        Batch& b = nb::cast<Batch&>(self);
        const ReadScope read(b);   // frugal: ISS-547  spans read and exported with no store in between
        nb::list out;
        for (int32_t c = 0; c < hl7c_batch_column_count(b.b); ++c) {
          hl7c_column_desc d;
          check(hl7c_column_info(b.b, c, -1, &d), "buffers");
          nb::object v = nb::none(), o = nb::none(), x = nb::none();
          hl7c_span sp;
          if (d.nullable) {
            check(hl7c_column_validity(b.b, c, &sp), "buffers");
            v = view(self, b, nb::dtype<uint8_t>(), sp);
          }
          if (d.type == HL7C_T_STRING || d.type == HL7C_T_BYTES || d.type == HL7C_T_LIST || d.type == HL7C_T_EXTRAS) {
            check(hl7c_column_offsets(b.b, c, -1, &sp), "buffers");
            o = view(self, b, nb::dtype<int64_t>(), sp);
          }
          if (d.type != HL7C_T_EXTRAS) {
            const int32_t child = d.type == HL7C_T_LIST ? 0 : -1;
            hl7c_column_desc dd = d;
            if (child == 0) check(hl7c_column_info(b.b, c, 0, &dd), "buffers");
            check(hl7c_column_data(b.b, c, child, &sp), "buffers");
            x = view(self, b, dtype_for(dd.type), sp);
          }
          out.append(nb::make_tuple(v, o, x));
        }
        return out;
      })
      .def("strings", &column_strings, nb::arg("col"), nb::arg("child") = -1, nb::arg("text") = false)
      .def("validity", [](nb::handle self, int col) {
        Batch& b = nb::cast<Batch&>(self);
        const ReadScope read(b);   // frugal: ISS-547
        hl7c_span sp;
        check(hl7c_column_validity(b.b, col, &sp), "validity");
        return view(self, b, nb::dtype<uint8_t>(), sp);
      }, nb::arg("col"))
      .def("data", [](nb::handle self, int col, int child) {
        Batch& b = nb::cast<Batch&>(self);
        const ReadScope read(b);   // frugal: ISS-547
        hl7c_column_desc d;
        hl7c_span sp;
        check(hl7c_column_info(b.b, col, child, &d), "data");
        check(hl7c_column_data(b.b, col, child, &sp), "data");
        return view(self, b, dtype_for(d.type), sp);
      }, nb::arg("col"), nb::arg("child") = -1)
      .def("offsets", [](nb::handle self, int col, int child) {
        Batch& b = nb::cast<Batch&>(self);
        const ReadScope read(b);   // frugal: ISS-547
        hl7c_span sp;
        check(hl7c_column_offsets(b.b, col, child, &sp), "offsets");
        return view(self, b, nb::dtype<int64_t>(), sp);
      }, nb::arg("col"), nb::arg("child") = -1);

  // frugal: REQ-067
  // columns: list of (name, type[, nullable[, elem_type]]); type/elem_type are names ("float32", "list", "extras", ...) or hl7c_type ints.
  // frugal: ISS-358  a record name ("numeric_sample", "visit_to_bed", ...) instead: an empty batch of that record, an output batch of
  // ParsePlanExtractor.store_outputs
  m.def("new_batch", [](nb::handle columns) {
    if (nb::isinstance<nb::str>(columns)) {
      const std::string rec = nb::cast<std::string>(columns);
      const int32_t r = enum_index(HL7C_ENUM_RECORD, rec);
      if (r < 0) throw std::invalid_argument("new_batch: unknown record: " + rec);
      hl7c_batch* b = nullptr;
      check(hl7c_batch_create(r, &b), "new_batch");
      return hl7py::wrap_batch(b);
    }
    std::vector<std::string> nms;
    std::vector<hl7c_column_spec> specs;
    for (nb::handle item : columns) {
      const nb::tuple t = nb::cast<nb::tuple>(item);
      if (t.size() < 2 || t.size() > 4) throw std::invalid_argument("column spec: (name, type[, nullable[, elem_type]])");
      nms.push_back(nb::cast<std::string>(t[0]));
      const int32_t ty = type_from(t[1]);
      const int32_t nullable = t.size() > 2 ? nb::cast<bool>(t[2]) : false;
      const int32_t elem = t.size() > 3 ? type_from(t[3]) : ty;
      specs.push_back({nullptr, ty, elem, nullable});
    }
    for (size_t i = 0; i < specs.size(); ++i) specs[i].name = nms[i].c_str();
    hl7c_batch* b = nullptr;
    check(hl7c_batch_create_columns(specs.data(), static_cast<int32_t>(specs.size()), &b), "new_batch");
    return hl7py::wrap_batch(b);
  }, nb::arg("columns"));

  nb::class_<ParsePlanExtractor>(m, "ParsePlanExtractor")
      .def("__init__", [](ParsePlanExtractor* x, nb::handle site_json) {
        new (x) ParsePlanExtractor();
        try {
          if (site_json.is_none()) {
            check(hl7c_parse_plan_extractor_create(nullptr, -1, &x->e), "ParsePlanExtractor");
          } else {
            const std::string js = nb::cast<std::string>(site_json);
            check(hl7c_parse_plan_extractor_create(js.data(), static_cast<int64_t>(js.size()), &x->e), "ParsePlanExtractor");
          }
          x->install_debug("ParsePlanExtractor");
        } catch (...) {
          x->~ParsePlanExtractor();   // nanobind does not run the destructor of a failed __init__
          throw;
        }
      }, nb::arg("site_json") = nb::none())
      // frugal: ISS-358  the site extractor: site = a Site (or hl7core.Site), outputs = names or None (every output)
      .def_static("open", [](nb::handle site, nb::handle outputs) {
        const nb::object raw = nb::hasattr(site, "_raw") ? site.attr("_raw") : nb::borrow(site);
        const Site& p = nb::cast<const Site&>(raw);
        const std::vector<std::string> nms = str_list(outputs);
        std::vector<const char*> ptrs;
        for (const auto& n : nms) ptrs.push_back(n.c_str());
        auto x = std::make_unique<ParsePlanExtractor>();
        const hl7c_status st = hl7c_parse_plan_extractor_open(p.p, ptrs.empty() ? nullptr : ptrs.data(), static_cast<int32_t>(ptrs.size()),
                                                              &x->e);
        if (st.code == HL7C_E_RANGE)
          throw std::invalid_argument("outputs: unknown or repeated output: " + nms.at(static_cast<std::size_t>(st.position)));
        check(st, "ParsePlanExtractor.open");
        x->site = true;
        x->install_debug("ParsePlanExtractor.open");
        nb::object o = nb::cast(x.get(), nb::rv_policy::take_ownership);
        x.release();
        return o;
      }, nb::arg("site"), nb::arg("outputs") = nb::none())
      .def("outputs", [](const ParsePlanExtractor& s) {
        nb::list l;
        for (int32_t i = 0; i < hl7c_parse_plan_extractor_output_count(s.e); ++i) {
          const char* n = nullptr;
          check(hl7c_parse_plan_extractor_output_name(s.e, i, &n), "outputs");
          l.append(n);
        }
        return l;
      })
      // batches: one Batch per output, in outputs() order, each of the output's record (new_batch("<record>")); -> Session.add's tuple
      .def("store_outputs", [](ParsePlanExtractor& s, nb::handle msg, nb::handle batches, int64_t source_offset) {
        const ParsePlanExtractor::Busy busy(s);   // frugal: ISS-463
        const PyInput v(msg);
        std::vector<hl7c_batch*> bs;
        std::vector<StoreClaim> claims;   // frugal: ISS-547  each batch claimed for the call (released in reverse at return)
        for (nb::handle h : batches) {
          Batch& b = nb::cast<Batch&>(h);
          claims.emplace_back(b);
          bs.push_back(b.b);
        }
        if (static_cast<int32_t>(bs.size()) != hl7c_parse_plan_extractor_output_count(s.e))
          throw std::invalid_argument("store_outputs: one batch per output");
        hl7c_outcome o;
        check(hl7c_parse_plan_extractor_store_outputs(s.e, v.data(), v.size(), source_offset, bs.data(), &o), "store_outputs");
        return outcome_tuple(o);
      }, nb::arg("message"), nb::arg("batches"), nb::arg("source_offset") = 0)
      .def("reset_stream", [](ParsePlanExtractor& s) { const auto busy = s.claim(); check(hl7c_parse_plan_extractor_reset_stream(s.e), "reset_stream"); })
      .def("reset_adt_state", [](ParsePlanExtractor& s) {   // frugal: ISS-532
        const auto busy = s.claim();
        check(hl7c_parse_plan_extractor_reset_adt_state(s.e), "reset_adt_state");
      })
      .def("bind", [](ParsePlanExtractor& s, const std::string& segment, int field, int col, int ncols) {
        const auto busy = s.claim();   // frugal: ISS-463
        check(hl7c_parse_plan_extractor_bind(s.e, segment.c_str(), field, col, ncols), "bind");
      }, nb::arg("segment"), nb::arg("field"), nb::arg("col"), nb::arg("ncols") = 1)
      .def("bind_kind", [](ParsePlanExtractor& s, const std::string& kind, int col) {
        const auto busy = s.claim();   // frugal: ISS-463
        const int32_t k = enum_index(HL7C_ENUM_ITEM_KIND, kind);  // frugal: ISS-225  0 is "none": not bindable
        if (k > 0) {
          check(hl7c_parse_plan_extractor_bind_kind(s.e, k, col, k == HL7C_ITEM_PARTITION_KEY ? 4 : 1), "bind_kind");
          return;
        }
        throw std::invalid_argument("unknown item kind: " + kind);
      }, nb::arg("kind"), nb::arg("col"))
      .def("set_dictionaries", [](ParsePlanExtractor& s, bool obx3, bool obx6, bool msh3, bool msh4) {
        const auto busy = s.claim();   // frugal: ISS-463
        check(hl7c_parse_plan_extractor_set_dictionaries(s.e, (obx3 ? 1 : 0) | (obx6 ? 2 : 0) | (msh3 ? 4 : 0) | (msh4 ? 8 : 0)), "set_dictionaries");
      }, nb::arg("obx3") = false, nb::arg("obx6") = false, nb::arg("msh3") = false, nb::arg("msh4") = false)
      .def("clear_dictionaries", [](ParsePlanExtractor& s) { const auto busy = s.claim(); hl7c_parse_plan_extractor_clear_dictionaries(s.e); })
      .def("dictionary_text", [](ParsePlanExtractor& s, const std::string& kind, uint32_t index) {
        const auto busy = s.claim();   // frugal: ISS-463
        // "obx3" .. "msh4" = the dict_* item kinds without the prefix (frugal: ISS-225)
        const int32_t k = enum_index(HL7C_ENUM_ITEM_KIND, "dict_" + kind);
        if (k > 0) {
          const char* t = nullptr;
          int64_t n = 0;
          check(hl7c_parse_plan_extractor_dictionary_text(s.e, k, index, &t, &n), "dictionary_text");
          // frugal: ISS-467  unvalidated bytes: invalid UTF-8 becomes U+FFFD, never an exception
          nb::object s = nb::steal(PyUnicode_DecodeUTF8(t ? t : "", static_cast<Py_ssize_t>(n), "replace"));
          if (!s.is_valid()) throw nb::python_error();
          return s;
        }
        throw std::invalid_argument("unknown dictionary: " + kind);
      }, nb::arg("kind"), nb::arg("index"))
      // frugal: ISS-405  None = HL7C_NO_EXTRAS: no extras column (every batch column must be covered by an item)
      .def("set_extras", [](ParsePlanExtractor& s, nb::handle col) {
        const auto busy = s.claim();   // frugal: ISS-463
        check(hl7c_parse_plan_extractor_set_extras(s.e, col.is_none() ? HL7C_NO_EXTRAS : nb::cast<int>(col)), "set_extras");
      }, nb::arg("col").none())
      // frugal: ISS-283  source_offset: the record's byte offset in its source (the record_offset item kind)
      .def("store_message", [](ParsePlanExtractor& s, Batch& b, nb::handle text, int64_t source_offset) {
        const ParsePlanExtractor::Busy busy(s);   // frugal: ISS-463
        const StoreClaim claim(b);                // frugal: ISS-547  (was check_no_exports)
        const PyInput v(text);
        check(hl7c_parse_plan_extractor_store(s.e, b.b, v.data(), v.size(), nullptr, source_offset), "store_message");
      }, nb::arg("batch"), nb::arg("message"), nb::arg("source_offset") = 0)
      .def("store_rows", [](ParsePlanExtractor& s, Batch& b, nb::handle text, const std::string& row_segment, int64_t source_offset) {
        const ParsePlanExtractor::Busy busy(s);   // frugal: ISS-463
        const StoreClaim claim(b);                // frugal: ISS-547  (was check_no_exports)
        const PyInput v(text);
        check(hl7c_parse_plan_extractor_store(s.e, b.b, v.data(), v.size(), row_segment.c_str(), source_offset), "store_rows");
      }, nb::arg("batch"), nb::arg("message"), nb::arg("row_segment") = "OBX", nb::arg("source_offset") = 0)
      .def("report", [](ParsePlanExtractor& s) -> nb::dict {
        const auto busy = s.claim();   // frugal: ISS-463
        if (s.site) {   // frugal: ISS-358  the Session.report shape
          const hl7c_parse_plan_extractor* e = s.e;
          return report_of([e](int32_t i, const char** n, int64_t* v) { return hl7c_parse_plan_extractor_counter(e, i, n, v); });
        }
        // frugal: ISS-224  from the named-counter enumeration; "numbers." keys lose the prefix, error = too_wide > 0;
        // frugal: ISS-269  "time.<name>" goes to d["time"][name] (nonzero only), as Session.report()
        nb::dict d, time;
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
            time[nb::str(name.data(), name.size())] = v;
            continue;
          }
          if (name.rfind("numbers.", 0) == 0) name.remove_prefix(8);
          if (name == "too_wide") too_wide = v;
          d[nb::str(name.data(), name.size())] = v;
        }
        d["error"] = too_wide > 0;
        return d;
      })
      .def("reset_report", [](ParsePlanExtractor& s) { const auto busy = s.claim(); hl7c_parse_plan_extractor_reset_report(s.e); });

  // frugal: ISS-132
  // ABI 5 (bed-centric outputs). site_load(json) -> (Site | None, error name, path, offset); the Python layer
  // (hl7core.session) raises SiteError from it.
  nb::class_<Site>(m, "Site")
      .def_prop_ro("name", [](const Site& s) { return std::string(hl7c_site_name(s.p)); })
      .def_prop_ro("zone", [](const Site& s) { return std::string(hl7c_site_zone(s.p)); })
      // frugal: ISS-245. Minutes east of UTC for a fixed-offset zone, else None.
      .def_prop_ro("fixed_offset", [](const Site& s) -> nb::object {
        int32_t mins = 0;
        if (!hl7c_site_fixed_offset(s.p, &mins)) return nb::none();
        return nb::int_(mins);
      })
      .def("kinds", [](const Site& s) {
        nb::list l;
        for (int32_t i = 0; i < hl7c_site_kind_count(s.p); ++i) {
          hl7c_kind_info k;
          check(hl7c_site_kind(s.p, i, &k), "kinds");
          const char* fam = hl7c_enum_name(HL7C_ENUM_FAMILY, static_cast<uint32_t>(k.family));  // frugal: ISS-242
          if (!fam) throw std::runtime_error("kinds: unknown family");
          l.append(nb::make_tuple(k.name, k.record, fam, k.record_id));
        }
        return l;
      });
  m.def("site_load", [](const std::string& js) -> nb::tuple {
    hl7c_site* p = nullptr;
    hl7c_site_error e;
    const hl7c_status st = hl7c_site_load(js.data(), static_cast<int64_t>(js.size()), &p, &e);
    if (st.code == HL7C_E_SITE) return nb::make_tuple(nb::none(), std::string(e.name), std::string(e.path), e.offset);
    check(st, "site_load");
    auto* x = new Site();
    x->p = p;
    return nb::make_tuple(nb::cast(x, nb::rv_policy::take_ownership), std::string("ok"), std::string(), int64_t{0});
  }, nb::arg("json"));
  // frugal: ISS-556  hl7c_format_time: epoch ns (1-D int64, INT64_MIN = null) -> [str | None], with the site zone's core rules
  m.def("format_time", [](const Site* site, nb::ndarray<const int64_t, nb::ndim<1>, nb::c_contig, nb::device::cpu> ns, bool hl7,
                          bool utc) {
    const size_t n = ns.shape(0);
    std::string buf(n * HL7C_TIME_TEXT_MAX, '\0');
    std::vector<int64_t> off(n + 1);
    check(hl7c_format_time(site ? site->p : nullptr, ns.data(), static_cast<int64_t>(n), hl7 ? HL7C_TIME_HL7 : HL7C_TIME_ISO,
                           utc ? HL7C_TIME_ZONE_UTC : HL7C_TIME_ZONE_SITE, buf.data(), static_cast<int64_t>(buf.size()), off.data()),
          "format_time");
    nb::list l;
    for (size_t i = 0; i < n; ++i) {
      if (off[i + 1] == off[i]) l.append(nb::none());
      else l.append(nb::str(buf.data() + off[i], static_cast<size_t>(off[i + 1] - off[i])));
    }
    return l;
  }, nb::arg("site").none(), nb::arg("ns"), nb::arg("hl7"), nb::arg("utc"));
  m.def("session_error_names", [] { return names(HL7C_ENUM_SESSION_ERROR); });
  // frugal: ISS-225  the other groups of hl7c_enum_name
  m.def("site_error_names", [] { return names(HL7C_ENUM_SITE_ERROR); });
  m.def("type_names", [] { return names(HL7C_ENUM_TYPE); });
  m.def("item_kind_names", [] { return names(HL7C_ENUM_ITEM_KIND); });
  m.def("take_names", [] { return names(HL7C_ENUM_TAKE); });
  m.def("warn_names", [] { return names(HL7C_ENUM_WARN); });  // frugal: ISS-242
  // frugal: ISS-232  SN code tables: the text by code (0 = "")
  m.def("sn_comparator_names", [] { return names(HL7C_ENUM_SN_COMPARATOR); });
  m.def("sn_separator_names", [] { return names(HL7C_ENUM_SN_SEPARATOR); });
  m.def("time_error_names", [] {  // index = TimeErr value; None for the retired slots 7 and 8
    nb::list l;
    for (uint32_t i = 0; i < 64; ++i) {
      const char* n = hl7c_enum_name(HL7C_ENUM_TIME, i);
      if (n) l.append(n);
      else if (i < 10) l.append(nb::none());
      else break;
    }
    return l;
  });

  // frugal: ISS-132
  // frugal: REQ-033
  nb::class_<Session>(m, "Session")
      .def("__init__", [](Session* x, const Site& p, nb::handle kinds, bool visit_to_bed, bool adt, uint64_t max_message_bytes) {
        const std::vector<std::string> nms = str_list(kinds);
        std::vector<const char*> ptrs;
        for (const auto& n : nms) ptrs.push_back(n.c_str());
        const int32_t flags = (visit_to_bed ? 0 : HL7C_SESSION_NO_VISIT_TO_BED) | (adt ? 0 : HL7C_SESSION_NO_ADT);
        new (x) Session();
        try {
          const hl7c_status st = hl7c_session_create_limited(p.p, ptrs.empty() ? nullptr : ptrs.data(),   // frugal: ISS-450
                                                             static_cast<int32_t>(ptrs.size()), flags, max_message_bytes, &x->s);
          if (st.code == HL7C_E_RANGE)
            throw std::invalid_argument("kinds: not a bed kind of the profile: " + nms.at(static_cast<std::size_t>(st.position)));
          check(st, "Session");
          x->debug = debug_logger();
          check(hl7c_session_set_debug_log(x->s, debug_sink, &x->debug), "Session");   // frugal: ISS-269
        } catch (...) {
          x->~Session();   // nanobind does not run the destructor of a failed __init__
          throw;
        }
      }, nb::arg("site"), nb::arg("kinds") = nb::none(), nb::arg("visit_to_bed") = true, nb::arg("adt") = true,
         nb::arg("max_message_bytes") = 0)
      .def("bed_kinds", [](const Session& s) {
        nb::list l;
        for (int32_t i = 0; i < hl7c_session_bed_count(s.s); ++i) {
          const char* n = nullptr;
          check(hl7c_session_bed_kind(s.s, i, &n), "bed_kinds");
          l.append(n);
        }
        return l;
      })
      // -> outcome_tuple
      .def("add", [](Session& s, nb::handle msg, int64_t source_offset) {
        const Session::Busy busy(s);   // frugal: ISS-463
        const PyInput v(msg);
        hl7c_outcome o;
        const hl7c_status st = hl7c_session_add(s.s, v.data(), v.size(), source_offset, &o);
        if (st.code == HL7C_E_STORE) raise_store_error("add", s.store, nb::int_(st.position), true, nb::none());   // frugal: REQ-084
        check(st, "add");
        return outcome_tuple(o);
      }, nb::arg("message"), nb::arg("source_offset") = 0)
      // frugal: ISS-138
      // Batch add: messages (sequence of str/bytes/buffers), source_offsets (sequence of int, or None = message index + base) ->
      // (kinds [str], errors [int], rows [int], visit_to_bed rows [int], control_ids [str], warn counts int64 (n, 7)); one C++ loop, no per-message
      // Python call; the visit_to_bed count comes from each hl7c_outcome (ABI 6), so a caller can split taken rows by message.
      .def("add_list", [](Session& s, nb::sequence msgs, nb::handle offsets, int64_t base) {
        const Session::Busy busy(s);   // frugal: ISS-463
        const size_t n = nb::len(msgs);
        const bool have_offs = !offsets.is_none();
        if (have_offs && nb::len(offsets) != n) throw std::invalid_argument("add_list: one source offset per message");
        // one hl7c_session_add_many call with the real offsets; keep each item (and its buffer export) alive while its view is in use
        std::vector<nb::object> keep(n);
        std::vector<PyInput> in;
        in.reserve(n);
        std::vector<const char*> ptrs(n);
        std::vector<size_t> lens(n);
        std::vector<int64_t> sos(n);
        for (size_t i = 0; i < n; ++i) {
          keep[i] = msgs[i];
          in.emplace_back(keep[i]);
          ptrs[i] = in.back().data();
          lens[i] = static_cast<size_t>(in.back().size());
          sos[i] = have_offs ? nb::cast<int64_t>(offsets[i]) : base + static_cast<int64_t>(i);
        }
        std::vector<hl7c_outcome> oc(n);
        const hl7c_status st = hl7c_session_add_many(s.s, ptrs.data(), lens.data(), sos.data(), n, oc.data());
        // the result tuple of messages 0..m-1 (their outcomes are filled; valid until the session's next add)
        auto result = [&](size_t m) {
          nb::list kinds, errors, rows, v2b, cids;
          std::vector<int64_t> warn(m * HL7C_WARN_COUNT);  // frugal: ISS-242
          for (size_t i = 0; i < m; ++i) {
            const hl7c_outcome& o = oc[i];
            for (int j = 0; j < HL7C_WARN_COUNT; ++j) warn[i * HL7C_WARN_COUNT + static_cast<size_t>(j)] = o.warn[j];
            kinds.append(nb::str(o.kind, static_cast<size_t>(o.kind_len)));
            errors.append(o.error);
            rows.append(o.rows);
            v2b.append(o.visit_to_bed);
            cids.append(nb::str(o.control_id, static_cast<size_t>(o.control_id_len)));
          }
          return nb::make_tuple(kinds, errors, rows, v2b, cids,
                                hl7py::owned_array<int64_t>(std::move(warn), {m, static_cast<size_t>(HL7C_WARN_COUNT)}));
        };
        // frugal: REQ-084  position = the message index; earlier messages stay added, their outcomes ride on the StoreError
        if (st.code == HL7C_E_STORE) {
          const size_t idx = std::min(static_cast<size_t>(st.position < 0 ? 0 : st.position), n);
          raise_store_error("add_list", s.store, nb::none(), true, nb::int_(st.position), result(idx));
        }
        check(st, "add_list");
        return result(n);
      }, nb::arg("messages"), nb::arg("source_offsets") = nb::none(), nb::arg("base") = 0)
      .def("reset_stream", [](Session& s) { const auto busy = s.claim(); hl7c_session_reset_stream(s.s); })
      .def("reset_adt_state", [](Session& s) { const auto busy = s.claim(); hl7c_session_reset_adt_state(s.s); })   // frugal: ISS-479
      // frugal: REQ-084  store None detaches; the Session keeps a reference to the store while it is attached
      .def("attach_adt_store", [](Session& s, nb::handle store, const std::string& feed, bool writer, uint64_t checkpoint_every) {
        const auto busy = s.claim();
        if (store.is_none()) {
          check(hl7c_session_attach_adt_store(s.s, nullptr, nullptr, 0, 0, 0), "attach_adt_store");
          s.release_store();
          return;
        }
        const hl7c_adt_store* t = store_table(store);   // a closed hl7core.store raises hl7core.Error here
        // count this session on the store first (Store.close refuses while attached); undone if the C attach fails
        const bool counted = nb::hasattr(store, "_attach");
        if (counted) store.attr("_attach")();
        const hl7c_status st = hl7c_session_attach_adt_store(s.s, t, feed.data(), static_cast<int64_t>(feed.size()),
                                                             writer ? HL7C_ADT_WRITER : HL7C_ADT_READER, checkpoint_every);
        if (st.code != HL7C_OK) {
          if (counted) store.attr("_detach")();
          check(st, "attach_adt_store");
        }
        s.release_store();             // after the attach: the previous store is released once the C session no longer uses it
        s.store = nb::borrow(store);
      }, nb::arg("store").none(), nb::arg("feed"), nb::arg("writer"), nb::arg("checkpoint_every"))
      .def("set_adt_closed_window", [](Session& s, int64_t window_ns) {   // frugal: REQ-084  negative: HL7C_E_ARG (ValueError)
        const auto busy = s.claim();
        check(hl7c_session_set_adt_closed_window(s.s, window_ns), "set_adt_closed_window");
      }, nb::arg("window_ns"))
      .def("set_adt_max_groups", [](Session& s, int64_t max_groups) {   // frugal: ISS-552  negative: HL7C_E_ARG (ValueError)
        const auto busy = s.claim();
        check(hl7c_session_set_adt_max_groups(s.s, max_groups), "set_adt_max_groups");
      }, nb::arg("max_groups"))
      .def("adt_checkpoint", [](Session& s) {   // frugal: REQ-084
        const auto busy = s.claim();
        const hl7c_status st = hl7c_session_adt_save(s.s);
        if (st.code == HL7C_E_STORE) raise_store_error("adt_checkpoint", s.store, nb::int_(st.position), false, nb::none());
        check(st, "adt_checkpoint");
      })
      .def("adt_load", [](Session& s) {   // frugal: REQ-084  -> loaded
        const auto busy = s.claim();
        int32_t loaded = 0;
        const hl7c_status st = hl7c_session_adt_load(s.s, &loaded);
        if (st.code == HL7C_E_STORE) raise_store_error("adt_load", s.store, nb::int_(st.position), false, nb::none());
        check(st, "adt_load");
        return loaded != 0;
      })
      // frugal: REQ-084  -> (committed, source_offset | None, control_id, msh_time_ns | None)
      .def("adt_position", [](const Session& s) {
        const auto busy = s.claim();
        hl7c_adt_position p{};
        check(hl7c_session_adt_position(s.s, &p), "adt_position");
        nb::object so = p.committed ? nb::object(nb::int_(p.source_offset)) : nb::none();
        nb::object t = p.has_msh_time ? nb::object(nb::int_(p.msh_time_ns)) : nb::none();
        nb::object cid = nb::steal(PyUnicode_DecodeUTF8(p.control_id.ptr ? p.control_id.ptr : "", static_cast<Py_ssize_t>(p.control_id.len),
                                                        "replace"));
        if (!cid.is_valid()) throw nb::python_error();
        return nb::make_tuple(p.committed != 0, so, cid, t, nb::int_(p.seq));   // frugal: REQ-084  seq: the commit sequence
      })
      // -> [Batch] : bed kinds (bed_kinds() order), then adt_event, visit_to_bed, message_unrouted, message_error
      .def("take", [](Session& s) {
        const auto busy = s.claim();   // frugal: ISS-463
        const int32_t n = hl7c_session_bed_count(s.s) + HL7C_SESSION_TAKE_FIXED;  // frugal: ISS-208
        std::vector<hl7c_batch*> out(static_cast<size_t>(n), nullptr);
        check(hl7c_session_take(s.s, out.data(), n), "take");
        std::vector<std::unique_ptr<Batch>> own;   // owns every batch until it is handed to Python
        for (hl7c_batch* b : out) {
          own.push_back(std::make_unique<Batch>());
          own.back()->b = b;
        }
        nb::list l;
        for (auto& b : own) {
          l.append(nb::cast(b.get(), nb::rv_policy::take_ownership));
          b.release();
        }
        return l;
      })
      // frugal: ISS-145: visit_to_bed{obs, null_pid, null_time, dropped_no_pid, pid_conflict}
      .def("report", [](const Session& s) { const auto busy = s.claim(); return report(s.s); })
      .def("reset_report", [](Session& s) { const auto busy = s.claim(); hl7c_session_reset_report(s.s); });

  // frugal: ISS-433  REQ-077: message-level parse and get over hl7c_message_*; positions are HL7's (1-based, 0 = whole at that level)
  // frugal: ISS-547  nb::lock_self on every method (a per-object critical section on a free-threaded CPython, nothing on a GIL
  // build): a parse never frees the input or the C handle under another thread's get/span
  nb::class_<Message>(m, "Message")
      .def("__init__", [](Message* self, nb::handle data, bool escape_scan) {
        new (self) Message();
        try {
          self->parse(data, escape_scan);
        } catch (...) {
          self->~Message();
          throw;
        }
      }, nb::arg("data"), nb::kw_only(), nb::arg("escape_scan") = true)
      .def("parse", [](Message& s, nb::handle data, bool escape_scan) { s.parse(data, escape_scan); },
           nb::lock_self(), nb::arg("data"), nb::kw_only(), nb::arg("escape_scan") = true)
      .def("__len__", [](const Message& s) { return hl7c_message_segment_count(s.m); }, nb::lock_self())
      .def("segment_name", [](const Message& s, int64_t i) {
        hl7c_span sp{};
        check(hl7c_message_segment_name(s.m, i, &sp), "segment_name");
        if (!sp.ptr) throw nb::index_error("segment index out of range");
        return std::string(static_cast<const char*>(sp.ptr), static_cast<size_t>(sp.len));
      }, nb::lock_self(), nb::arg("i"))
      .def("segment_names", [](const Message& s) {
        nb::list l;
        const int64_t n = hl7c_message_segment_count(s.m);
        for (int64_t i = 0; i < n; ++i) {
          hl7c_span sp{};
          check(hl7c_message_segment_name(s.m, i, &sp), "segment_names");
          l.append(nb::str(static_cast<const char*>(sp.ptr), static_cast<size_t>(sp.len)));
        }
        return l;
      }, nb::lock_self())
      .def("find_segment", [](const Message& s, const std::string& name, int64_t start) {
        int64_t idx = -1;
        check(hl7c_message_find_segment(s.m, name.c_str(), start, &idx), "find_segment");
        return idx;
      }, nb::lock_self(), nb::arg("name"), nb::arg("start") = 0)
      .def("field_count", [](const Message& s, int64_t i) { return hl7c_message_field_count(s.m, i); }, nb::lock_self(),
           nb::arg("segment"))
      .def("get", [](const Message& s, int64_t seg, int32_t field, int32_t rep, int32_t comp, int32_t sub) -> nb::object {
        hl7c_span sp{};
        check(hl7c_message_get(s.m, seg, field, rep, comp, sub, &sp), "get");
        if (!sp.ptr) return nb::none();
        return nb::bytes(static_cast<const char*>(sp.ptr), static_cast<size_t>(sp.len));
      }, nb::lock_self(), nb::arg("segment"), nb::arg("field"), nb::arg("repetition") = 0, nb::arg("component") = 0,
         nb::arg("subcomponent") = 0)
      .def("span", [](const Message& s, int64_t seg, int32_t field, int32_t rep, int32_t comp, int32_t sub) -> nb::object {
        hl7c_span sp{};
        check(hl7c_message_get(s.m, seg, field, rep, comp, sub, &sp), "span");
        if (!sp.ptr) return nb::none();
        const int64_t a = s.off(sp.ptr);
        return nb::make_tuple(a, a + sp.len);
      }, nb::lock_self(), nb::arg("segment"), nb::arg("field"), nb::arg("repetition") = 0, nb::arg("component") = 0,
         nb::arg("subcomponent") = 0);

  // frugal: REQ-076  DES-058: the built-in field rules over a parsed Message
  nb::class_<ValidationReport>(m, "ValidationReport")
      .def_prop_ro("errors", [](const ValidationReport& r) { return r.errors; })
      .def_prop_ro("warnings", [](const ValidationReport& r) { return r.warnings; })
      .def_prop_ro("truncated", [](const ValidationReport& r) { return r.truncated; })
      .def_prop_ro("counts", [](const ValidationReport& r) {   // code name -> issues, nonzero only
        nb::dict d;
        for (size_t c = 0; c < r.counts.size(); ++c)
          if (r.counts[c]) d[hl7c_enum_name(HL7C_ENUM_VALIDATE, static_cast<uint32_t>(c))] = r.counts[c];
        return d;
      })
      .def_prop_ro("issues", [](const ValidationReport& r) {   // (segment, field, code_name, offset into the message data)
        nb::list l;
        for (const hl7c_validate_issue& i : r.issues)
          l.append(nb::make_tuple(i.segment, i.field, hl7c_enum_name(HL7C_ENUM_VALIDATE, i.code), r.base + static_cast<int64_t>(i.offset)));
        return l;
      });

  nb::class_<Validator>(m, "Validator")
      .def(nb::init<>())
      .def("validate", [](const Validator& v, const Message& msg, int64_t max_issues) {
        if (max_issues < 0) throw nb::value_error("max_issues must be >= 0");
        if (max_issues > kValidatorMaxIssuesCap) {
          std::string txt = "Validator.validate: max_issues=" + std::to_string(max_issues) + " exceeds the cap; using " + std::to_string(kValidatorMaxIssuesCap);
          nb::object cls = nb::module_::import_("hl7core.session").attr("Hl7CoreWarning");
          if (PyErr_WarnEx(cls.ptr(), txt.c_str(), 1) < 0) throw nb::python_error();   // 1: the caller's frame; -1: warnings are errors
          max_issues = kValidatorMaxIssuesCap;
        }
        ValidationReport r;
        const int32_t nc = v.nc;
        hl7c_span body{};
        check(hl7c_message_body(msg.m, &body), "validate");
        // frugal: ISS-456  size the array to min(max_issues, body bytes / 2 + 1), not to max_issues. The bound is not proven (one
        // field can hold several codes), so a full array that still undercounts is rerun at max_issues: results stay identical.
        int64_t room = std::min<int64_t>(max_issues, body.len / 2 + 1);
        int64_t kept = 0;
        for (;;) {
          r.counts.assign(static_cast<size_t>(nc), 0);
          r.issues.resize(static_cast<size_t>(room));
          check(hl7c_validate_message(v.v, msg.m, r.counts.data(), nc, r.issues.data(), room, &kept), "validate");
          uint64_t sum = 0;
          for (const auto n : r.counts) sum += n;
          if (room >= max_issues || kept < room || sum <= static_cast<uint64_t>(kept)) break;
          room = max_issues;
        }
        r.issues.resize(static_cast<size_t>(kept));
        uint64_t total = 0;
        for (int32_t c = 0; c < nc; ++c) {
          total += r.counts[static_cast<size_t>(c)];
          (hl7c_validate_severity(c) == HL7C_VALIDATE_ERROR ? r.errors : r.warnings) += static_cast<int64_t>(r.counts[static_cast<size_t>(c)]);
        }
        r.truncated = total > static_cast<uint64_t>(kept);
        r.base = body.ptr ? msg.off(body.ptr) : 0;
        return r;
      }, nb::arg("message").lock(), nb::arg("max_issues") = 0);   // frugal: ISS-547  the Message locked (no parse meanwhile); the validator is immutable
}
