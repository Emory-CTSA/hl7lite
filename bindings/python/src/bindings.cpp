// pybind11 module hl7core._core: thin read-only view over the plain-C ABI (no copies, no I/O).
#include <pybind11/numpy.h>
#include <pybind11/pybind11.h>

#include <memory>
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

const hl7c_batch* cb(py::object& self) { return self.cast<Batch&>().b; }

}  // namespace

PYBIND11_MODULE(_core, m) {
  m.doc() = "hl7core record core (read-only views over the C ABI)";
  if (hl7c_abi_version() != HL7C_ABI_VERSION) throw std::runtime_error("hl7core C ABI version mismatch");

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
        py::dict r;
        r["name"] = d.name; r["type"] = d.type; r["elem_type"] = d.elem_type; r["nullable"] = d.nullable != 0;
        r["is_list"] = d.is_list != 0; r["child_count"] = d.child_count; r["elem_width"] = d.elem_width;
        return r;
      }, py::arg("col"), py::arg("child") = -1)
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
