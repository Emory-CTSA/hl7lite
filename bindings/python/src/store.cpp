// nanobind module hl7core._store (REQ-084, DES-059; plan .frugal/plans/concurrent-humming-giraffe.md, design 5): the hl7store ADT
// store adapters as Python objects, over the hl7store C face (hl7store/hl7store_c.h). Built only with HL7CORE_BUILD_STORE. A store
// holds an hl7c_adt_store table; hl7core._core reads it from the `_hl7c_adt_store` capsule at Session.attach_adt_store and keeps a
// reference to the store while attached (the extension modules share no C++ types: the table is plain C).
// frugal: REQ-084
#include <nanobind/nanobind.h>
#include <nanobind/stl/filesystem.h>
#include <nanobind/stl/string.h>

#include <cstdint>
#include <filesystem>
#include <string>

#include "hl7core/cabi/hl7core_c.h"
#include "hl7store/hl7store_c.h"

namespace nb = nanobind;

namespace {

// frugal: REQ-084  one open store file; the database closes when the last reference goes (an attached Session holds one)
struct Store {
  hl7c_adt_store t{};
  hl7store_handle* h = nullptr;
  std::string path;
  Store() = default;
  Store(const Store&) = delete;
  Store& operator=(const Store&) = delete;
  ~Store() { hl7store_close(h); }
};

struct DuckDBStore : Store {};
struct SQLiteStore : Store {};

std::string last_error() {
  int64_t n = 0;
  const char* p = hl7store_last_error(&n);
  return std::string(p, static_cast<size_t>(n));
}

// an open failure: hl7core.StoreError(message, code=st.position, detail=the engine's message)
[[noreturn]] void raise_open(const char* what, const hl7c_status& st) {
  const std::string detail = last_error();
  nb::object cls = nb::module_::import_("hl7core.session").attr("StoreError");
  nb::object exc = cls(std::string(what) + " failed" + (detail.empty() ? "" : ": " + detail), nb::arg("code") = st.code,
                       nb::arg("detail") = detail);
  PyErr_SetObject(reinterpret_cast<PyObject*>(Py_TYPE(exc.ptr())), exc.ptr());
  throw nb::python_error();
}

}  // namespace

NB_MODULE(_store, m) {
  nb::set_leak_warnings(false);
  m.doc() = "hl7core ADT store adapters (hl7store: DuckDB, SQLite) for Session.attach_adt_store";
  m.attr("HAS_DUCKDB") = hl7store_has_duckdb() != 0;
  m.attr("HAS_SQLITE") = hl7store_has_sqlite() != 0;

  nb::class_<Store>(m, "Store")
      .def_ro("path", &Store::path)
      // the table for hl7core._core (valid while this store lives)
      .def_prop_ro("_hl7c_adt_store", [](Store& s) { return nb::capsule(&s.t, "hl7c_adt_store"); })
      // the message and the call name of the last failed store call on this thread ("" after a call that succeeded)
      .def_prop_ro("last_error", [](const Store&) { return last_error(); })
      .def_prop_ro("last_callback", [](const Store&) { return std::string(hl7store_last_callback()); })
      .def("__repr__", [](nb::handle self) {
        return nb::str("{}({!r})").format(self.type().attr("__name__"), nb::cast<const Store&>(self).path);
      });

  nb::class_<DuckDBStore, Store>(m, "DuckDBStore")
      .def("__init__", [](DuckDBStore* s, const std::filesystem::path& path) {
        new (s) DuckDBStore();
        s->path = path.string();
        const hl7c_status st = hl7store_open_duckdb(s->path.data(), static_cast<int64_t>(s->path.size()), &s->t, &s->h);
        if (st.code != HL7C_OK) {
          s->~DuckDBStore();   // nanobind does not run the destructor of a failed __init__
          raise_open("DuckDBStore", st);
        }
      }, nb::arg("path"));

  nb::class_<SQLiteStore, Store>(m, "SQLiteStore")
      .def("__init__", [](SQLiteStore* s, const std::filesystem::path& path, int32_t busy_timeout_ms) {
        new (s) SQLiteStore();
        s->path = path.string();
        const hl7c_status st =
            hl7store_open_sqlite(s->path.data(), static_cast<int64_t>(s->path.size()), busy_timeout_ms, &s->t, &s->h);
        if (st.code != HL7C_OK) {
          s->~SQLiteStore();
          raise_open("SQLiteStore", st);
        }
      }, nb::arg("path"), nb::arg("busy_timeout_ms") = 10000);
}
