// ISS-219 (R23) prototype: nanobind glue over hl7core_c.h only (CON-011). Same work per call as the pybind11 _core
// Session (bindings/python/src/bindings.cpp): add -> (kind, error, rows, control_id); add_list -> 5 lists with the
// per-message report read for the patient_to_bed delta; take -> zero-copy numpy views; report -> dict.
#include <nanobind/nanobind.h>
#include <nanobind/ndarray.h>
#include <nanobind/stl/string.h>

#include <cstring>
#include <stdexcept>
#include <string>
#include <vector>

#include "hl7core/cabi/hl7core_c.h"

namespace nb = nanobind;

namespace {

void check(hl7c_status s, const char* what) {
  if (s.code)
    throw std::invalid_argument(std::string(what) + ": code " + std::to_string(s.code) + " position " +
                                std::to_string(s.position));
}

struct Batch {
  hl7c_batch* b = nullptr;
  explicit Batch(hl7c_batch* x) : b(x) {}
  Batch(const Batch&) = delete;
  Batch& operator=(const Batch&) = delete;
  ~Batch() { hl7c_batch_free(b); }
};

struct Session {
  hl7c_profile* p = nullptr;
  hl7c_session* s = nullptr;
  explicit Session(const std::string& js) {
    hl7c_profile_error e;
    check(hl7c_profile_load(js.data(), static_cast<int64_t>(js.size()), &p, &e), "profile_load");
    check(hl7c_session_create(p, nullptr, 0, 0, &s), "Session");
  }
  Session(const Session&) = delete;
  Session& operator=(const Session&) = delete;
  ~Session() {
    hl7c_session_free(s);
    hl7c_profile_free(p);
  }
};

void msg_view(nb::handle o, const char*& p, int64_t& n) {
  char* d = nullptr;
  Py_ssize_t len = 0;
  if (PyBytes_AsStringAndSize(o.ptr(), &d, &len) != 0) throw nb::python_error();
  p = d;
  n = len;
}

nb::dlpack::dtype dtype_for(int32_t type) {
  switch (type) {
    case HL7C_T_INT8: return nb::dtype<int8_t>();
    case HL7C_T_INT16: return nb::dtype<int16_t>();
    case HL7C_T_UINT16: return nb::dtype<uint16_t>();
    case HL7C_T_INT32: return nb::dtype<int32_t>();
    case HL7C_T_UINT32: return nb::dtype<uint32_t>();
    case HL7C_T_INT64:
    case HL7C_T_TIMESTAMP_NS: return nb::dtype<int64_t>();
    case HL7C_T_FLOAT32: return nb::dtype<float>();
    case HL7C_T_FLOAT64: return nb::dtype<double>();
    default: return nb::dtype<uint8_t>();  // bool, uint8, string/bytes arenas, list/extras
  }
}

using RoArray = nb::ndarray<nb::numpy, nb::ro, nb::ndim<1>>;
const uint8_t kEmpty = 0;

nb::object view(nb::handle owner, nb::dlpack::dtype dt, const hl7c_span& sp) {
  const size_t shape[1] = {static_cast<size_t>(sp.ptr ? sp.len : 0)};
  const void* data = sp.ptr ? sp.ptr : &kEmpty;
  return RoArray(data, 1, shape, owner, nullptr, dt).cast();
}

// Per column: [validity, data, offsets, child0 data, child0 offsets, ...] (same layout as the bench's pybind11 adapter).
nb::list columns(nb::handle owner, const hl7c_batch* b) {
  nb::list cols;
  const int32_t nc = hl7c_batch_column_count(b);
  for (int32_t c = 0; c < nc; ++c) {
    hl7c_column_desc d;
    hl7c_span sp;
    check(hl7c_column_info(b, c, -1, &d), "column_info");
    nb::list arrs;
    check(hl7c_column_validity(b, c, &sp), "validity");
    arrs.append(view(owner, nb::dtype<uint8_t>(), sp));
    check(hl7c_column_data(b, c, -1, &sp), "data");
    arrs.append(view(owner, dtype_for(d.type), sp));
    check(hl7c_column_offsets(b, c, -1, &sp), "offsets");
    arrs.append(view(owner, nb::dtype<int64_t>(), sp));
    for (int32_t k = 0; k < d.child_count; ++k) {
      hl7c_column_desc cd;
      check(hl7c_column_info(b, c, k, &cd), "column_info");
      check(hl7c_column_data(b, c, k, &sp), "data");
      arrs.append(view(owner, dtype_for(cd.type), sp));
      check(hl7c_column_offsets(b, c, k, &sp), "offsets");
      arrs.append(view(owner, nb::dtype<int64_t>(), sp));
    }
    cols.append(arrs);
  }
  return cols;
}

// The one counter enumeration (ABI 6): "group.key" -> d[group][key], a name without a group -> d[name].
nb::dict report(const hl7c_session* s) {
  nb::dict d;
  for (const char* g : {"numbers", "rows", "errors", "time", "patient_to_bed"}) d[g] = nb::dict();
  for (int32_t i = 0;; ++i) {
    const char* n = nullptr;
    int64_t v = 0;
    const hl7c_status st = hl7c_session_counter(s, i, &n, &v);
    if (st.code == HL7C_E_RANGE) break;
    check(st, "report");
    const char* dot = std::strchr(n, '.');
    if (!dot) {
      d[n] = v;
      continue;
    }
    const nb::str g(n, static_cast<size_t>(dot - n));
    if (!d.contains(g)) d[g] = nb::dict();
    nb::dict sub = nb::borrow<nb::dict>(d[g]);
    sub[dot + 1] = v;
  }
  return d;
}

}  // namespace

NB_MODULE(_core_nb, m) {
  nb::class_<Batch>(m, "Batch").def_prop_ro("rows", [](const Batch& b) { return hl7c_batch_row_count(b.b); });
  nb::class_<Session>(m, "Session")
      .def(nb::init<const std::string&>(), nb::arg("profile_json"))
      .def("add", [](Session& s, nb::handle msg, int64_t source_offset) {
        const char* p;
        int64_t n;
        msg_view(msg, p, n);
        hl7c_outcome o;
        check(hl7c_session_add(s.s, p, n, source_offset, &o), "add");
        return nb::make_tuple(nb::str(o.kind, static_cast<size_t>(o.kind_len)), o.error, o.rows,
                              nb::str(o.control_id, static_cast<size_t>(o.control_id_len)));
      }, nb::arg("message"), nb::arg("source_offset") = 0)
      .def("add_list", [](Session& s, nb::list msgs, int64_t base) {
        const size_t n = nb::len(msgs);
        // one hl7c_session_add_many call (as the pybind add_list); the list keeps its items alive
        std::vector<const char*> ptrs(n);
        std::vector<size_t> lens(n);
        std::vector<int64_t> sos(n);
        for (size_t i = 0; i < n; ++i) {
          int64_t len;
          msg_view(msgs[i], ptrs[i], len);
          lens[i] = static_cast<size_t>(len);
          sos[i] = base + static_cast<int64_t>(i);
        }
        std::vector<hl7c_outcome> oc(n);
        check(hl7c_session_add_many(s.s, ptrs.data(), lens.data(), sos.data(), n, oc.data()), "add_list");
        nb::list kinds, errors, rows, p2b, cids;
        for (size_t i = 0; i < n; ++i) {
          const hl7c_outcome& o = oc[i];
          kinds.append(nb::str(o.kind, static_cast<size_t>(o.kind_len)));
          errors.append(o.error);
          rows.append(o.rows);
          p2b.append(o.patient_to_bed);   // ABI 6: from the outcome, no per-message report read
          cids.append(nb::str(o.control_id, static_cast<size_t>(o.control_id_len)));
        }
        return nb::make_tuple(kinds, errors, rows, p2b, cids);
      }, nb::arg("messages"), nb::arg("base") = 0)
      // -> [(Batch, [[arrays] per column])]: bed kinds, adt_event, patient_to_bed, message_unrouted, message_error
      .def("take", [](Session& s) {
        const int32_t n = hl7c_session_bed_count(s.s) + HL7C_SESSION_TAKE_FIXED;
        std::vector<hl7c_batch*> out(static_cast<size_t>(n), nullptr);
        check(hl7c_session_take(s.s, out.data(), n), "take");
        std::vector<nb::object> owners;
        for (hl7c_batch* b : out) owners.push_back(nb::cast(new Batch(b), nb::rv_policy::take_ownership));
        nb::list l;
        for (size_t i = 0; i < out.size(); ++i) l.append(nb::make_tuple(owners[i], columns(owners[i], out[i])));
        return l;
      })
      .def("report", [](const Session& s) { return report(s.s); });
}
