// nanobind module hl7core._testing: test support only (ISS-182), built when tests are enabled.
#include <nanobind/nanobind.h>
#include <nanobind/stl/string.h>

#include <stdexcept>
#include <string>
#include <vector>

#include "batch_handle.hpp"
#include "hl7core/io/split.h"   // C header only (CON-011): hl7core_split, tools/io
#include "hl7core/testing/fixtures_c.h"
#include "py_input.hpp"

namespace nb = nanobind;

// frugal: ISS-182
NB_MODULE(_testing, m) {
  nb::set_leak_warnings(false);
  nb::module_::import_("hl7core._core");   // registers Batch
  m.def("fixture_batch", [](nb::handle kind, uint64_t seed) {
    int32_t k = -1;
    if (nb::isinstance<nb::str>(kind)) {
      const std::string name = nb::cast<std::string>(kind);
      const char* n = nullptr;
      for (uint32_t i = 0; (n = hl7c_enum_name(HL7C_ENUM_RECORD, i)) != nullptr; ++i)
        if (name == n) k = static_cast<int32_t>(i);
      if (k < 0) throw std::invalid_argument("unknown record: " + name);
    } else {
      k = nb::cast<int32_t>(kind);
    }
    hl7c_batch* b = nullptr;
    hl7c_status s = hl7c_fixture_batch(k, seed, &b);
    if (s.code)
      throw std::invalid_argument("fixture_batch: code " + std::to_string(s.code) + " position " +
                                  std::to_string(s.position));
    return hl7py::wrap_batch(b);
  }, nb::arg("kind"), nb::arg("seed"));
  // frugal: ISS-409
  // Message spans of a whole buffer (str as UTF-8, bytes or a buffer) on hl7io_split_buffer: (offsets, lengths, stats), with room for
  // len/256+1 spans and a second call only when the buffer has more; stats = {ignored_bytes, unterminated_frames}.
  m.def("split_buffer", [](nb::handle buf, const std::string& split) {
    static const char* const kNames[] = {"auto", "blank", "mllp", "msh"};   // = HL7IO_SPLIT_*
    int32_t mode = -1;
    for (int32_t i = 0; i < 4; ++i)
      if (split == kNames[i]) mode = i;
    if (mode < 0) throw std::invalid_argument("split: auto | blank | mllp | msh, not " + split);
    const hl7py::PyInput in(buf);
    const int64_t size = in.size();
    int64_t cap = size / 256 + 1, n = 0;
    std::vector<int64_t> off(static_cast<size_t>(cap)), len(static_cast<size_t>(cap));
    hl7io_split_stats st{};
    int32_t rc = hl7io_split_buffer(in.data(), size, mode, off.data(), len.data(), cap, &n, &st);
    if (rc == 0 && n > cap) {
      off.resize(static_cast<size_t>(n));
      len.resize(static_cast<size_t>(n));
      rc = hl7io_split_buffer(in.data(), size, mode, off.data(), len.data(), n, &n, &st);
    }
    if (rc != 0) throw std::invalid_argument("split_buffer: code " + std::to_string(rc));
    off.resize(static_cast<size_t>(n));
    len.resize(static_cast<size_t>(n));
    nb::dict stats;
    stats["ignored_bytes"] = st.ignored_bytes;
    stats["unterminated_frames"] = st.unterminated_frames;
    return nb::make_tuple(hl7py::owned_array(std::move(off)), hl7py::owned_array(std::move(len)), stats);
  }, nb::arg("buffer"), nb::arg("split") = "auto");
}
