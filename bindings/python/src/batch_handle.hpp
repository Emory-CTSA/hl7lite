// The Python-side owner of a C batch, shared by hl7core._core, hl7core._testing and hl7core._bench (ISS-182) so a batch made by
// one module is the same Python type in the others (nanobind shares types between modules of the same flags; ISS-390).
#pragma once

#include <nanobind/nanobind.h>
#include <nanobind/ndarray.h>

#include <cstdint>
#include <utility>
#include <vector>

#include "hl7core/cabi/hl7core_c.h"

namespace hl7py {

// frugal: DES-014
// frugal: REQ-035
// frugal: ISS-390  exports = live zero-copy views (data/validity/offsets arrays and what holds them, e.g. a to_arrow table); a store
// into the batch is refused while any exist (the bytearray rule), so a store never reallocates under a view.
struct Batch {
  hl7c_batch* b = nullptr;
  int64_t exports = 0;
  Batch() = default;
  Batch(const Batch&) = delete;
  Batch& operator=(const Batch&) = delete;
  ~Batch() { hl7c_batch_free(b); }
};

// A new Python Batch owning b (freed with it).
inline nanobind::object wrap_batch(hl7c_batch* b) {
  auto* x = new Batch();
  x->b = b;
  return nanobind::cast(x, nanobind::rv_policy::take_ownership);
}

// A numpy array owning the vector's memory (a copy result; no batch involved).
template <class T>
nanobind::object owned_array(std::vector<T>&& v, std::initializer_list<size_t> shape) {
  auto* h = new std::vector<T>(std::move(v));
  if (h->empty()) h->reserve(1);   // a non-null data pointer for an empty array
  nanobind::capsule owner(h, [](void* p) noexcept { delete static_cast<std::vector<T>*>(p); });
  return nanobind::ndarray<nanobind::numpy, T>(h->data(), shape, owner).cast();
}

template <class T>
nanobind::object owned_array(std::vector<T>&& v) {
  const size_t n = v.size();
  return owned_array<T>(std::move(v), {n});
}

}  // namespace hl7py
