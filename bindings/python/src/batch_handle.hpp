// The Python-side owner of a C batch, shared by hl7core._core, hl7core._testing and hl7core._bench (ISS-182) so a batch made by
// one module is the same Python type in the others (nanobind shares types between modules of the same flags; ISS-390).
#pragma once

#include <nanobind/nanobind.h>
#include <nanobind/ndarray.h>

#include <atomic>
#include <cstdint>
#include <string>
#include <utility>
#include <vector>

#include "hl7core/cabi/hl7core_c.h"

namespace hl7py {

// frugal: DES-014
// frugal: REQ-035
// frugal: ISS-390  exports = live zero-copy views (data/validity/offsets arrays and what holds them, e.g. a to_arrow table); a store
// into the batch is refused while any exist (the bytearray rule), so a store never reallocates under a view.
// frugal: ISS-547  exports is atomic (a view may be dropped, or a store start, on any thread of a free-threaded CPython): a store
// claims the batch by swapping 0 for kStoring, so a store and a view (or a read, ReadScope) never overlap and two stores into one
// batch never run together; the loser raises BufferError instead of racing.
struct Batch {
  static constexpr int64_t kStoring = INT64_MIN / 2;   // exports while a store runs (views refused)
  hl7c_batch* b = nullptr;
  std::atomic<int64_t> exports{0};
  Batch() = default;
  Batch(const Batch&) = delete;
  Batch& operator=(const Batch&) = delete;
  ~Batch() { hl7c_batch_free(b); }
  int64_t live_views() const {
    const int64_t e = exports.load(std::memory_order_relaxed);
    return e < 0 ? 0 : e;
  }
  // one more export (a view, or a read in progress); BufferError while a store runs
  void add_export() {
    int64_t e = exports.load(std::memory_order_relaxed);
    do {
      if (e < 0) throw nanobind::buffer_error("Batch is being stored into (on another thread): no view or read meanwhile");
    } while (!exports.compare_exchange_weak(e, e + 1, std::memory_order_acquire, std::memory_order_relaxed));
  }
  void drop_export() noexcept { exports.fetch_sub(1, std::memory_order_release); }
};

// frugal: ISS-547  a read of the batch's buffers (strings, column_info, rows): counts as an export while it runs
struct ReadScope {
  Batch& b;
  explicit ReadScope(Batch& x) : b(x) { b.add_export(); }
  ~ReadScope() { b.drop_export(); }
  ReadScope(const ReadScope&) = delete;
  ReadScope& operator=(const ReadScope&) = delete;
};

// frugal: ISS-390  the bytearray rule: no store while a view of the batch is alive
// frugal: ISS-547  claimed atomically: BufferError when a view, a read or another store holds the batch
struct StoreClaim {
  Batch* b = nullptr;
  explicit StoreClaim(Batch& x) {
    int64_t e = 0;
    if (!x.exports.compare_exchange_strong(e, Batch::kStoring, std::memory_order_acquire, std::memory_order_relaxed)) {
      if (e < 0) throw nanobind::buffer_error("Batch is being stored into by another call (one thread at a time)");
      throw nanobind::buffer_error(("Batch has " + std::to_string(e) +
                                    " live views (data/validity/offsets/to_arrow); drop them or store into a new batch").c_str());
    }
    b = &x;
  }
  ~StoreClaim() {
    if (b) b->exports.store(0, std::memory_order_release);
  }
  StoreClaim(StoreClaim&& o) noexcept : b(o.b) { o.b = nullptr; }
  StoreClaim(const StoreClaim&) = delete;
  StoreClaim& operator=(const StoreClaim&) = delete;
  StoreClaim& operator=(StoreClaim&&) = delete;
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
