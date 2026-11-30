// frugal: ISS-237  recycled column tables of a builder's output batches (Session). Internal header.
#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <thread>
#include <vector>

#include "hl7core/parse/records/batch.hpp"

namespace hl7core {

// One slot per output of take() (bed kinds, then the fixed outputs), each holding at most one spare column table: the columns of
// a destroyed batch that came from this pool, buffers kept at their capacity (the larger of two is kept). A batch may be destroyed
// on any thread, before or after its builder; give() takes the lock, allocates nothing and never throws. After close() (the
// builder's destructor) spares are freed and later gives just free.
class BatchPool {
 public:
  explicit BatchPool(std::size_t slots) : spare_(slots) {}
  // A batch of record `kind` for slot s, linked to pool p: the slot's spare with no rows, else a new batch reserved like *like
  // (when given).
  static RecordBatch make(const std::shared_ptr<BatchPool>& p, std::uint32_t s, int kind, const RecordBatch* like);
  // oversized (ISS-397): freed, not kept. empty (ISS-568): the batch was never written (no rows, no run, no cell), so cols are already reset (not walked).
  void give(std::uint32_t s, std::vector<Column>&& cols, bool oversized, bool empty) noexcept;
  void close() noexcept;

 private:
  // frugal: ISS-568  the pool's lock: a flag in place of std::mutex. Every critical section is a few moves (make: a swap; give: the
  // spare kept or swapped, a capacity walk at most; close: a swap) and allocates or frees nothing, so a waiter yields until the
  // flag clears. At group 1 the 14 mutex lock/unlock pairs per message (7 makes, 7 gives) were about 2.4% of the instructions
  // and cycles of the runner's mixed g1 row (perf, after the ISS-568 scrub skip).
  class Lock {
   public:
    void lock() noexcept {
      while (f_.exchange(true, std::memory_order_acquire))
        while (f_.load(std::memory_order_relaxed)) std::this_thread::yield();
    }
    void unlock() noexcept { f_.store(false, std::memory_order_release); }

   private:
    std::atomic<bool> f_{false};
  };
  Lock mu_;
  std::vector<std::vector<Column>> spare_;
  bool closed_ = false;
};

}  // namespace hl7core
