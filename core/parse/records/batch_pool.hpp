// frugal: ISS-237  recycled column tables of a builder's output batches (Session). Internal header.
#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <vector>

#include "hl7core/parse/records/batch.hpp"
#include "hl7core/parse/session.hpp"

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
  void give(std::uint32_t s, std::vector<Column>&& cols, bool oversized) noexcept;   // oversized (ISS-397): freed, not kept
  void close() noexcept;

 private:
  std::mutex mu_;
  std::vector<std::vector<Column>> spare_;
  bool closed_ = false;
};

// take() of a builder: the outputs so far leave; out gets new batches from the pool (bed kinds `specs` named `names`, then the
// fixed outputs), each reserved like the one leaving when its slot has no spare. A builder's constructor fills out_ with
// refill(out_, ..., nullptr).
SessionOutputs take_outputs(SessionOutputs& out, const std::shared_ptr<BatchPool>& pool, const std::vector<std::string>& names,
                        std::span<const KindSpec* const> specs);
void refill(SessionOutputs& out, const std::shared_ptr<BatchPool>& pool, const std::vector<std::string>& names,
            std::span<const KindSpec* const> specs, const SessionOutputs* like);

}  // namespace hl7core
