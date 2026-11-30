// frugal: ISS-237  BatchPool and RecordBatch's pool link (release, move assignment). A file of its own: batch.cpp's appender
// inlining stays as it is (see batch_runs.cpp).
#include "batch_pool.hpp"

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <utility>

#if defined(__SANITIZE_ADDRESS__)
#define HL7CORE_POOL_ASAN 1
#elif defined(__has_feature)
#if __has_feature(address_sanitizer)
#define HL7CORE_POOL_ASAN 1
#endif
#endif
#ifdef HL7CORE_POOL_ASAN
#include <sanitizer/asan_interface.h>
#endif

namespace hl7core {
namespace {

// owner D4: a spare's buffers are poisoned while in the pool (a read through a stale pointer is an ASan error), unpoisoned on reuse.
// frugal: ISS-563  Without ASan, poison() is empty: its walk over the columns (and children) is not compiled.
#ifdef HL7CORE_POOL_ASAN
template <class V>
void poison_buf(V& v, bool on) noexcept {
  if (!v.capacity()) return;
  const std::size_t n = v.capacity() * sizeof(typename V::value_type);
  if (on) ASAN_POISON_MEMORY_REGION(v.data(), n);
  else ASAN_UNPOISON_MEMORY_REGION(v.data(), n);
}
void poison(std::vector<Column>& cols, bool on) noexcept {
  for (Column& c : cols) {
    poison_buf(c.validity, on), poison_buf(c.data, on), poison_buf(c.offsets, on);
    poison(c.children, on);
  }
}
#else
void poison(std::vector<Column>&, bool) noexcept {}
#endif

// frugal: ISS-397, ISS-563  PHI hygiene and reset in one walk, at return (give): the used value bytes of a returned table are zeroed
// (a kept spare and a freed one alike), then the column holds no values with its buffers kept (offsets back to {0}). Bytes past
// size() were zeroed on an earlier return or by a discard_open_rows() cut (ISS-565), or never written. A kept spare is so
// already reset when make() hands it out: make() does not walk it again (ISS-563: the separate zero walk at give and reset walk
// at make cost 6-10% of the instructions per message at group 1, where most of a take's tables are empty).
void scrub(Column& c) noexcept {
  if (!c.data.empty()) std::memset(c.data.data(), 0, c.data.size() * sizeof(c.data[0]));   // validity bits and offsets hold no value
  c.length = 0;
  c.validity.clear();
  c.data.clear();
  if (!c.offsets.empty()) c.offsets.resize(1), c.offsets[0] = 0;
  if (!c.children.empty())
    for (Column& ch : c.children) scrub(ch);
}

// frugal: ISS-568  debug and ASan builds: a table give() skips (no rows, no run open) must already be as scrub() leaves it: every
// column (and child) with no values and empty buffers, offsets {0} or none. A table that fails this was changed without
// RecordBatch::written_ being set (a writer that misses it) and would go back to the pool unreset: abort.
#if !defined(NDEBUG) || defined(HL7CORE_POOL_ASAN)
#define HL7CORE_POOL_CHECK_EMPTY 1
bool is_reset(const Column& c) noexcept {
  if (c.length != 0 || !c.validity.empty() || !c.data.empty() || c.offsets.size() > 1) return false;
  if (!c.offsets.empty() && c.offsets[0] != 0) return false;
  for (const Column& ch : c.children)
    if (!is_reset(ch)) return false;
  return true;
}
#endif

std::size_t capacity_bytes(const std::vector<Column>& cols) noexcept {
  std::size_t n = 0;
  for (const Column& c : cols)
    n += c.validity.capacity() + c.data.capacity() + c.offsets.capacity() * sizeof(std::int64_t) + capacity_bytes(c.children);
  return n;
}

}  // namespace

// frugal: ISS-404
std::uint64_t RecordBatch::stamp_epoch() noexcept {
  static std::atomic<std::uint64_t> n{0};
  return epoch_ = n.fetch_add(1, std::memory_order_relaxed) + 1;
}

// frugal: ISS-568  a batch never written (no rows, no run open, no cell appended) hands its table back as already reset (empty: give
// skips the scrub walk)
void RecordBatch::release() noexcept {
  home_->give(slot_, std::move(cols_), oversized_, rows_ == 0 && run_token_ == 0 && run_cols_.empty() && !written_);
  oversized_ = false;
  home_.reset();
}

RecordBatch& RecordBatch::operator=(RecordBatch&& o) noexcept {
  if (this != &o) {
    if (home_) release();
    cols_ = std::move(o.cols_);
    rows_ = o.rows_;
    kind_ = o.kind_;
    run_token_ = o.run_token_;
    run_cols_ = std::move(o.run_cols_);   // frugal: ISS-300
    home_ = std::move(o.home_);
    slot_ = o.slot_;
    oversized_ = o.oversized_;
    written_ = o.written_;   // frugal: ISS-568
    epoch_ = 0;   // frugal: ISS-404  the columns are another batch's: no run a writer opened here is valid
  }
  return *this;
}

RecordBatch BatchPool::make(const std::shared_ptr<BatchPool>& p, std::uint32_t s, int kind, const RecordBatch* like) {
  std::vector<Column> cols;
  {
    std::lock_guard g(p->mu_);
    cols.swap(p->spare_[s]);
  }
  const bool hit = !cols.empty();
  if (hit) poison(cols, false);   // reset at give (scrub)
  RecordBatch b = hit ? RecordBatch(std::move(cols), kind) : RecordBatch(kind);
  if (!hit && like) b.reserve_like(*like);
  b.home_ = p;
  b.slot_ = s;
  return b;
}

// frugal: ISS-568  empty (a batch with no rows, no run open and no cell ever written): no scrub walk. S6 (ISS-397) holds without it: take() trims every run
// column to rows() = 0 (trim_runs), a failed store's cut zeroes the bytes it drops (OpenRowsGuard / discard_open_rows, ISS-270,
// ISS-565), and bytes past size() are zero by the ISS-563 invariant, so a closed 0-row table holds no readable value; its sizes are
// already scrub()'s (no values, empty buffers, offsets {0}). At group 1 most of a take's tables are empty: the walk over their
// columns was 4-5% of the instructions per message (eval/benches/results/iss567-568-profile-2026-11-30.md).
void BatchPool::give(std::uint32_t s, std::vector<Column>&& cols, bool oversized, bool empty) noexcept {
  std::vector<Column> drop;   // freed after the lock
  if (!empty) {
    for (Column& c : cols) scrub(c);
  } else {
#ifdef HL7CORE_POOL_CHECK_EMPTY
    for (const Column& c : cols)
      if (!is_reset(c)) {
        std::fputs("hl7core: BatchPool::give: an unwritten batch holds values (a writer missed written_)\n", stderr);
        std::abort();
      }
#endif
  }
  {
    std::lock_guard g(mu_);
    if (closed_ || oversized) {   // close() emptied spare_: a batch freed after its builder must not index it; oversized (ISS-397): not kept
      drop = std::move(cols);
      return;
    }
    std::vector<Column>& sp = spare_[s];
    if (sp.empty()) {
      poison(cols, true);
      sp = std::move(cols);
    } else if (capacity_bytes(cols) > capacity_bytes(sp)) {
      poison(sp, false);
      drop = std::move(sp);
      poison(cols, true);
      sp = std::move(cols);
    } else {
      drop = std::move(cols);
    }
  }
}

void BatchPool::close() noexcept {
  std::vector<std::vector<Column>> drop;
  {
    std::lock_guard g(mu_);
    closed_ = true;
    for (auto& sp : spare_) poison(sp, false);
    drop.swap(spare_);
  }
}

}  // namespace hl7core
