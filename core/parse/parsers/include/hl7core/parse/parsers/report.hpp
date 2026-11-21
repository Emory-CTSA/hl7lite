// Shared report types (frugal: ISS-222, REQ-066): the one value-count type behind every number report (the engines'
// decode results, the batch report, the Session report) and the first too_wide position rule.
// No dependencies (layer: parsers, ISS-402): the decoders, text.hpp, time.hpp, the engines, batch_report.hpp and site_types.hpp include
// it. Counts only, no input text.
#pragma once

#include <cstddef>
#include <cstdint>

namespace hl7core {

// Counters of decoded number tokens. Engines fill parsed/bad/too_wide/rounded; `empty` (an empty token or field) is filled by
// callers that count it (Session). A decode result (ValueCount, SnCount, NumberCounts) is this shape plus its own extras.
// frugal: ISS-222
struct NumberCounts {
  std::size_t parsed = 0;    // tokens that parsed (stored up to the capacity)
  std::size_t bad = 0;       // non-empty tokens that did not parse
  std::size_t too_wide = 0;  // valid but outside the type's range rules (f32: stored as the nearest float, also in parsed)
  std::size_t rounded = 0;   // stored as the nearest representable value (float32 mantissa above 2^24)
  std::size_t empty = 0;     // empty values (counted by the caller, not by the engines)
  void add(const NumberCounts& o) {
    parsed += o.parsed, bad += o.bad, too_wide += o.too_wide, rounded += o.rounded, empty += o.empty;
  }
  friend bool operator==(const NumberCounts&, const NumberCounts&) = default;
};

// The time counters of every report (frugal: ISS-222, ISS-234): TimeErr values 0..9 (time.hpp; 7, 8 retired, never counted),
// then the two non-error events of a stored value, then the DST fold anomalies (frugal: ISS-269; DES-049; plan
// .frugal/plans/fold-anomaly-counters.md section 1). Filled by the dt path of the extract layer (BatchReport::time) and summed
// into the Session report's `time.*` group.
enum class TimeCounter : int {
  gap_shifted = 10, fold_second,
  fold_out_of_order, fold_ambiguous, fold_delay_not_learned, fold_end_before_start, fold_unresolved,
  count_
};
inline constexpr int kTimeCounterCount = static_cast<int>(TimeCounter::count_);
const char* time_counter_name(int i);  // "" for a retired slot or out of range (defined in time.cpp)

// Where the first too_wide value was: index = the caller's record/message ordinal, pos = byte offset of its field in that
// record (the field start: the counts hold no token position). The rule of BatchReport::add_values: the first one wins.
// frugal: ISS-223
struct FirstTooWide {
  static constexpr std::size_t kNoIndex = static_cast<std::size_t>(-1);
  std::size_t index = kNoIndex;
  std::uint32_t pos = 0;
  bool seen() const { return index != kNoIndex; }
  void note(std::size_t i, std::uint32_t p) {
    if (seen()) return;
    index = i, pos = p;
  }
  std::int64_t index_or_none() const { return seen() ? static_cast<std::int64_t>(index) : -1; }
  std::int64_t pos_or_none() const { return seen() ? static_cast<std::int64_t>(pos) : -1; }
};

// The numbers.* counters of every report, keys sorted: fn(group, key, value) with value an int64 (-1: none).
// `with_empty`: also numbers.empty (Session). Names live here only.
template <class F>
void for_each_number_counter(const NumberCounts& n, const FirstTooWide& f, bool with_empty, F&& fn) {
  fn("numbers", "bad", static_cast<std::int64_t>(n.bad));
  if (with_empty) fn("numbers", "empty", static_cast<std::int64_t>(n.empty));
  fn("numbers", "first_too_wide_index", f.index_or_none());
  fn("numbers", "first_too_wide_pos", f.pos_or_none());
  fn("numbers", "rounded", static_cast<std::int64_t>(n.rounded));
  fn("numbers", "too_wide", static_cast<std::int64_t>(n.too_wide));
}

}  // namespace hl7core
