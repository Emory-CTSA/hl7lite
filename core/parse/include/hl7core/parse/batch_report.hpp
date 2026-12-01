// The batch report of the extract layer: the Quarantine record and the BatchReport counters a batch fills, with their counter
// enumeration. Layer: extract (it sits above parsers/; message.hpp no longer holds it). frugal: ISS-402
#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <string_view>
#include <utility>

#include "hl7core/parse/parsers/message.hpp"
#include "hl7core/parse/parsers/report.hpp"

namespace hl7core {

// A message that failed to parse; no input bytes are held.
// frugal: REQ-036
struct Quarantine {
  std::size_t index = 0;   // position in the batch
  std::size_t offset = 0;  // record start relative to the `base` buffer (npos when outside it)
  std::size_t length = 0;  // record length in bytes
  Status status;
};
inline constexpr std::size_t kNoOffset = static_cast<std::size_t>(-1);

// frugal: ISS-570  the OBX-2 data types whose OBX-5 hl7core does not decode (ED: encapsulated data, base64; RP: a reference
// pointer). The value is stored as any value with no plan (text or extras, as before); the OBX is counted per type, once per segment,
// under the counter name of its index (BatchReport::undecoded_type; Session errors.<name>, WarnKind <name>).
inline constexpr std::size_t kUndecodedTypeCount = 2;
inline constexpr std::string_view kUndecodedTypes[kUndecodedTypeCount] = {"ED", "RP"};
inline constexpr const char* kUndecodedTypeNames[kUndecodedTypeCount] = {"ed_value", "rp_value"};

// Outcome of one parse_batch. Parsing never stops for a value problem: a float32 token beyond the D2 range rules is stored as the nearest
// float, counted `too_wide`, and sets `error` (decision 2026-10-27, REQ-066); the caller decides what that means. parse() itself decodes no
// numbers, so the value counters are fed by the extract callback (on_ok with a third BatchReport& parameter calls add_values() with the
// ValueCount it got from the engine). Only integers and positions are held: no input text.
// frugal: REQ-066
struct BatchReport {
  std::size_t records = 0, parsed = 0, quarantined = 0;   // parsed = messages (NumberCounts::parsed = values: why `values` is a member)
  NumberCounts values;                              // summed over the values reported by the callbacks (frugal: ISS-222)
  std::size_t undecoded = 0;                       // plan entries / extra tokens the extract layer could not store (no column for the target, P6b)
  std::size_t escaped_names = 0;                    // segment names with invalid UTF-8 stored with `\xNN` escapes (extras child; per store call)
  std::size_t dict_full = 0;                       // dictionary fields refused because the text dictionary was full (65534 texts; frugal: ISS-099): stored whole in extras, or null without an extras column
  std::size_t bad_utf8 = 0;                        // frugal: ISS-271  string cells with invalid UTF-8 (untrusted text), stored as null / "" instead of failing the call
  FirstTooWide first_bad_utf8;                      // batch position of the first one + its field's byte offset
  bool error = false;                            // too_wide > 0
  FirstTooWide first_too_wide;                      // batch position of the first message with a too_wide value + its field's byte offset
  // frugal: ISS-234  dt values by TimeCounter index (TimeErr name of each bad token, gap_shifted / fold_second of a stored value); also
  // counted in `values` unless ParsePlanExtractor::set_time_apart(true). for_each_counter names them `time.*` (ISS-269), as the Session report.
  std::uint64_t time[kTimeCounterCount] = {};
  std::size_t undecoded_type[kUndecodedTypeCount] = {};   // frugal: ISS-570  OBX segments whose OBX-2 is ED / RP (kUndecodedTypes order)
  static constexpr std::size_t kNoIndex = FirstTooWide::kNoIndex;
  // frugal: REQ-053
  void add_values(std::size_t record_index, std::uint32_t field_pos, const NumberCounts& n) {
    values.add(n);
    if (!n.too_wide) return;
    error = true;
    first_too_wide.note(record_index, field_pos);
  }
  // Legacy shape (rounded, too_wide, bad); the engines' decode results convert via NumberCounts.
  void add_values(std::size_t record_index, std::uint32_t field_pos, std::size_t rounded_n, std::size_t too_wide_n, std::size_t bad_n) {
    NumberCounts n;
    n.rounded = rounded_n, n.too_wide = too_wide_n, n.bad = bad_n;
    add_values(record_index, field_pos, n);
  }
};

// The counters the extract layer owns, by name (frugal: ISS-222, ISS-224): undecoded, escaped_names, dict_full, then numbers.*,
// bad_utf8 and its first position, then time.* (nonzero only), then ed_value, rp_value (ISS-570).
// fn(group, key, int64); group "" = no group. The extractor handle adds its own records/rows/typed/extras.
template <class F>
void for_each_counter(const BatchReport& r, F&& fn) {
  fn("", "undecoded", static_cast<std::int64_t>(r.undecoded));
  fn("", "escaped_names", static_cast<std::int64_t>(r.escaped_names));
  fn("", "dict_full", static_cast<std::int64_t>(r.dict_full));
  for_each_number_counter(r.values, r.first_too_wide, true, fn);   // frugal: ISS-211  numbers.empty: `""` and empty list tokens (Q9)
  fn("", "bad_utf8", static_cast<std::int64_t>(r.bad_utf8));   // frugal: ISS-271  appended last: earlier counter indexes unchanged
  fn("", "first_bad_utf8_index", r.first_bad_utf8.index_or_none());
  fn("", "first_bad_utf8_pos", r.first_bad_utf8.pos_or_none());
  // frugal: ISS-269  appended last: time.<name>, sparse and sorted as the Session report's time group (Q4)
  std::array<std::pair<std::string_view, std::int64_t>, kTimeCounterCount> t;
  std::size_t n = 0;
  for (int i = 0; i < kTimeCounterCount; ++i)
    if (r.time[i]) t[n++] = {time_counter_name(i), static_cast<std::int64_t>(r.time[i])};
  std::sort(t.begin(), t.begin() + static_cast<std::ptrdiff_t>(n));
  for (std::size_t i = 0; i < n; ++i) fn("time", t[i].first, t[i].second);
  // frugal: ISS-570  appended last: ed_value, rp_value (OBX values of a type hl7core does not decode, stored undecoded)
  for (std::size_t i = 0; i < kUndecodedTypeCount; ++i) fn("", kUndecodedTypeNames[i], static_cast<std::int64_t>(r.undecoded_type[i]));
}

}  // namespace hl7core
