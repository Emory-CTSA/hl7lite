// HL7 timestamp parser (DES-022): YYYYMMDDHHMMSS[.f{1,9}][+/-ZZZZ] to int64 UTC nanoseconds plus the offset in minutes.
//
// A timestamp with an explicit offset is converted with it; one without is local time in the Profile's zone
// (std::chrono tzdb, no process-global TZ, no getenv), so several zones coexist in one process. Offset repair is
// profile data. Real UTC offsets are multiples of 15 minutes: an explicit offset on that grid is used as is; one off
// the grid within tz.repair[].snap_offset_minutes (1..7, default 0) of the nearest grid point snaps to it (-0359 and
// -0401 give -0400, +0544 gives +0545); any other is `bad_offset`, with or without a repair block. A profile may name a fixed offset instead of a zone, and the zone "UTC" never touches
// tzdb. Errors are values (REQ-036): a failed parse returns a code and utc_ns 0, nothing throws and nothing allocates.
//
// Differences from the legacy parse_time_python/fix_time (tests/fixtures/profile/time.json lists each case):
//  - 14 digits is the full form; DT (8 digits) and the short DTM precisions YYYY, YYYYMM, YYYYMMDDHH, YYYYMMDDHHMM are
//    accepted with the missing parts at the start of the period (00:00 of the day, January, the 1st) in the profile zone
//    (an explicit offset still applies; no fraction). Any other digit count below 14 (1..3, 5, 7, 9, 11, 13) is `too_short`.
//    TM (time of day) has no epoch and stays unsupported (`too_short`);
//  - repair snaps any offset within tolerance of a 15-minute multiple, legacy repaired only -0359/-0401/-0459/-0501;
//  - an offset off the 15-minute grid beyond the tolerance (-0302, +0010, +2359) is `bad_offset`, legacy accepted it;
//  - seconds 60 and 61 are `bad_time` (legacy rolled them into the next minute).
// A local time in a DST gap or fold is `nonexistent_local` / `ambiguous_local` (legacy raised too).
//
// The zone's transitions are read from tzdb once, in the constructor, into a private table (about 1760..2262): parse()
// never calls into tzdb (libstdc++ fills its per-zone cache lazily, which ThreadSanitizer reports as a race), takes no
// lock and allocates nothing. A TimeParser is immutable after construction: one may be shared by all threads. Local
// times before the zone's first standard-time transition (pre-1884 for America/New_York) take libstdc++ 13's offset,
// which is wrong there (see time_test.cpp).
#pragma once

#include <cstdint>
#include <string_view>
#include <vector>

#include "hl7core/message.hpp"
#include "hl7core/profile.hpp"

namespace hl7core {

enum class TimeErr : std::uint8_t {
  ok = 0,
  too_short,          // a digit count that is neither 14 nor 4, 6, 8, 10, 12 (the short forms)
  bad_char,           // anything but digits, one '.' plus 1..9 digits, and a trailing +/-HHMM
  bad_date,           // year 0, month, or day out of range (leap years honoured)
  bad_time,           // hour > 23, minute > 59 or second > 59
  bad_offset,         // offset hour > 23, minute > 59, or off the 15-minute grid beyond the repair tolerance
  out_of_range,       // the instant does not fit int64 nanoseconds
  nonexistent_local,  // local time inside a DST gap
  ambiguous_local,    // local time inside a DST fold
  no_zone,            // the profile names a zone this system's tzdb does not know (or has no tzdb)
};

// Fixed ASCII name (static storage).
const char* time_err_name(TimeErr e);

// frugal: REQ-036
struct TimeValue {
  TimeErr err = TimeErr::ok;
  std::int64_t utc_ns = 0;      // nanoseconds since the Unix epoch (UTC); 0 on error
  int offset_minutes = 0;       // the offset that was applied (after repair); 0 on error
  bool ok() const { return err == TimeErr::ok; }
};

// frugal: REQ-020
// frugal: DES-022
class TimeParser {
 public:
  // Never throws. A profile without a tz block reads offset-less times as UTC. An unknown zone leaves setup_error()
  // at no_zone: timestamps with an explicit offset still parse, offset-less ones return no_zone.
  explicit TimeParser(const Profile& p);

  TimeValue parse(std::string_view s) const;  // no allocation, no locks
  // The scalar form of parse(): same results, byte-at-a-time digits and a binary search over all spans. The oracle of the differential tests and the
  // baseline of the benchmark.
  TimeValue parse_reference(std::string_view s) const;
  TimeErr setup_error() const { return setup_; }

 private:
  struct Span {  // one tzdb sys_info: UTC seconds [begin, end) at `offset` seconds
    std::int64_t begin, end;
    int offset;
  };
  template <unsigned Mode> TimeValue parse_impl(std::string_view s) const;  // Mode bit 0: SWAR digits, bit 1: per-year span index (parse() uses both)
  std::vector<Span> spans_;  // empty: fixed offset (fixed_min_)
  std::vector<std::uint32_t> year_first_;  // per local year from year_base_: the first span whose local end is after January 1st 00:00
  int year_base_ = 0;
  int fixed_min_ = 0;
  TimeErr setup_ = TimeErr::ok;
  int snap_ = 0;  // offset repair tolerance in minutes (0..7)
};

// Counts of one multi-token field that every caller needs (decode_times_brief); TimeCount adds the per-class and per-shape tallies.
// frugal: REQ-059
struct TimeBrief {
  std::size_t parsed = 0;           // tokens that parsed (stored up to the capacity)
  std::size_t bad = 0;              // non-empty tokens that did not parse
  std::size_t first_bad_pos = 0;    // byte offset in the field of the first bad token; meaningful when bad > 0
  TimeErr first_err = TimeErr::ok;  // the TimeErr of the first bad token
  friend bool operator==(const TimeBrief&, const TimeBrief&) = default;
};

// Counters of one multi-token field (decode_times), in the style of NumberCount. The shape counters tally accepted tokens only and are
// bumped here, from the token text, never inside TimeParser::parse (its 14-digit SWAR path carries no counters).
// The per-class and per-shape counters are 32-bit (a field of over 4G tokens cannot occur): the struct stays under 128 bytes, which the
// compiler zeroes with vector stores; a larger one is zeroed by `rep stos`, +37 cycles per call (time_bench).
// frugal: REQ-059
struct TimeCount : TimeBrief {
  std::uint32_t err[10] = {};       // bad tokens per TimeErr (index = enumerator; [0] stays 0)
  std::uint32_t digits[6] = {};     // accepted tokens by date/time digit count 4, 6, 8, 10, 12, 14 (index (d - 4) / 2)
  std::uint32_t with_fraction = 0;  // accepted tokens with a '.' fraction
  std::uint32_t with_offset = 0;    // accepted tokens with a trailing +/-HHMM
  friend bool operator==(const TimeCount&, const TimeCount&) = default;
};

namespace detail {
// Shared loop of decode_times (Full) and decode_times_brief. The counts live in locals and are copied out at the end: counting through
// the reference would reload them after every store to `out` (an int64_t store may alias a size_t). frugal: REQ-059
template <bool Full, class R>
inline std::size_t decode_times_impl(const TimeParser& tp, std::string_view field, const Separators& seps, std::int64_t* out, std::size_t cap,
                                     R& result) {
  TimeBrief b;
  [[maybe_unused]] TimeCount c;  // the tallies (Full only)
  const std::size_t n = field.size();
  std::size_t i = 0;
  while (i < n) {
    if (field[i] == seps.rep || field[i] == seps.comp) {
      ++i;
      continue;
    }
    std::size_t e = i + 1;
    while (e < n && field[e] != seps.rep && field[e] != seps.comp) ++e;
    const std::string_view tok = field.substr(i, e - i);
    const TimeValue v = tp.parse(tok);
    if (v.ok()) {
      if (b.parsed < cap) out[b.parsed] = v.utc_ns;
      ++b.parsed;
      if constexpr (Full) {
        const std::size_t tn = tok.size();
        const bool off = tn >= 5 && (tok[tn - 5] == '+' || tok[tn - 5] == '-');
        const std::size_t blen = off ? tn - 5 : tn;
        ++c.digits[((blen > 14 ? 14 : blen) - 4) / 2];
        c.with_fraction += blen > 14;
        c.with_offset += off;
      }
    } else {
      if (b.bad == 0) {
        b.first_bad_pos = i;
        b.first_err = v.err;
      }
      ++b.bad;
      if constexpr (Full) ++c.err[static_cast<std::size_t>(v.err)];
    }
    i = e;
  }
  if constexpr (Full) {
    static_cast<TimeBrief&>(c) = b;
    result = c;
  } else {
    result = b;
  }
  return b.parsed < cap ? b.parsed : cap;
}
}  // namespace detail

// Whole-field decode: the tokens of `field`, split on seps.rep / seps.comp (empty tokens skipped, a separator is never part of a
// token: a '.', '+', '-' or digit used as a separator cuts the timestamp there), each parsed by tp.parse() to UTC nanoseconds.
// Stores up to `cap` values in order, `result` receives the counts of the whole field (parsed also past the capacity); the result is the
// number stored. Reads only inside the field. decode_times_brief is the same without the tallies (what DtEngine::decode needs).
// frugal: REQ-059
inline std::size_t decode_times(const TimeParser& tp, std::string_view field, const Separators& seps, std::int64_t* out, std::size_t cap,
                                TimeCount& result) {
  return detail::decode_times_impl<true>(tp, field, seps, out, cap, result);
}
inline std::size_t decode_times_brief(const TimeParser& tp, std::string_view field, const Separators& seps, std::int64_t* out, std::size_t cap,
                                      TimeBrief& result) {
  return detail::decode_times_impl<false>(tp, field, seps, out, cap, result);
}

}  // namespace hl7core
