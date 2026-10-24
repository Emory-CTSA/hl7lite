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

}  // namespace hl7core
