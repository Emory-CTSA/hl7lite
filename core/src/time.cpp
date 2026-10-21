#include "hl7core/time.hpp"

#include <chrono>
#include <cstddef>
#include <exception>

namespace hl7core {

const char* time_err_name(TimeErr e) {
  switch (e) {
    case TimeErr::ok: return "ok";
    case TimeErr::too_short: return "too_short";
    case TimeErr::bad_char: return "bad_char";
    case TimeErr::bad_date: return "bad_date";
    case TimeErr::bad_time: return "bad_time";
    case TimeErr::bad_offset: return "bad_offset";
    case TimeErr::out_of_range: return "out_of_range";
    case TimeErr::nonexistent_local: return "nonexistent_local";
    case TimeErr::ambiguous_local: return "ambiguous_local";
    case TimeErr::no_zone: return "no_zone";
  }
  return "?";
}

// frugal: REQ-020
TimeParser::TimeParser(const Profile& p) {
  for (const RepairRule& r : p.tz.repair)
    if (r.snap_offset_minutes > snap_) snap_ = r.snap_offset_minutes;  // several rules: the widest tolerance
  if (!p.has_tz || (!p.tz.fixed && (p.tz.zone.empty() || p.tz.zone == "UTC" || p.tz.zone == "Etc/UTC"))) return;  // UTC
  if (p.tz.fixed) {
    fixed_min_ = p.tz.fixed_offset_minutes;
    return;
  }
  constexpr std::int64_t kInf = std::int64_t{1} << 60;
  constexpr std::int64_t kStart = -6700000000, kStop = 9223372036;  // ~1757 .. 2262
  try {
    const std::chrono::time_zone* zone = std::chrono::locate_zone(p.tz.zone);
    std::int64_t t = kStart;
    while (true) {
      const std::chrono::sys_info info = zone->get_info(std::chrono::sys_seconds{std::chrono::seconds{t}});
      const std::int64_t b = info.begin.time_since_epoch().count(), e = info.end.time_since_epoch().count();
      spans_.push_back({spans_.empty() ? -kInf : b, e >= kStop ? kInf : e, static_cast<int>(info.offset.count())});
      if (e >= kStop) break;
      t = e;
    }
  } catch (const std::exception&) {
    spans_.clear();
  }
  if (spans_.empty()) setup_ = TimeErr::no_zone;
}

namespace {

// Days since 1970-01-01 of a proleptic Gregorian date (Howard Hinnant's days_from_civil).
inline std::int64_t days_from_civil(std::int64_t y, unsigned m, unsigned d) {
  y -= m <= 2;
  const std::int64_t era = (y >= 0 ? y : y - 399) / 400;
  const unsigned yoe = static_cast<unsigned>(y - era * 400);
  const unsigned doy = (153 * (m > 2 ? m - 3 : m + 9) + 2) / 5 + d - 1;
  const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
  return era * 146097 + static_cast<std::int64_t>(doe) - 719468;
}

inline bool leap(int y) { return (y % 4 == 0 && y % 100 != 0) || y % 400 == 0; }

inline int digits(const char* p, int n, bool& ok) {
  int v = 0;
  for (int i = 0; i < n; ++i) {
    const unsigned c = static_cast<unsigned char>(p[i]) - '0';
    if (c > 9) ok = false;
    v = v * 10 + static_cast<int>(c);
  }
  return v;
}

constexpr std::int64_t kMaxSecs = 9223372035;  // keeps secs * 1e9 + frac inside int64

}  // namespace

// frugal: REQ-020
// frugal: REQ-036
TimeValue TimeParser::parse(std::string_view s) const {
  TimeValue out;
  auto fail = [&out](TimeErr e) {
    out.err = e;
    out.utc_ns = 0;
    out.offset_minutes = 0;
    return out;
  };
  const std::size_t n = s.size();
  const bool has_off = n >= 5 && (s[n - 5] == '+' || s[n - 5] == '-');
  const std::size_t blen = has_off ? n - 5 : n;
  std::size_t k = 0;
  while (k < blen && k < 15 && static_cast<unsigned>(s[k] - '0') <= 9) ++k;
  if (k < 14) return fail(k == blen ? TimeErr::too_short : TimeErr::bad_char);
  if (k > 14) return fail(TimeErr::bad_char);
  std::int64_t frac_ns = 0;
  if (blen > 14) {
    if (s[14] != '.' || blen == 15 || blen > 24) return fail(TimeErr::bad_char);  // 1..9 fraction digits
    std::int64_t scale = 100000000;
    for (std::size_t i = 15; i < blen; ++i) {
      const unsigned c = static_cast<unsigned char>(s[i]) - '0';
      if (c > 9) return fail(TimeErr::bad_char);
      frac_ns += static_cast<std::int64_t>(c) * scale;
      scale /= 10;
    }
  }
  bool dok = true;
  const char* b = s.data();
  const int year = digits(b, 4, dok), mon = digits(b + 4, 2, dok), day = digits(b + 6, 2, dok);
  const int hh = digits(b + 8, 2, dok), mm = digits(b + 10, 2, dok), ss = digits(b + 12, 2, dok);
  static constexpr int kDays[12] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
  if (year < 1 || mon < 1 || mon > 12 || day < 1 || day > kDays[mon - 1] + (mon == 2 && leap(year) ? 1 : 0))
    return fail(TimeErr::bad_date);
  if (hh > 23 || mm > 59 || ss > 59) return fail(TimeErr::bad_time);

  const std::int64_t local_secs = days_from_civil(year, static_cast<unsigned>(mon), static_cast<unsigned>(day)) * 86400 +
                                  hh * 3600 + mm * 60 + ss;
  int off_sec;  // seconds: historical zone offsets (LMT) are not whole minutes
  if (has_off) {
    bool ook = true;
    const int oh = digits(b + blen + 1, 2, ook), om = digits(b + blen + 3, 2, ook);
    if (!ook || oh > 23 || om > 59) return fail(TimeErr::bad_offset);
    // Real offsets are multiples of 15 minutes: off-grid ones snap to the nearest grid point within snap_ minutes
    // (snap_ <= 7, so the nearest point is unique), else bad_offset.
    int mag = oh * 60 + om;
    const int r = mag % 15;
    if (r != 0) {
      if ((r <= 7 ? r : 15 - r) > snap_) return fail(TimeErr::bad_offset);
      mag += r <= 7 ? -r : 15 - r;
      if (mag >= 24 * 60) return fail(TimeErr::bad_offset);
    }
    off_sec = (s[blen] == '-' ? -mag : mag) * 60;
  } else if (!spans_.empty()) {
    // First span whose local end is after the time (local ends increase), then that span and its successor are the
    // only candidates: both contain it in a fold, neither in a gap.
    std::size_t lo = 0, hi = spans_.size() - 1;
    while (lo < hi) {
      const std::size_t mid = (lo + hi) / 2;
      if (spans_[mid].end + spans_[mid].offset > local_secs) hi = mid; else lo = mid + 1;
    }
    const Span& a = spans_[lo];
    const bool in_a = a.begin + a.offset <= local_secs;
    const bool in_b = lo + 1 < spans_.size() && spans_[lo + 1].begin + spans_[lo + 1].offset <= local_secs;
    if (in_a == in_b) return fail(in_a ? TimeErr::ambiguous_local : TimeErr::nonexistent_local);
    off_sec = in_a ? a.offset : spans_[lo + 1].offset;
  } else if (setup_ != TimeErr::ok) {
    return fail(setup_);
  } else {
    off_sec = fixed_min_ * 60;
  }
  const std::int64_t utc_secs = local_secs - off_sec;
  if (utc_secs > kMaxSecs || utc_secs < -kMaxSecs) return fail(TimeErr::out_of_range);
  out.utc_ns = utc_secs * 1000000000 + frac_ns;
  out.offset_minutes = off_sec / 60;
  return out;
}

}  // namespace hl7core
