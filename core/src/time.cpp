#include "hl7core/time.hpp"

#include <cstring>

#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <limits>
#include <cstddef>
#include <exception>

namespace hl7core {

const char* time_err_name(TimeErr e) {
  static constexpr auto kNames = [] {  // retired slots 7, 8 stay null
    std::array<const char*, kTimeErrSlots> a{};
#define HL7CORE_X(n, v) a[v] = #n;
    HL7CORE_TIME_ERRORS(HL7CORE_X)
#undef HL7CORE_X
    return a;
  }();
  const auto i = static_cast<unsigned>(e);
  return i < static_cast<unsigned>(kTimeErrSlots) && kNames[i] ? kNames[i] : "?";
}

namespace {
inline std::int64_t days_from_civil(std::int64_t y, unsigned m, unsigned d);
}
// frugal: REQ-020
TimeParser::TimeParser(const Profile& p) {
  for (const RepairRule& r : p.tz.repair)
    if (r.snap_offset_minutes > snap_) snap_ = r.snap_offset_minutes;  // several rules: the widest tolerance
  walkback_ = p.tz.ambiguous_walkback_minutes;
  delay_ = p.tz.max_message_delay_minutes;
  anchor_window_ = p.tz.fold_anchor_window_minutes;
  ambiguous_second_ = p.tz.ambiguous_second;
  half_life_h_ = p.tz.sender_stats_half_life_hours;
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
  if (spans_.empty()) {
    setup_ = TimeErr::no_zone;
  } else {
    for (std::size_t i = 1; i < spans_.size(); ++i)  // backward transitions: the fold windows (TimeResolver)
      if (spans_[i].offset < spans_[i - 1].offset) folds_.push_back({spans_[i].begin, spans_[i - 1].offset - spans_[i].offset});  // per-year index: the first span whose local end is after January 1st of each year (1757 .. 2262)
    year_base_ = 1757;
    for (int y = year_base_; y <= 2263; ++y) {
      const std::int64_t local0 = days_from_civil(y, 1, 1) * 86400;
      std::size_t lo = 0, hi = spans_.size() - 1;
      while (lo < hi) {
        const std::size_t mid = (lo + hi) / 2;
        if (spans_[mid].end + spans_[mid].offset > local0) hi = mid; else lo = mid + 1;
      }
      year_first_.push_back(static_cast<std::uint32_t>(lo));
    }
  }
}

// frugal: ISS-267  Effective fold anchor keys for one fold of fold_minutes (L), derived per fold, never per zone.
// K_eff = min(K, L); D_eff = min(D, L - K_eff), D absent -> L - K_eff; W absent -> max(D_eff, K_eff).
TimeParser::FoldKeys TimeParser::fold_keys(int fold_minutes) const {
  FoldKeys k;
  k.walkback = std::min(walkback_, fold_minutes);
  k.delay = delay_ < 0 ? fold_minutes - k.walkback : std::min(delay_, fold_minutes - k.walkback);
  k.window = anchor_window_ < 0 ? std::max(k.delay, k.walkback) : anchor_window_;
  return k;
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
// frugal: DES-033
template <unsigned Mode>
TimeValue TimeParser::parse_impl(std::string_view s) const {
  TimeValue out;
  auto fail = [&out](TimeErr e) {
    out.err = e;
    out.utc_ns = 0;
    out.offset_minutes = 0;
    out.fold_seconds = 0;
    return out;
  };
  const std::size_t n = s.size();
  const bool has_off = n >= 5 && (s[n - 5] == '+' || s[n - 5] == '-');
  const std::size_t blen = has_off ? n - 5 : n;
  bool fast = false;
  int year = 0, mon = 1, day = 1, hh = 0, mm = 0, ss = 0;  // short forms (DT, YYYY, YYYYMM, ..HH, ..HHMM): start of the period
  std::size_t nd = 14;  // digits present
  bool dok = true;
  const char* b = s.data();
  if constexpr ((Mode & 1u) != 0) {
    if (blen >= 14) {
      std::uint64_t w0, w1;
      std::memcpy(&w0, b, 8);
      std::memcpy(&w1, b + 6, 8);
      const std::uint64_t x0 = w0 ^ 0x3030303030303030ull, x1 = w1 ^ 0x3030303030303030ull;
      const std::uint64_t bad = ((((x0 & 0x7F7F7F7F7F7F7F7Full) + 0x7676767676767676ull) | x0) | (((x1 & 0x7F7F7F7F7F7F7F7Full) + 0x7676767676767676ull) | x1)) & 0x8080808080808080ull;
      if (!bad && !(blen > 14 && static_cast<unsigned>(b[14] - '0') <= 9)) {
        const std::uint64_t t0 = (x0 * 10 + (x0 >> 8)), t1 = (x1 * 10 + (x1 >> 8));  // byte 2i: the pair of digits 2i, 2i+1
        year = static_cast<int>(t0 & 0xFF) * 100 + static_cast<int>((t0 >> 16) & 0xFF);
        mon = static_cast<int>((t0 >> 32) & 0xFF);
        day = static_cast<int>((t0 >> 48) & 0xFF);
        hh = static_cast<int>((t1 >> 16) & 0xFF);
        mm = static_cast<int>((t1 >> 32) & 0xFF);
        ss = static_cast<int>((t1 >> 48) & 0xFF);
        fast = true;
      }
    }
  }
  if (!fast) {
    std::size_t k = 0;
    while (k < blen && k < 15 && static_cast<unsigned>(s[k] - '0') <= 9) ++k;
    if (k < 14) {
      if (k != blen) return fail(TimeErr::bad_char);
      if (k < 4 || (k & 1u) != 0) return fail(TimeErr::too_short);  // only YYYY, YYYYMM, YYYYMMDD, YYYYMMDDHH, YYYYMMDDHHMM
      nd = k;
    } else if (k > 14) {
      return fail(TimeErr::bad_char);
    }
  }
  std::int64_t frac_ns = 0;
  std::int64_t carry_s = 0;  // 1 when a fraction of more than 9 digits rounds up to a whole second
  if (blen > 14) {
    if (s[14] != '.' || blen == 15) return fail(TimeErr::bad_char);  // 1 or more fraction digits
    std::int64_t scale = 100000000;
    for (std::size_t i = 15; i < blen; ++i) {
      const unsigned c = static_cast<unsigned char>(s[i]) - '0';
      if (c > 9) return fail(TimeErr::bad_char);
      if (i < 24) {
        frac_ns += static_cast<std::int64_t>(c) * scale;
        scale /= 10;
      } else if (i == 24 && c >= 5) {  // frugal: ISS-143: the 10th digit rounds half up to 9 digits; the rest only validate
        if (++frac_ns == 1000000000) frac_ns = 0, carry_s = 1;
      }
    }
  }
  if (!fast) {
    year = digits(b, 4, dok);
    if (nd >= 6) mon = digits(b + 4, 2, dok);
    if (nd >= 8) day = digits(b + 6, 2, dok);
    if (nd >= 10) hh = digits(b + 8, 2, dok);
    if (nd >= 12) mm = digits(b + 10, 2, dok);
    if (nd >= 14) ss = digits(b + 12, 2, dok);
  }
  static constexpr int kDays[12] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
  if (year < 1 || mon < 1 || mon > 12 || day < 1 || day > kDays[mon - 1] + (mon == 2 && leap(year) ? 1 : 0))
    return fail(TimeErr::bad_date);
  // Leap second (owner rule, ISS-136): only 23:59:60 on 06-30 / 12-31 is valid; epoch has none, so it is 23:59:59 + 1 s,
  // i.e. the ordinary next-day 00:00:00 local time (local_secs below is exactly that), then zone resolution as usual.
  const bool leap_sec = ss == 60 && hh == 23 && mm == 59 && ((mon == 6 && day == 30) || (mon == 12 && day == 31));
  if (hh > 23 || mm > 59 || (ss > 59 && !leap_sec)) return fail(TimeErr::bad_time);

  const std::int64_t local_secs = days_from_civil(year, static_cast<unsigned>(mon), static_cast<unsigned>(day)) * 86400 +
                                  hh * 3600 + mm * 60 + ss + carry_s;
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
    if constexpr ((Mode & 2u) != 0) {  // the answer lies between the first spans of this year and of the next one
      const int yi = year - year_base_;
      if (yi >= 0 && static_cast<std::size_t>(yi) + 1 < year_first_.size()) {
        lo = year_first_[static_cast<std::size_t>(yi)];
        hi = year_first_[static_cast<std::size_t>(yi) + 1];
      }
    }
    while (lo < hi) {
      const std::size_t mid = (lo + hi) / 2;
      if (spans_[mid].end + spans_[mid].offset > local_secs) hi = mid; else lo = mid + 1;
    }
    const Span& a = spans_[lo];
    const bool in_a = a.begin + a.offset <= local_secs;
    const bool in_b = lo + 1 < spans_.size() && spans_[lo + 1].begin + spans_[lo + 1].offset <= local_secs;
    if (in_a && in_b) {  // fold: the first occurrence (TimeResolver may take the second)
      off_sec = a.offset;
      out.fold_seconds = a.offset - spans_[lo + 1].offset;
    } else if (!in_a && !in_b) {  // gap (a is the span after it, lo >= 1): read with the offset before it, i.e. shifted forward by the gap
      const std::int64_t utc_secs = local_secs - spans_[lo - 1].offset;
      if (utc_secs > kMaxSecs || utc_secs < -kMaxSecs) return fail(TimeErr::out_of_range);
      out.utc_ns = utc_secs * 1000000000 + frac_ns;
      out.offset_minutes = a.offset / 60;
      out.gap_seconds = a.offset - spans_[lo - 1].offset;
      return out;
    } else {
      off_sec = in_a ? a.offset : spans_[lo + 1].offset;
    }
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

// frugal: REQ-020
// frugal: REQ-036
TimeValue TimeParser::parse(std::string_view s) const {
  TimeValue v;
  if (parse_fixed(s, v)) return v;  // frugal: ISS-160
  return parse_impl<3>(s);
}

// frugal: ISS-160  YYYYMMDDHHMMSS[.f{1,9}][+-ZZZZ] (no offset: fixed-offset or UTC profiles only) with an on-grid offset and
// a valid non-leap-second date/time in range: straight-line digits and validation, the same value as parse_impl. Anything
// else (errors included) returns false so parse_impl produces the result.
bool TimeParser::parse_fixed(std::string_view s, TimeValue& out) const {
  const std::size_t n = s.size();
  if (n < 14 || n > 29) return false;
  const char* b = s.data();
  const bool has_off = b[n - 5] == '+' || b[n - 5] == '-';
  const std::size_t blen = has_off ? n - 5 : n;
  if (blen != 14 && (blen < 16 || blen > 24 || b[14] != '.')) return false;
  if (!has_off && (!spans_.empty() || setup_ != TimeErr::ok)) return false;
  constexpr std::uint64_t kZ = 0x3030303030303030ull, kLo7 = 0x7F7F7F7F7F7F7F7Full, kAdd = 0x7676767676767676ull,
                          kHi = 0x8080808080808080ull;
  std::uint64_t w0, w1;
  std::memcpy(&w0, b, 8);
  std::memcpy(&w1, b + 6, 8);
  const std::uint64_t x0 = w0 ^ kZ, x1 = w1 ^ kZ;
  if (((((x0 & kLo7) + kAdd) | x0) | (((x1 & kLo7) + kAdd) | x1)) & kHi) return false;
  const std::uint64_t t0 = x0 * 10 + (x0 >> 8), t1 = x1 * 10 + (x1 >> 8);  // byte 2i: the pair of digits 2i, 2i+1
  const int year = static_cast<int>(t0 & 0xFF) * 100 + static_cast<int>((t0 >> 16) & 0xFF);
  const int mon = static_cast<int>((t0 >> 32) & 0xFF), day = static_cast<int>((t0 >> 48) & 0xFF);
  const int hh = static_cast<int>((t1 >> 16) & 0xFF), mm = static_cast<int>((t1 >> 32) & 0xFF), ss = static_cast<int>((t1 >> 48) & 0xFF);
  static constexpr int kDays[12] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
  if (year < 1 || mon < 1 || mon > 12 || day < 1 || day > kDays[mon - 1] + (mon == 2 && leap(year) ? 1 : 0)) return false;
  if (hh > 23 || mm > 59 || ss > 59) return false;
  std::int64_t frac_ns = 0;
  if (blen > 14) {
    for (std::size_t i = 15; i < blen; ++i) {
      const unsigned c = static_cast<unsigned char>(b[i]) - '0';
      if (c > 9) return false;
      frac_ns = frac_ns * 10 + c;
    }
    static constexpr std::int64_t kScale[10] = {1000000000, 100000000, 10000000, 1000000, 100000, 10000, 1000, 100, 10, 1};
    frac_ns *= kScale[blen - 15];
  }
  int off_sec = fixed_min_ * 60;
  if (has_off) {
    std::uint32_t w2;
    std::memcpy(&w2, b + n - 4, 4);
    const std::uint32_t x2 = w2 ^ 0x30303030u;
    if (((((x2 & 0x7F7F7F7Fu) + 0x76767676u) | x2) & 0x80808080u) != 0) return false;
    const std::uint32_t t2 = x2 * 10 + (x2 >> 8);
    const int oh = static_cast<int>(t2 & 0xFF), om = static_cast<int>((t2 >> 16) & 0xFF);
    const int mag = oh * 60 + om;
    if (oh > 23 || om > 59 || mag % 15 != 0) return false;
    off_sec = (b[blen] == '-' ? -mag : mag) * 60;
  }
  const std::int64_t utc_secs = days_from_civil(year, static_cast<unsigned>(mon), static_cast<unsigned>(day)) * 86400 +
                                hh * 3600 + mm * 60 + ss - off_sec;
  if (utc_secs > kMaxSecs || utc_secs < -kMaxSecs) return false;
  out.err = TimeErr::ok;
  out.fold_seconds = 0;
  out.utc_ns = utc_secs * 1000000000 + frac_ns;
  out.offset_minutes = off_sec / 60;
  return true;
}
TimeValue TimeParser::parse_reference(std::string_view s) const { return parse_impl<0>(s); }

// frugal: REQ-020
bool TimeParser::fold_at(std::int64_t utc_ns, Fold& f) const {
  if (folds_.empty()) return false;
  const std::int64_t u = utc_ns / 1000000000 - (utc_ns % 1000000000 < 0);  // floor seconds
  std::size_t lo = 0, hi = folds_.size();  // the first window whose end is after u
  while (lo < hi) {
    const std::size_t mid = (lo + hi) / 2;
    if (folds_[mid].transition_s + folds_[mid].seconds > u) hi = mid; else lo = mid + 1;
  }
  if (lo == folds_.size() || folds_[lo].transition_s - folds_[lo].seconds > u) return false;
  f = folds_[lo];
  return true;
}

// frugal: ISS-160  the same binary search as fold_at; [lo, hi) is the run of seconds that search maps to the same answer
bool TimeParser::fold_span(std::int64_t u, Fold& f, std::int64_t& lo_s, std::int64_t& hi_s) const {
  constexpr std::int64_t kMin = std::numeric_limits<std::int64_t>::min(), kMax = std::numeric_limits<std::int64_t>::max();
  std::size_t lo = 0, hi = folds_.size();  // the first window whose end is after u
  while (lo < hi) {
    const std::size_t mid = (lo + hi) / 2;
    if (folds_[mid].transition_s + folds_[mid].seconds > u) hi = mid; else lo = mid + 1;
  }
  const std::int64_t prev_end = lo > 0 ? folds_[lo - 1].transition_s + folds_[lo - 1].seconds : kMin;
  if (lo == folds_.size()) {
    lo_s = prev_end, hi_s = kMax;
    return false;
  }
  const std::int64_t start = folds_[lo].transition_s - folds_[lo].seconds;
  if (start > u) {
    lo_s = prev_end, hi_s = start;
    return false;
  }
  lo_s = std::max(start, prev_end), hi_s = folds_[lo].transition_s + folds_[lo].seconds;
  f = folds_[lo];
  return true;
}

namespace {
constexpr std::int64_t kNs = 1000000000, kMinNs = 60 * kNs;
inline void take_second(TimeValue& v) {
  v.utc_ns += static_cast<std::int64_t>(v.fold_seconds) * kNs;
  v.offset_minutes -= v.fold_seconds / 60;
}
}  // namespace

// frugal: ISS-267  DES-049 rules 1, 4 and 6 for one content value: reads the message's anchor only
// frugal: DES-049
// frugal: REQ-020
TimeResolver::Rule TimeResolver::resolve_inplace(TimeValue& v) const {   // frugal: ISS-259
  if (!v.ok()) return Rule::none;
  if (v.fold_seconds <= 0) return Rule::exact;  // rule 1 (or no fold)
  if (msg_.have && msg_.near) {
    if (msg_.fold && v.utc_ns == msg_.first_ns) {  // MSH-7's own wall time: MSH-7's occurrence
      if (msg_.a_ns != v.utc_ns) take_second(v);
      return Rule::anchor;
    }
    const TimeParser::FoldKeys k = tp_->fold_keys(v.fold_seconds / 60);  // rule 4: (A - D_eff, A + K_eff]
    const std::int64_t lo = msg_.a_ns - k.delay * kMinNs, hi = msg_.a_ns + k.walkback * kMinNs;
    if (v.utc_ns > lo && v.utc_ns <= hi) return Rule::anchor;
    const std::int64_t s = v.utc_ns + static_cast<std::int64_t>(v.fold_seconds) * kNs;
    if (s > lo && s <= hi) {
      take_second(v);
      return Rule::anchor;
    }
  }
  if (tp_->ambiguous_default_second()) take_second(v);  // rule 6 (ISS-268: rule 5 before it; ISS-269: fold_unresolved)
  return Rule::unresolved;
}

// frugal: ISS-267  rule 2: the anchor is in a fold window, or within W (of that window's L) of one; through the ISS-160 memo
bool TimeResolver::near_window(std::int64_t a_ns) {
  const std::int64_t u = a_ns / kNs - (a_ns % kNs < 0);  // floor seconds, as fold_at
  if (u < span_lo_ || u >= span_hi_) span_in_ = tp_->fold_span(u, span_fold_, span_lo_, span_hi_);
  if (span_in_) return true;
  constexpr std::int64_t kMaxW = 1440 * 60;  // the largest W (seconds): a farther neighbour is never near
  TimeParser::Fold f;
  if (span_lo_ != std::numeric_limits<std::int64_t>::min() && u - span_lo_ <= kMaxW && tp_->fold_at((span_lo_ - 1) * kNs, f) &&
      a_ns - (f.transition_s + f.seconds) * kNs <= tp_->fold_keys(f.seconds / 60).window * kMinNs)
    return true;
  return span_hi_ != std::numeric_limits<std::int64_t>::max() && span_hi_ - u <= kMaxW && tp_->fold_at(span_hi_ * kNs, f) &&
         (f.transition_s - f.seconds) * kNs - a_ns <= tp_->fold_keys(f.seconds / 60).window * kMinNs;
}

// frugal: ISS-267
TimeResolver::Anchor TimeResolver::begin_message(const Message& m) {
  if (m.segment_count() == 0) return begin_message({}, {}, {});
  const Separators& sp = m.separators();
  const std::string_view f7 = m.field(0, 7);
  std::size_t e = 0;
  while (e < f7.size() && f7[e] != sp.rep && f7[e] != sp.comp) ++e;
  return begin_message(f7.substr(0, e), m.field(0, 3), m.field(0, 4), m.field(0, 10));
}

// frugal: ISS-267  DES-049 rules 1-3 for MSH-7, once per message
// frugal: DES-049
TimeResolver::Anchor TimeResolver::begin_message(std::string_view msh7, std::string_view msh3, std::string_view msh4,
                                                 std::string_view msh10) {
  // frugal: ISS-267  idempotent per message: the same MSH-7, MSH-3, MSH-4 and MSH-10 (control ID) texts as the message begun last
  // (not rolled back, no reset since) are that message again, or its resend: no-op, the first outcome. A different MSH-10 is
  // another message and begins normally. MSH-10 serves identity only, never order (DES-049). An empty MSH-10 falls back to the
  // three texts: another message with the same three (several in one MSH-7 second) is then a no-op too, which equals running
  // it (d = 0 is in order and teaches nothing) except a cold start taken as `second`, which a rerun would make a sticky fold
  // step with the same times.
  make_key(next_key_, msh3, msh4);
  if (begun_ && next_key_ == key_ && msh7 == std::string_view(begun_msh7_) &&
      (msh10.empty() || msh10 == std::string_view(begun_msh10_)))
    return begun_out_;
  begun_msh7_.assign(msh7.data(), msh7.size());  // reused capacity: no allocation once grown
  begun_msh10_.assign(msh10.data(), msh10.size());
  key_.swap(next_key_);
  begun_ = true;
  return begun_out_ = begin_impl(msh7);
}

// frugal: ISS-267  DES-049 rules 1-3 for MSH-7 (key_ holds the sender)
TimeResolver::Anchor TimeResolver::begin_impl(std::string_view msh7) {
  ++epoch_;
  undo_msg_ = msg_;
  undo_sender_ = false;
  msg_ = {};
  if (msh7.size() != msh7_n_ || std::memcmp(msh7.data(), msh7_text_, msh7.size()) != 0) {
    msh7_ = tp_->parse(msh7);
    if (msh7.size() <= sizeof msh7_text_) {
      if (!msh7.empty()) std::memcpy(msh7_text_, msh7.data(), msh7.size());
      msh7_n_ = msh7.size();
    } else {
      msh7_n_ = static_cast<std::size_t>(-1);
    }
  }
  const TimeValue& v = msh7_;
  if (!v.ok() || v.offset_minutes < -1440 || v.offset_minutes > 1440) return Anchor::missing;  // as dt_token: bad_offset
  msg_.have = true;
  msg_.a_ns = v.utc_ns;
  msg_.near = near_window(v.utc_ns);
  // the sender's entry (every anchor: outside the fold windows it learns delay and gap)
  const auto [it, inserted] = senders_.try_emplace(key_);
  Sender& s = it->second;
  undo_sender_ = true;
  undo_inserted_ = inserted;
  undo_old_ = s;
  const bool fresh = inserted || !s.anchored;  // frugal: ISS-268  no MSH-7 history
  if (!span_in_) {  // outside every fold window: exact, unambiguous steps
    const Anchor out = msg_.near ? Anchor::outside : Anchor::far;
    if (fresh) {
      s.last_ns = v.utc_ns;
      s.anchored = true;
      return out;
    }
    const std::int64_t d = s.last_ns - v.utc_ns;
    if (d > 0) {
      const int lz = zone_fold_seconds(v.utc_ns / kNs - (v.utc_ns % kNs < 0));
      if (d > tp_->fold_keys(lz / 60).walkback * kMinNs) {  // a late message: P kept
        if (d < static_cast<std::int64_t>(lz) * kNs) learn(s.delay, d, v.utc_ns);  // else not learned (ISS-269 hook)
        return out;
      }
    } else if (d < 0) {
      learn(s.gap, -d, v.utc_ns);
    }
    s.last_ns = v.utc_ns;
    s.anchored = true;
    return out;
  }
  // in a fold window
  const TimeParser::Fold f = span_fold_;
  const TimeParser::FoldKeys k = tp_->fold_keys(f.seconds / 60);
  if (v.fold_seconds <= 0) {  // rule 1
    s.last_ns = v.utc_ns;
    s.anchored = true;
    if (v.utc_ns >= f.transition_s * kNs) s.sticky = true, s.sticky_s = f.transition_s;
    return Anchor::exact;
  }
  const std::int64_t F = v.utc_ns, L = static_cast<std::int64_t>(v.fold_seconds) * kNs, S = F + L;
  const std::int64_t K = k.walkback * kMinNs;
  msg_.fold = true;
  msg_.fold_seconds = v.fold_seconds;
  msg_.first_ns = F;
  if (fresh) {  // no history: rule 6 for MSH-7
    msg_.a_ns = tp_->ambiguous_default_second() ? S : F;
    s.last_ns = msg_.a_ns;
    s.anchored = true;
    return Anchor::first_seen;
  }
  if (s.sticky && s.sticky_s == f.transition_s) {
    msg_.a_ns = S;
    if (S < s.last_ns - K) return Anchor::out_of_order;  // ISS-269 hook; P kept
    s.last_ns = S;
    return Anchor::sticky;
  }
  const std::int64_t gap = decayed(s.gap, F);
  const std::int64_t delay = s.delay.v_ns >= 0 ? decayed(s.delay, F) : k.delay * kMinNs;  // cold start: D_eff
  Anchor out = Anchor::in_order;
  switch (fold_step_of(F, s.last_ns, L, K, delay, gap)) {
    case Step::in_order:
      msg_.a_ns = F;
      break;
    case Step::out_of_order:
      msg_.a_ns = F;
      return Anchor::out_of_order;  // ISS-269 hook; P kept, not sticky
    case Step::ambiguous:
      msg_.a_ns = tp_->ambiguous_default_second() ? S : F;
      return Anchor::ambiguous;  // rule 6; P kept, not sticky
    case Step::fold_step:
      msg_.a_ns = S;
      s.sticky = true, s.sticky_s = f.transition_s;
      out = Anchor::fold_step;
      break;
  }
  s.last_ns = msg_.a_ns;
  s.anchored = true;
  return out;
}

// frugal: ISS-268  rule 3 a-d: d <= K in order; d <= delay: out of order when d < L - G, else ambiguous; S - P <= G a fold step;
// else out of order
TimeResolver::Step TimeResolver::fold_step_of(std::int64_t F, std::int64_t P, std::int64_t L, std::int64_t K, std::int64_t delay,
                                              std::optional<std::int64_t> gap) {
  const std::int64_t d = P - F, G = std::max(gap.value_or(0), K);
  if (d <= K) return Step::in_order;
  if (d <= delay) return d < L - G ? Step::out_of_order : Step::ambiguous;  // as late as a fold step looks: nothing tells them apart
  if (F + L - P <= G) return Step::fold_step;
  return Step::out_of_order;
}

// frugal: ISS-267  a decaying maximum read at the MSH-7 time at_ns (no decay backwards); 0 when not learned
std::int64_t TimeResolver::decayed(const Stat& s, std::int64_t at_ns) const {
  if (s.v_ns < 0) return 0;
  if (at_ns <= s.at_ns) return s.v_ns;
  const double hl_ns = static_cast<double>(tp_->sender_stats_half_life_hours()) * 3600.0 * 1e9;
  return static_cast<std::int64_t>(static_cast<double>(s.v_ns) * std::exp2(-static_cast<double>(at_ns - s.at_ns) / hl_ns));
}

// frugal: ISS-267
void TimeResolver::learn(Stat& s, std::int64_t v_ns, std::int64_t at_ns) const {
  if (s.v_ns < 0 || v_ns > decayed(s, at_ns)) s = {v_ns, at_ns};
}

// frugal: ISS-267  outside every window: the nearer neighbouring fold's length (the memo holds u_s), else 3600
int TimeResolver::zone_fold_seconds(std::int64_t u_s) const {
  TimeParser::Fold p, n;
  const bool hp = span_lo_ != std::numeric_limits<std::int64_t>::min() && tp_->fold_at((span_lo_ - 1) * kNs, p);
  const bool hn = span_hi_ != std::numeric_limits<std::int64_t>::max() && tp_->fold_at(span_hi_ * kNs, n);
  if (hp && (!hn || u_s - span_lo_ <= span_hi_ - u_s)) return p.seconds;
  return hn ? n.seconds : 3600;
}

// frugal: ISS-267  length-prefixed MSH-3, then MSH-4
void TimeResolver::make_key(std::string& k, std::string_view msh3, std::string_view msh4) {
  k.clear();
  const std::uint32_t n3 = static_cast<std::uint32_t>(msh3.size());
  k.append(reinterpret_cast<const char*>(&n3), sizeof n3).append(msh3).append(msh4);
}

// frugal: ISS-267
TimeResolver::SenderStats TimeResolver::sender_stats(std::string_view msh3, std::string_view msh4, std::int64_t at_ns) const {
  std::string k;
  make_key(k, msh3, msh4);
  SenderStats out;
  if (const auto it = senders_.find(k); it != senders_.end()) {
    if (it->second.delay.v_ns >= 0) out.delay_ns = decayed(it->second.delay, at_ns);
    if (it->second.gap.v_ns >= 0) out.gap_ns = decayed(it->second.gap, at_ns);
  }
  return out;
}

// frugal: ISS-267
bool TimeResolver::rollback(Mark m) {
  if (epoch_ == m.epoch) return true;
  if (epoch_ != m.epoch + 1) return false;
  msg_ = undo_msg_;
  if (undo_sender_) {
    if (const auto it = senders_.find(key_); it != senders_.end()) {
      if (undo_inserted_) senders_.erase(it);
      else it->second = undo_old_;
    }
    undo_sender_ = false;
  }
  epoch_ = m.epoch;
  begun_ = false;  // the message may begin again
  return true;
}

// frugal: ISS-267
void TimeResolver::reset() {
  senders_.clear();
  msg_ = {};
  undo_sender_ = false;
  begun_ = false;
  epoch_ += 2;  // a mark taken before cannot roll back across a reset
}

}  // namespace hl7core
