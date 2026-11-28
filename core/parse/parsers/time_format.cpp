// frugal: ISS-556  see hl7core/parse/parsers/time_format.hpp
#include "hl7core/parse/parsers/time_format.hpp"

#include <limits>

namespace hl7core {
namespace {

std::int64_t floor_div(std::int64_t a, std::int64_t b) { return a / b - ((a % b != 0) && ((a < 0) != (b < 0))); }

// days since 1970-01-01 -> civil date (proleptic Gregorian; H. Hinnant's civil_from_days)
void civil_from_days(std::int64_t z, std::int64_t& y, unsigned& m, unsigned& d) {
  z += 719468;
  const std::int64_t era = floor_div(z, 146097);
  const auto doe = static_cast<unsigned>(z - era * 146097);
  const unsigned yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
  const unsigned doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
  const unsigned mp = (5 * doy + 2) / 153;
  d = doy - (153 * mp + 2) / 5 + 1;
  m = mp < 10 ? mp + 3 : mp - 9;
  y = static_cast<std::int64_t>(yoe) + era * 400 + (m <= 2);
}

char* digits(char* p, std::uint64_t v, int n) {
  for (int i = n - 1; i >= 0; --i, v /= 10) p[i] = static_cast<char>('0' + v % 10);
  return p + n;
}

}  // namespace

// frugal: ISS-556
TimeFormatter::TimeFormatter(const TzSpec* tz) {
  if (!tz) return;
  if (tz->fixed) {
    fixed_s_ = tz->fixed_offset_minutes * 60;
    z_ = fixed_s_ == 0;
  } else if (!tz->zone.empty()) {
    tp_ = std::make_unique<TimeParser>(*tz);
    z_ = false;
  }
}

int TimeFormatter::offset_seconds(std::int64_t utc_s) const { return tp_ ? tp_->utc_offset_seconds(utc_s) : fixed_s_; }

// frugal: ISS-556
std::size_t TimeFormatter::format(std::int64_t ns, TimeStyle style, char* out) const {
  if (ns == std::numeric_limits<std::int64_t>::min()) return 0;
  constexpr std::int64_t kNs = 1'000'000'000, kDayNs = 86'400 * kNs;
  const int off = offset_seconds(floor_div(ns, kNs));
  const auto local = static_cast<std::int64_t>(static_cast<std::uint64_t>(ns) + static_cast<std::uint64_t>(std::int64_t{off} * kNs));
  const std::int64_t days = floor_div(local, kDayNs);
  const std::int64_t tod = local - days * kDayNs;   // 0 .. one day of ns
  std::int64_t y;
  unsigned mo, d;
  civil_from_days(days, y, mo, d);
  const bool iso = style == TimeStyle::iso;
  char* p = out;
  if (y < 0) *p++ = '-';
  p = digits(p, static_cast<std::uint64_t>(y < 0 ? -y : y), y > 9999 || y < -9999 ? 5 : 4);
  if (iso) *p++ = '-';
  p = digits(p, mo, 2);
  if (iso) *p++ = '-';
  p = digits(p, d, 2);
  if (iso) *p++ = 'T';
  const std::int64_t secs = tod / kNs;
  p = digits(p, static_cast<std::uint64_t>(secs / 3600), 2);
  if (iso) *p++ = ':';
  p = digits(p, static_cast<std::uint64_t>(secs / 60 % 60), 2);
  if (iso) *p++ = ':';
  p = digits(p, static_cast<std::uint64_t>(secs % 60), 2);
  if (std::int64_t frac = tod % kNs; frac != 0) {
    int n = 9;
    while (frac % 10 == 0) frac /= 10, --n;
    *p++ = '.';
    p = digits(p, static_cast<std::uint64_t>(frac), n);
  }
  if (iso && z_) {
    *p++ = 'Z';
  } else {
    const std::int64_t m = floor_div(off, 60);
    const std::uint64_t a = static_cast<std::uint64_t>(m < 0 ? -m : m);
    *p++ = m < 0 ? '-' : '+';
    p = digits(p, a / 60, 2);
    if (iso) *p++ = ':';
    p = digits(p, a % 60, 2);
  }
  return static_cast<std::size_t>(p - out);
}

}  // namespace hl7core
