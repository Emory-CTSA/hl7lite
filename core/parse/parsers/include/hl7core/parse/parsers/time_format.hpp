// Epoch ns -> text in a site's zone, with the zone rules parsing uses (TimeParser's spans, the site's fixed offset): ISS-556 (owner
// review 2026-11-28; was computed in Python from zoneinfo, ISS-132, ISS-244, ISS-245). Layer: parsers.
//   iso: YYYY-MM-DDTHH:MM:SS[.f] then Z (UTC: the utc zone, a site without a zone, a fixed offset of 0) or +hh:mm
//   hl7: YYYYMMDDHHMMSS[.f]+hhmm
// The fraction has its trailing zeros trimmed (none when 0). The offset printed is floor(offset seconds / 60) as +-hh mm; the local
// time is shifted by the whole offset in seconds (a zone's LMT offset of -17762 s prints -04:57 and shifts by -4:56:02).
// frugal: ISS-556
#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>

#include "hl7core/parse/parsers/time.hpp"
#include "hl7core/parse/parsers/time_zone.hpp"

namespace hl7core {

enum class TimeStyle : std::uint8_t { iso = 0, hl7 = 1 };

class TimeFormatter {
 public:
  static constexpr std::size_t kTextMax = 40;   // bytes one formatted value takes at most
  // tz: the site's zone (Site::tz); nullptr: UTC. A named zone builds its TimeParser once (an unknown zone formats as +00:00).
  explicit TimeFormatter(const TzSpec* tz);
  // INT64_MIN (null): 0, nothing written; else the text (not NUL-terminated) in out[0, n), n <= kTextMax
  std::size_t format(std::int64_t ns, TimeStyle style, char* out) const;
  int offset_seconds(std::int64_t utc_s) const;   // the zone's UTC offset at UTC second utc_s

 private:
  bool z_ = true;     // iso writes Z for the offset
  int fixed_s_ = 0;   // a fixed offset in seconds (UTC: 0)
  std::unique_ptr<TimeParser> tp_;   // a named zone
};

}  // namespace hl7core
