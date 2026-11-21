// The zone a TimeParser reads offset-less times in, and its fold/repair tolerances: plain data, no dependencies. A Site holds one
// (Site::tz, filled by the site loader); TimeParser takes it directly, so parsers/ never includes sites/. Layer: parsers.
// frugal: ISS-402
#pragma once

#include <string>
#include <vector>

namespace hl7core {

struct RepairRule {
  int snap_offset_minutes = 0;
};

struct TzSpec {
  std::string zone;                 // IANA name (empty when a fixed offset is given)
  bool fixed = false;
  int fixed_offset_minutes = 0;
  std::vector<RepairRule> repair;
  int ambiguous_walkback_minutes = 5;  // 0..60: TimeResolver's walk-back tolerance in a DST fold (ISS-119)
  // frugal: ISS-267  fold anchor keys; -1 = absent (TimeParser derives the default per zone from its fold table)
  int max_message_delay_minutes = -1;     // 0..60
  int fold_anchor_window_minutes = -1;    // 0..1440
  bool ambiguous_second = false;          // ambiguous_default: "second" (true) or "first" (false, default)
  int sender_stats_half_life_hours = 24;  // 1..8760: half-life of a sender's learned delay and gap (DES-049 rule 3)
};

}  // namespace hl7core
