// The pre-ISS-160 TimeResolver (a fold_at() binary search per value, no window cache): the oracle of the cached resolver.
#pragma once

#include <cstdint>

#include "hl7core/time.hpp"

namespace time_ref {

// frugal: verifies ISS-160
struct RefResolver {
  explicit RefResolver(const hl7core::TimeParser& p) : tp(&p) {}
  const hl7core::TimeParser* tp;
  std::int64_t last_ns = 0, window_s = 0;
  bool have = false, sticky = false;
  void reset() { have = sticky = false; }
  hl7core::TimeValue resolve(hl7core::TimeValue v) {
    if (!v.ok()) return v;
    hl7core::TimeParser::Fold f;
    if (!tp->fold_at(v.utc_ns, f)) {
      reset();
      return v;
    }
    const bool same = have && window_s == f.transition_s;
    if (!same) sticky = false, window_s = f.transition_s;
    if (v.fold_seconds > 0) {
      const std::int64_t tol = static_cast<std::int64_t>(tp->walkback_minutes()) * 60 * 1000000000;
      if (same && (sticky || v.utc_ns < last_ns - tol)) {
        v.utc_ns += static_cast<std::int64_t>(v.fold_seconds) * 1000000000;
        v.offset_minutes -= v.fold_seconds / 60;
        sticky = true;
      }
    } else if (v.utc_ns >= f.transition_s * 1000000000) {
      sticky = true;
    }
    have = true;
    last_ns = v.utc_ns;
    return v;
  }
};

}  // namespace time_ref
