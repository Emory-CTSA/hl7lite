// The reference anchor resolver (ISS-267, DES-049 rules 1-4 and 6) with no ISS-160 window memo: fold_at() per anchor and a
// sampled search for a fold window within W (rule 2), a std::map of senders, snapshots by copy. The oracle of TimeResolver.
#pragma once

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <map>
#include <string>
#include <string_view>

#include "hl7core/parse/parsers/time.hpp"

namespace time_ref {

// frugal: verifies ISS-267
struct RefAnchor {
  static constexpr std::int64_t kNs = 1000000000, kMin = 60 * kNs;
  struct Stat {
    std::int64_t v = -1, at = 0;  // a decaying maximum; v < 0: not learned
  };
  struct Sender {
    std::int64_t last = 0, sticky_window = 0;
    bool sticky = false;
    Stat delay, gap;
  };
  std::int64_t decayed(const Stat& s, std::int64_t t) const {
    if (s.v < 0) return 0;
    if (t <= s.at) return s.v;
    const double hl = static_cast<double>(tp->sender_stats_half_life_hours()) * 3600.0 * 1e9;
    return static_cast<std::int64_t>(static_cast<double>(s.v) * std::exp2(-static_cast<double>(t - s.at) / hl));
  }
  void learn(Stat& s, std::int64_t v, std::int64_t t) const {
    if (s.v < 0 || v > decayed(s, t)) s = {v, t};
  }
  // the fold length of the fold window nearest t (outside every window), else 3600
  int zone_fold_seconds(std::int64_t t) const {
    hl7core::TimeParser::Fold f, p, n;
    std::int64_t lo = 0, hi = 0;
    const std::int64_t u = t / kNs - (t % kNs < 0);
    tp->fold_span(u, f, lo, hi);  // outside: [lo, hi) runs from the previous window's end to the next window's start
    const bool hp = lo != std::numeric_limits<std::int64_t>::min() && tp->fold_at((lo - 1) * kNs, p);
    const bool hn = hi != std::numeric_limits<std::int64_t>::max() && tp->fold_at(hi * kNs, n);
    if (hp && (!hn || u - lo <= hi - u)) return p.seconds;
    return hn ? n.seconds : 3600;
  }
  explicit RefAnchor(const hl7core::TimeParser& p) : tp(&p) {}
  const hl7core::TimeParser* tp;
  std::map<std::string, Sender> senders;
  bool have = false, near = false, fold = false;
  std::int64_t a = 0, first = 0;
  // the message begun last (begin is idempotent per message); a restore after a rollback clears `begun`
  bool begun = false;
  std::string begun_msh7, begun_key;
  void reset() {
    senders.clear();
    have = near = fold = false;
    begun = false;
  }
  // rule 2: in a window, or some window within its W; windows are at least 60 minutes long, so 15-minute samples find each
  bool near_of(std::int64_t t) const {
    hl7core::TimeParser::Fold f;
    if (tp->fold_at(t, f)) return true;
    for (std::int64_t s = t - 1441 * kMin; s <= t + 1441 * kMin; s += 15 * kMin) {
      if (!tp->fold_at(s, f)) continue;
      const std::int64_t b = (f.transition_s - f.seconds) * kNs, e = (f.transition_s + f.seconds) * kNs;
      if ((t < b ? b - t : t - e) <= tp->fold_keys(f.seconds / 60).window * kMin) return true;
    }
    return false;
  }
  // MSH-7 (component 1 of the first repetition), MSH-3, MSH-4
  void begin(std::string_view msh7, std::string_view msh3, std::string_view msh4) {
    const std::string key = std::string(msh3) + '\x1f' + std::to_string(msh3.size()) + '\x1f' + std::string(msh4);
    if (begun && begun_msh7 == msh7 && begun_key == key) return;
    begun = true, begun_msh7 = std::string(msh7), begun_key = key;
    have = near = fold = false;
    const hl7core::TimeValue v = tp->parse_reference(msh7);
    if (!v.ok() || v.offset_minutes < -1440 || v.offset_minutes > 1440) return;
    have = true;
    a = v.utc_ns;
    near = near_of(a);
    const bool fresh = senders.find(key) == senders.end();
    Sender& s = senders[key];
    hl7core::TimeParser::Fold f;
    if (!tp->fold_at(a, f)) {  // outside every window: learn
      if (fresh) {
        s.last = a;
        return;
      }
      const std::int64_t d = s.last - a;
      if (d > 0) {
        const int lz = zone_fold_seconds(a);
        if (d > tp->fold_keys(lz / 60).walkback * kMin) {
          if (d < lz * kNs) learn(s.delay, d, a);
          return;
        }
      } else if (d < 0) {
        learn(s.gap, -d, a);
      }
      s.last = a;
      return;
    }
    const hl7core::TimeParser::FoldKeys k = tp->fold_keys(f.seconds / 60);
    if (v.fold_seconds == 0) {
      s.last = a;
      if (a >= f.transition_s * kNs) s.sticky = true, s.sticky_window = f.transition_s;
      return;
    }
    fold = true;
    first = v.utc_ns;
    const std::int64_t F = v.utc_ns, L = std::int64_t{v.fold_seconds} * kNs, S = F + L, K = k.walkback * kMin;
    if (fresh) {
      a = tp->ambiguous_default_second() ? S : F;
      s.last = a;
      return;
    }
    if (s.sticky && s.sticky_window == f.transition_s) {
      a = S;
      if (S >= s.last - K) s.last = S;
      return;
    }
    const std::int64_t d = s.last - F, G = std::max(decayed(s.gap, F), K);
    const std::int64_t delay = s.delay.v >= 0 ? decayed(s.delay, F) : k.delay * kMin;
    if (d <= K) {
      a = F, s.last = F;
    } else if (d <= delay) {
      a = d < L - G || !tp->ambiguous_default_second() ? F : S;
    } else if (S - s.last <= G) {
      a = S, s.last = S, s.sticky = true, s.sticky_window = f.transition_s;
    } else {
      a = F;
    }
  }
  hl7core::TimeValue resolve(hl7core::TimeValue v) const {
    if (!v.ok() || v.fold_seconds == 0) return v;
    const std::int64_t S = v.utc_ns + std::int64_t{v.fold_seconds} * kNs;
    bool second = tp->ambiguous_default_second();
    if (have && near) {
      const hl7core::TimeParser::FoldKeys k = tp->fold_keys(v.fold_seconds / 60);
      const std::int64_t lo = a - k.delay * kMin, hi = a + k.walkback * kMin;
      if (fold && v.utc_ns == first) second = a != first;
      else if (v.utc_ns > lo && v.utc_ns <= hi) second = false;
      else if (S > lo && S <= hi) second = true;
    }
    if (second) v.utc_ns = S, v.offset_minutes -= v.fold_seconds / 60;
    return v;
  }
};

}  // namespace time_ref
