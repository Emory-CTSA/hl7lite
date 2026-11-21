// Median of the picks of repeated calibration runs (ISS-410). Header-only and free of product includes so a test can compile it alone.
// frugal: ISS-410
#pragma once
#include <algorithm>
#include <cstddef>
#include <vector>

namespace hl7core_calibrate {

// Policy constant, not a measured one: each run is already a min-of-repetitions, but one run can still land on a neighbouring pick when the
// host is busy. The median of an odd number of runs ignores up to (kRuns - 1) / 2 such outlier runs; 5 is the smallest odd count that
// ignores two (3 ignores one), and the repeats stay within the configure-time budget. Independent of the host.
constexpr int kRuns = 5;

// The median of `picks` (the upper middle one for an even count); 0 for an empty list.
inline unsigned median_pick(std::vector<unsigned> picks) {
  if (picks.empty()) return 0;
  std::sort(picks.begin(), picks.end());
  return picks[picks.size() / 2];
}

}  // namespace hl7core_calibrate
