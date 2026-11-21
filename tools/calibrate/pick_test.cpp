// Synthetic-timing test of the calibrator's median rule (ISS-410): no measurement, so it cannot be flaky on a loaded host.
// frugal: verifies ISS-410
#include <cstdio>

#include "pick.hpp"

using hl7core_calibrate::median_pick;

static int g_fail = 0;
#define CHECK(c) do { if (!(c)) { std::printf("FAIL %s:%d %s\n", __FILE__, __LINE__, #c); ++g_fail; } } while (0)

int main() {
  CHECK(median_pick({}) == 0);
  CHECK(median_pick({7}) == 7);
  CHECK(median_pick({1, 0, 2, 1, 1}) == 1);
  CHECK(median_pick({0, 1, 2}) == 1);
  // up to two outlier runs of five never move the pick
  CHECK(median_pick({32, 4, 4, 0, 4}) == 4);
  CHECK(median_pick({8, 8, 64, 1, 8}) == 8);
  // order of the runs does not matter
  CHECK(median_pick({2, 0, 1, 1, 0}) == median_pick({0, 0, 1, 1, 2}));
  CHECK(hl7core_calibrate::kRuns % 2 == 1 && hl7core_calibrate::kRuns >= 3);
  if (!g_fail) std::puts("pick_test ok");
  return g_fail ? 1 : 0;
}
