// tod engine (ISS-079): TM -> nanoseconds since midnight + digits given + zone offset. Boundary values, offsets and repair, the SWAR parse
// against the scalar oracle (exhaustive for HHMMSS shapes, random soup), bulk decode with companions and counters. The generic engine
// conformance (engine_test.cpp) covers the Engine interface (exact buffers, capacities, bad positions).
#include <catch2/catch_test_macros.hpp>

#include <cstdint>
#include <cstdio>
#include <random>
#include <string>

#include "hl7core/parse/dispatch/engines/registry.hpp"
#include "hl7core/parse/sites/profile.hpp"

using namespace hl7core;
using std::string;

namespace {
constexpr std::int64_t kSec = 1000000000;
}

// frugal: verifies ISS-079
TEST_CASE("tod: forms, boundaries and companions") {
  struct Case { const char* s; std::int64_t ns; unsigned digits; int off; };
  const Case ok[] = {
      {"00", 0, 2, kNoZone},
      {"23", 23 * 3600 * kSec, 2, kNoZone},
      {"0000", 0, 4, kNoZone},
      {"2359", (23 * 3600 + 59 * 60) * kSec, 4, kNoZone},
      {"000000", 0, 6, kNoZone},
      {"235959", 86399 * kSec, 6, kNoZone},
      {"235959.9999", 86399 * kSec + 999900000, 10, kNoZone},
      {"000000.0", 0, 7, kNoZone},
      {"123456.7", (12 * 3600 + 34 * 60 + 56) * kSec + 700000000, 7, kNoZone},
      {"12+0100", 12 * 3600 * kSec, 2, 60},
      {"1200-0500", 12 * 3600 * kSec, 4, -300},
      {"120000+0000", 12 * 3600 * kSec, 6, 0},
      {"120000-0000", 12 * 3600 * kSec, 6, 0},
      {"120000.25+0530", 12 * 3600 * kSec + 250000000, 8, 330},
      {"235959.9999-1200", 86399 * kSec + 999900000, 10, -720},
      {"000000+2345", 0, 6, 23 * 60 + 45},
  };
  const Tod tod;
  for (const Case& c : ok) {
    INFO(c.s);
    const TodValue v = parse_tod(c.s), r = parse_tod_reference(c.s);
    REQUIRE(v.ok());
    CHECK(v == r);
    CHECK(v.ns == c.ns);
    CHECK(v.digits == c.digits);
    CHECK(v.offset_minutes == c.off);
    CHECK(tod.reference(c.s).value == c.ns);
  }
  // errors by class
  struct Bad { const char* s; TimeErr e; };
  const Bad bad[] = {
      {"", TimeErr::too_short}, {"1", TimeErr::too_short}, {"123", TimeErr::too_short}, {"12345", TimeErr::too_short},
      {"+0100", TimeErr::too_short}, {"1234567", TimeErr::bad_char}, {"12345678", TimeErr::bad_char},
      {"24", TimeErr::bad_time}, {"2400", TimeErr::bad_time}, {"2360", TimeErr::bad_time}, {"235960", TimeErr::bad_time}, {"240000", TimeErr::bad_time},
      {"235959.99999", TimeErr::bad_char}, {"120000.", TimeErr::bad_char}, {"1200.5", TimeErr::bad_char}, {"12.5", TimeErr::bad_char},
      {"12x", TimeErr::bad_char}, {"ab", TimeErr::bad_char}, {"120000.5x", TimeErr::bad_char}, {"120000 ", TimeErr::bad_char},
      {"120000+2400", TimeErr::bad_offset}, {"120000+0160", TimeErr::bad_offset}, {"120000+01x0", TimeErr::bad_offset},
      {"120000+0010", TimeErr::bad_offset},  // off the 15-minute grid, no repair tolerance
  };
  for (const Bad& b : bad) {
    INFO(b.s);
    const TodValue v = parse_tod(b.s), r = parse_tod_reference(b.s);
    CHECK(v.err == b.e);
    CHECK(v == r);
    CHECK(v.ns == 0);
    CHECK(v.offset_minutes == kNoZone);
  }
}

// frugal: verifies ISS-079
TEST_CASE("tod: offset repair follows the profile tolerance like dt") {
  const LoadResult lr = load_profile(R"({"profile_format":1,"name":"t","tz":{"zone":"UTC","repair":[{"snap_offset_minutes":4}]}})");
  REQUIRE(lr.ok());
  const TimeParser tp(*lr.profile);
  const Tod tod{EngineContext(tp)};
  CHECK(tp.repair_snap_minutes() == 4);
  CHECK(tod.parse("120000-0359").offset_minutes == -240);  // 4 minutes off the grid snaps
  CHECK(tod.parse("120000+0544").offset_minutes == 345);
  CHECK(tod.parse("120000+0540").err == TimeErr::bad_offset);  // 5 minutes: beyond the tolerance
  CHECK(Tod{}.parse("120000-0359").err == TimeErr::bad_offset);  // no profile: tolerance 0
  CHECK(tod.reference("120000-0359").value == 12 * 3600 * kSec);
  // the same instant as dt reads it: a timestamp's offset repair and the tod's agree
  CHECK(tp.parse("20240101120000-0359").offset_minutes == -240);
}

// frugal: verifies ISS-079
TEST_CASE("tod: the SWAR parse equals the scalar oracle on every HHMMSS shape and random soup") {
  std::mt19937 rng(77);
  const char alpha[] = "0123456789.+-x ";
  for (int hh = 0; hh < 100; ++hh)
    for (int mm : {0, 1, 59, 60, 99})
      for (int ss : {0, 59, 60, 99}) {
        char b[7];
        std::snprintf(b, sizeof b, "%02d%02d%02d", hh, mm, ss);
        REQUIRE(parse_tod(b) == parse_tod_reference(b));
      }
  for (int it = 0; it < 200000; ++it) {
    string s(rng() % 14, ' ');
    for (char& c : s) c = alpha[rng() % (it % 3 ? 10 : sizeof alpha - 1)];
    INFO(s);
    REQUIRE(parse_tod(s, it % 8) == parse_tod_reference(s, it % 8));
  }
}

// frugal: verifies ISS-079
TEST_CASE("tod: bulk decode with companions, counters, capacity and separators") {
  const Tod tod;
  const Separators sp{};
  std::int64_t ns[4] = {};
  std::uint8_t dg[4] = {};
  std::int16_t off[4] = {};
  TodCount c;
  const std::size_t stored = tod.decode_full("12~1230+0100~x~235959.5~~08^0905", sp, TodOut{ns, dg, off}, 4, c);
  CHECK(stored == 4);
  CHECK((c.parsed == 5 && c.bad == 1));
  CHECK((c.first_bad_pos == 13 && c.first_err == TimeErr::bad_char));
  CHECK(c.err[static_cast<int>(TimeErr::bad_char)] == 1);
  CHECK((c.digits[0] == 2 && c.digits[1] == 2 && c.digits[2] == 1));  // 12 and 08; 1230 and 0905; 235959.5 (fraction under 6)
  CHECK((c.with_fraction == 1 && c.with_offset == 1));
  CHECK(ns[0] == 12 * 3600 * kSec);
  CHECK((ns[1] == (12 * 3600 + 30 * 60) * kSec && off[1] == 60 && dg[1] == 4));
  CHECK((ns[2] == 86399 * kSec + 500000000 && dg[2] == 7 && off[2] == kNoZone));
  CHECK((ns[3] == 8 * 3600 * kSec && dg[3] == 2));
  // the engine array sink agrees with the companion decode
  std::int64_t ns2[4] = {};
  const ValueCount vc = tod.decode("12~1230+0100~x~235959.5~~08^0905", sp, ns2, 4);
  CHECK((vc.parsed == 5 && vc.bad == 1 && vc.first_bad_pos == 13));
  for (int k = 0; k < 4; ++k) CHECK(ns2[k] == ns[k]);
  // null companions and a zero capacity write nothing
  TodCount c0;
  CHECK(tod.decode_full("1200~1300", sp, TodOut{ns, nullptr, nullptr}, 0, c0) == 0);
  CHECK(c0.parsed == 2);
}
