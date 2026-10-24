// HL7 timestamp parser (DES-022): parity with the legacy fix_time + parse_time_python on generated timestamps
// (tests/fixtures/profile/time.json, time_zones.json from tools/gen_profile_goldens.py), documented differences,
// two zones in one process, repair as profile data, and a multithreaded stress test for the TSan build.
#include <catch2/catch_test_macros.hpp>

#include <atomic>
#include <cstdio>
#include <cstring>
#include <memory>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "golden_replay.hpp"
#include "hl7core/json.hpp"
#include "hl7core/profile.hpp"
#include "hl7core/recipe.hpp"
#include "hl7core/time.hpp"

using namespace hl7core;
using std::string;

namespace {

const string kProfiles = HL7CORE_PROFILES_DIR;
const string kGolden = HL7CORE_GOLDEN_DIR;

std::shared_ptr<const Profile> emory() {
  const string text = golden::slurp(kProfiles + "/site/emory.profile.json");
  REQUIRE(!text.empty());
  const LoadResult lr = load_profile(text);
  REQUIRE(lr.ok());
  return lr.profile;
}

std::shared_ptr<const Profile> with_tz(const string& tz) {
  const LoadResult lr = load_profile(R"({"profile_format":1,"name":"t")" + (tz.empty() ? string() : ",\"tz\":" + tz) + "}");
  REQUIRE(lr.ok());
  return lr.profile;
}

// libstdc++ 13's tzdb returns a wrong offset (for New_York -3:03:58 instead of -4:56:02) for local times before the
// zone's first transition; legacy (zoneinfo) is right. Offset-less timestamps before 1884 are an expected difference:
// they must still parse, only the value is not compared. Clinical data never reaches there.
bool lmt_era(const string& in) {
  const bool has_off = in.size() >= 5 && (in[in.size() - 5] == '+' || in[in.size() - 5] == '-');
  return !has_off && in.size() >= 4 && in.compare(0, 4, "1884") < 0 && in.compare(0, 4, "0000") > 0;
}

struct Stats {
  std::size_t total = 0, ok = 0, err = 0, diff = 0, bad = 0, lmt = 0;
  std::vector<string> samples;
};

void note(Stats& st, const string& in, const string& what) {
  ++st.bad;
  if (st.samples.size() < 5) st.samples.push_back("in=[" + in + "] " + what);
}

// One golden case against the parser. "diff" cases are the documented differences: they must produce the stated
// code (or the repaired value), and are counted apart from exact parity.
void check_case(const TimeParser& tp, json::Value c, Stats& st) {
  ++st.total;
  const string in(c.find("in").as_string());
  const TimeValue v = tp.parse(in);
  const json::Value d = c.find("diff"), ns = c.find("ns"), code = c.find("code");
  if (d) ++st.diff;
  if (ns) {
    ++st.ok;
    if (!v.ok()) return note(st, in, string("expected ok, got ") + time_err_name(v.err));
    if (lmt_era(in) && !d) {
      ++st.lmt;
      return;
    }
    if (v.utc_ns != ns.as_int()) return note(st, in, "ns differs");
    if (v.offset_minutes != c.find("off").as_int()) return note(st, in, "offset differs");
    return;
  }
  ++st.err;
  if (v.ok()) return note(st, in, "expected an error, got a value");
  if (v.utc_ns != 0) return note(st, in, "error with nonzero value");
  if (code && string(time_err_name(v.err)) != code.as_string())
    note(st, in, string("expected ") + string(code.as_string()) + ", got " + time_err_name(v.err));
}

}  // namespace

// frugal: verifies REQ-020
// frugal: verifies REQ-036
TEST_CASE("time: parity with legacy fix_time + parse_time_python, documented differences apart", "[time]") {
  const auto p = emory();
  const TimeParser tp(*p);
  REQUIRE(tp.setup_error() == TimeErr::ok);
  json::Document doc;
  REQUIRE(doc.parse(golden::slurp(kGolden + "/time.json")).ok());
  Stats st;
  doc.root().find("cases").each([&](json::Value c) { check_case(tp, c, st); });
  for (const string& s : st.samples) std::printf("  %s\n", s.c_str());
  CHECK(st.bad == 0);
  CHECK(st.total > 4000);
  CHECK(st.diff > 100);
  std::printf("time parity: %zu cases (%zu values, %zu errors), %zu documented differences, %zu libstdc++ LMT-era skips, %zu mismatches\n",
              st.total, st.ok, st.err, st.diff, st.lmt, st.bad);
}

// frugal: verifies REQ-020
TEST_CASE("time: each documented difference from the legacy parser", "[time]") {
  const auto p = emory();
  const TimeParser tp(*p);
  // short: legacy accepted 11..13 digit forms; odd digit counts stay too_short (even ones below 14 are the S1d short forms)
  for (const char* s : {"20240101120", "2024010112000", "2024010112000-0400", "202", "2", "", "20240", "2024010"})
    CHECK(tp.parse(s).err == TimeErr::too_short);
  // leap seconds: legacy rolled :60/:61 into the next minute
  CHECK(tp.parse("20240101235960").err == TimeErr::bad_time);
  CHECK(tp.parse("20240101235961").err == TimeErr::bad_time);
  // repair: any offset within one minute of a 15-minute multiple, not only the four legacy strings
  CHECK(tp.parse("20240101120000-0301").offset_minutes == -180);
  CHECK(tp.parse("20240101120000+0001").offset_minutes == 0);
  CHECK(tp.parse("20240101120000+0259").offset_minutes == 180);
  CHECK(tp.parse("20240101120000+0544").offset_minutes == 345);
  CHECK(tp.parse("20240101120000+0545").offset_minutes == 345);  // on the grid: untouched
  // bad_offset: off the grid beyond the tolerance (legacy accepted these); never throws, value 0
  for (const char* s : {"20240101120000-0302", "20240101120000+0010", "20240101120000+0105", "20240101120000+0547",
                        "20240101120000+2359", "20240101120000+0013"}) {
    const TimeValue v = tp.parse(s);
    INFO(s);
    CHECK(v.err == TimeErr::bad_offset);
    CHECK(v.utc_ns == 0);
  }
}

// frugal: verifies REQ-020
TEST_CASE("time: repair is profile data", "[time]") {
  const auto repaired = with_tz(R"({"zone":"America/New_York","repair":[{"snap_offset_minutes":1}]})");
  const auto plain = with_tz(R"({"zone":"America/New_York"})");
  const TimeParser a(*repaired), b(*plain);
  for (const auto& [in, off] : {std::pair{"20240101120000-0359", -240}, {"20240101120000-0401", -240},
                                {"20240101120000-0459", -300}, {"20240101120000-0501", -300}}) {
    CHECK(a.parse(in).offset_minutes == off);
    CHECK(a.parse(in).ok());
  }
  // no repair block: tolerance 0, any off-grid offset is bad_offset; grid offsets are untouched
  CHECK(b.parse("20240101120000-0359").err == TimeErr::bad_offset);
  CHECK(b.parse("20240101120000-0400").offset_minutes == -240);
  CHECK(b.parse("20240101120000+0545").offset_minutes == 345);
  CHECK(a.parse("20240101120000-0359").utc_ns == a.parse("20240101120000-0400").utc_ns);
  const auto wide = with_tz(R"({"zone":"UTC","repair":[{"snap_offset_minutes":2}]})");
  CHECK(TimeParser(*wide).parse("20240101120000+0402").offset_minutes == 240);
  CHECK(TimeParser(*wide).parse("20240101120000+0403").err == TimeErr::bad_offset);  // 3 from 0400, over tolerance 2
  const auto max = with_tz(R"({"zone":"UTC","repair":[{"snap_offset_minutes":7}]})");
  CHECK(TimeParser(*max).parse("20240101120000+0407").offset_minutes == 240);
  CHECK(TimeParser(*max).parse("20240101120000+0408").offset_minutes == 255);
}

// frugal: verifies REQ-020
TEST_CASE("time: other zones match pandas localisation", "[time]") {
  json::Document doc;
  REQUIRE(doc.parse(golden::slurp(kGolden + "/time_zones.json")).ok());
  std::size_t n = 0;
  Stats st;
  doc.root().find("zones").each_member([&](std::string_view zone, json::Value cases) {
    const auto p = with_tz("{\"zone\":\"" + string(zone) + "\"}");
    const TimeParser tp(*p);
    INFO(string(zone));
    REQUIRE(tp.setup_error() == TimeErr::ok);
    cases.each([&](json::Value c) {
      ++n;
      check_case(tp, c, st);
    });
  });
  for (const string& s : st.samples) std::printf("  %s\n", s.c_str());
  CHECK(st.bad == 0);
  CHECK(n > 50);
}

// frugal: verifies REQ-020
TEST_CASE("time: two zones interleaved in one process", "[time]") {
  const auto ny = with_tz(R"({"zone":"America/New_York"})");
  const auto kol = with_tz(R"({"zone":"Asia/Kolkata"})");
  const auto lon = with_tz(R"({"zone":"Europe/London"})");
  const TimeParser a(*ny), b(*kol), c(*lon);
  for (int i = 0; i < 100; ++i) {
    const TimeValue x = a.parse("20240715120000"), y = b.parse("20240715120000"), z = c.parse("20240715120000");
    CHECK(x.utc_ns == 1721059200000000000LL);  // 16:00 UTC
    CHECK(x.offset_minutes == -240);
    CHECK(y.utc_ns == 1721025000000000000LL);  // 06:30 UTC
    CHECK(y.offset_minutes == 330);
    CHECK(z.utc_ns == 1721041200000000000LL);  // 11:00 UTC (BST)
    CHECK(z.offset_minutes == 60);
    const TimeValue w = a.parse("20240115120000");  // winter in NY while Kolkata does not change
    CHECK(w.offset_minutes == -300);
    CHECK(b.parse("20240115120000").offset_minutes == 330);
  }
  CHECK(a.parse("20240310023000").err == TimeErr::nonexistent_local);
  CHECK(a.parse("20241103013000").err == TimeErr::ambiguous_local);
  CHECK(b.parse("20240310023000").ok());  // no DST there
  // an explicit offset wins over the zone
  CHECK(a.parse("20240715120000+0530").utc_ns == b.parse("20240715120000").utc_ns);
}

// frugal: verifies REQ-020
// frugal: verifies REQ-036
TEST_CASE("time: fixed offset, UTC default, unknown zone are values not exceptions", "[time]") {
  const TimeParser fx(*with_tz(R"({"fixed_offset_minutes":-300})"));
  CHECK(fx.parse("20240715120000").offset_minutes == -300);
  CHECK(fx.parse("20240715120000").utc_ns == 1721059200000000000LL + 3600LL * 1000000000);
  const TimeParser none(*with_tz(""));
  CHECK(none.parse("20240715120000").utc_ns == 1721044800000000000LL);
  const TimeParser bad(*with_tz(R"({"zone":"Nowhere/Land"})"));
  CHECK(bad.setup_error() == TimeErr::no_zone);
  CHECK(bad.parse("20240715120000").err == TimeErr::no_zone);
  CHECK(bad.parse("20240715120000+0000").ok());  // explicit offset needs no zone
  // 0 on every error path
  for (const char* s : {"", "x", "2024010", "2024010112000a", "20240230120000", "20240101240000", "20240101120000+2400",
                        "21000101000000.1234567890", "99990101000000+0000"}) {
    const TimeValue v = none.parse(s);
    CHECK(!v.ok());
    CHECK(v.utc_ns == 0);
  }
  CHECK(none.parse("99990101000000+0000").err == TimeErr::out_of_range);
  CHECK(none.parse("20240101120000.123456789").utc_ns == 1704110400123456789LL);
}

// frugal: verifies REQ-033
TEST_CASE("time: threads share one immutable Profile with a time parser and per-thread resolvers", "[time][threads]") {
  const auto p = emory();
  const TimeParser tp(*p);
  json::Document doc;
  REQUIRE(doc.parse(golden::slurp(kGolden + "/time.json")).ok());
  struct Case {
    string in;
    bool ok;
    std::int64_t ns;
  };
  std::vector<Case> cases;
  doc.root().find("cases").each([&](json::Value c) {
    const json::Value ns = c.find("ns");
    cases.push_back({string(c.find("in").as_string()), static_cast<bool>(ns), ns ? ns.as_int() : 0});
  });
  const RecipeSet* rs = p->recipe("pv1_3");
  REQUIRE(rs != nullptr);
  const std::uint32_t bed = rs->output_index("bed");
  static const HookRegistry no_hooks;
  std::atomic<std::size_t> bad{0}, checked{0};
  constexpr int kThreads = 8;
  std::vector<std::thread> ts;
  for (int t = 0; t < kThreads; ++t)
    ts.emplace_back([&, t] {
      Resolver r(p, no_hooks);
      for (int round = 0; round < 3; ++round)
        for (std::size_t i = static_cast<std::size_t>(t); i < cases.size(); i += 2) {
          const Case& c = cases[i];
          const TimeValue v = tp.parse(c.in);
          if (c.ok ? !(v.ok() && (lmt_era(c.in) || v.utc_ns == c.ns)) : v.ok()) ++bad;
          if (i % 7 == 0) {
            const Result& res = r.resolve("pv1_3", "EUHM^PICU L10");
            if (!res.ok() || res.get(bed) != "MHPICUL110") ++bad;
          }
          ++checked;
        }
    });
  for (auto& th : ts) th.join();
  CHECK(bad == 0);
  CHECK(checked > 10000);
}

// parse() (SWAR digits, per-year span index) against parse_reference() (byte-at-a-time digits, binary search over all spans): the same error, the same
// UTC nanoseconds and offset on random timestamps (valid and corrupted), and on local times of several zones across 1700-2300 including every
// transition (S5-T).
// frugal: verifies REQ-020
namespace {
void put2(string& o, unsigned v) {
  o.push_back(static_cast<char>('0' + v / 10 % 10));
  o.push_back(static_cast<char>('0' + v % 10));
}
}  // namespace
TEST_CASE("time parse equals the scalar reference on random timestamps, corrupted ones and local times of several zones") {
  std::mt19937_64 g(0x71E5);
  for (const char* zone : {"America/New_York", "Europe/London", "Australia/Lord_Howe", "Asia/Kolkata", "America/Sao_Paulo", "Pacific/Chatham", "UTC", ""}) {
    const string tz = *zone ? string("{\"zone\":\"") + zone + "\"}" : string();
    const TimeParser tp(*with_tz(tz));
    for (unsigned round = 0; round < 120000; ++round) {
      const unsigned yr = g() % 4 ? 1900 + g() % 200 : 1700 + g() % 601;
      string t = std::to_string(yr);
      if (t.size() < 4) t.insert(0, 4 - t.size(), '0');
      put2(t, g() % 14);
      put2(t, g() % 33);
      put2(t, g() % 25);
      put2(t, g() % 61);
      put2(t, g() % 61);
      if (g() % 3 == 0) {
        t.push_back('.');
        for (unsigned i = g() % 11; i; --i) t.push_back(static_cast<char>('0' + g() % 10));
      }
      if (g() % 3 == 0) {
        static const char* offs[] = {"-0500", "-0400", "+0000", "+0100", "+0530", "-0800", "+0505", "-2400", "+0775"};
        t += offs[g() % 9];
      }
      if (g() % 6 == 0 && !t.empty()) t[g() % t.size()] = "x -+.9a"[g() % 7];
      if (g() % 10 == 0) t.resize(g() % (t.size() + 1));
      if (g() % 12 == 0) t.push_back(static_cast<char>('0' + g() % 10));
      const auto buf = std::make_unique<char[]>(t.size() ? t.size() : 1);
      if (!t.empty()) std::memcpy(buf.get(), t.data(), t.size());
      const std::string_view sv(buf.get(), t.size());
      const TimeValue a = tp.parse(sv), b = tp.parse_reference(sv);
      REQUIRE(a.err == b.err);
      REQUIRE(a.utc_ns == b.utc_ns);
      REQUIRE(a.offset_minutes == b.offset_minutes);
    }
  }
  // New York 1880-2100: every third day of every month at all 24 hours and minutes 0, 30 and 59 (the transitions of several centuries)
  const TimeParser ny(*with_tz(R"({"zone":"America/New_York"})"));
  for (int y = 1880; y <= 2100; ++y)
    for (unsigned mo = 1; mo <= 12; ++mo)
      for (unsigned d = 1; d <= 28; d += 3)
        for (unsigned h = 0; h < 24; ++h)
          for (unsigned mi : {0u, 30u, 59u}) {
            string t = std::to_string(y);
            put2(t, mo);
            put2(t, d);
            put2(t, h);
            put2(t, mi);
            put2(t, 0);
            const TimeValue a = ny.parse(t), b = ny.parse_reference(t);
            REQUIRE(a.err == b.err);
            REQUIRE(a.utc_ns == b.utc_ns);
          }
}

// frugal: verifies REQ-020
TEST_CASE("time: DT and short DTM precisions take start-of-period defaults", "[time][short]") {
  const auto utc = with_tz(R"({"zone":"UTC"})");
  const auto ny = with_tz(R"({"zone":"America/New_York"})");
  const TimeParser u(*utc), n(*ny);
  constexpr std::int64_t S = 1000000000;
  struct C { const char* in; std::int64_t utc_s; const char* full; };
  const C cases[] = {
      {"2024", 1704067200, "20240101000000"},          {"202403", 1709251200, "20240301000000"},
      {"20240101", 1704067200, "20240101000000"},      {"20240229", 1709164800, "20240229000000"},
      {"2024010112", 1704110400, "20240101120000"},    {"202401011230", 1704112200, "20240101123000"},
      {"20240101-0400", 1704081600, "20240101000000-0400"}, {"202401011230+0100", 1704108600, "20240101123000+0100"},
  };
  for (const C& c : cases) {
    INFO(c.in);
    const TimeValue v = u.parse(c.in);
    REQUIRE(v.ok());
    CHECK(v.utc_ns == c.utc_s * S);
    for (const TimeParser* tp : {&u, &n}) {  // short form == the full form with zeros, in every zone and by both parse paths
      const TimeValue f = tp->parse(c.full), a = tp->parse(c.in), r = tp->parse_reference(c.in);
      CHECK(a.err == f.err);
      CHECK(a.utc_ns == f.utc_ns);
      CHECK(a.offset_minutes == f.offset_minutes);
      CHECK(r.err == a.err);
      CHECK(r.utc_ns == a.utc_ns);
    }
  }
  CHECK(n.parse("20240101").utc_ns == 1704085200 * S);  // 00:00 EST
  CHECK(n.parse("20240101").offset_minutes == -300);
  CHECK(n.parse("20240701").offset_minutes == -240);    // EDT
  CHECK(n.parse("2024031002").err == TimeErr::nonexistent_local);
  CHECK(n.parse("2024110301").err == TimeErr::ambiguous_local);
  // errors keep their classes; odd digit counts and TM stay unsupported; no fraction on a short form
  CHECK(u.parse("20241301").err == TimeErr::bad_date);
  CHECK(u.parse("202400").err == TimeErr::bad_date);
  CHECK(u.parse("20230229").err == TimeErr::bad_date);
  CHECK(u.parse("2024010124").err == TimeErr::bad_time);
  CHECK(u.parse("202401011260").err == TimeErr::bad_time);
  CHECK(u.parse("2024010a").err == TimeErr::bad_char);
  CHECK(u.parse("20240101.5").err == TimeErr::bad_char);
  CHECK(u.parse("20240101-04").err == TimeErr::bad_char);
  CHECK(u.parse("20240101-0302").err == TimeErr::bad_offset);
  for (const char* s : {"", "1", "12", "123", "20240", "2024010", "202401011", "20240101123", "2024010112300"})
    CHECK(u.parse(s).err == TimeErr::too_short);
  // TM (time of day) has no epoch; a 4- or 6-digit TM is indistinguishable from YYYY / YYYYMM and reads as a date (documented in ENGINES.md)
  // the two paths agree on every prefix of a full timestamp and on a corrupted byte at each position
  const std::string full = "20240315123456.789-0400";
  for (std::size_t k = 0; k <= full.size(); ++k)
    for (const TimeParser* tp : {&u, &n}) {
      const std::string p = full.substr(0, k);
      CHECK(tp->parse(p).err == tp->parse_reference(p).err);
      CHECK(tp->parse(p).utc_ns == tp->parse_reference(p).utc_ns);
    }
}
