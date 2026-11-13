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
#include "time_ref.hpp"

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

// ISS-143 (W11): the legacy goldens reject a fraction of more than 9 digits; the core rounds it to 9 digits (DV-05/DV-40).
bool long_fraction(const string& in) {
  const std::size_t n = in.size();
  const std::size_t blen = n >= 5 && (in[n - 5] == '+' || in[n - 5] == '-') ? n - 5 : n;
  return blen > 24 && in[14] == '.';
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
  if (v.ok() && long_fraction(in)) return void(++st.diff);  // frugal: ISS-143, a documented difference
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
  CHECK(a.parse("20240310023000").offset_minutes == -240);  // gap: shifted forward (ISS-119)
  CHECK(a.parse("20241103013000").fold_seconds == 3600);    // fold: first occurrence, flagged
  CHECK(b.parse("20240310023000").ok());  // no DST there
  CHECK(b.parse("20241103013000").fold_seconds == 0);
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
                        "21000101000000.12345678x0", "99990101000000+0000"}) {
    const TimeValue v = none.parse(s);
    CHECK(!v.ok());
    CHECK(v.utc_ns == 0);
  }
  CHECK(none.parse("99990101000000+0000").err == TimeErr::out_of_range);
  CHECK(none.parse("20240101120000.123456789").utc_ns == 1704110400123456789LL);
}

// frugal: verifies ISS-143
TEST_CASE("time: a fraction of more than 9 digits is rounded half up to 9, carrying into the seconds", "[time][iss143]") {
  const TimeParser none(*with_tz(""));
  CHECK(none.parse("20240101120000.1234567894").utc_ns == 1704110400123456789LL);   // 10th digit < 5: down
  CHECK(none.parse("20240101120000.1234567895").utc_ns == 1704110400123456790LL);   // half up
  CHECK(none.parse("20240101120000.123456789012").utc_ns == 1704110400123456789LL);
  CHECK(none.parse("20240101120000.9999999995").utc_ns == 1704110401000000000LL);   // carry into the second
  CHECK(none.parse("20240101120000.9999999999-0500").utc_ns == 1704110401000000000LL + 5 * 3600 * 1000000000LL);
  CHECK(none.parse("20240101235959.9999999999").utc_ns == 1704153600000000000LL);   // carry across minute, hour and day
  CHECK(none.parse("20241231235959.9999999999").utc_ns == 1735689600000000000LL);   // and year
  CHECK(none.parse("20240101120000.12345678x01").err == TimeErr::bad_char);
  CHECK(none.parse("20240101120000.123456789").utc_ns == 1704110400123456789LL);    // <= 9 digits unchanged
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
  std::atomic<std::size_t> bad{0}, checked{0};
  constexpr int kThreads = 8;
  std::vector<std::thread> ts;
  for (int t = 0; t < kThreads; ++t)
    ts.emplace_back([&, t] {
      Resolver r(p);
      for (int round = 0; round < 3; ++round)
        for (std::size_t i = static_cast<std::size_t>(t); i < cases.size(); i += 2) {
          const Case& c = cases[i];
          const TimeValue v = tp.parse(c.in);
          if (c.ok ? !(v.ok() && (lmt_era(c.in) || v.utc_ns == c.ns)) : v.ok() && !long_fraction(c.in)) ++bad;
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
      REQUIRE(a.fold_seconds == b.fold_seconds);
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
  CHECK(n.parse("2024031002").utc_ns == n.parse("20240310030000").utc_ns);  // gap: 02:00 -> 03:00 EDT
  CHECK(n.parse("2024110301").fold_seconds == 3600);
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

// ---- field-level decode: counters, number-character separators, reads inside the buffer (ISS-072, REQ-059) ----

namespace {
// The oracle: split by hand, parse each token with parse_reference.
struct Manual {
  std::vector<std::int64_t> vals;
  std::size_t bad = 0, first_bad_pos = 0;
  TimeErr first_err = TimeErr::ok;
};
Manual manual_decode(const TimeParser& tp, const string& f, const Separators& s) {
  Manual m;
  std::size_t i = 0;
  while (i < f.size()) {
    if (f[i] == s.rep || f[i] == s.comp) {
      ++i;
      continue;
    }
    std::size_t e = i;
    while (e < f.size() && f[e] != s.rep && f[e] != s.comp) ++e;
    const TimeValue v = tp.parse_reference(std::string_view(f).substr(i, e - i));
    if (v.ok()) {
      m.vals.push_back(v.utc_ns);
    } else {
      if (m.bad == 0) m.first_bad_pos = i, m.first_err = v.err;
      ++m.bad;
    }
    i = e;
  }
  return m;
}
// A heap copy of exactly s.size() bytes: an out-of-bounds read of the parser is an ASan report.
struct Exact {
  std::unique_ptr<char[]> p;
  std::size_t n;
  explicit Exact(const string& s) : p(new char[s.size() ? s.size() : 1]), n(s.size()) { std::memcpy(p.get(), s.data(), n); }
  std::string_view view() const { return {p.get(), n}; }
};
}  // namespace

// frugal: verifies REQ-059
TEST_CASE("time: decode_times counters", "[time]") {
  const auto prof = with_tz("");
  const TimeParser u(*prof);
  const Separators sp;  // rep '~', comp '^'
  std::int64_t out[8] = {};
  TimeCount c;
  // 4, 6, 8, 10, 12, 14 digits; 14 + fraction; 14 + offset; 14 + fraction + offset; then bad tokens of three classes
  const string f = "2024~202401^20240102~2024010203~202401020304~20240102030405~20240102030405.5~20240102030405+0100~20240102030405.25-0400~"
                   "2024010a~20240231~20240102250000~20240102030405.";
  const std::size_t stored = decode_times(u, f, sp, out, 8, c);
  CHECK(stored == 8);
  CHECK(c.parsed == 9);
  CHECK(c.bad == 4);
  CHECK(c.first_err == TimeErr::bad_char);
  CHECK(c.first_bad_pos == f.find("2024010a"));
  CHECK(c.err[static_cast<int>(TimeErr::bad_char)] == 2);
  CHECK(c.err[static_cast<int>(TimeErr::bad_date)] == 1);
  CHECK(c.err[static_cast<int>(TimeErr::bad_time)] == 1);
  CHECK(c.err[0] == 0);
  const std::size_t want_digits[6] = {1, 1, 1, 1, 1, 4};
  for (int k = 0; k < 6; ++k) CHECK(c.digits[k] == want_digits[k]);
  CHECK(c.with_fraction == 2);
  CHECK(c.with_offset == 2);
  // a capacity below the count: counts cover the whole field, nothing is stored past it
  std::int64_t two[3] = {-1, -1, -1};
  TimeCount c2;
  CHECK(decode_times(u, f, sp, two, 2, c2) == 2);
  CHECK(c2 == c);
  CHECK(two[0] == out[0]);
  CHECK(two[1] == out[1]);
  CHECK(two[2] == -1);
  // an empty field and a field of separators
  CHECK(decode_times(u, "", sp, out, 8, c) == 0);
  CHECK(c == TimeCount{});
  CHECK(decode_times(u, "~^~", sp, out, 8, c) == 0);
  CHECK(c == TimeCount{});
  // the engine reports the same parsed / bad / first bad
  const Dt e(u);
  const ValueCount vc = e.decode(f, sp, out, 8);
  CHECK(vc.parsed == 9);
  CHECK(vc.bad == 4);
  CHECK(vc.first_bad_pos == f.find("2024010a"));
  CHECK(vc.err_class == static_cast<std::uint8_t>(TimeErr::bad_char));
}

// frugal: verifies REQ-059
TEST_CASE("time: number characters as separators", "[time]") {
  // Rule: a separator byte is never part of a token, whatever it is. A digit, '+', '-', '.' or ' ' used as rep/comp cuts the timestamp at
  // every occurrence (so a fraction, a sign or a digit run is split); the pieces are then parsed on their own. decode_times must equal
  // splitting by hand and parsing each piece.
  const auto prof = with_tz("");
  const TimeParser u(*prof);
  const std::vector<string> pieces = {"20240315123456", "20240315123456.789-0400", "202403151234+0530", "20240315", "2024", "x", "20240315123456.5",
                                      "19991231235959-0100"};
  std::mt19937 rng(12345);
  for (char sepc : {'0', '1', '5', '9', '+', '-', '.', ' ', '~', '^'}) {
    for (int which = 0; which < 2; ++which) {
      Separators sp;
      (which ? sp.rep : sp.comp) = sepc;
      for (int trial = 0; trial < 200; ++trial) {
        string f;
        const int np = 1 + static_cast<int>(rng() % 5);
        for (int k = 0; k < np; ++k) {
          f += pieces[rng() % pieces.size()];
          if (k + 1 < np) f += (rng() & 1) ? sepc : (which ? sp.comp : sp.rep);
        }
        const Manual m = manual_decode(u, f, sp);
        std::int64_t out[16];
        TimeCount c;
        const Exact ex(f);
        const std::size_t stored = decode_times(u, ex.view(), sp, out, 16, c);
        INFO("sep '" << sepc << "' field " << f);
        REQUIRE(c.parsed == m.vals.size());
        REQUIRE(c.bad == m.bad);
        REQUIRE(stored == std::min<std::size_t>(m.vals.size(), 16));
        for (std::size_t k = 0; k < stored; ++k) REQUIRE(out[k] == m.vals[k]);
        if (m.bad) {
          REQUIRE(c.first_bad_pos == m.first_bad_pos);
          REQUIRE(c.first_err == m.first_err);
        }
      }
    }
  }
  // pinned examples: '.' cuts the fraction off (the 14 digits parse, the lone "5" is too_short); '-' cuts the offset ("0400" reads as the year 400: out_of_range)
  Separators dot;
  dot.rep = '.';
  std::int64_t out[4];
  TimeCount c;
  CHECK(decode_times(u, "20240315123456.5", dot, out, 4, c) == 1);
  CHECK(c.bad == 1);
  CHECK(c.first_err == TimeErr::too_short);
  CHECK(c.first_bad_pos == 15);
  Separators minus;
  minus.rep = '-';
  CHECK(decode_times(u, "20240315123456-0400", minus, out, 4, c) == 1);
  CHECK(c.bad == 1);
  CHECK(c.first_err == TimeErr::out_of_range);
  CHECK(c.with_offset == 0);
}

// frugal: verifies REQ-059
TEST_CASE("time: reads stay inside the buffer", "[time]") {
  // exact-size heap buffers (ASan reports a read past the end) for every accepted length and for truncated and garbage inputs
  const auto utc = with_tz("");
  const auto ny = with_tz(R"({"zone":"America/New_York"})");
  const Separators sp;
  const TimeParser p_utc(*utc), p_ny(*ny);
  std::vector<string> inputs = {"2024","202403", "20240315", "2024031512", "202403151234", "20240315123456", "20240315123456.1",
                                "20240315123456.123456789", "20240315123456-0400", "20240315123456.5+0530", "2024-0400", "202403-0400",
                                "20240315-0400", "2024031512+0100", "202403151234-0400"};
  const string full = "20240315123456.789-0400";
  for (std::size_t k = 0; k <= full.size(); ++k) inputs.push_back(full.substr(0, k));
  std::mt19937 rng(777);
  const char alpha[] = "0123456789+-.x~^ ";
  for (int i = 0; i < 3000; ++i) {
    string s(rng() % 26, '0');
    for (char& ch : s) ch = alpha[rng() % (sizeof(alpha) - 1)];
    inputs.push_back(s);
  }
  for (const string& s : inputs) {
    for (const TimeParser* tp : {&p_utc, &p_ny}) {
      const Exact ex(s);
      const TimeValue a = tp->parse(ex.view());
      const TimeValue b = tp->parse_reference(ex.view());
      CHECK(a.err == b.err);
      CHECK(a.utc_ns == b.utc_ns);
      std::int64_t out[4];
      TimeCount c;
      (void)decode_times(*tp, ex.view(), sp, out, 4, c);
    }
  }
  // the accepted lengths parse
  const TimeParser u(*utc);
  for (const char* s : {"2024", "202403", "20240315", "2024031512", "202403151234", "20240315123456", "20240315123456.5", "20240315123456-0400",
                        "20240315123456.5-0400"}) {
    const Exact ex{string(s)};
    CHECK(u.parse(ex.view()).ok());
  }
}

// ---- DST folds and gaps (ISS-119): stateless parse = first occurrence / shifted forward; TimeResolver per stream ----

namespace {
// The resolved instant must equal the same wall time with the stated explicit offset.
void expect_at(TimeResolver& r, const char* local, const char* off) {
  const TimeValue v = r.parse(local), want = r.parser().parse(string(local) + off);
  INFO(local << " expected " << off);
  REQUIRE(v.ok());
  REQUIRE(want.ok());
  CHECK(v.utc_ns == want.utc_ns);
  CHECK(v.offset_minutes == want.offset_minutes);
}
}  // namespace

// frugal: ISS-199
// frugal: verifies REQ-020
TEST_CASE("time: gap_seconds flags only offset-less gap times", "[time][gap]") {
  const auto ny = with_tz(R"({"zone":"America/New_York"})");
  const TimeParser tp(*ny);
  const TimeValue g = tp.parse("20240310023000");  // 02:30 does not exist: read at -0500, shifted forward
  REQUIRE(g.ok());
  CHECK(g.gap_seconds == 3600);
  CHECK(g.utc_ns == tp.parse("20240310023000-0500").utc_ns);
  CHECK(g.utc_ns - tp.parse("20240310023000-0400").utc_ns == 3600LL * 1000000000LL);  // the old re-parse difference
  CHECK(tp.parse("20240310033000").gap_seconds == 0);
  CHECK(tp.parse("20240310023000-0500").gap_seconds == 0);
  CHECK(tp.parse("20241103013000").gap_seconds == 0);  // a fold, not a gap
}

// frugal: verifies REQ-020
TEST_CASE("time: fold resolution in order, America/New_York 2024-11-03", "[time][fold]") {
  const auto ny = with_tz(R"({"zone":"America/New_York"})");
  const TimeParser tp(*ny);
  REQUIRE(tp.walkback_minutes() == 5);
  TimeResolver r(tp);
  expect_at(r, "20241103004500", "-0400");  // before the window: normal
  expect_at(r, "20241103011000", "-0400");  // first in the window, no state: first occurrence
  expect_at(r, "20241103014000", "-0400");
  expect_at(r, "20241103013700", "-0400");  // 3 minutes back: within the tolerance, still DST
  CHECK(!r.sticky());
  expect_at(r, "20241103010500", "-0500");  // 35 minutes back: walked back, standard
  CHECK(r.sticky());
  expect_at(r, "20241103013000", "-0500");  // stays on standard inside the window
  expect_at(r, "20241103010100", "-0500");
  expect_at(r, "20241103021000", "-0500");  // after the window: normal, state cleared
  CHECK(!r.sticky());
  expect_at(r, "20241103012000", "-0400");  // a fresh window entry is the first occurrence again
  // the owner's example: 01:50 then 01:00 (50 minutes back)
  TimeResolver o(tp);
  expect_at(o, "20241103015000", "-0400");
  expect_at(o, "20241103010000", "-0500");
  // fractions take part in the comparison and are kept
  TimeResolver fr(tp);
  CHECK(fr.parse("20241103015000.25").utc_ns == tp.parse("20241103015000.25-0400").utc_ns);
  CHECK(fr.parse("20241103010000.5").utc_ns == tp.parse("20241103010000.5-0500").utc_ns);
  // the stateless parse is the first occurrence, flagged with the fold length
  const TimeValue s = tp.parse("20241103013000");
  CHECK(s.utc_ns == tp.parse("20241103013000-0400").utc_ns);
  CHECK(s.fold_seconds == 3600);
  CHECK(tp.parse("20241103023000").fold_seconds == 0);
}

// frugal: verifies REQ-020
TEST_CASE("time: fold resolution starting out of order, offsets, reset", "[time][fold]") {
  const TimeParser tp(*with_tz(R"({"zone":"America/New_York"})"));
  TimeResolver r(tp);
  expect_at(r, "20241103014000", "-0400");  // the stream starts late in the window: first occurrence (no state)
  expect_at(r, "20241103011000", "-0500");  // 30 minutes back: standard
  TimeResolver early(tp);
  expect_at(early, "20241103010500", "-0400");  // a first value early in the window is the first occurrence too
  // offset-bearing timestamps keep their offset whatever the state
  CHECK(r.sticky());
  expect_at(r, "20241103013000-0400", "");
  CHECK(r.parse("20241103013000-0400").offset_minutes == -240);
  // an explicit standard-time instant inside the window makes the stream sticky
  TimeResolver ex(tp);
  expect_at(ex, "20241103011500-0500", "");
  CHECK(ex.sticky());
  expect_at(ex, "20241103012000", "-0500");
  // an explicit instant outside every window clears the state
  expect_at(ex, "20240715120000-0400", "");
  CHECK(!ex.sticky());
  expect_at(ex, "20241103012000", "-0400");
  // reset() starts a new stream; errors pass through and keep the state
  expect_at(ex, "20241103010000", "-0500");
  CHECK(ex.parse("2024110301300x").err == TimeErr::bad_char);
  CHECK(ex.sticky());
  ex.reset();
  CHECK(!ex.sticky());
  expect_at(ex, "20241103010000", "-0400");
  // a fold of another year is another window: the stale state does not carry over
  TimeResolver yr(tp);
  expect_at(yr, "20231105015000", "-0400");
  expect_at(yr, "20231105010000", "-0500");
  expect_at(yr, "20241103015000", "-0400");
}

// frugal: verifies REQ-020
TEST_CASE("time: walk-back tolerance is profile data", "[time][fold]") {
  const TimeParser zero(*with_tz(R"({"zone":"America/New_York","ambiguous_walkback_minutes":0})"));
  TimeResolver a(zero);
  expect_at(a, "20241103014000", "-0400");
  expect_at(a, "20241103014000", "-0400");  // equal: not a walk-back
  expect_at(a, "20241103013959", "-0500");  // any step back
  const TimeParser wide(*with_tz(R"({"zone":"America/New_York","ambiguous_walkback_minutes":60})"));
  TimeResolver b(wide);
  expect_at(b, "20241103015000", "-0400");
  expect_at(b, "20241103010000", "-0400");  // 50 minutes back is within 60
  for (const char* bad : {R"({"zone":"UTC","ambiguous_walkback_minutes":-1})", R"({"zone":"UTC","ambiguous_walkback_minutes":61})"}) {
    const LoadResult lr = load_profile(string(R"({"profile_format":1,"name":"t","tz":)") + bad + "}");
    CHECK(lr.error.code == ProfileErr::bad_value);
    CHECK(lr.error.path == "/tz/ambiguous_walkback_minutes");
  }
  const LoadResult s = load_profile(R"({"profile_format":1,"name":"t","tz":{"zone":"UTC","ambiguous_walkback_minutes":"5"}})");
  CHECK(s.error.code == ProfileErr::wrong_type);
}

// frugal: verifies ISS-267
TEST_CASE("time: fold anchor tz keys load, validate and derive per zone", "[time][fold]") {
  auto ld = [](const char* tz) { return load_profile(string(R"({"profile_format":1,"name":"t","tz":)") + tz + "}"); };
  // ranges and types
  for (const char* k : {"max_message_delay_minutes", "fold_anchor_window_minutes"}) {
    const int hi = string(k) == "max_message_delay_minutes" ? 60 : 1440;
    for (int v : {-1, hi + 1}) {
      const LoadResult lr = ld((R"({"zone":"UTC",")" + string(k) + "\":" + std::to_string(v) + "}").c_str());
      CHECK(lr.error.code == ProfileErr::bad_value);
      CHECK(lr.error.path == "/tz/" + string(k));
    }
    for (int v : {0, hi}) CHECK(ld((R"({"zone":"UTC",")" + string(k) + "\":" + std::to_string(v) + "}").c_str()).error.code == ProfileErr::ok);
    CHECK(ld((R"({"zone":"UTC",")" + string(k) + R"(":"5"})").c_str()).error.code == ProfileErr::wrong_type);
  }
  CHECK(ld(R"({"zone":"UTC","ambiguous_default":"first"})").error.code == ProfileErr::ok);
  const LoadResult sec = ld(R"({"zone":"UTC","ambiguous_default":"second"})");
  REQUIRE(sec.error.code == ProfileErr::ok);
  CHECK(sec.profile->tz.ambiguous_second);
  const LoadResult bad = ld(R"({"zone":"UTC","ambiguous_default":"third"})");
  CHECK(bad.error.code == ProfileErr::bad_value);
  CHECK(bad.error.path == "/tz/ambiguous_default");
  CHECK(ld(R"({"zone":"UTC","ambiguous_default":1})").error.code == ProfileErr::wrong_type);
  // derived per fold of length L (the window's fold_seconds): New York 60, Lord Howe 30
  const TimeParser ny(*with_tz(R"({"zone":"America/New_York"})"));
  CHECK(ny.parse("20241103013000").fold_seconds == 3600);
  CHECK(ny.max_message_delay_minutes() == -1);
  CHECK(!ny.ambiguous_default_second());
  auto keys = [](const TimeParser& t, int l, int k, int d, int w) {
    const TimeParser::FoldKeys f = t.fold_keys(l);
    CHECK(f.walkback == k);
    CHECK(f.delay == d);
    CHECK(f.window == w);
  };
  keys(ny, ny.parse("20241103013000").fold_seconds / 60, 5, 55, 55);  // L = 60
  const TimeParser lh(*with_tz(R"({"zone":"Australia/Lord_Howe"})"));
  keys(lh, lh.parse("20240407014500").fold_seconds / 60, 5, 25, 25);  // L = 30
  // K above L: K_eff = L, D_eff = 0, W = L
  keys(TimeParser(*with_tz(R"({"zone":"Australia/Lord_Howe","ambiguous_walkback_minutes":60})")), 30, 30, 0, 30);
  // K + D > L clamps D (K=60, D=60, L=60 -> 60, 0, 60); an explicit W is kept as given
  const TimeParser cl(*with_tz(R"({"zone":"America/New_York","ambiguous_walkback_minutes":60,"max_message_delay_minutes":60,"fold_anchor_window_minutes":7,"ambiguous_default":"second"})"));
  CHECK(cl.max_message_delay_minutes() == 60);
  CHECK(cl.fold_anchor_window_minutes() == 7);
  CHECK(cl.ambiguous_default_second());
  keys(cl, 60, 60, 0, 7);
  keys(TimeParser(*with_tz(R"({"zone":"America/New_York","ambiguous_walkback_minutes":60,"max_message_delay_minutes":60})")), 60, 60, 0, 60);
  keys(TimeParser(*with_tz(R"({"zone":"America/New_York","max_message_delay_minutes":10})")), 60, 5, 10, 10);
  keys(TimeParser(*with_tz(R"({"zone":"America/New_York","max_message_delay_minutes":10})")), 30, 5, 10, 10);
  keys(TimeParser(*with_tz(R"({"zone":"America/New_York","max_message_delay_minutes":50})")), 30, 5, 25, 25);  // 50 clamped to L - K
  keys(TimeParser(*with_tz(R"({"zone":"UTC"})")), 0, 0, 0, 0);
}

// frugal: verifies REQ-020
TEST_CASE("time: spring-forward gap shifts forward by the gap", "[time][gap]") {
  const TimeParser tp(*with_tz(R"({"zone":"America/New_York"})"));
  const TimeValue v = tp.parse("20240310023000");
  REQUIRE(v.ok());
  CHECK(v.utc_ns == tp.parse("20240310033000-0400").utc_ns);  // 03:30 EDT
  CHECK(v.offset_minutes == -240);
  CHECK(v.fold_seconds == 0);
  CHECK(tp.parse("20240310020000").utc_ns == tp.parse("20240310030000-0400").utc_ns);
  CHECK(tp.parse("20240310025959.5").utc_ns == tp.parse("20240310035959.5-0400").utc_ns);
  TimeResolver r(tp);
  CHECK(r.parse("20240310023000").utc_ns == v.utc_ns);  // through a resolver: the same, no state
  CHECK(!r.sticky());
  // fixed offsets have neither gaps nor folds
  const TimeParser fx(*with_tz(R"({"fixed_offset_minutes":-300})"));
  TimeResolver f(fx);
  CHECK(f.parse("20241103013000").utc_ns == fx.parse("20241103013000-0500").utc_ns);
  CHECK(f.parse("20241103010000").utc_ns == fx.parse("20241103010000-0500").utc_ns);
  CHECK(!f.sticky());
}

// frugal: verifies REQ-020
TEST_CASE("time: folds and gaps in the southern hemisphere and a half-hour DST zone", "[time][fold]") {
  // Australia/Sydney: DST ends 2024-04-07 03:00 AEDT (+1100) -> 02:00 AEST (+1000); starts 2024-10-06 02:00 -> 03:00
  const TimeParser syd(*with_tz(R"({"zone":"Australia/Sydney"})"));
  CHECK(syd.parse("20240407023000").fold_seconds == 3600);
  TimeResolver s(syd);
  expect_at(s, "20240407021000", "+1100");
  expect_at(s, "20240407025000", "+1100");
  expect_at(s, "20240407020500", "+1000");
  expect_at(s, "20240407024000", "+1000");
  expect_at(s, "20240407031000", "+1000");
  CHECK(s.parse("20241006023000").utc_ns == syd.parse("20241006033000+1100").utc_ns);  // gap: 03:30 AEDT
  // Australia/Lord_Howe: +1100 summer, +1030 standard; DST ends 2024-04-07 02:00 -> 01:30 (a 30-minute fold), starts
  // 2024-10-06 02:00 -> 02:30 (a 30-minute gap)
  const TimeParser lh(*with_tz(R"({"zone":"Australia/Lord_Howe"})"));
  CHECK(lh.parse("20240407014500").fold_seconds == 1800);
  TimeResolver l(lh);
  expect_at(l, "20240407013500", "+1100");
  expect_at(l, "20240407015500", "+1100");
  expect_at(l, "20240407014000", "+1030");  // 15 minutes back
  expect_at(l, "20240407015000", "+1030");
  expect_at(l, "20240407021000", "+1030");
  const TimeValue g = lh.parse("20241006021500");
  CHECK(g.utc_ns == lh.parse("20241006024500+1100").utc_ns);  // shifted forward by 30 minutes
  CHECK(g.offset_minutes == 660);
}

// frugal: verifies REQ-020
TEST_CASE("time: a site profile must name its tz", "[time][profile]") {
  const LoadResult no = load_profile(R"({"profile_format":1,"name":"s","layers":["base","s"]})");
  CHECK(!no.ok());
  CHECK(no.error.code == ProfileErr::missing_key);
  CHECK(no.error.path == "/tz");
  CHECK(load_profile(R"({"profile_format":1,"name":"s","layers":["base","s"],"tz":{"zone":"America/New_York"}})").ok());
  CHECK(load_profile(R"({"profile_format":1,"name":"s","layers":["base","s"],"tz":{"fixed_offset_minutes":60}})").ok());
  CHECK(load_profile(R"({"profile_format":1,"name":"base","layers":["base"]})").ok());  // a base layer on its own may omit it
  CHECK(emory()->has_tz);
}

// frugal: verifies REQ-020
// frugal: verifies REQ-033
TEST_CASE("time: one shared TimeParser, one TimeResolver per thread", "[time][threads][fold]") {
  const auto p = emory();
  const TimeParser tp(*p);
  struct Step {
    const char* in;
    const char* want;  // the same instant with an explicit offset
  };
  static const Step seq[] = {{"20241103011000", "20241103011000-0400"}, {"20241103014000", "20241103014000-0400"},
                             {"20241103010500", "20241103010500-0500"}, {"20241103013000", "20241103013000-0500"},
                             {"20241103021000", "20241103021000-0500"}, {"20240310023000", "20240310033000-0400"}};
  std::vector<std::int64_t> want;
  for (const Step& s : seq) want.push_back(tp.parse(s.want).utc_ns);
  std::atomic<std::size_t> bad{0};
  std::vector<std::thread> ts;
  for (int t = 0; t < 8; ++t)
    ts.emplace_back([&] {
      TimeResolver r(tp);
      for (int round = 0; round < 2000; ++round)
        for (std::size_t i = 0; i < std::size(seq); ++i)
          if (r.parse(seq[i].in).utc_ns != want[i]) ++bad;
    });
  for (auto& th : ts) th.join();
  CHECK(bad == 0);
}

// frugal: verifies REQ-020
TEST_CASE("time: leap second 23:59:60 on 06-30 / 12-31 is next-day midnight (ISS-136)", "[time][leap]") {
  const auto ny = with_tz(R"({"zone":"America/New_York"})");
  const TimeParser tp(*ny);
  const auto same = [&](const char* leap, const char* next) {
    const TimeValue a = tp.parse(leap), b = tp.parse(next);
    INFO(leap << " vs " << next);
    REQUIRE(a.ok());
    REQUIRE(b.ok());
    CHECK(a.utc_ns == b.utc_ns);
    CHECK(a.offset_minutes == b.offset_minutes);
    CHECK(a.fold_seconds == b.fold_seconds);
  };
  same("20161231235960", "20170101000000");  // offset-less NY: EST
  same("20160630235960", "20160701000000");  // EDT: the offset of the resulting instant
  CHECK(tp.parse("20160630235960").offset_minutes == -240);
  CHECK(tp.parse("20161231235960").offset_minutes == -300);
  same("20161231235960-0500", "20170101000000-0500");
  same("20161231235960+0530", "20170101000000+0530");
  same("20160630235960-0400", "20160701000000-0400");
  same("20161231235960.5", "20170101000000.5");
  same("20161231235960.123456789-0500", "20170101000000.123456789-0500");
  same("20160630235960.25", "20160701000000.25");
  CHECK(tp.parse("20161231235960-0500").utc_ns == tp.parse("20161231235959-0500").utc_ns + 1000000000);
  CHECK(tp.parse("20161231235960").utc_ns == 1483246800000000000LL);  // 2017-01-01T05:00:00Z
  // everything else at second 60/61 stays bad_time
  for (const char* bad : {"20161231235961", "20160630235961", "20161231235961.5", "20161231235961-0500",
                          "20161231225960", "20161231235860", "20161231235860-0500", "20161231005960",
                          "20160701235960", "20161130235960", "20160229235960", "20161230235960", "20160531235960",
                          "20240101235960", "20161231236060", "20161231235962", "20160630235961+0530"}) {
    INFO(bad);
    const TimeValue v = tp.parse(bad);
    CHECK(v.err == TimeErr::bad_time);
    CHECK(v.utc_ns == 0);
  }
  CHECK(tp.parse("20161231235959").ok());
  CHECK(tp.parse("201612312359").ok());  // short forms are unaffected
  CHECK(tp.parse("2016123123").ok());
  CHECK(tp.parse_reference("20161231235960").utc_ns == tp.parse("20161231235960").utc_ns);
  CHECK(tp.parse_reference("20161231235961").err == TimeErr::bad_time);
}

// frugal: verifies REQ-020
TEST_CASE("time: a leap value is an ordinary resolved instant in a stream (ISS-136)", "[time][leap][fold]") {
  const auto ny = with_tz(R"({"zone":"America/New_York"})");
  const TimeParser tp(*ny);
  TimeResolver a(tp), b(tp);
  const TimeValue la = a.parse("20241231235960"), lb = b.parse("20250101000000");  // next-day midnight
  REQUIRE(la.ok());
  CHECK(la.utc_ns == lb.utc_ns);
  CHECK(a.sticky() == b.sticky());
  CHECK(!a.sticky());
  // the state after a leap value is that of the next-day midnight: a fold stream afterwards behaves as usual
  TimeResolver r(tp);
  r.parse("20241231235960");
  CHECK(!r.sticky());
  expect_at(r, "20241103011000", "-0400");
  expect_at(r, "20241103014000", "-0400");
  expect_at(r, "20241103010500", "-0500");
  CHECK(r.sticky());
  r.parse("20241231235960");  // outside the window: clears the state like any other later time
  CHECK(!r.sticky());
}

// ---- ISS-160: fixed-width parse fast path and the TimeResolver window cache, against the old paths ----

namespace {
void same_value(const TimeValue& a, const TimeValue& b) {
  REQUIRE(a.err == b.err);
  REQUIRE(a.utc_ns == b.utc_ns);
  REQUIRE(a.offset_minutes == b.offset_minutes);
  REQUIRE(a.fold_seconds == b.fold_seconds);
}
// parse() of an exact-size heap copy (reads past the view would show under ASan) against parse_reference()
void parse_matches(const TimeParser& tp, const string& t) {
  const auto buf = std::make_unique<char[]>(t.size() ? t.size() : 1);
  if (!t.empty()) std::memcpy(buf.get(), t.data(), t.size());
  const std::string_view sv(buf.get(), t.size());
  INFO("'" << t << "'");
  same_value(tp.parse(sv), tp.parse_reference(sv));
}
const char* const kIss160Zones[] = {
    R"({"zone":"America/New_York"})", R"({"zone":"America/New_York","repair":[{"snap_offset_minutes":1}]})",
    R"({"zone":"UTC","repair":[{"snap_offset_minutes":7}]})", R"({"fixed_offset_minutes":-300})",
    R"({"fixed_offset_minutes":330,"repair":[{"snap_offset_minutes":2}]})", R"({"zone":"Australia/Lord_Howe"})", "",
    R"({"zone":"No/Such_Zone"})"};
}  // namespace

// frugal: verifies ISS-160
TEST_CASE("time: fast path equals parse_reference on every timestamp shape (ISS-160)", "[time][iss160]") {
  const char* const edge[] = {
      "20240102030405", "20240102030405-0500", "20240102030405+0000", "20240102030405-0000", "20240102030405+1400",
      "20240102030405.1", "20240102030405.1-0500", "20240102030405.123456789-0500", "20240102030405.1234567894-0500",
      "20240102030405.1234567895-0500", "20240102030405.9999999995+0000", "20241231235959.9999999999-0500",
      "20240102030405.99999999999999", "20240102030405.", "20240102030405.-0500", "20240102030405..1", "20240102030405.1.2",
      "20240630235960-0500", "20240630235960", "20241231235960+0000", "20240629235960", "20240102235960", "20240102235961",
      "20240229000000", "20230229000000-0500", "21000229000000", "20000229000000", "00000101000000", "00010101000000+0000",
      "99991231235959+0000", "99991231235959", "17000101000000", "17561231235959", "22621231235959", "22640101000000",
      "20240102030405-0501", "20240102030405-0507", "20240102030405-0508", "20240102030405+0552", "20240102030405+2359",
      "20240102030405+2400", "20240102030405+2345", "20240102030405-0560", "20240102030405-05a0", "20240102030405x0500",
      "2024010203040a", "2024010203040-0500", "202401020304050", "202401020304050-0500", "2024010203040", "20240102",
      "2024010203", "202401020304", "202401", "2024", "202", "", "20240102-0500", "2024010203-0500", "202401020304+0100",
      "20240102030405-05", "20240102030405-050", "2024 102030405", "20241303030405", "20240132030405", "20240100030405",
      "20240102240000", "20240102236000", "20241103013000", "20241103013000-0400", "20241103013000-0500",
      "20240310023000", "20240310023000-0500", "20241103010000.5", "-0500", "+0500x", "20240102030405+-0500",
      "2024010203040\x80", "\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff", "20240102030405.5\xff",
      "20240102030405.123456789012-0500", "20240102030405.12345-0530", "20240102030405.12345+0545"};
  for (const char* z : kIss160Zones) {
    const TimeParser tp(*with_tz(z));
    INFO(z);
    for (const char* e : edge) parse_matches(tp, e);
  }
  // random fuzz: every digit count, fraction length 0..12, on- and off-grid offsets, single-byte corruptions
  std::mt19937_64 g(0x160F);
  for (const char* z : kIss160Zones) {
    const TimeParser tp(*with_tz(z));
    INFO(z);
    for (unsigned round = 0; round < 60000; ++round) {
      string t;
      const unsigned yr = g() % 8 ? 1990 + g() % 50 : g() % 10000;
      t = std::to_string(yr);
      if (t.size() < 4) t.insert(0, 4 - t.size(), '0');
      put2(t, g() % 8 ? 1 + g() % 12 : g() % 100);
      put2(t, g() % 8 ? 1 + g() % 31 : g() % 100);
      put2(t, g() % 8 ? g() % 24 : g() % 100);
      put2(t, g() % 8 ? g() % 60 : g() % 100);
      put2(t, g() % 8 ? g() % 60 : 60 + g() % 3);
      if (g() % 3 == 0) {
        t.push_back('.');
        for (unsigned i = g() % 13; i; --i) t.push_back(static_cast<char>('0' + g() % 10));
      }
      if (g() % 4 != 0) {
        t.push_back(g() % 2 ? '-' : '+');
        put2(t, g() % 6 ? g() % 15 : g() % 100);
        put2(t, g() % 2 ? 15 * (g() % 4) : g() % 100);
      }
      if (g() % 5 == 0) t.resize(g() % (t.size() + 1));
      if (g() % 7 == 0 && !t.empty()) t[g() % t.size()] = "x -+.9:\x80"[g() % 8];
      if (g() % 15 == 0) t.insert(g() % (t.size() + 1), 1, static_cast<char>('0' + g() % 10));
      parse_matches(tp, t);
    }
  }
}

namespace {
// Candidate times around the America/New_York transitions of 2023-2025 (fold at the first Sunday of November, gap at
// the second Sunday of March): offset-less, with -0400 / -0500, with fractions, and errors.
std::vector<string> ny_stream_pool() {
  std::vector<string> pool;
  const char* days[] = {"20231105", "20241103", "20251102", "20230312", "20240310", "20250309"};
  for (const char* d : days)
    for (unsigned m = 0; m < 240; m += 4) {  // 00:00 .. 03:56 local
      string t = d;
      put2(t, m / 60);
      put2(t, m % 60);
      put2(t, m % 7 * 8);
      pool.push_back(t);
      if (m % 3 == 0) pool.push_back(t + "-0400");
      if (m % 3 == 1) pool.push_back(t + "-0500");
      if (m % 5 == 0) pool.push_back(t + ".25");
    }
  pool.push_back("20241102120000");  // far from every window
  pool.push_back("2024110301300x");  // errors pass through
  pool.push_back("20241103013000-2400");
  return pool;
}
}  // namespace

// frugal: verifies ISS-160
TEST_CASE("time: TimeResolver window cache equals the uncached resolver on fold/gap streams (ISS-160)", "[time][fold][iss160]") {
  const std::vector<string> pool = ny_stream_pool();
  for (const char* z : {R"({"zone":"America/New_York"})", R"({"zone":"America/New_York","ambiguous_walkback_minutes":0})",
                        R"({"zone":"Australia/Lord_Howe"})", R"({"fixed_offset_minutes":-300})"}) {
    const auto prof = with_tz(z);
    const TimeParser tp(*prof);
    INFO(z);
    TimeResolver r(tp), saved(tp);
    time_ref::RefResolver ref(tp), ref_saved(tp);
    std::mt19937_64 g(0x160A);
    std::size_t i = 0;
    for (unsigned step = 0; step < 200000; ++step) {
      const unsigned k = static_cast<unsigned>(g() % 100);
      if (k < 2) {
        r.reset(), ref.reset();
      } else if (k < 4) {
        saved = r, ref_saved = ref;  // snapshot ...
      } else if (k < 5) {
        r = saved, ref = ref_saved;  // ... and roll back
      }
      if (g() % 50 == 0) i = static_cast<std::size_t>(g() % pool.size());
      else i = (i + pool.size() + static_cast<std::size_t>(g() % 12) - 8) % pool.size();  // mostly forward, walk-backs
      const TimeValue v = tp.parse(pool[i]);
      const TimeValue a = r.resolve(v), b = ref.resolve(v);
      INFO(step << " '" << pool[i] << "'");
      same_value(a, b);
      REQUIRE(r.sticky() == ref.sticky);
    }
  }
}

// frugal: verifies ISS-160
TEST_CASE("time: explicit offsets inside a fold window and sticky state across a stream (ISS-160)", "[time][fold][iss160]") {
  const TimeParser tp(*with_tz(R"({"zone":"America/New_York"})"));
  TimeResolver r(tp);
  time_ref::RefResolver ref(tp);
  auto step = [&](const char* s) {
    const TimeValue v = tp.parse(s), a = r.resolve(v), b = ref.resolve(v);
    INFO(s);
    same_value(a, b);
    CHECK(r.sticky() == ref.sticky);
    return a;
  };
  CHECK(step("20241103011000-0400").utc_ns == tp.parse("20241103011000-0400").utc_ns);  // explicit, before the transition
  CHECK(!r.sticky());
  CHECK(step("20241103013000").offset_minutes == -240);  // offset-less: still the first occurrence
  CHECK(step("20241103011000-0500").offset_minutes == -300);  // explicit, after the transition: sticky
  CHECK(r.sticky());
  CHECK(step("20241103014000").offset_minutes == -300);  // offset-less now on the second occurrence
  CHECK(!step("2024110301300x").ok());                   // an error keeps the state
  CHECK(step("20241103012000").offset_minutes == -300);
  CHECK(step("20240310023000").offset_minutes == -240);  // gap (outside every fold): state cleared
  CHECK(!r.sticky());
  CHECK(step("20241103012000").offset_minutes == -240);  // fresh window entry
  CHECK(step("20231105013000-0500").offset_minutes == -300);  // another year's window: sticky there
  CHECK(r.sticky());
  CHECK(step("20241103013000").offset_minutes == -240);  // window differs: first occurrence, not sticky
  CHECK(!r.sticky());
}

// frugal: verifies ISS-194
// The table of the retired benchmark epoch routine (tests/fixtures/profile/time_utc_table.json): a UTC TimeParser (no tz block) reads
// offset-less text as UTC. `null` entries must not parse; a value outside int64 ns is out_of_range; text with '^' or '~' is one field
// here (the benchmark cut it at the first one), so it is an error.
TEST_CASE("time: UTC table of the retired benchmark routine (offset-less = UTC, explicit offsets, short forms)", "[time][iss194]") {
  const TimeParser tp(*with_tz(""));
  json::Document doc;
  REQUIRE(doc.parse(golden::slurp(kGolden + "/time_utc_table.json")).ok());
  std::size_t total = 0;
  std::vector<string> bad;
  doc.root().find("cases").each([&](json::Value c) {
    ++total;
    const string in(c.find("in").as_string());
    const TimeValue v = tp.parse(in);
    const json::Value ns = c.find("ns");
    if (c.find("wide") || in.find_first_of("^~") != string::npos) {
      if (v.ok()) bad.push_back(in + " parsed, expected error (cut or beyond int64)");
    } else if (ns.is_null()) {
      if (v.ok() && !long_fraction(in)) bad.push_back(in + " parsed, expected null");  // long_fraction: documented (ISS-143)
    } else if (!v.ok()) bad.push_back(in + " " + time_err_name(v.err));
    else if (v.utc_ns != ns.as_int()) bad.push_back(in + " ns differs");
  });
  for (const string& s : bad) std::printf("  %s\n", s.c_str());
  CHECK(bad.empty());
  CHECK(total > 70);
}
