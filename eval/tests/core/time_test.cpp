// HL7 timestamp parser (DES-022): parity with the legacy fix_time + parse_time_python on generated timestamps
// (eval/tests/fixtures/profile/time.json, time_zones.json from tools/codegen/gen_profile_goldens.py), documented differences,
// two zones in one process, repair as profile data, and a multithreaded stress test for the TSan build.
#include <catch2/catch_test_macros.hpp>
#include "hl7core/testing/source_root.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdio>
#include <cstring>
#include <memory>
#include <random>
#include <span>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "golden_replay.hpp"
#include "hl7core/parse/sites/json.hpp"
#include "hl7core/parse/sites/site.hpp"
#include "hl7core/parse/sites/recipe.hpp"
#include "hl7core/parse/parsers/report.hpp"
#include "hl7core/parse/parsers/time.hpp"
#include "hl7core/parse/parsers/time_format.hpp"
#include "time_ref.hpp"

using namespace hl7core;
using std::string;

namespace {

const string kProfiles = HL7CORE_PROFILES_DIR;
const string kGolden = HL7CORE_GOLDEN_DIR;
// frugal: ISS-402  the rule 5 role table every TimeResolver here is given (the built-in one)
const std::span<const TimeRole> kRoles = PlanRoutingTable::builtin().time_roles();

std::shared_ptr<const Site> emory() {
  const string text = golden::slurp(kProfiles + "/sites/emory.profile.json");
  REQUIRE(!text.empty());
  const LoadResult lr = load_site(text);
  REQUIRE(lr.ok());
  return lr.site;
}

std::shared_ptr<const Site> with_tz(const string& tz) {
  const LoadResult lr = load_site(R"({"profile_format":1,"name":"t")" + (tz.empty() ? string() : ",\"tz\":" + tz) + "}");
  REQUIRE(lr.ok());
  return lr.site;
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
  const TimeParser tp(p->tz);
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
  const TimeParser tp(p->tz);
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
  const TimeParser a(repaired->tz), b(plain->tz);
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
  CHECK(TimeParser(wide->tz).parse("20240101120000+0402").offset_minutes == 240);
  CHECK(TimeParser(wide->tz).parse("20240101120000+0403").err == TimeErr::bad_offset);  // 3 from 0400, over tolerance 2
  const auto max = with_tz(R"({"zone":"UTC","repair":[{"snap_offset_minutes":7}]})");
  CHECK(TimeParser(max->tz).parse("20240101120000+0407").offset_minutes == 240);
  CHECK(TimeParser(max->tz).parse("20240101120000+0408").offset_minutes == 255);
}

// frugal: verifies REQ-020
TEST_CASE("time: other zones match pandas localisation", "[time]") {
  json::Document doc;
  REQUIRE(doc.parse(golden::slurp(kGolden + "/time_zones.json")).ok());
  std::size_t n = 0;
  Stats st;
  doc.root().find("zones").each_member([&](std::string_view zone, json::Value cases) {
    const auto p = with_tz("{\"zone\":\"" + string(zone) + "\"}");
    const TimeParser tp(p->tz);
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
  const TimeParser a(ny->tz), b(kol->tz), c(lon->tz);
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
  const TimeParser fx(with_tz(R"({"fixed_offset_minutes":-300})")->tz);
  CHECK(fx.parse("20240715120000").offset_minutes == -300);
  CHECK(fx.parse("20240715120000").utc_ns == 1721059200000000000LL + 3600LL * 1000000000);
  const TimeParser none(with_tz("")->tz);
  CHECK(none.parse("20240715120000").utc_ns == 1721044800000000000LL);
  const TimeParser bad(with_tz(R"({"zone":"Nowhere/Land"})")->tz);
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
  const TimeParser none(with_tz("")->tz);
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
TEST_CASE("time: threads share one immutable Site with a time parser and per-thread resolvers", "[time][threads]") {
  const auto p = emory();
  const TimeParser tp(p->tz);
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
    const TimeParser tp(with_tz(tz)->tz);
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
  const TimeParser ny(with_tz(R"({"zone":"America/New_York"})")->tz);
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
  const TimeParser u(utc->tz), n(ny->tz);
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
  const TimeParser u(prof->tz);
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
  const TimeParser u(prof->tz);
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
  const TimeParser p_utc(utc->tz), p_ny(ny->tz);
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
  const TimeParser u(utc->tz);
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
using Anchor = TimeResolver::Anchor;
// One message of sender `app` whose MSH-7 is `ts`: its MSH-7 cell resolves to `ts` + `off` (ISS-267 rule 3); returns the outcome.
Anchor msh_at(TimeResolver& r, const char* ts, const char* off, const char* app = "APP") {
  const Anchor a = r.begin_message(ts, app, "FAC");
  expect_at(r, ts, off);
  return a;
}
}  // namespace

// frugal: ISS-199
// frugal: verifies REQ-020
TEST_CASE("time: gap_seconds flags only offset-less gap times", "[time][gap]") {
  const auto ny = with_tz(R"({"zone":"America/New_York"})");
  const TimeParser tp(ny->tz);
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
// frugal: verifies ISS-267
TEST_CASE("time: MSH-7 anchors of one sender in order, America/New_York 2024-11-03", "[time][fold]") {
  const auto ny = with_tz(R"({"zone":"America/New_York"})");
  const TimeParser tp(ny->tz);
  REQUIRE(tp.walkback_minutes() == 5);
  TimeResolver r(tp, kRoles);
  CHECK(msh_at(r, "20241103004500", "-0400") == Anchor::outside);     // 15 minutes before the window: exact, near
  CHECK(msh_at(r, "20241103011000", "-0400") == Anchor::in_order);    // P = 00:45
  CHECK(msh_at(r, "20241103014000", "-0400") == Anchor::in_order);
  CHECK(msh_at(r, "20241103013700", "-0400") == Anchor::in_order);    // 3 minutes back: within K
  CHECK(msh_at(r, "20241103011500", "-0400") == Anchor::out_of_order);  // 25 minutes late (cold delay D_eff = 55): F, P kept
  CHECK(msh_at(r, "20241103015900", "-0400") == Anchor::in_order);
  CHECK(msh_at(r, "20241103010030", "-0500") == Anchor::fold_step);   // d = 58.5 > delay, S - P = 1.5 <= G: second, sticky
  CHECK(msh_at(r, "20241103013000", "-0500") == Anchor::sticky);
  CHECK(msh_at(r, "20241103010100", "-0500") == Anchor::out_of_order);  // sticky: S, more than K behind P (P kept)
  CHECK(msh_at(r, "20241103021000", "-0500") == Anchor::outside);     // after the window: the sticky flag is kept
  CHECK(msh_at(r, "20241103012000", "-0500") == Anchor::out_of_order);  // still sticky in this window
  CHECK(msh_at(r, "20240601120000", "-0400") == Anchor::far);
  // the owner's example 01:50 then 01:00 is, with no history, a late message (d = 50 < L - G = 55); 01:59 then 01:00:30 a fold step
  TimeResolver o(tp, kRoles);
  msh_at(o, "20241103015000", "-0400");
  CHECK(msh_at(o, "20241103010000", "-0400") == Anchor::out_of_order);
  CHECK(msh_at(o, "20241103015900", "-0400") == Anchor::in_order);
  CHECK(msh_at(o, "20241103010030", "-0500") == Anchor::fold_step);
  // fractions take part in the comparison and are kept
  TimeResolver fr(tp, kRoles);
  fr.begin_message("20241103015959.25", "APP", "FAC");
  CHECK(fr.parse("20241103015959.25").utc_ns == tp.parse("20241103015959.25-0400").utc_ns);
  fr.begin_message("20241103010000.5", "APP", "FAC");
  CHECK(fr.parse("20241103010000.5").utc_ns == tp.parse("20241103010000.5-0500").utc_ns);
  // the stateless parse is the first occurrence, flagged with the fold length
  const TimeValue s = tp.parse("20241103013000");
  CHECK(s.utc_ns == tp.parse("20241103013000-0400").utc_ns);
  CHECK(s.fold_seconds == 3600);
  CHECK(tp.parse("20241103023000").fold_seconds == 0);
}

// frugal: verifies REQ-020
// frugal: verifies ISS-267
TEST_CASE("time: MSH-7 anchors starting late, explicit offsets (rule 1), far and bad MSH-7, reset", "[time][fold]") {
  const TimeParser tp(with_tz(R"({"zone":"America/New_York"})")->tz);
  TimeResolver r(tp, kRoles);
  CHECK(msh_at(r, "20241103015800", "-0400") == Anchor::first_seen);  // the sender starts late in the window
  CHECK(msh_at(r, "20241103010200", "-0500") == Anchor::fold_step);   // 56 minutes back: standard
  TimeResolver early(tp, kRoles);
  msh_at(early, "20241103010500", "-0400");  // a first anchor early in the window is the first occurrence too
  // offset-bearing timestamps keep their offset whatever the state, as anchors and as content
  CHECK(r.begin_message("20241103013000-0400", "APP", "FAC") == Anchor::exact);
  expect_at(r, "20241103013000-0400", "");
  CHECK(r.parse("20241103011000-0500").offset_minutes == -300);
  // an explicit standard-time MSH-7 inside the window makes the sender sticky
  TimeResolver ex(tp, kRoles);
  CHECK(ex.begin_message("20241103011500-0500", "APP", "FAC") == Anchor::exact);
  CHECK(msh_at(ex, "20241103012000", "-0500") == Anchor::sticky);
  // a far MSH-7 never clears the sender's entry; its content fold times are unresolved (rule 6: first)
  CHECK(ex.begin_message("20240715120000-0400", "APP", "FAC") == Anchor::far);
  TimeValue c = tp.parse("20241103013000");
  CHECK(ex.resolve_inplace(c) == TimeResolver::Rule::unresolved);
  expect_at(ex, "20241103013000", "-0400");
  CHECK(msh_at(ex, "20241103012500", "-0500") == Anchor::sticky);
  // a bad, empty or `""` MSH-7 is no anchor: rule 6; errors pass through
  for (const char* bad : {"2024110301300x", "", "\"\"", "20241103013000-2400"}) {
    INFO(bad);
    CHECK(ex.begin_message(bad, "APP", "FAC") == Anchor::missing);
    expect_at(ex, "20241103013000", "-0400");
  }
  CHECK(ex.parse("2024110301300x").err == TimeErr::bad_char);
  CHECK(msh_at(ex, "20241103013000", "-0500") == Anchor::sticky);  // the sender kept its state across them
  // reset() starts a new stream
  ex.reset();
  CHECK(msh_at(ex, "20241103010000", "-0400") == Anchor::first_seen);
  // a fold of another year is another window: the stale entry does not carry over
  TimeResolver yr(tp, kRoles);
  msh_at(yr, "20231105015800", "-0400");
  CHECK(msh_at(yr, "20231105010200", "-0500") == Anchor::fold_step);
  CHECK(msh_at(yr, "20241103015000", "-0400") == Anchor::in_order);  // a year after P, not sticky in this window
  // the MSH-7 parse is kept: parse_text of the same text is that value, other texts parse
  CHECK(yr.parse_text("20241103015000").utc_ns == tp.parse("20241103015000").utc_ns);
  CHECK(yr.parse_text("20241103015000").fold_seconds == 3600);
  CHECK(yr.parse_text("2024110301500").utc_ns == tp.parse("2024110301500").utc_ns);
}

// frugal: verifies ISS-267
TEST_CASE("time: rule 1 explicit MSH-7 offsets and sticky senders", "[time][fold]") {
  const TimeParser tp(with_tz(R"({"zone":"America/New_York"})")->tz);
  TimeResolver r(tp, kRoles);
  CHECK(r.begin_message("20241103011000-0400", "APP", "FAC") == Anchor::exact);  // before the transition: not sticky
  CHECK(msh_at(r, "20241103013000", "-0400") == Anchor::in_order);
  CHECK(r.begin_message("20241103011000-0500", "APP", "FAC") == Anchor::exact);  // after it: sticky
  CHECK(msh_at(r, "20241103014000", "-0500") == Anchor::sticky);
  CHECK(msh_at(r, "20241103012000", "-0500") == Anchor::out_of_order);  // sticky, more than K behind P = 01:40 EST
  CHECK(r.begin_message("20240310023000", "APP", "FAC") == Anchor::far);  // a gap time, far from every fold
  CHECK(msh_at(r, "20241103014500", "-0500") == Anchor::sticky);
  CHECK(r.begin_message("20231105013000-0500", "APP", "FAC") == Anchor::exact);  // another year's window: sticky there
  CHECK(msh_at(r, "20231105013200", "-0500") == Anchor::sticky);
  CHECK(msh_at(r, "20241103013000", "-0400") == Anchor::in_order);  // window differs: not sticky; a year after P
}

// frugal: verifies REQ-020
TEST_CASE("time: walk-back tolerance is profile data", "[time][fold]") {
  const TimeParser zero(with_tz(R"({"zone":"America/New_York","ambiguous_walkback_minutes":0})")->tz);
  TimeResolver a(zero, kRoles);
  msh_at(a, "20241103014000", "-0400");
  CHECK(msh_at(a, "20241103014000", "-0400") == Anchor::first_seen);  // the same message again: no-op (idempotent)
  CHECK(msh_at(a, "20241103014000.0", "-0400") == Anchor::in_order);  // another message, the same instant: not a step back
  CHECK(msh_at(a, "20241103013959", "-0400") == Anchor::out_of_order);  // any step back is late (cold delay 60)
  const TimeParser wide(with_tz(R"({"zone":"America/New_York","ambiguous_walkback_minutes":60})")->tz);
  TimeResolver b(wide, kRoles);
  msh_at(b, "20241103015000", "-0400");
  CHECK(msh_at(b, "20241103010000", "-0400") == Anchor::in_order);  // 50 minutes back is within 60
  for (const char* bad : {R"({"zone":"UTC","ambiguous_walkback_minutes":-1})", R"({"zone":"UTC","ambiguous_walkback_minutes":61})"}) {
    const LoadResult lr = load_site(string(R"({"profile_format":1,"name":"t","tz":)") + bad + "}");
    CHECK(lr.error.code == SiteErr::bad_value);
    CHECK(lr.error.path == "/tz/ambiguous_walkback_minutes");
  }
  const LoadResult s = load_site(R"({"profile_format":1,"name":"t","tz":{"zone":"UTC","ambiguous_walkback_minutes":"5"}})");
  CHECK(s.error.code == SiteErr::wrong_type);
}

// frugal: verifies ISS-267
TEST_CASE("time: fold anchor tz keys load, validate and derive per zone", "[time][fold]") {
  auto ld = [](const char* tz) { return load_site(string(R"({"profile_format":1,"name":"t","tz":)") + tz + "}"); };
  // ranges and types
  for (const char* k : {"max_message_delay_minutes", "fold_anchor_window_minutes"}) {
    const int hi = string(k) == "max_message_delay_minutes" ? 60 : 1440;
    for (int v : {-1, hi + 1}) {
      const LoadResult lr = ld((R"({"zone":"UTC",")" + string(k) + "\":" + std::to_string(v) + "}").c_str());
      CHECK(lr.error.code == SiteErr::bad_value);
      CHECK(lr.error.path == "/tz/" + string(k));
    }
    for (int v : {0, hi}) CHECK(ld((R"({"zone":"UTC",")" + string(k) + "\":" + std::to_string(v) + "}").c_str()).error.code == SiteErr::ok);
    CHECK(ld((R"({"zone":"UTC",")" + string(k) + R"(":"5"})").c_str()).error.code == SiteErr::wrong_type);
  }
  CHECK(ld(R"({"zone":"UTC","ambiguous_default":"first"})").error.code == SiteErr::ok);
  const LoadResult sec = ld(R"({"zone":"UTC","ambiguous_default":"second"})");
  REQUIRE(sec.error.code == SiteErr::ok);
  CHECK(sec.site->tz.ambiguous_second);
  const LoadResult bad = ld(R"({"zone":"UTC","ambiguous_default":"third"})");
  CHECK(bad.error.code == SiteErr::bad_value);
  CHECK(bad.error.path == "/tz/ambiguous_default");
  CHECK(ld(R"({"zone":"UTC","ambiguous_default":1})").error.code == SiteErr::wrong_type);
  for (const char* hl : {"0", "8761"}) {
    const LoadResult lr = ld((string(R"({"zone":"UTC","sender_stats_half_life_hours":)") + hl + "}").c_str());
    CHECK(lr.error.code == SiteErr::bad_value);
    CHECK(lr.error.path == "/tz/sender_stats_half_life_hours");
  }
  for (const char* hl : {"1", "8760"}) {
    const LoadResult lr = ld((string(R"({"zone":"UTC","sender_stats_half_life_hours":)") + hl + "}").c_str());
    REQUIRE(lr.error.code == SiteErr::ok);
    CHECK(TimeParser(lr.site->tz).sender_stats_half_life_hours() == std::stoi(hl));
  }
  CHECK(ld(R"({"zone":"UTC","sender_stats_half_life_hours":"24"})").error.code == SiteErr::wrong_type);
  CHECK(TimeParser(ld(R"({"zone":"UTC"})").site->tz).sender_stats_half_life_hours() == 24);
  // derived per fold of length L (the window's fold_seconds): New York 60, Lord Howe 30
  const TimeParser ny(with_tz(R"({"zone":"America/New_York"})")->tz);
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
  const TimeParser lh(with_tz(R"({"zone":"Australia/Lord_Howe"})")->tz);
  keys(lh, lh.parse("20240407014500").fold_seconds / 60, 5, 25, 25);  // L = 30
  // K above L: K_eff = L, D_eff = 0, W = L
  keys(TimeParser(with_tz(R"({"zone":"Australia/Lord_Howe","ambiguous_walkback_minutes":60})")->tz), 30, 30, 0, 30);
  // K + D > L clamps D (K=60, D=60, L=60 -> 60, 0, 60); an explicit W is kept as given
  const TimeParser cl(with_tz(R"({"zone":"America/New_York","ambiguous_walkback_minutes":60,"max_message_delay_minutes":60,"fold_anchor_window_minutes":7,"ambiguous_default":"second"})")->tz);
  CHECK(cl.max_message_delay_minutes() == 60);
  CHECK(cl.fold_anchor_window_minutes() == 7);
  CHECK(cl.ambiguous_default_second());
  keys(cl, 60, 60, 0, 7);
  keys(TimeParser(with_tz(R"({"zone":"America/New_York","ambiguous_walkback_minutes":60,"max_message_delay_minutes":60})")->tz), 60, 60, 0, 60);
  keys(TimeParser(with_tz(R"({"zone":"America/New_York","max_message_delay_minutes":10})")->tz), 60, 5, 10, 10);
  keys(TimeParser(with_tz(R"({"zone":"America/New_York","max_message_delay_minutes":10})")->tz), 30, 5, 10, 10);
  keys(TimeParser(with_tz(R"({"zone":"America/New_York","max_message_delay_minutes":50})")->tz), 30, 5, 25, 25);  // 50 clamped to L - K
  keys(TimeParser(with_tz(R"({"zone":"UTC"})")->tz), 0, 0, 0, 0);
}

// frugal: verifies REQ-020
TEST_CASE("time: spring-forward gap shifts forward by the gap", "[time][gap]") {
  const TimeParser tp(with_tz(R"({"zone":"America/New_York"})")->tz);
  const TimeValue v = tp.parse("20240310023000");
  REQUIRE(v.ok());
  CHECK(v.utc_ns == tp.parse("20240310033000-0400").utc_ns);  // 03:30 EDT
  CHECK(v.offset_minutes == -240);
  CHECK(v.fold_seconds == 0);
  CHECK(tp.parse("20240310020000").utc_ns == tp.parse("20240310030000-0400").utc_ns);
  CHECK(tp.parse("20240310025959.5").utc_ns == tp.parse("20240310035959.5-0400").utc_ns);
  TimeResolver r(tp, kRoles);
  CHECK(r.parse("20240310023000").utc_ns == v.utc_ns);  // through a resolver: the same (rule 1: no fold)
  CHECK(r.begin_message("20240310023000", "APP", "FAC") == TimeResolver::Anchor::far);
  CHECK(r.parse("20240310023000").utc_ns == v.utc_ns);
  // fixed offsets have neither gaps nor folds
  const TimeParser fx(with_tz(R"({"fixed_offset_minutes":-300})")->tz);
  TimeResolver f(fx, kRoles);
  CHECK(f.begin_message("20241103013000", "APP", "FAC") == TimeResolver::Anchor::far);
  CHECK(f.parse("20241103013000").utc_ns == fx.parse("20241103013000-0500").utc_ns);
  CHECK(f.parse("20241103010000").utc_ns == fx.parse("20241103010000-0500").utc_ns);
}

// frugal: verifies REQ-020
TEST_CASE("time: folds and gaps in the southern hemisphere and a half-hour DST zone", "[time][fold]") {
  // Australia/Sydney: DST ends 2024-04-07 03:00 AEDT (+1100) -> 02:00 AEST (+1000); starts 2024-10-06 02:00 -> 03:00
  const TimeParser syd(with_tz(R"({"zone":"Australia/Sydney"})")->tz);
  CHECK(syd.parse("20240407023000").fold_seconds == 3600);
  TimeResolver s(syd, kRoles);
  msh_at(s, "20240407021000", "+1100");
  msh_at(s, "20240407025800", "+1100");
  CHECK(msh_at(s, "20240407020200", "+1000") == Anchor::fold_step);
  msh_at(s, "20240407024000", "+1000");
  CHECK(msh_at(s, "20240407031000", "+1000") == Anchor::outside);
  CHECK(s.parse("20241006023000").utc_ns == syd.parse("20241006033000+1100").utc_ns);  // gap: 03:30 AEDT
  // Australia/Lord_Howe: +1100 summer, +1030 standard; DST ends 2024-04-07 02:00 -> 01:30 (a 30-minute fold), starts
  // 2024-10-06 02:00 -> 02:30 (a 30-minute gap)
  const TimeParser lh(with_tz(R"({"zone":"Australia/Lord_Howe"})")->tz);
  CHECK(lh.parse("20240407014500").fold_seconds == 1800);
  TimeResolver l(lh, kRoles);
  msh_at(l, "20240407013500", "+1100");
  msh_at(l, "20240407015800", "+1100");
  CHECK(msh_at(l, "20240407014000", "+1100") == Anchor::out_of_order);  // 18 minutes late (cold delay 25)
  CHECK(msh_at(l, "20240407013200", "+1030") == Anchor::fold_step);  // 26 minutes back, S - P = 4 <= K
  CHECK(msh_at(l, "20240407015000", "+1030") == Anchor::sticky);
  CHECK(msh_at(l, "20240407021000", "+1030") == Anchor::outside);
  const TimeValue g = lh.parse("20241006021500");
  CHECK(g.utc_ns == lh.parse("20241006024500+1100").utc_ns);  // shifted forward by 30 minutes
  CHECK(g.offset_minutes == 660);
}

// frugal: verifies REQ-020
TEST_CASE("time: a site profile must name its tz", "[time][profile]") {
  const LoadResult no = load_site(R"({"profile_format":1,"name":"s","layers":["base","s"]})");
  CHECK(!no.ok());
  CHECK(no.error.code == SiteErr::missing_key);
  CHECK(no.error.path == "/tz");
  CHECK(load_site(R"({"profile_format":1,"name":"s","layers":["base","s"],"tz":{"zone":"America/New_York"}})").ok());
  CHECK(load_site(R"({"profile_format":1,"name":"s","layers":["base","s"],"tz":{"fixed_offset_minutes":60}})").ok());
  CHECK(load_site(R"({"profile_format":1,"name":"base","layers":["base"]})").ok());  // a base layer on its own may omit it
  CHECK(emory()->has_tz);
}

// frugal: verifies REQ-020
// frugal: verifies REQ-033
TEST_CASE("time: one shared TimeParser, one TimeResolver per thread", "[time][threads][fold]") {
  const auto p = emory();
  const TimeParser tp(p->tz);
  struct Step {
    const char* in;
    const char* want;  // the same instant with an explicit offset
  };
  static const Step seq[] = {{"20241103011000", "20241103011000-0400"}, {"20241103015800", "20241103015800-0400"},
                             {"20241103010200", "20241103010200-0500"}, {"20241103013000", "20241103013000-0500"},
                             {"20241103021000", "20241103021000-0500"}, {"20240310023000", "20240310033000-0400"}};
  std::vector<std::int64_t> want;
  for (const Step& s : seq) want.push_back(tp.parse(s.want).utc_ns);
  std::atomic<std::size_t> bad{0};
  std::vector<std::thread> ts;
  for (int t = 0; t < 8; ++t)
    ts.emplace_back([&] {
      TimeResolver r(tp, kRoles);
      for (int round = 0; round < 2000; ++round) {
        r.reset();
        for (std::size_t i = 0; i < std::size(seq); ++i) {   // one message per step: MSH-7 = the value
          r.begin_message(seq[i].in, "APP", "FAC");
          if (r.parse(seq[i].in).utc_ns != want[i]) ++bad;
        }
      }
    });
  for (auto& th : ts) th.join();
  CHECK(bad == 0);
}

// frugal: verifies REQ-020
TEST_CASE("time: leap second 23:59:60 on 06-30 / 12-31 is next-day midnight (ISS-136)", "[time][leap]") {
  const auto ny = with_tz(R"({"zone":"America/New_York"})");
  const TimeParser tp(ny->tz);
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
  const TimeParser tp(ny->tz);
  TimeResolver a(tp, kRoles), b(tp, kRoles);
  CHECK(a.begin_message("20241231235960", "APP", "FAC") == b.begin_message("20250101000000", "APP", "FAC"));
  const TimeValue la = a.parse("20241231235960"), lb = b.parse("20250101000000");  // next-day midnight
  REQUIRE(la.ok());
  CHECK(la.utc_ns == lb.utc_ns);
  // a leap MSH-7 is a far anchor like the next-day midnight: a fold stream afterwards behaves as usual
  TimeResolver r(tp, kRoles);
  msh_at(r, "20241103011000", "-0400");
  msh_at(r, "20241103015800", "-0400");
  CHECK(msh_at(r, "20241103010200", "-0500") == TimeResolver::Anchor::fold_step);
  CHECK(r.begin_message("20241231235960", "APP", "FAC") == TimeResolver::Anchor::far);  // the sender's sticky flag stays
  CHECK(r.parse("20241231235960").utc_ns == tp.parse("20250101000000").utc_ns);
  CHECK(msh_at(r, "20241103011000", "-0500") == TimeResolver::Anchor::out_of_order);  // sticky, far behind P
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
    const TimeParser tp(with_tz(z)->tz);
    INFO(z);
    for (const char* e : edge) parse_matches(tp, e);
  }
  // random fuzz: every digit count, fraction length 0..12, on- and off-grid offsets, single-byte corruptions
  std::mt19937_64 g(0x160F);
  for (const char* z : kIss160Zones) {
    const TimeParser tp(with_tz(z)->tz);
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
// frugal: verifies ISS-267
TEST_CASE("time: the anchor resolver (window memo) equals the reference on random message streams, rollback included", "[time][fold][iss160]") {
  const std::vector<string> pool = ny_stream_pool();
  // three senders; ("A", "BF") and ("AB", "F") are two senders (the key is length-prefixed)
  const char* const app[] = {"A", "AB", "A"};
  const char* const fac[] = {"BF", "F", "F"};
  for (const char* z : {R"({"zone":"America/New_York"})", R"({"zone":"America/New_York","ambiguous_walkback_minutes":0})",
                        R"({"zone":"America/New_York","fold_anchor_window_minutes":20,"ambiguous_default":"second"})",
                        R"({"zone":"America/New_York","max_message_delay_minutes":10,"ambiguous_walkback_minutes":60})",
                        R"({"zone":"Australia/Lord_Howe"})", R"({"fixed_offset_minutes":-300})"}) {
    const auto prof = with_tz(z);
    const TimeParser tp(prof->tz);
    INFO(z);
    TimeResolver r(tp, kRoles);
    time_ref::RefAnchor ref(tp), saved(tp);
    std::mt19937_64 g(0x267A);
    std::size_t i = 0;
    const auto near_i = [&](std::size_t at) { return (at + pool.size() + static_cast<std::size_t>(g() % 9) - 4) % pool.size(); };
    for (unsigned step = 0; step < 40000; ++step) {
      if (g() % 100 == 0) r.reset(), ref.reset();
      if (g() % 50 == 0) i = static_cast<std::size_t>(g() % pool.size());
      else i = (i + pool.size() + static_cast<std::size_t>(g() % 12) - 8) % pool.size();  // mostly forward, steps back
      const std::size_t s = static_cast<std::size_t>(g() % 3);
      const TimeResolver::Mark m = r.mark();
      saved = ref;
      r.begin_message(pool[i], app[s], fac[s]);
      ref.begin(pool[i], app[s], fac[s]);
      INFO(step << " MSH-7 '" << pool[i] << "' sender " << s);
      same_value(r.parse(pool[i]), ref.resolve(tp.parse(pool[i])));  // the MSH-7 cell
      for (int c = 0; c < 3; ++c) {
        const std::size_t j = near_i(i);
        INFO("cell '" << pool[j] << "'");
        same_value(r.parse(pool[j]), ref.resolve(tp.parse(pool[j])));
      }
      if (g() % 8 == 0) {  // a rejected message
        const bool ran = r.mark().epoch != m.epoch;  // false: the same message again (begin was a no-op)
        REQUIRE(r.rollback(m));
        ref = saved;
        if (ran) ref.begun = false;  // a rolled-back message may begin again
      }
    }
  }
}

// frugal: verifies ISS-267
TEST_CASE("time: rule 4 window edges A + K, A + K + 1 s, A - D_eff + 1 s, A - D_eff; ambiguous_default", "[time][fold]") {
  using Rule = TimeResolver::Rule;
  const auto rule = [](TimeResolver& r, const char* s) {
    TimeValue v = r.parser().parse(s);
    return r.resolve_inplace(v);
  };
  // derived keys (K 5, D_eff 55): (A - 55 min, A + 5 min] holds exactly one candidate of every fold time
  const TimeParser tp(with_tz(R"({"zone":"America/New_York"})")->tz);
  TimeResolver r(tp, kRoles);
  REQUIRE(r.begin_message("20241103013000-0500", "APP", "FAC") == Anchor::exact);  // A = 01:30 EST
  expect_at(r, "20241103013500", "-0500");  // F = A - D_eff (out), S = A + K (in)
  expect_at(r, "20241103013501", "-0400");  // F = A - D_eff + 1 s (in), S = A + K + 1 s (out)
  CHECK(rule(r, "20241103013500") == Rule::anchor);
  CHECK(rule(r, "20241103013501") == Rule::anchor);
  CHECK(rule(r, "20241103023000") == Rule::exact);
  CHECK(rule(r, "20241103013000-0400") == Rule::exact);
  CHECK(rule(r, "2024110301300x") == Rule::none);
  // D = 10: (A - 10 min, A + 5 min] leaves room for rule 6
  for (const bool second : {false, true}) {
    INFO("ambiguous_default second " << second);
    const TimeParser t2(with_tz(string(R"({"zone":"America/New_York","max_message_delay_minutes":10)") +
                                (second ? R"(,"ambiguous_default":"second"})" : "}"))->tz);
    TimeResolver q(t2, kRoles);
    REQUIRE(q.begin_message("20241103013000-0400", "APP", "FAC") == Anchor::exact);  // A = 01:30 EDT
    const char* rule6 = second ? "-0500" : "-0400";
    expect_at(q, "20241103013500", "-0400");  // A + K
    expect_at(q, "20241103013501", rule6);    // A + K + 1 s: no candidate
    expect_at(q, "20241103012001", "-0400");  // A - D + 1 s
    expect_at(q, "20241103012000", rule6);    // A - D: no candidate
    CHECK(rule(q, "20241103013501") == Rule::unresolved);
    CHECK(rule(q, "20241103012001") == Rule::anchor);
    // an offset-less MSH-7 with no evidence (first_seen) is ambiguous_default too; its own cell follows it
    TimeResolver n(t2, kRoles);
    CHECK(msh_at(n, "20241103013000", rule6) == Anchor::first_seen);
  }
}

// frugal: verifies ISS-267
TEST_CASE("time: rule 2: W gates the anchor; a far or bad MSH-7 leaves fold times to rule 6", "[time][fold]") {
  const TimeParser tp(with_tz(R"({"zone":"America/New_York"})")->tz);
  TimeResolver r(tp, kRoles);
  CHECK(r.begin_message("20241103020900", "APP", "FAC") == Anchor::outside);  // 9 minutes after the window, W = 55
  expect_at(r, "20241103013000", "-0500");
  CHECK(r.begin_message("20241103005500", "APP", "FAC") == Anchor::outside);  // 5 minutes before it
  expect_at(r, "20241103010100", "-0400");
  const TimeParser t7(with_tz(R"({"zone":"America/New_York","fold_anchor_window_minutes":7})")->tz);
  TimeResolver w(t7, kRoles);
  CHECK(w.begin_message("20241103020900", "APP", "FAC") == Anchor::far);
  expect_at(w, "20241103013000", "-0400");  // rule 6
  CHECK(w.begin_message("20241103020600", "APP", "FAC") == Anchor::outside);
  expect_at(w, "20241103013000", "-0500");
  CHECK(w.begin_message("20241104013000", "APP", "FAC") == Anchor::far);
  expect_at(w, "20241103013000", "-0400");
}

// frugal: verifies ISS-267
TEST_CASE("time: the cells of a message resolve the same in any order; a message across the rollback resolves per time", "[time][fold]") {
  struct Cell {
    const char* t;
    const char* off;
  };
  const auto check_perms = [](TimeResolver& r, std::vector<Cell> cells) {
    std::sort(cells.begin(), cells.end(), [](const Cell& a, const Cell& b) { return string(a.t) < string(b.t); });
    std::size_t n = 0;
    do {
      for (const Cell& c : cells) expect_at(r, c.t, c.off);
      ++n;
    } while (std::next_permutation(cells.begin(), cells.end(), [](const Cell& a, const Cell& b) { return string(a.t) < string(b.t); }));
    CHECK(n > 100);
  };
  // America/New_York 2020-11-01, L = 60: MSH-7 01:02 after 01:59 is 01:02 EST; (A - 55, A + 5] = (01:07 EDT, 01:07 EST]
  const TimeParser ny(with_tz(R"({"zone":"America/New_York"})")->tz);
  TimeResolver r(ny, kRoles);
  r.begin_message("202011010159", "APP", "FAC");
  REQUIRE(r.begin_message("202011010102", "APP", "FAC") == Anchor::fold_step);
  check_perms(r, {{"202011010105", "-0500"}, {"202011010100", "-0500"}, {"202011010158", "-0400"},
                  {"202011010107", "-0500"}, {"202011010108", "-0400"}, {"202011010102", "-0500"}});
  // Australia/Lord_Howe 2024-04-07, L = 30 (K 5, D_eff 25): MSH-7 01:32 after 01:58 is 01:32 +1030
  const TimeParser lh(with_tz(R"({"zone":"Australia/Lord_Howe"})")->tz);
  TimeResolver l(lh, kRoles);
  l.begin_message("20240407015800", "APP", "FAC");
  REQUIRE(l.begin_message("20240407013200", "APP", "FAC") == Anchor::fold_step);
  check_perms(l, {{"20240407015800", "+1100"}, {"20240407013300", "+1030"}, {"20240407013700", "+1030"},
                  {"20240407013701", "+1100"}, {"20240407013200", "+1030"}});
}

// frugal: verifies ISS-267
TEST_CASE("time: interleaved senders, one 20 minutes late, keep their own fold flag", "[time][fold]") {
  const TimeParser tp(with_tz(R"({"zone":"America/New_York"})")->tz);
  TimeResolver r(tp, kRoles);
  CHECK(msh_at(r, "202011010150", "-0400", "A") == Anchor::first_seen);
  CHECK(msh_at(r, "202011010130", "-0400", "B") == Anchor::first_seen);
  CHECK(msh_at(r, "202011010159", "-0400", "A") == Anchor::in_order);
  CHECK(msh_at(r, "202011010138", "-0400", "B") == Anchor::in_order);
  CHECK(msh_at(r, "202011010101", "-0500", "A") == Anchor::fold_step);  // A crosses the rollback
  CHECK(msh_at(r, "202011010143", "-0400", "B") == Anchor::in_order);   // B has not: one shared stream would flip it
  expect_at(r, "202011010140", "-0400");                                // B's content
  CHECK(msh_at(r, "202011010110", "-0500", "A") == Anchor::sticky);
  expect_at(r, "202011010158", "-0400");                                // A's delayed content, before the rollback
  CHECK(msh_at(r, "202011010159", "-0400", "B") == Anchor::in_order);
  CHECK(msh_at(r, "202011010101", "-0500", "B") == Anchor::fold_step);  // B crosses it, 20 minutes later
  CHECK(msh_at(r, "202011010115", "-0500", "A") == Anchor::sticky);
}

// frugal: verifies ISS-267
TEST_CASE("time: rule 3 per-sender statistics: learned delay, gap, decay, cold start, ambiguity", "[time][fold]") {
  const TimeParser tp(with_tz(R"({"zone":"America/New_York"})")->tz);
  constexpr std::int64_t kMinNs = 60LL * 1000000000LL;
  // a sender 10 minutes late inside the fold hour, after learning a 12-minute delay outside it: out of order, not sticky
  TimeResolver r(tp, kRoles);
  for (const char* t : {"20201101001000", "20201101002000", "20201101003000", "20201101001800", "20201101004000"})
    CHECK(r.begin_message(t, "APP", "FAC") == Anchor::outside);
  CHECK(r.sender_stats("APP", "FAC", tp.parse("20201101001800").utc_ns).delay_ns == 12 * kMinNs);
  CHECK(r.sender_stats("APP", "FAC", tp.parse("20201101004000").utc_ns).gap_ns == 10 * kMinNs);
  msh_at(r, "202011010150", "-0400");
  CHECK(msh_at(r, "202011010140", "-0400") == Anchor::out_of_order);  // d = 10 <= delay 12, < L - G = 50
  CHECK(msh_at(r, "202011010151", "-0400") == Anchor::in_order);      // not sticky
  // with no history: the cold delay (D_eff 55) makes it late as well; with a cold delay of 5 the S - P test does (50 > G)
  TimeResolver c(tp, kRoles);
  msh_at(c, "202011010150", "-0400");
  CHECK(msh_at(c, "202011010140", "-0400") == Anchor::out_of_order);
  const TimeParser d5(with_tz(R"({"zone":"America/New_York","max_message_delay_minutes":5})")->tz);
  TimeResolver c5(d5, kRoles);
  msh_at(c5, "202011010150", "-0400");
  CHECK(msh_at(c5, "202011010140", "-0400") == Anchor::out_of_order);
  CHECK(msh_at(c5, "202011010151", "-0400") == Anchor::in_order);
  // a real fold step: 01:59 EDT -> 01:00:30 EST
  TimeResolver f(tp, kRoles);
  msh_at(f, "20201101015900", "-0400");
  CHECK(msh_at(f, "20201101010030", "-0500") == Anchor::fold_step);
  // a stream whose delay reaches L - G (delay 52, gap 10: L - G = 50): a step back of 51 cannot be told apart: rule 6
  for (const bool second : {false, true}) {
    const TimeParser t2(with_tz(string(R"({"zone":"America/New_York","sender_stats_half_life_hours":8760)") +
                                (second ? R"(,"ambiguous_default":"second"})" : "}"))->tz);
    TimeResolver a(t2, kRoles);
    for (const char* t : {"20201031220000", "20201031221000", "20201031222000", "20201031212800", "20201031223000"})
      a.begin_message(t, "APP", "FAC");
    REQUIRE(a.sender_stats("APP", "FAC", tp.parse("20201031212800").utc_ns).delay_ns == 52 * kMinNs);
    msh_at(a, "202011010155", "-0400");
    CHECK(msh_at(a, "202011010104", second ? "-0500" : "-0400") == Anchor::ambiguous);
    CHECK(msh_at(a, "202011010156", "-0400") == Anchor::in_order);  // P kept (01:55), not sticky
  }
  // the statistics decay: halved per half-life (24 h) of the sender's MSH-7 time
  TimeResolver h(tp, kRoles);
  h.begin_message("20240601120000", "APP", "FAC");
  h.begin_message("20240601110000", "APP", "FAC");  // 60 minutes back: not learned (>= the fold length)
  CHECK(h.sender_stats("APP", "FAC", tp.parse("20240601120000").utc_ns).delay_ns == -1);
  h.begin_message("20240601114000", "APP", "FAC");  // 20 minutes back: delay 20
  const std::int64_t t0 = tp.parse("20240601114000").utc_ns;
  CHECK(h.sender_stats("APP", "FAC", t0).delay_ns == 20 * kMinNs);
  CHECK(h.sender_stats("APP", "FAC", t0 + 24 * 60 * kMinNs).delay_ns == 10 * kMinNs);
  CHECK(h.sender_stats("APP", "FAC", t0 + 48 * 60 * kMinNs).delay_ns == 5 * kMinNs);
  h.begin_message("20240602114000", "APP", "FAC");   // a day later, in order: gap learned
  h.begin_message("20240602113200", "APP", "FAC");   // 8 minutes late: below the decayed 10, the maximum stays
  CHECK(h.sender_stats("APP", "FAC", tp.parse("20240602114000").utc_ns).delay_ns == 10 * kMinNs);
  h.begin_message("20240602112500", "APP", "FAC");   // 15 minutes late: a new maximum
  const std::int64_t t1 = tp.parse("20240602112500").utc_ns;
  CHECK(h.sender_stats("APP", "FAC", t1).delay_ns == 15 * kMinNs);
  CHECK(h.sender_stats("APP", "FAC", tp.parse("20240602114000").utc_ns).gap_ns == (23 * 60 + 40) * kMinNs);  // from 06-01 12:00
  // mark/rollback restores the statistics
  const TimeResolver::Mark m = h.mark();
  h.begin_message("20240602111000", "APP", "FAC");   // 30 minutes late: a new maximum ...
  CHECK(h.sender_stats("APP", "FAC", tp.parse("20240602111000").utc_ns).delay_ns == 30 * kMinNs);
  REQUIRE(h.rollback(m));                            // ... undone
  CHECK(h.sender_stats("APP", "FAC", t1).delay_ns == 15 * kMinNs);
  h.reset();
  CHECK(h.sender_stats("APP", "FAC", t0).delay_ns == -1);
}

// frugal: verifies ISS-267
TEST_CASE("time: mark/rollback undoes one begin_message (sender inserted or updated, the anchor)", "[time][fold]") {
  const TimeParser tp(with_tz(R"({"zone":"America/New_York"})")->tz);
  TimeResolver r(tp, kRoles);
  msh_at(r, "202011010158", "-0400", "A");
  TimeResolver::Mark m = r.mark();
  CHECK(r.begin_message("202011010102", "A", "FAC") == Anchor::fold_step);  // updates A
  CHECK(r.rollback(m));
  expect_at(r, "202011010105", "-0400");  // the anchor is 01:58 EDT again
  CHECK(msh_at(r, "202011010159", "-0400", "A") == Anchor::in_order);  // A as before: not sticky, P = 01:58
  m = r.mark();
  CHECK(r.begin_message("202011010120", "B", "FAC") == Anchor::first_seen);  // inserts B
  CHECK(r.rollback(m));
  CHECK(r.rollback(m));  // nothing since the mark
  CHECK(r.begin_message("202011010105", "B", "FAC") == Anchor::first_seen);  // B's entry was removed
  // ("A", "BF") and ("AB", "F") are two senders
  CHECK(r.begin_message("202011010150", "A", "BF") == Anchor::first_seen);
  CHECK(r.begin_message("202011010105", "AB", "F") == Anchor::first_seen);
  // two messages since the mark, or a reset: no rollback
  m = r.mark();
  r.begin_message("202011010153", "A", "FAC");
  r.begin_message("202011010154", "A", "FAC");
  CHECK(!r.rollback(m));
  m = r.mark();
  r.reset();
  CHECK(!r.rollback(m));
  CHECK(r.begin_message("202011010105", "A", "FAC") == Anchor::first_seen);
  // a copy is a snapshot
  const TimeResolver snap = r;
  r.begin_message("202011010159", "A", "FAC");
  CHECK(r.begin_message("202011010101", "A", "FAC") == Anchor::fold_step);
  TimeResolver back = snap;
  CHECK(back.begin_message("202011010101", "A", "FAC") == Anchor::in_order);  // against P = 01:05 EDT
}

// frugal: verifies ISS-267
TEST_CASE("time: begin_message is idempotent per message (cold start with ambiguous_default second included)", "[time][fold]") {
  const TimeParser tp(with_tz(R"({"zone":"America/New_York","ambiguous_default":"second"})")->tz);
  TimeResolver once(tp, kRoles), twice(tp, kRoles);
  const char* const ts[] = {"202011010130", "202011010135", "202011010059", "202011010001", "202011010159", "202011010102"};
  for (const char* t : ts) {
    INFO(t);
    const Anchor a = once.begin_message(t, "APP", "FAC");
    const TimeResolver::Mark m = twice.mark();
    CHECK(twice.begin_message(t, "APP", "FAC") == a);
    const TimeResolver::Mark m1 = twice.mark();
    CHECK(twice.begin_message(t, "APP", "FAC") == a);  // again: no-op, the first outcome
    CHECK(twice.mark().epoch == m1.epoch);
    CHECK(m1.epoch == m.epoch + 1);
    CHECK(once.parse(t).utc_ns == twice.parse(t).utc_ns);
    CHECK(once.sender_stats("APP", "FAC", tp.parse(t).utc_ns).delay_ns == twice.sender_stats("APP", "FAC", tp.parse(t).utc_ns).delay_ns);
  }
  // 01:30 cold is taken as second and stays not sticky: 01:35 (d = 55 = delay, >= L - G) is ambiguous, not sticky
  TimeResolver r(tp, kRoles);
  CHECK(r.begin_message("202011010130", "APP", "FAC") == Anchor::first_seen);
  CHECK(r.begin_message("202011010130", "APP", "FAC") == Anchor::first_seen);
  CHECK(r.begin_message("202011010135", "APP", "FAC") == Anchor::ambiguous);
  // after a rollback the same message begins again
  const TimeResolver::Mark m = r.mark();
  CHECK(r.begin_message("202011010136", "APP", "FAC") == Anchor::out_of_order);  // d = 54 < L - G
  REQUIRE(r.rollback(m));
  CHECK(r.begin_message("202011010136", "APP", "FAC") == Anchor::out_of_order);
  CHECK(r.mark().epoch == m.epoch + 1);
  // another sender with the same MSH-7 is another message
  CHECK(r.begin_message("202011010136", "OTHER", "FAC") == Anchor::first_seen);
}

// frugal: verifies ISS-267
TEST_CASE("time: MSH-10 is part of the message identity: another control ID begins, a resend does not", "[time][fold]") {
  const TimeParser tp(with_tz(R"({"zone":"America/New_York","ambiguous_default":"second"})")->tz);
  // same sender, same MSH-7, different MSH-10: two messages. The cold start 01:30 is taken as second (S, not sticky); the second
  // message (d = L > delay, S - P = 0 <= G) is then a fold step and makes the sender sticky.
  TimeResolver r(tp, kRoles);
  CHECK(r.begin_message("202011010130", "APP", "FAC", "C1") == Anchor::first_seen);
  TimeResolver::Mark m = r.mark();
  CHECK(r.begin_message("202011010130", "APP", "FAC", "C1") == Anchor::first_seen);  // a resend: no-op
  CHECK(r.mark().epoch == m.epoch);
  CHECK(r.begin_message("202011010130", "APP", "FAC", "C2") == Anchor::fold_step);  // another message
  CHECK(r.mark().epoch == m.epoch + 1);
  CHECK(r.begin_message("202011010130", "APP", "FAC", "C2") == Anchor::fold_step);  // its resend: no-op
  CHECK(r.begin_message("202011010130", "APP", "FAC") == Anchor::fold_step);        // empty MSH-10: the three texts match
  CHECK(r.mark().epoch == m.epoch + 1);
  CHECK(r.begin_message("202011010131", "APP", "FAC", "C3") == Anchor::sticky);
  // outside the fold windows: a second late message with the same MSH-7 and another control ID is learned again (a no-op here:
  // the same delay); its resend changes nothing
  TimeResolver s(tp, kRoles);
  s.begin_message("202011010040", "APP", "FAC", "A1");
  s.begin_message("202011010010", "APP", "FAC", "A2");  // 30 minutes late
  const std::int64_t t = tp.parse("202011010010").utc_ns;
  CHECK(s.sender_stats("APP", "FAC", t).delay_ns == 30LL * 60 * 1000000000);
  m = s.mark();
  CHECK(s.begin_message("202011010010", "APP", "FAC", "A3") == Anchor::outside);
  CHECK(s.mark().epoch == m.epoch + 1);
  CHECK(s.sender_stats("APP", "FAC", t).delay_ns == 30LL * 60 * 1000000000);
  CHECK(s.begin_message("202011010040", "APP", "FAC", "A4") == Anchor::outside);  // P was kept at 00:40: in order, d = 0
  CHECK(s.sender_stats("APP", "FAC", t).gap_ns == -1);
  // empty MSH-10 on both: the three-text check (no-op)
  m = s.mark();
  s.begin_message("202011010041", "APP", "FAC");
  s.begin_message("202011010041", "APP", "FAC");
  CHECK(s.mark().epoch == m.epoch + 1);
}

// frugal: verifies ISS-194
// The table of the retired benchmark epoch routine (eval/tests/fixtures/profile/time_utc_table.json): a UTC TimeParser (no tz block) reads
// offset-less text as UTC. `null` entries must not parse; a value outside int64 ns is out_of_range; text with '^' or '~' is one field
// here (the benchmark cut it at the first one), so it is an error.
TEST_CASE("time: UTC table of the retired benchmark routine (offset-less = UTC, explicit offsets, short forms)", "[time][iss194]") {
  const TimeParser tp(with_tz("")->tz);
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

// ---- DES-049 rule 5 (ISS-268): fold times from the message content without a usable anchor ----

namespace {
// One parsed HL7 message (the Message views its text)
struct Hl7 {
  string text;
  Message m;
  explicit Hl7(string t) : text(std::move(t)) { REQUIRE(parse(text, m).ok()); }
  Hl7(const Hl7&) = delete;
  Hl7& operator=(const Hl7&) = delete;
};
// A segment: name, then fields by number
string seg(const char* name, std::initializer_list<std::pair<std::size_t, string>> fs) {
  std::size_t n = 0;
  for (const auto& f : fs) n = std::max(n, f.first);
  std::vector<string> v(n + 1);
  v[0] = name;
  for (const auto& f : fs) v[f.first] = f.second;
  string s;
  for (std::size_t i = 0; i < v.size(); ++i) s += (i ? "|" : "") + v[i];
  return s;
}
string obr(const char* start, const char* end) { return seg("OBR", {{1, "1"}, {4, "X"}, {7, start}, {8, end}}); }
string obx(const char* t) { return seg("OBX", {{1, "1"}, {2, "NM"}, {3, "X"}, {5, "1"}, {11, "F"}, {14, t}}); }
string hl7(const char* msh7, const char* app, std::initializer_list<string> segs, const char* ctl = "C1") {
  string s = string("MSH|^~\\&|") + app + "|FAC|||" + msh7 + "||ORU^R01|" + ctl + "|P|2.5";
  for (const string& x : segs) s += "\r" + x;
  return s;
}
struct Got {
  TimeResolver::Rule rule;
  std::int64_t ns;
  bool operator==(const Got&) const = default;
};
// resolve_cell on field `field` of segment `seg` (a view into the message body)
Got cell(TimeResolver& r, const Hl7& h, std::size_t s, std::size_t field) {
  const std::string_view f = h.m.field(s, field);
  TimeValue v = r.parser().parse(f);
  const TimeResolver::Rule rule = r.resolve_cell(v, f);
  return {rule, v.utc_ns};
}
std::int64_t at(const TimeParser& tp, const char* local, const char* off) { return tp.parse(string(local) + off).utc_ns; }
Got got(TimeResolver::Rule rule, std::int64_t ns) { return {rule, ns}; }
using TR = TimeResolver::Rule;
}  // namespace

// frugal: verifies ISS-268
TEST_CASE("time: rule 5: a message spanning the rollback without a usable anchor resolves from its content", "[time][fold][iss268]") {
  // America/New_York 2020-11-01 (L 60, K 5, D_eff 55): OBX-14 01:58, 01:59, 01:00, 01:01 -> F, F, S, S (a step back of 59 min
  // with S - P = 1 min); OBR-7 01:50 F, OBR-8 01:10 more than K before it: S. MSH-7 03:30 EST is far; an empty one is missing.
  const TimeParser ny(with_tz(R"({"zone":"America/New_York"})")->tz);
  for (const char* msh7 : {"202011010330", ""}) {
    INFO("MSH-7 [" << msh7 << "]");
    const Hl7 h(hl7(msh7, "APP", {obr("202011010150", "202011010110"), obx("202011010158"), obx("202011010159"),
                                  obx("202011010100"), obx("202011010101")}));
    TimeResolver r(ny, kRoles);
    r.begin_message(h.m);
    CHECK(cell(r, h, 4, 14) == got(TR::content, at(ny, "202011010100", "-0500")));  // the first cell triggers the scan
    CHECK(cell(r, h, 1, 7) == got(TR::content, at(ny, "202011010150", "-0400")));
    CHECK(cell(r, h, 1, 8) == got(TR::content, at(ny, "202011010110", "-0500")));
    CHECK(cell(r, h, 2, 14) == got(TR::content, at(ny, "202011010158", "-0400")));
    CHECK(cell(r, h, 3, 14) == got(TR::content, at(ny, "202011010159", "-0400")));
    CHECK(cell(r, h, 5, 14) == got(TR::content, at(ny, "202011010101", "-0500")));
  }
  // Australia/Lord_Howe 2024-04-07 (L 30, K 5, D_eff 25): 01:58, 01:59, 01:30, 01:31 -> F, F, S, S; OBR 01:50 / 01:35 -> F, S
  const TimeParser lh(with_tz(R"({"zone":"Australia/Lord_Howe"})")->tz);
  const Hl7 h(hl7("20240407033000", "APP", {obr("202404070150", "202404070135"), obx("202404070158"), obx("202404070159"),
                                            obx("202404070130"), obx("202404070131")}));
  TimeResolver r(lh, kRoles);
  r.begin_message(h.m);
  CHECK(cell(r, h, 2, 14) == got(TR::content, at(lh, "202404070158", "+1100")));
  CHECK(cell(r, h, 3, 14) == got(TR::content, at(lh, "202404070159", "+1100")));
  CHECK(cell(r, h, 4, 14) == got(TR::content, at(lh, "202404070130", "+1030")));
  CHECK(cell(r, h, 5, 14) == got(TR::content, at(lh, "202404070131", "+1030")));
  CHECK(cell(r, h, 1, 7) == got(TR::content, at(lh, "202404070150", "+1100")));
  CHECK(cell(r, h, 1, 8) == got(TR::content, at(lh, "202404070135", "+1030")));
}

// frugal: verifies ISS-268
TEST_CASE("time: rule 5: single-sided content follows the sender's content flag; no history or another window: rule 6", "[time][fold][iss268]") {
  struct Case {
    const char* zone;
    const char *far, *t1, *t2, *t3, *other, *first_off, *second_off;
  };
  for (const Case& c : {Case{"America/New_York", "202011010330", "20201101015800", "20201101010030", "20201101010500", "20211107010500", "-0400", "-0500"},
                        Case{"Australia/Lord_Howe", "20240407033000", "20240407015800", "20240407013030", "20240407013500", "20250406013500", "+1100", "+1030"}}) {
    INFO(c.zone);
    const TimeParser tp(with_tz(string(R"({"zone":")") + c.zone + "\"}")->tz);
    TimeResolver r(tp, kRoles);
    // X without an anchor: 01:58 has no evidence and no P_c (rule 6, F); it sets P_c
    const Hl7 m1(hl7("", "X", {obx(c.t1)}));
    r.begin_message(m1.m);
    CHECK(cell(r, m1, 1, 14) == got(TR::unresolved, at(tp, c.t1, c.first_off)));
    // a far MSH-7: about one fold length back from P_c is a fold step: S, the flag is set
    const Hl7 m2(hl7(c.far, "X", {obx(c.t2)}, "C2"));
    r.begin_message(m2.m);
    CHECK(cell(r, m2, 1, 14) == got(TR::content, at(tp, c.t2, c.second_off)));
    const Hl7 m3(hl7("", "X", {obx(c.t3)}, "C3"));
    r.begin_message(m3.m);
    CHECK(cell(r, m3, 1, 14) == got(TR::content, at(tp, c.t3, c.second_off)));
    // another sender without history: rule 6
    const Hl7 y(hl7("", "Y", {obx(c.t3)}, "C4"));
    r.begin_message(y.m);
    CHECK(cell(r, y, 1, 14) == got(TR::unresolved, at(tp, c.t3, c.first_off)));
    // X's flag is of another window (a year earlier): rule 6
    const Hl7 x4(hl7("", "X", {obx(c.other)}, "C5"));
    r.begin_message(x4.m);
    CHECK(cell(r, x4, 1, 14) == got(TR::unresolved, at(tp, c.other, c.first_off)));
  }
}

// frugal: verifies ISS-268
TEST_CASE("time: rule 5 picks do not depend on the order of the cells; begin again and a resend rescan to the same picks", "[time][fold][iss268]") {
  const TimeParser ny(with_tz(R"({"zone":"America/New_York"})")->tz);
  const Hl7 h(hl7("", "APP", {obr("202011010150", "202011010110"), obx("202011010158"), obx("202011010159"), obx("202011010100"),
                              obx("202011010101")}));
  // the content flag case: P_c 01:58 EDT from an earlier message; 01:00:30, 01:03, 01:01 -> a fold step on the first: all S
  const Hl7 p(hl7("", "APP", {obx("202011010158")}, "P"));
  const Hl7 c(hl7("", "APP", {obx("202011010100"), obx("202011010103"), obx("202011010101"), obr("202011010102", "202011010130")}, "C"));
  const std::pair<std::size_t, std::size_t> hc[] = {{1, 7}, {1, 8}, {2, 14}, {3, 14}, {4, 14}, {5, 14}};
  const std::pair<std::size_t, std::size_t> cc[] = {{1, 14}, {2, 14}, {3, 14}, {4, 7}, {4, 8}};
  const auto run = [&](const Hl7& msg, std::span<const std::pair<std::size_t, std::size_t>> cells, bool prime) {
    TimeResolver base(ny, kRoles);
    if (prime) {
      base.begin_message(p.m);
      cell(base, p, 1, 14);
    }
    base.begin_message(msg.m);
    std::vector<std::size_t> order(cells.size());
    for (std::size_t i = 0; i < order.size(); ++i) order[i] = i;
    std::vector<Got> want;
    std::size_t perms = 0;
    do {
      TimeResolver r = base;
      std::vector<Got> got(cells.size(), Got{TR::none, 0});
      for (const std::size_t i : order) got[i] = cell(r, msg, cells[i].first, cells[i].second);
      if (want.empty()) want = got;
      CHECK(got == want);
      // begin again (no-op) and a resend: the decisions are dropped and the rescan gives the same picks
      r.begin_message(msg.m);
      for (std::size_t i = 0; i < cells.size(); ++i) CHECK(cell(r, msg, cells[i].first, cells[i].second) == want[i]);
      const Hl7 resend(msg.text);
      r.begin_message(resend.m);
      for (std::size_t i = 0; i < cells.size(); ++i) CHECK(cell(r, resend, cells[i].first, cells[i].second) == want[i]);
      ++perms;
    } while (std::next_permutation(order.begin(), order.end()));
    CHECK(perms >= 120);
    return want;
  };
  const std::vector<Got> wh = run(h, hc, false);
  CHECK(wh[1] == got(TR::content, at(ny, "202011010110", "-0500")));
  CHECK(wh[4] == got(TR::content, at(ny, "202011010100", "-0500")));
  const std::vector<Got> wc = run(c, cc, true);
  CHECK(wc[0] == got(TR::content, at(ny, "202011010100", "-0500")));
  CHECK(wc[1] == got(TR::content, at(ny, "202011010103", "-0500")));
  CHECK(wc[2] == got(TR::content, at(ny, "202011010101", "-0500")));
  CHECK(wc[3] == got(TR::content, at(ny, "202011010102", "-0500")));
  CHECK(wc[4] == got(TR::content, at(ny, "202011010130", "-0500")));  // the end: the earliest occurrence at/after its start - K
}

// frugal: verifies ISS-268
TEST_CASE("time: rule 5 under mark/rollback: the scan's commit and a scan-created sender are undone", "[time][fold][iss268]") {
  const TimeParser ny(with_tz(R"({"zone":"America/New_York"})")->tz);
  const Hl7 z(hl7("", "Z", {obx("202011010158")}));
  const Hl7 z2(hl7("", "Z", {obx("202011010100")}, "C2"));
  // a scan-created entry rolled back: as if never seen (Z has no P_c: 01:00 is rule 6, not a fold step)
  TimeResolver r(ny, kRoles), fresh(ny, kRoles);
  TimeResolver::Mark m = r.mark();
  r.begin_message(z.m);
  CHECK(cell(r, z, 1, 14) == got(TR::unresolved, at(ny, "202011010158", "-0400")));
  REQUIRE(r.rollback(m));
  CHECK(cell(r, z, 1, 14) == got(TR::unresolved, at(ny, "202011010158", "-0400")));  // the message is forgotten: rule 6
  r.begin_message(z2.m);
  fresh.begin_message(z2.m);
  CHECK(cell(r, z2, 1, 14) == cell(fresh, z2, 1, 14));
  CHECK(cell(r, z2, 1, 14).rule == TR::unresolved);
  // an updated entry: P_c and the flag come back. Z: 01:58 then 01:00 (S, flag set); rolled back, 01:40 is out of order against
  // P_c 01:58 EDT (d = 18 <= delay, < L - G): F (with the flag kept it would be S)
  TimeResolver s(ny, kRoles);
  s.begin_message(z.m);
  cell(s, z, 1, 14);
  m = s.mark();
  s.begin_message(z2.m);
  CHECK(cell(s, z2, 1, 14) == got(TR::content, at(ny, "202011010100", "-0500")));
  REQUIRE(s.rollback(m));
  const Hl7 z3(hl7("", "Z", {obx("202011010140")}, "C3"));
  s.begin_message(z3.m);
  CHECK(cell(s, z3, 1, 14) == got(TR::content, at(ny, "202011010140", "-0400")));
  // reset forgets the message and the senders
  s.reset();
  CHECK(cell(s, z3, 1, 14).rule == TR::unresolved);
}

// frugal: verifies ISS-268
TEST_CASE("time: rule 5 regressions: a scan-created sender learns no gap; escaped or role-less cells take rule 6", "[time][fold][iss268]") {
  const TimeParser ny(with_tz(R"({"zone":"America/New_York"})")->tz);
  TimeResolver r(ny, kRoles);
  const Hl7 w(hl7("", "W", {obx("202011010158")}));
  r.begin_message(w.m);
  cell(r, w, 1, 14);  // the scan creates W (no MSH-7 history)
  const Hl7 a1(hl7("202011021000", "W", {}, "A1")), a2(hl7("202011021005", "W", {}, "A2"));
  r.begin_message(a1.m);
  CHECK(r.sender_stats("W", "FAC", ny.parse("202011021000").utc_ns).gap_ns == -1);  // not 10:00 - epoch
  r.begin_message(a2.m);
  CHECK(r.sender_stats("W", "FAC", ny.parse("202011021005").utc_ns).gap_ns == 5LL * 60 * 1000000000);
  // the acceptance message: its 01:00 cell is S by rule 5; the same text as a copy (an escaped slice) is rule 6 (F)
  const Hl7 h(hl7("", "APP", {obx("202011010158"), obx("202011010159"), obx("202011010100"),
                              seg("OBX", {{1, "2"}, {2, "TS"}, {3, "X"}, {5, "202011010101"}, {11, "F"}})}));
  r.begin_message(h.m);
  CHECK(cell(r, h, 3, 14) == got(TR::content, at(ny, "202011010100", "-0500")));
  const string copy(h.m.field(3, 14));
  TimeValue v = ny.parse(copy);
  CHECK(r.resolve_cell(v, copy) == TR::unresolved);
  CHECK(v.utc_ns == at(ny, "202011010100", "-0400"));
  CHECK(cell(r, h, 4, 5) == got(TR::unresolved, at(ny, "202011010101", "-0400")));  // OBX-5 TS: no role
  // the string form of begin_message saves no message: rule 6
  r.begin_message("", "APP", "FAC", "S1");
  CHECK(cell(r, h, 3, 14).rule == TR::unresolved);
  // rule 4 still comes first: a near MSH-7 01:02 EST (fold step after 01:59) decides 01:58 as EDT by the anchor
  TimeResolver q(ny, kRoles);
  q.begin_message("202011010159", "APP", "FAC");
  const Hl7 n(hl7("202011010102", "APP", {obx("202011010105"), obx("202011010158")}, "N"));
  REQUIRE(q.begin_message(n.m) == Anchor::fold_step);
  CHECK(cell(q, n, 1, 14) == got(TR::anchor, at(ny, "202011010105", "-0500")));
  CHECK(cell(q, n, 2, 14) == got(TR::anchor, at(ny, "202011010158", "-0400")));
}

// frugal: verifies ISS-268
TEST_CASE("time: rule 5: a mark taken after begin_message undoes a later scan; a scan before the mark stays", "[time][fold][iss268]") {
  const TimeParser ny(with_tz(R"({"zone":"America/New_York"})")->tz);
  const Hl7 z(hl7("", "Z", {obx("202011010158")}));
  const Hl7 z2(hl7("", "Z", {obx("202011010100")}, "C2"));
  const Hl7 z3(hl7("", "Z", {obx("202011010140")}, "C3"));
  // begin, mark, scan, rollback: the scan-created entry is erased (Z as never seen: 01:00 next is rule 6)
  TimeResolver r(ny, kRoles), fresh(ny, kRoles);
  r.begin_message(z.m);
  TimeResolver::Mark m = r.mark();
  CHECK(cell(r, z, 1, 14).rule == TR::unresolved);
  REQUIRE(r.rollback(m));
  CHECK(r.rollback(m));  // nothing since: no-op
  r.begin_message(z2.m);
  fresh.begin_message(z2.m);
  CHECK(cell(r, z2, 1, 14) == cell(fresh, z2, 1, 14));
  CHECK(cell(r, z2, 1, 14).rule == TR::unresolved);
  // begin, mark, scan, rollback on an updated entry: P_c 01:58 EDT, not second, comes back (01:40 then F, not the flag's S)
  TimeResolver s(ny, kRoles);
  s.begin_message(z.m);
  cell(s, z, 1, 14);
  s.begin_message(z2.m);
  m = s.mark();
  CHECK(cell(s, z2, 1, 14) == got(TR::content, at(ny, "202011010100", "-0500")));
  REQUIRE(s.rollback(m));
  CHECK(cell(s, z2, 1, 14) == got(TR::content, at(ny, "202011010100", "-0500")));  // still begun: rescans to the same pick
  REQUIRE(s.rollback(m));
  s.begin_message(z3.m);
  CHECK(cell(s, z3, 1, 14) == got(TR::content, at(ny, "202011010140", "-0400")));
  // a scan before the mark stays: rollback changes nothing
  TimeResolver t(ny, kRoles);
  t.begin_message(z.m);
  cell(t, z, 1, 14);
  t.begin_message(z2.m);
  cell(t, z2, 1, 14);
  m = t.mark();
  REQUIRE(t.rollback(m));
  t.begin_message(z3.m);
  CHECK(cell(t, z3, 1, 14) == got(TR::content, at(ny, "202011010140", "-0500")));  // the flag set by z2: S
  // mark, then the previous message scans, then a new begin: two changes since the mark, no rollback
  TimeResolver u(ny, kRoles);
  u.begin_message(z.m);
  m = u.mark();
  cell(u, z, 1, 14);
  u.begin_message(z2.m);
  CHECK(!u.rollback(m));
}

// frugal: verifies ISS-268
TEST_CASE("time: rule 5: a late anchorless message does not pull the sender's P_c back", "[time][fold][iss268]") {
  // P_c 01:58 EDT; a late message 01:30 (d = 28 <= delay, < L - G: out of order, F) leaves it; 01:00:30 is then a fold step
  // against 01:58 (S). Had P_c moved to 01:30, 01:00:30 (d = 29.5 <= delay, < L - G) would be out of order: F.
  const TimeParser ny(with_tz(R"({"zone":"America/New_York"})")->tz);
  const Hl7 a(hl7("", "Z", {obx("202011010158")}));
  const Hl7 late(hl7("", "Z", {obx("202011010130"), obx("202011010125")}, "L"));
  const Hl7 next(hl7("", "Z", {obx("20201101010030")}, "N"));
  TimeResolver r(ny, kRoles);
  r.begin_message(a.m);
  cell(r, a, 1, 14);
  r.begin_message(late.m);
  CHECK(cell(r, late, 1, 14) == got(TR::content, at(ny, "202011010130", "-0400")));
  CHECK(cell(r, late, 2, 14) == got(TR::content, at(ny, "202011010125", "-0400")));
  r.begin_message(late.m);  // a rescan commits the same
  CHECK(cell(r, late, 1, 14) == got(TR::content, at(ny, "202011010130", "-0400")));
  r.begin_message(next.m);
  CHECK(cell(r, next, 1, 14) == got(TR::content, at(ny, "20201101010030", "-0500")));
}

// frugal: verifies ISS-268
TEST_CASE("time: rule 5: a Message re-parsed after begin_message without a new begin takes rule 6 and commits nothing", "[time][fold][iss268]") {
  const TimeParser ny(with_tz(R"({"zone":"America/New_York"})")->tz);
  TimeResolver r(ny, kRoles);
  Hl7 h(hl7("", "Z", {obx("202011010158")}));
  r.begin_message(h.m);
  const string other = hl7("", "Z", {obx("202011010159"), obx("202011010100")}, "C9");  // rule 5 would make 01:00 S
  REQUIRE(parse(other, h.m).ok());
  CHECK(cell(r, h, 2, 14) == got(TR::unresolved, at(ny, "202011010100", "-0400")));
  // no scan commit: Z has no P_c, so 01:00:30 next is rule 6 too
  const Hl7 next(hl7("", "Z", {obx("20201101010030")}, "N"));
  r.begin_message(next.m);
  CHECK(cell(r, next, 1, 14) == got(TR::unresolved, at(ny, "20201101010030", "-0400")));
}

// ---- ISS-269: fold anomaly counters and the debug line (TimeResolver::take_counts) ----

namespace {
// the five fold counters in TimeCounter order: out_of_order, ambiguous, delay_not_learned, end_before_start, unresolved
using F5 = std::array<std::uint64_t, 5>;
F5 take(TimeResolver& r, std::size_t index = 0) {
  std::array<std::uint64_t, kTimeCounterCount> t{};
  r.take_counts(t.data(), index);
  F5 f{};
  for (std::size_t i = 0; i < f.size(); ++i) f[i] = t[static_cast<std::size_t>(TimeCounter::fold_out_of_order) + i];
  std::uint64_t other = 0;
  for (std::size_t i = 0; i < static_cast<std::size_t>(TimeCounter::fold_out_of_order); ++i) other += t[i];
  CHECK(other == 0);  // the resolver touches only the fold anomaly counters
  return f;
}
constexpr F5 kZero{};
}  // namespace

// frugal: verifies ISS-269
TEST_CASE("time: fold counters for MSH-7: rule 3 b, d, sticky, ambiguous, first_seen, delay not learned", "[time][fold][iss269]") {
  const TimeParser ny(with_tz(R"({"zone":"America/New_York"})")->tz);
  // a cold start in the window (rule 6), then 10 minutes back: d <= cold delay 55, < L - G = 55: rule 3b
  TimeResolver r(ny, kRoles);
  CHECK(r.begin_message("202011010150", "APP", "FAC") == Anchor::first_seen);
  CHECK(take(r) == F5{0, 0, 0, 0, 1});
  CHECK(r.begin_message("202011010140", "APP", "FAC") == Anchor::out_of_order);
  CHECK(take(r) == F5{1, 0, 0, 0, 0});
  // a cold delay of 5: the same step back is rule 3d
  const TimeParser d5(with_tz(R"({"zone":"America/New_York","max_message_delay_minutes":5})")->tz);
  TimeResolver q(d5, kRoles);
  q.begin_message("202011010150", "APP", "FAC");
  CHECK(q.begin_message("202011010140", "APP", "FAC") == Anchor::out_of_order);
  CHECK(take(q) == F5{1, 0, 0, 0, 0});
  // sticky: S more than K behind P
  TimeResolver s(ny, kRoles);
  s.begin_message("20201101015900", "APP", "FAC");
  CHECK(s.begin_message("20201101010030", "APP", "FAC") == Anchor::fold_step);
  CHECK(take(s) == kZero);
  CHECK(s.begin_message("20201101013000", "APP", "FAC") == Anchor::sticky);
  CHECK(take(s) == kZero);
  CHECK(s.begin_message("20201101010100", "APP", "FAC") == Anchor::out_of_order);
  CHECK(take(s) == F5{1, 0, 0, 0, 0});
  // ambiguous (delay 52, gap 10: L - G = 50, a step back of 51): fold_ambiguous and fold_unresolved
  const TimeParser t2(with_tz(R"({"zone":"America/New_York","sender_stats_half_life_hours":8760})")->tz);
  TimeResolver a(t2, kRoles);
  for (const char* t : {"20201031220000", "20201031221000", "20201031222000", "20201031212800", "20201031223000", "202011010155"})
    a.begin_message(t, "APP", "FAC");
  CHECK(a.begin_message("202011010104", "APP", "FAC") == Anchor::ambiguous);
  CHECK(take(a) == F5{0, 1, 0, 0, 1});
  // a step back of at least the fold length outside the windows is not learned: New_York L = 60, Lord_Howe L = 30
  TimeResolver n(ny, kRoles);
  n.begin_message("20200601120000", "APP", "FAC");
  n.begin_message("20200601110000", "APP", "FAC");
  CHECK(take(n) == F5{0, 0, 1, 0, 0});
  const TimeParser lh(with_tz(R"({"zone":"Australia/Lord_Howe"})")->tz);
  TimeResolver l(lh, kRoles);
  l.begin_message("20240601120000", "APP", "FAC");
  CHECK(take(l) == kZero);
  l.begin_message("20240601113000", "APP", "FAC");
  CHECK(take(l) == F5{0, 0, 1, 0, 0});
  l.begin_message("20240601114500", "APP", "FAC");  // 15 minutes back: learned
  CHECK(take(l) == kZero);
  CHECK(l.sender_stats("APP", "FAC", lh.parse("20240601114500").utc_ns).delay_ns == 15LL * 60 * 1000000000);
}

// frugal: verifies ISS-269
TEST_CASE("time: fold counters for content: rule 5c out of order and ambiguous, end before start (rules 4 and 5)", "[time][fold][iss269]") {
  const TimeParser ny(with_tz(R"({"zone":"America/New_York"})")->tz);
  // 5c out of order: P_c 01:58 EDT, then 01:30 (d = 28 <= delay, < L - G); the first message is rule 5d (engines count it)
  const Hl7 a(hl7("", "Z", {obx("202011010158")}));
  const Hl7 late(hl7("", "Z", {obx("202011010130"), obx("202011010125")}, "L"));
  TimeResolver r(ny, kRoles);
  r.begin_message(a.m);
  CHECK(cell(r, a, 1, 14).rule == TR::unresolved);
  CHECK(take(r) == kZero);
  r.begin_message(late.m);
  CHECK(cell(r, late, 1, 14) == got(TR::content, at(ny, "202011010130", "-0400")));
  CHECK(cell(r, late, 2, 14).rule == TR::content);
  CHECK(take(r) == F5{1, 0, 0, 0, 0});
  // 5c ambiguous, Lord_Howe 2024-04-07 (L 30, K 5, D_eff 25): P_c 01:58, then 01:33: d = 25 = delay = L - G
  const TimeParser lh(with_tz(R"({"zone":"Australia/Lord_Howe"})")->tz);
  const Hl7 z(hl7("", "Z", {obx("202404070158")}));
  const Hl7 z2(hl7("", "Z", {obx("202404070133")}, "C2"));
  TimeResolver q(lh, kRoles);
  q.begin_message(z.m);
  cell(q, z, 1, 14);
  CHECK(take(q) == kZero);
  q.begin_message(z2.m);
  CHECK(cell(q, z2, 1, 14) == got(TR::unresolved, at(lh, "202404070133", "+1100")));
  CHECK(take(q) == F5{0, 1, 0, 0, 0});
  // end before start, both decided by rule 4 (MSH-7 01:40 EDT in order): OBR-7 01:35, OBR-8 01:30
  TimeResolver e(ny, kRoles);
  e.begin_message("202011010045", "APP", "FAC");
  const Hl7 h4(hl7("202011010140", "APP", {obr("202011010135", "202011010130")}));
  CHECK(e.begin_message(h4.m) == Anchor::in_order);
  CHECK(cell(e, h4, 1, 7).rule == TR::anchor);
  CHECK(take(e) == F5{0, 0, 0, 1, 0});
  // end before start by rule 5: no anchor, OBR-7 01:50 (rule 6, F), OBR-8 01:47 (at or after start - K: F)
  TimeResolver f(ny, kRoles);
  const Hl7 h5(hl7("", "APP", {obr("202011010150", "202011010147")}));
  f.begin_message(h5.m);
  CHECK(cell(f, h5, 1, 8) == got(TR::content, at(ny, "202011010147", "-0400")));
  CHECK(take(f) == F5{0, 0, 0, 1, 0});
  // an end equal to its start, or an exact pair, is not counted
  TimeResolver g(ny, kRoles);
  g.begin_message("202011010045", "APP", "FAC");
  const Hl7 eq(hl7("202011010140", "APP", {obr("202011010135", "202011010135"), obr("202011010330", "202011010320")}));
  g.begin_message(eq.m);
  cell(g, eq, 1, 7);
  CHECK(take(g) == kZero);
}

// frugal: verifies ISS-269
TEST_CASE("time: fold counters: an in-order stream through the fall-back, starting outside the window, counts zero", "[time][fold][iss269]") {
  const TimeParser ny(with_tz(R"({"zone":"America/New_York"})")->tz);
  TimeResolver r(ny, kRoles);
  int i = 0;
  for (const char* t : {"20201101004500", "20201101011000", "20201101014000", "20201101015900", "20201101010030", "20201101013000",
                        "20201101015500", "20201101021000"}) {
    INFO(t);
    const string ctl = "C" + std::to_string(++i);
    const Hl7 h(hl7(t, "APP", {obr(t, t), obx(t)}, ctl.c_str()));
    r.begin_message(h.m);
    for (const auto& [s, fld] : {std::pair<std::size_t, std::size_t>{1, 7}, {1, 8}, {2, 14}}) CHECK(cell(r, h, s, fld).rule != TR::unresolved);
    CHECK(take(r) == kZero);
  }
}

// frugal: verifies ISS-269
TEST_CASE("time: fold counters: begin again, a resend and a rescan count once; a new MSH-10 counts again; rollback counts nothing", "[time][fold][iss269]") {
  const TimeParser ny(with_tz(R"({"zone":"America/New_York"})")->tz);
  TimeResolver r(ny, kRoles);
  r.begin_message("202011010150", "APP", "FAC", "C1");
  take(r);
  CHECK(r.begin_message("202011010140", "APP", "FAC", "C2") == Anchor::out_of_order);
  CHECK(take(r) == F5{1, 0, 0, 0, 0});
  r.begin_message("202011010140", "APP", "FAC", "C2");  // begin again / resend: the same message
  CHECK(take(r) == kZero);
  CHECK(r.begin_message("202011010140", "APP", "FAC", "C3") == Anchor::out_of_order);  // another message
  CHECK(take(r) == F5{1, 0, 0, 0, 0});
  // a rescan after begin again, and after a resend (same MSH-10), counts nothing; a new MSH-10 counts
  const Hl7 a(hl7("", "Z", {obx("202011010158")}));
  const Hl7 late(hl7("", "Z", {obx("202011010130"), obx("202011010125")}, "L"));
  TimeResolver s(ny, kRoles);
  s.begin_message(a.m);
  cell(s, a, 1, 14);
  take(s);
  s.begin_message(late.m);
  cell(s, late, 1, 14);
  CHECK(take(s) == F5{1, 0, 0, 0, 0});
  s.begin_message(late.m);
  cell(s, late, 2, 14);
  CHECK(take(s) == kZero);
  const Hl7 resend(late.text);
  s.begin_message(resend.m);
  cell(s, resend, 1, 14);
  CHECK(take(s) == kZero);
  const Hl7 late2(hl7("", "Z", {obx("202011010130"), obx("202011010125")}, "L2"));
  s.begin_message(late2.m);
  cell(s, late2, 1, 14);
  CHECK(take(s) == F5{1, 0, 0, 0, 0});
  // rollback: mark, begin, scan, rollback: nothing; the message begun again counts once
  TimeResolver t(ny, kRoles);
  t.begin_message(a.m);
  cell(t, a, 1, 14);
  take(t);
  const TimeResolver::Mark m = t.mark();
  t.begin_message(late.m);
  cell(t, late, 1, 14);
  REQUIRE(t.rollback(m));
  CHECK(take(t) == kZero);
  t.begin_message(late.m);
  cell(t, late, 1, 14);
  CHECK(take(t) == F5{1, 0, 0, 0, 0});
  // a rolled-back first message (no previous one): nothing
  TimeResolver u(ny, kRoles);
  const TimeResolver::Mark m0 = u.mark();
  CHECK(u.begin_message("202011010120", "APP", "FAC") == Anchor::first_seen);
  REQUIRE(u.rollback(m0));
  CHECK(take(u) == kZero);
}

// frugal: verifies ISS-269
// The end check scans first when an open fold cell would trigger the scan: take_counts after only rule-4 cells were resolved checks
// the message's final values, and the scan's picks and sender learning equal those of a run that resolves the open cells first.
TEST_CASE("time: fold counters: the end check scans first when an open fold cell remains; same picks and learning as resolving first", "[time][fold][iss269]") {
  const TimeParser ny(with_tz(R"({"zone":"America/New_York"})")->tz);
  // MSH-7 01:05 EDT in order: pair 1 (OBR-7 01:04, OBR-8 01:03) is rule 4, an end before its start. Pair 2 (01:50, 01:20) is outside the
  // anchor's window: open; the scan takes its end as the second 01:20 (EST), not before its start
  const Hl7 h(hl7("202011010105", "APP", {obr("202011010104", "202011010103"), obr("202011010150", "202011010120")}));
  const Hl7 next(hl7("", "APP", {obx("202011010158"), obx("202011010100")}, "C2"));
  const auto run = [&](bool open_first) {
    TimeResolver r(ny, kRoles);
    r.begin_message("202011010045", "APP", "FAC");
    CHECK(r.begin_message(h.m) == Anchor::in_order);
    std::array<Got, 4> g{};
    const auto open = [&] { g[2] = cell(r, h, 2, 7), g[3] = cell(r, h, 2, 8); };
    if (open_first) open();
    g[0] = cell(r, h, 1, 7);
    g[1] = cell(r, h, 1, 8);
    CHECK(g[0].rule == TR::anchor);
    CHECK(g[1].rule == TR::anchor);
    CHECK(take(r) == F5{0, 0, 0, 1, 0});  // the end check, scan first: pair 1 counts, pair 2 (open) does not
    if (!open_first) open();
    r.begin_message(next.m);  // the sender's content state after the scan
    const std::array<Got, 2> n{cell(r, next, 1, 14), cell(r, next, 2, 14)};
    return std::pair{g, n};
  };
  const auto a = run(false), b = run(true);
  CHECK(a.first[3].rule == TR::content);
  CHECK(a.first == b.first);
  CHECK(a.second == b.second);
}

// frugal: verifies ISS-269
TEST_CASE("time: fold debug line: exact format, message index and field, no time text; no sink, no lines", "[time][fold][iss269]") {
  std::vector<string> lines;
  const auto sink = [](void* user, const char* line) { static_cast<std::vector<string>*>(user)->emplace_back(line); };
  const auto run = [&](bool on) {
    lines.clear();
    std::vector<F5> counts;
    // rule 3d at message 41 after a cold start (rule 6) at message 40
    const TimeParser d5(with_tz(R"({"zone":"America/New_York","max_message_delay_minutes":5})")->tz);
    TimeResolver q(d5, kRoles);
    if (on) q.set_debug_log(sink, &lines);
    q.begin_message("202011010150", "APP", "FAC");
    counts.push_back(take(q, 40));
    q.begin_message("202011010140", "APP", "FAC");
    counts.push_back(take(q, 41));
    // rule 5d then 5c ambiguous (Lord_Howe), one cell resolved twice and an escaped copy: one line per token
    const TimeParser lh(with_tz(R"({"zone":"Australia/Lord_Howe"})")->tz);
    const Hl7 z(hl7("", "Z", {obx("202404070158")}));
    const Hl7 z2(hl7("", "Z", {seg("PID", {{1, "1"}}), obx("202404070133")}, "C2"));
    TimeResolver l(lh, kRoles);
    if (on) l.set_debug_log(sink, &lines);
    l.begin_message(z.m);
    cell(l, z, 1, 14);
    counts.push_back(take(l, 1));
    l.begin_message(z2.m);
    cell(l, z2, 2, 14);
    cell(l, z2, 2, 14);
    const string copy(z2.m.field(2, 14));
    TimeValue v = lh.parse(copy);
    l.resolve_cell(v, copy);
    counts.push_back(take(l, 2));
    counts.push_back(take(l, 2));  // nothing new: no line
    // end before start in the second OBR (rule 4)
    const TimeParser ny(with_tz(R"({"zone":"America/New_York"})")->tz);
    TimeResolver e(ny, kRoles);
    if (on) e.set_debug_log(sink, &lines);
    e.begin_message("202011010045", "APP", "FAC");
    const Hl7 h(hl7("202011010140", "APP", {obr("202011010130", "202011010135"), obr("202011010138", "202011010136")}));
    e.begin_message(h.m);
    cell(e, h, 2, 8);
    counts.push_back(take(e, 7));
    return counts;
  };
  const std::vector<F5> with = run(true);
  CHECK(lines == std::vector<string>{
                     "hl7core: fold_unresolved message 40 MSH[1]-7 (rule 6)",
                     "hl7core: fold_out_of_order message 41 MSH[1]-7 (rule 3d)",
                     "hl7core: fold_unresolved message 1 OBX[1]-14 (rule 6)",
                     "hl7core: fold_ambiguous message 2 OBX[1]-14 (rule 5c)",
                     "hl7core: fold_unresolved message 2 OBX[1]-14 (rule 6)",
                     "hl7core: fold_unresolved message 2 content (rule 6)",
                     "hl7core: fold_end_before_start message 7 OBR[2]-8 (rule 4)",
                 });
  for (const string& line : lines) {  // no value: never four digits in a row (every time text has them)
    INFO(line);
    std::size_t run_len = 0, longest = 0;
    for (const char c : line) longest = std::max(longest, run_len = (c >= '0' && c <= '9') ? run_len + 1 : 0);
    CHECK(longest < 4);
    CHECK(line.find("APP") == string::npos);
  }
  const std::vector<F5> without = run(false);
  CHECK(lines.empty());
  CHECK(without == with);
  CHECK(with[1] == F5{1, 0, 0, 0, 0});
  CHECK(with[3] == F5{0, 1, 0, 0, 0});
  CHECK(with[4] == kZero);
  CHECK(with[5] == F5{0, 0, 0, 1, 0});
}

// frugal: verifies ISS-399
TEST_CASE("time: fold debug line prints a segment name only when it is exactly [A-Z0-9]{3}, else '?'", "[time][fold][iss399]") {
  const TimeParser lh(with_tz(R"({"zone":"Australia/Lord_Howe"})")->tz);
  const struct { const char* name; const char* shown; } cases[] = {
      {"OBX", "OBX"}, {"Z9Q", "Z9Q"}, {"o%s", "?"}, {"%n%", "?"}, {"OBXX", "?"}, {"ZA", "?"}};
  for (const auto& c : cases) {
    std::vector<string> lines;
    const auto sink = [](void* user, const char* line) { static_cast<std::vector<string>*>(user)->emplace_back(line); };
    const Hl7 z(hl7("", "Z", {seg(c.name, {{1, "1"}, {14, "202404070158"}})}));
    TimeResolver l(lh, kRoles);
    l.set_debug_log(sink, &lines);
    l.begin_message(z.m);
    cell(l, z, 1, 14);
    std::array<std::uint64_t, kTimeCounterCount> t{};
    l.take_counts(t.data(), 1);
    INFO(c.name);
    REQUIRE(lines.size() == 1);
    CHECK(lines[0] == string("hl7core: fold_unresolved message 1 ") + c.shown + "[1]-14 (rule 6)");
  }
}

// ---- ISS-556: TimeFormatter (epoch ns -> iso / hl7 text with the zone rules parsing uses)
namespace {
string fmt(const TimeFormatter& f, std::int64_t ns, TimeStyle st = TimeStyle::iso) {
  char b[TimeFormatter::kTextMax];
  return string(b, f.format(ns, st, b));
}
TzSpec named(const char* z) {
  TzSpec t;
  t.zone = z;
  return t;
}
TzSpec fixed(int minutes) {
  TzSpec t;
  t.fixed = true;
  t.fixed_offset_minutes = minutes;
  return t;
}
constexpr std::int64_t kS = 1'000'000'000;
}  // namespace

// frugal: verifies ISS-556
TEST_CASE("time format: iso and hl7 in a named zone, a fixed offset and UTC; fraction trimmed; null") {
  const TzSpec ny = named("America/New_York"), fx = fixed(-330), f0 = fixed(0), utcz = named("UTC");
  const TimeFormatter n(&ny), x(&fx), z0(&f0), u(nullptr), nu(&utcz);
  const std::int64_t t = 946746000 * kS;   // 2000-01-01T17:00:00Z
  CHECK(fmt(n, t) == "2000-01-01T12:00:00-05:00");
  CHECK(fmt(n, t, TimeStyle::hl7) == "20000101120000-0500");
  CHECK(fmt(u, t) == "2000-01-01T17:00:00Z");
  CHECK(fmt(u, t, TimeStyle::hl7) == "20000101170000+0000");
  CHECK(fmt(x, t) == "2000-01-01T11:30:00-05:30");
  CHECK(fmt(x, t, TimeStyle::hl7) == "20000101113000-0530");
  CHECK(fmt(z0, t) == "2000-01-01T17:00:00Z");          // a fixed offset of 0 is UTC (Z)
  CHECK(fmt(nu, t) == "2000-01-01T17:00:00+00:00");     // the named zone "UTC" prints its offset
  CHECK(fmt(n, t + 123456789) == "2000-01-01T12:00:00.123456789-05:00");
  CHECK(fmt(n, t + 120000000, TimeStyle::hl7) == "20000101120000.12-0500");
  CHECK(fmt(u, -1) == "1969-12-31T23:59:59.999999999Z");
  CHECK(fmt(u, 0) == "1970-01-01T00:00:00Z");
  char b[TimeFormatter::kTextMax];
  CHECK(n.format(INT64_MIN, TimeStyle::iso, b) == 0);   // null: no text
  CHECK(n.format(INT64_MAX, TimeStyle::iso, b) <= TimeFormatter::kTextMax);
}

// frugal: verifies ISS-556
TEST_CASE("time format: DST transitions and LMT follow the zone's spans") {
  const TzSpec ny = named("America/New_York");
  const TimeFormatter n(&ny);
  CHECK(fmt(n, 1710053999 * kS) == "2024-03-10T01:59:59-05:00");   // spring forward at 07:00Z
  CHECK(fmt(n, 1710054000 * kS) == "2024-03-10T03:00:00-04:00");
  CHECK(fmt(n, 1730613599 * kS, TimeStyle::hl7) == "20241103015959-0400");   // fall back at 06:00Z: 01:xx twice
  CHECK(fmt(n, 1730613600 * kS, TimeStyle::hl7) == "20241103010000-0500");
  CHECK(n.offset_seconds(1710054000) == -4 * 3600);
  CHECK(fmt(n, -5364662400 * kS) == "1799-12-31T19:03:58-04:57");   // LMT -4:56:02: shifted by it, printed as floor minutes
  const TimeParser tp(ny);
  for (std::int64_t s : {std::int64_t{1710053999}, std::int64_t{1730613600}, std::int64_t{946746000}})
    CHECK(tp.utc_offset_seconds(s) == n.offset_seconds(s));
}
