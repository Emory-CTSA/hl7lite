#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <memory>
#include <random>
#include <string>
#include <vector>

#include "hl7core/parse/dispatch/plan_routing.hpp"
#include "hl7core/parse/dispatch/slicer.hpp"
#include "hl7core/parse/parsers/message.hpp"
#include "test_util.hpp"

using namespace hl7core;
using std::string;
using std::string_view;
using std::vector;

namespace {

struct Rec {
  std::uint32_t rep;
  unsigned entry;
  string text;
  bool operator==(const Rec& o) const { return rep == o.rep && entry == o.entry && text == o.text; }
  bool operator<(const Rec& o) const { return rep != o.rep ? rep < o.rep : entry < o.entry; }
};

vector<string_view> split(string_view s, char c) {
  vector<string_view> out;
  std::size_t b = 0;
  for (std::size_t i = 0; i <= s.size(); ++i)
    if (i == s.size() || s[i] == c) {
      out.push_back(s.substr(b, i - b));
      b = i + 1;
    }
  return out;
}

// The independent oracle: split into repetitions, components, subcomponents with plain loops, then pick what each entry names.
vector<Rec> naive(string_view f, const vector<ParsePlanEntry>& plan, const Separators& s) {
  vector<Rec> out;
  for (unsigned i = 0; i < plan.size(); ++i)
    if (plan[i].comp == 0 && !f.empty()) out.push_back({0, i, string(f)});
  const auto reps = split(f, s.rep);
  for (std::uint32_t r = 0; r < reps.size(); ++r) {
    const auto comps = split(reps[r], s.comp);
    for (unsigned i = 0; i < plan.size(); ++i) {
      const ParsePlanEntry& e = plan[i];
      if (e.comp == 0 || e.comp > comps.size()) continue;
      string_view t = comps[e.comp - 1];
      if (e.sub != 0) {
        const auto subs = split(t, s.sub);
        if (e.sub > subs.size()) continue;
        t = subs[e.sub - 1];
      }
      if (!t.empty()) out.push_back({r, i, string(t)});
    }
  }
  std::stable_sort(out.begin(), out.end());
  return out;
}

ParsePlanRef ref(const vector<ParsePlanEntry>& v) { return ParsePlanRef{v.data(), static_cast<std::uint8_t>(v.size()), 255}; }
// A plan classified at build time (shape and maxc set), as the router hands it out.
ParsePlanRef ref_shaped(const vector<ParsePlanEntry>& v) {
  return ParsePlanRef{v.data(), static_cast<std::uint8_t>(v.size()), 255, parse_plan_shape(v.data(), v.size()), parse_plan_maxc(v.data(), v.size())};
}

enum class How { dispatch, shaped, scalar, a, b, escape };

vector<Rec> run(string_view f, const vector<ParsePlanEntry>& plan, const Separators& s, How how) {
  vector<Rec> out;
  const auto sink = [&](std::uint32_t rep, std::uint8_t entry, string_view t) {
    out.push_back({rep, entry, string(t)});
    return true;
  };
  switch (how) {
    case How::dispatch: slice_field(f, ref(plan), s, false, sink); break;
    case How::shaped: slice_field(f, ref_shaped(plan), s, false, sink); break;
    case How::escape: slice_field(f, ref(plan), s, true, sink); break;
    case How::scalar: detail::slice_scalar(f, ref(plan), s, sink); break;
    case How::a: detail::slice_a(f, ref(plan), s, sink); break;
    case How::b: detail::slice_b(f, ref(plan), s, sink); break;
  }
  return out;
}

bool all_c1(const vector<ParsePlanEntry>& p) {
  for (const auto& e : p)
    if (!(e.comp == 1 && e.sub == 0)) return false;
  return true;
}

// Every method that applies to the plan against the oracle (sorted) and against the scalar machine (exact order).
void check(string_view f, const vector<ParsePlanEntry>& plan, const Separators& s = {}) {
  INFO("field [" << f << "] comp=" << s.comp << " rep=" << s.rep << " sub=" << s.sub << " entries=" << plan.size());
  const auto want = naive(f, plan, s);
  const auto sc = run(f, plan, s, How::scalar);
  auto sorted = [](vector<Rec> v) {
    std::stable_sort(v.begin(), v.end());
    return v;
  };
  REQUIRE(sorted(sc) == want);
  REQUIRE(run(f, plan, s, How::dispatch) == sc);
  REQUIRE(run(f, plan, s, How::shaped) == sc);   // frugal: verifies ISS-085
  REQUIRE(run(f, plan, s, How::escape) == sc);
  REQUIRE(run(f, plan, s, How::a) == sc);
  if (all_c1(plan)) REQUIRE(run(f, plan, s, How::b) == sc);
}

ParsePlanEntry pe(unsigned comp, unsigned sub = 0) { return ParsePlanEntry{static_cast<std::uint8_t>(comp), static_cast<std::uint8_t>(sub), 4, 5}; }

vector<vector<ParsePlanEntry>> plans() {
  vector<vector<ParsePlanEntry>> v = {
      {pe(0)}, {pe(1)}, {pe(1), pe(1)}, {pe(2)}, {pe(1), pe(2), pe(4)},      // stream, CQ/TS, SN
      {pe(1, 1)}, {pe(1, 1), pe(3), pe(4)},                                  // CP
      {pe(17, 1), pe(17, 2), pe(19, 1), pe(20, 1)},                          // XCN dates
      {pe(3, 2), pe(3, 1), pe(3)}, {pe(2, 3)}, {pe(40)}, {pe(0), pe(2)},  // deep, absent, stream plus slice
  };
  return v;
}

string random_field(std::mt19937& g, const Separators& s, std::size_t max_len) {
  const char alpha[] = {'a', '1', '.', s.comp, s.rep, s.sub, s.esc, s.comp, s.sub, s.comp};
  string f(g() % (max_len + 1), ' ');
  for (char& c : f) c = alpha[g() % sizeof alpha];
  return f;
}

}  // namespace

// frugal: verifies DES-041
// frugal: verifies DES-044
// frugal: verifies REQ-055
TEST_CASE("slicer: random fields, every plan shape, all methods agree with the oracle") {
  std::mt19937 g(20261027);
  const Separators defs{};
  Separators odd;
  odd.comp = '$';
  odd.rep = '*';
  odd.sub = '#';
  odd.esc = '!';
  for (const auto& p : plans())
    for (int i = 0; i < 1500; ++i) {
      const Separators& s = i % 3 == 0 ? odd : defs;
      check(random_field(g, s, i % 50 == 0 ? 400 : 70), p, s);
    }
}

// frugal: verifies DES-041
TEST_CASE("slicer: built-in plans on random fields") {
  std::mt19937 g(7);
  const PlanRoutingTable& t = PlanRoutingTable::builtin();
  const Separators s{};
  for (unsigned id = 1; id < t.plan_count(); ++id) {
    const ParsePlanRef pr = t.plan(id);
    if (pr.none()) continue;
    const vector<ParsePlanEntry> plan(pr.begin(), pr.end());
    for (int i = 0; i < 400; ++i) check(random_field(g, s, 120), plan, s);
  }
}

// frugal: verifies DES-041
TEST_CASE("slicer: named cases (empty components, missing delimiters, repetitions, escapes)") {
  const vector<vector<ParsePlanEntry>> ps = plans();
  for (const string_view f : {"", "^", "~", "&", "^^^", "~~", "^~^", "a", "a^", "^a", "a^b^c", "a~b~c", "a~", "~a", "&a&", "a&b^c&d~e&f^g&h",
                              "\\F\\^\\S\\&x\\T\\", "\\.br\\", "1^2^3^4^5^6^7^8^9^10^11^12^13^14^15^16^17^18^19^20^21^22",
                              "0123456789abcdef^0123456789abcde~0123456789abcdefg^h"})
    for (const auto& p : ps) check(f, p);
}

// frugal: verifies ISS-412
TEST_CASE("slicer: every field of messages with escape sequences, all methods agree with the scalar machine") {
  vector<vector<ParsePlanEntry>> ps = plans();
  const PlanRoutingTable& t = PlanRoutingTable::builtin();
  for (unsigned id = 1; id < t.plan_count(); ++id)
    if (!t.plan(id).none()) ps.emplace_back(t.plan(id).begin(), t.plan(id).end());
  vector<string> pool = testutil::samples();
  for (const char* f : testutil::kFixtureFiles)
    for (string& r : testutil::fixture_records(f)) pool.push_back(std::move(r));
  pool.push_back("MSH|^~\\&|A|B|C|D|20200101||ORU^R01|1|P|2.5\rPID|1||12\\F\\3^^^X&Y~4\\S\\5||Doe\\T\\Co^J&\\E\\^Q~Ro^S\rOBX|1|NM|a^b\\.br\\^c||1.5|u\r");
  pool.push_back("MSH|^~\\&\rPID|\\|\\\\|^\\^~\\~&\\&\r");
  std::size_t with_escape = 0, fields = 0;
  for (const string& text : pool) {
    Message m;
    if (!parse(text, m).ok() || !m.has_escape()) continue;
    ++with_escape;
    for (std::size_t i = 0; i < m.segment_count(); ++i)
      m.for_each_field(i, [&](std::size_t, string_view fv) {
        ++fields;
        for (const auto& p : ps) check(fv, p, m.separators());
      });
  }
  CHECK(with_escape > 0);
  CHECK(fields > 50);
}

// frugal: verifies DES-041
TEST_CASE("slicer: the field classes of the plan table") {
  const PlanRoutingTable& t = PlanRoutingTable::builtin();
  const Separators s{};
  const auto texts = [&](string_view f, const char* plan) {
    const int id = t.plan_id(plan);
    REQUIRE(id > 0);
    vector<string> out;
    slice_field(f, t.plan(static_cast<unsigned>(id)), s, false, [&](std::uint32_t rep, std::uint8_t e, string_view x) {
      out.push_back(std::to_string(rep) + "/" + std::to_string(e) + ":" + string(x));
      return true;
    });
    return out;
  };
  // TS: component 1 of each repetition (the degree of precision after the first component is ignored)
  CHECK(texts("20240101120000+0100^S", "ts_c1") == vector<string>{"0/0:20240101120000+0100"});
  CHECK(texts("^S", "ts_c1").empty());
  // CQ: the quantity, not the units
  CHECK(texts("12.5^mg&milligram", "cq_f32") == vector<string>{"0/0:12.5"});
  // CP.1.1 (amount of the price), CP.3 and CP.4 (range)
  CHECK(texts("10.50&USD^TP^1^9", "cp_f64") == vector<string>{"0/0:10.50", "0/1:1", "0/2:9"});
  // XCN.19 and XCN.20 (dates, subcomponent 1) and XCN.17 subcomponents 1 and 2 (a DR range) in two repetitions
  string x1(16, '^'), x2(16, '^');
  x1 += "20200101&20200201^^20190101&Y^20250101";   // 17 = DR range, 19, 20
  x2 += "^";
  CHECK(texts(x1 + "~" + x2 + "20210101", "xcn_dates").size() == 4);   // the second repetition has none of the wanted components
  CHECK(texts("1^2^3~4^5^6~7", "nm_f32") == vector<string>{"0/0:1^2^3~4^5^6~7"});   // stream plan: the whole field, not split
}

// frugal: verifies DES-041
TEST_CASE("slicer: XCN.19, SN and CP.1.1 positions") {
  const Separators s{};
  // XCN.19 is the 19th component, with 18 separators before it
  string xcn = string(18, '^') + "20240101&Z";
  const vector<ParsePlanEntry> x19 = {pe(19, 1)};
  auto r = run(xcn, x19, s, How::dispatch);
  REQUIRE(r.size() == 1);
  CHECK(r[0].text == "20240101");
  // SN: comparator ^ num1 ^ separator ^ num2 : components 1, 2, 4
  const vector<ParsePlanEntry> sn = {pe(1), pe(2), pe(4)};
  r = run(">^12^-^15", sn, s, How::dispatch);
  REQUIRE(r.size() == 3);
  CHECK((r[0].text == ">" && r[1].text == "12" && r[2].text == "15" && r[2].entry == 2));
  r = run("^12", sn, s, How::dispatch);   // empty comparator: only component 2
  REQUIRE(r.size() == 1);
  CHECK((r[0].entry == 1 && r[0].text == "12"));
  // repeated XCN: each repetition sliced on its own
  const vector<ParsePlanEntry> c1 = {pe(1)};
  r = run("a^x~b&y^z~~c", c1, s, How::dispatch);
  REQUIRE(r.size() == 3);
  CHECK((r[0].rep == 0 && r[0].text == "a" && r[1].rep == 1 && r[1].text == "b&y" && r[2].rep == 3 && r[2].text == "c"));
}

// frugal: verifies DES-041
TEST_CASE("slicer: caller-sized buffer reports overflow") {
  const vector<ParsePlanEntry> c1 = {pe(1)};
  const Separators s{};
  SliceRec buf[8];
  bool over = true;
  string f;
  for (int i = 0; i < 5; ++i) f += (i ? "~" : "") + std::to_string(i) + "^x";
  CHECK(slice_into(f, ref(c1), s, false, buf, 8, &over) == 5);
  CHECK(!over);
  CHECK((buf[4].rep == 4 && buf[4].text == "4"));
  CHECK(slice_into(f, ref(c1), s, false, buf, 5, &over) == 5);
  CHECK(!over);   // exactly full is not overflow
  CHECK(slice_into(f, ref(c1), s, false, buf, 3, &over) == 3);
  CHECK(over);
  CHECK(slice_into(f, ref(c1), s, false, buf, 0, &over) == 0);
  CHECK(over);
  CHECK(slice_into("", ref(c1), s, false, buf, 0, &over) == 0);
  CHECK(!over);
  // a sink may stop the slicing
  int seen = 0;
  slice_field(f, ref(c1), s, false, [&](std::uint32_t, std::uint8_t, string_view) { return ++seen < 2; });
  CHECK(seen == 2);
  // the empty plan produces nothing
  CHECK(slice_into(f, ParsePlanRef{}, s, false, buf, 8, &over) == 0);
}

// frugal: verifies DES-041
TEST_CASE("slicer: uses the message's own separators, subcomponent included") {
  Separators s;
  s.comp = '$';
  s.rep = '*';
  s.sub = '#';
  const vector<ParsePlanEntry> p = {pe(1, 1), pe(2, 2)};
  const auto r = run("a#b$c#d*e#f$g#h", p, s, How::dispatch);
  REQUIRE(r.size() == 4);
  CHECK((r[0].text == "a" && r[1].text == "d" && r[2].text == "e" && r[3].text == "h"));
  // the default delimiters are plain text here
  CHECK(run("a^b&c", p, s, How::dispatch)[0].text == "a^b&c");
}

// Every tier delim_mask16 has in this build equals its scalar tier for every start and tail (0..16 bytes past `from`, the last block
// read through the zero-padded copy), with zero, one or three distinct delimiters, in exact-size buffers.
// frugal: verifies ISS-307
TEST_CASE("slicer: delim_mask16, every compiled tier equals the scalar tier") {
  std::mt19937_64 g(0x307);
  static const char alphabet[] = "ab^~&|\\x";
  for (std::size_t n = 0; n <= 48; ++n)
    for (unsigned round = 0; round < 20; ++round) {
      const auto buf = std::make_unique<char[]>(n ? n : 1);
      for (std::size_t i = 0; i < n; ++i) buf[i] = alphabet[g() % (sizeof alphabet - 1)];
      for (std::size_t from = 0; from < n; ++from)
        for (const char* d : {"^~&", "^^^", "zzz"}) {
          const unsigned want = hl7core::detail::delim_mask16<hl7core::SimdTier::scalar>(buf.get(), from, n, d[0], d[1], d[2]);
          hl7core::detail::for_each_tier<hl7core::detail::kDelimTiers>([&](auto t) {
            INFO("tier " << static_cast<unsigned>(decltype(t)::value) << " n " << n << " from " << from);
            REQUIRE(hl7core::detail::delim_mask16<decltype(t)::value>(buf.get(), from, n, d[0], d[1], d[2]) == want);
          });
        }
    }
}
