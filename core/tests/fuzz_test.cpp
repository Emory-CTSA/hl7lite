// Deterministic mutation fuzzing of parse(), emit(), unescape() and for_each_number() (no libFuzzer here).
// Run under the asan preset so out-of-bounds reads abort: every mutated buffer is copied into an exactly sized heap
// allocation before parsing.
#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <memory>
#include <random>
#include <string>
#include <vector>

#include "hl7core/message.hpp"
#include "hl7core/text.hpp"
#include "test_util.hpp"

using namespace hl7core;
using std::string;
using std::string_view;

namespace {

constexpr int kFuzzIterations = 20000;   // parse/emit iterations (a named constant, not hardware tuned)
constexpr std::size_t kMaxSeedBytes = 4096;  // fixture records larger than this are not used as seeds

std::vector<string> seeds() {
  std::vector<string> s = testutil::samples();
  for (const char* f : testutil::kFixtureFiles) {
    std::size_t taken = 0;
    for (string& r : testutil::fixture_records(f)) {
      if (r.size() <= kMaxSeedBytes && taken < 6) {
        s.push_back(std::move(r));
        ++taken;
      }
    }
  }
  return s;
}

const char kDelims[] = {'|', '^', '~', '\\', '&', '\r', '\n', '\x0B', '\x1C', '#', '*', '\0'};

void mutate(string& s, std::mt19937_64& rng, const std::vector<string>& pool) {
  const int n = 1 + static_cast<int>(rng() % 4);
  for (int k = 0; k < n; ++k) {
    switch (rng() % 7) {
      case 0:  // bit flip
        if (!s.empty()) s[rng() % s.size()] ^= static_cast<char>(1u << (rng() % 8));
        break;
      case 1:  // truncation
        if (!s.empty()) s.resize(rng() % (s.size() + 1));
        break;
      case 2: {  // splice another seed's tail or middle
        const string& o = pool[rng() % pool.size()];
        const std::size_t a = s.empty() ? 0 : rng() % (s.size() + 1), b = o.empty() ? 0 : rng() % (o.size() + 1);
        s = s.substr(0, a) + o.substr(b);
        break;
      }
      case 3:  // delimiter insertion
        s.insert(s.empty() ? 0 : rng() % (s.size() + 1), 1, kDelims[rng() % sizeof kDelims]);
        break;
      case 4:  // random separator characters in MSH
        if (s.size() > 8 && s.compare(0, 3, "MSH") == 0) {
          const std::size_t at = 3 + rng() % 6;
          s[at] = rng() % 3 ? kDelims[rng() % sizeof kDelims] : static_cast<char>(rng());
        }
        break;
      case 5:  // delete a span
        if (!s.empty()) {
          const std::size_t a = rng() % s.size();
          s.erase(a, rng() % 8);
        }
        break;
      default:  // random byte
        if (!s.empty()) s[rng() % s.size()] = static_cast<char>(rng());
        break;
    }
  }
}

bool inside(string_view outer, string_view v) {
  return v.data() >= outer.data() && v.data() + v.size() <= outer.data() + outer.size();
}

void check_index(const Message& m) {
  const string_view body = m.body();
  const Separators& sp = m.separators();
  const char* prev_end = body.data();
  REQUIRE(m.segment_count() > 0);
  for (std::size_t i = 0; i < m.segment_count(); ++i) {
    const string_view seg = m.segment(i);
    REQUIRE(inside(body, seg));
    REQUIRE_FALSE(seg.empty());  // empty segments never appear
    REQUIRE(seg.data() >= prev_end);
    REQUIRE(seg.find_first_of("\r\n") == string_view::npos);
    prev_end = seg.data() + seg.size();
    const string_view name = m.segment_name(i);
    REQUIRE(name.data() == seg.data());
    REQUIRE(name.size() <= seg.size());
    REQUIRE(name.find(sp.field) == string_view::npos);
    const std::size_t fs_count = static_cast<std::size_t>(std::count(seg.begin(), seg.end(), sp.field));
    const bool msh = name == "MSH" && fs_count > 0;
    REQUIRE(m.field_count(i) == fs_count + (msh ? 1 : 0));
    const char* prev = seg.data() + name.size();
    for (std::size_t n = msh ? 2 : 1; n <= m.field_count(i); ++n) {
      const string_view f = m.field(i, n);
      REQUIRE(inside(seg, f));
      REQUIRE(f.data() > prev);
      REQUIRE(f.find(sp.field) == string_view::npos);
      prev = f.data() + f.size();
    }
    REQUIRE(m.field(i, m.field_count(i) + 1).empty());
  }
}

void exercise_text(const Message& m, string& scratch) {
  const Separators& sp = m.separators();
  for (std::size_t i = 0; i < m.segment_count(); ++i) {
    for (std::size_t n = 1; n <= m.field_count(i); ++n) {
      const string_view f = m.field(i, n);
      // copy to an exact-size allocation so a read past the end is an ASan error
      std::unique_ptr<char[]> exact(new char[f.size() ? f.size() : 1]);
      if (!f.empty()) std::memcpy(exact.get(), f.data(), f.size());
      const string_view g(exact.get(), f.size());
      if (unescape(g, sp, scratch)) {
        REQUIRE(scratch.size() <= g.size() * 2 + 1);
      }
      double sum = 0;
      const NumberCount c = for_each_number(g, sp, [&](double v) { sum += v; });
      REQUIRE(c.parsed + c.bad <= g.size() + 1);
      for_each_subcomponent(g, sp, [&](string_view) {});
    }
  }
}

}  // namespace

// frugal: verifies REQ-036
// frugal: verifies REQ-014
TEST_CASE("fuzz mutated messages keep index invariants and round trip whenever parsing succeeds") {
  const std::vector<string> pool = seeds();
  REQUIRE(pool.size() > 20);
  std::mt19937_64 rng(0xC0FFEEULL);
  Message m;
  string scratch, out;
  std::size_t ok = 0, bad = 0;
  std::size_t by_code[6] = {};
  for (int it = 0; it < kFuzzIterations; ++it) {
    string s = pool[rng() % pool.size()];
    mutate(s, rng, pool);
    // exact-size allocation: parse must not read past the end
    std::unique_ptr<char[]> exact(new char[s.size() ? s.size() : 1]);
    if (!s.empty()) std::memcpy(exact.get(), s.data(), s.size());
    const string_view in(exact.get(), s.size());
    const Status st = parse(in, m);
    const auto code = static_cast<unsigned>(st.code);
    REQUIRE(code < 6);
    ++by_code[code];
    const string name = status_name(st);
    REQUIRE_FALSE(name.empty());
    REQUIRE(st.pos <= in.size());
    if (!st.ok()) {
      ++bad;
      REQUIRE(m.segment_count() == 0);
      continue;
    }
    ++ok;
    REQUIRE(inside(in, m.body()));
    check_index(m);
    out.clear();
    m.emit(out);
    REQUIRE(out == m.body());
    exercise_text(m, scratch);
  }
  CHECK(ok > static_cast<std::size_t>(kFuzzIterations) / 10);
  CHECK(bad > static_cast<std::size_t>(kFuzzIterations) / 10);
  CHECK(by_code[static_cast<unsigned>(Err::not_msh)] > 0);
  CHECK(by_code[static_cast<unsigned>(Err::msh_too_short)] > 0);
}

// frugal: verifies REQ-036
TEST_CASE("fuzz canary in every field never reaches a status or quarantine record") {
  const string canary = "CANARYZZ";
  string base = "MSH|^~\\&";
  for (int i = 0; i < 10; ++i) base += "|" + canary;
  base += "\rPID";
  for (int i = 0; i < 10; ++i) base += "|" + canary + "^" + canary + "~" + canary;
  base += "\rOBX|1|NM|" + canary + "||" + canary + "\\F\\" + canary + "\\X" + canary + "\\";
  std::mt19937_64 rng(99);
  const std::vector<string> pool{base};
  Message m;
  std::vector<string> recs;
  for (int it = 0; it < 2000; ++it) {
    string s = base;
    mutate(s, rng, pool);
    recs.push_back(std::move(s));
  }
  std::vector<string_view> views(recs.begin(), recs.end());
  std::size_t oks = 0, quarantined = 0;
  parse_batch(string_view(), views, m, [&](std::size_t, const Message&) { ++oks; },
              [&](const Quarantine& q) {
                ++quarantined;
                REQUIRE(string(status_name(q.status)).find("CANARY") == string::npos);
                REQUIRE(q.index < recs.size());
                REQUIRE(q.length == recs[q.index].size());
                REQUIRE(q.status.pos <= q.length);
              });
  CHECK(oks + quarantined == recs.size());
  CHECK(oks > 0);
  CHECK(quarantined > 0);
}
