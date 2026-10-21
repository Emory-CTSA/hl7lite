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

// ---- SIMD delimiter scan vs the scalar reference (DES-017) ----
namespace {

using hl7core::detail::MessageAccess;
using hl7core::detail::Scan;

constexpr Scan kAllScans[] = {Scan::sse2, Scan::avx2};

template <class T, class U>
bool same_span(T a, U b) {
  return a.size() == b.size() && std::equal(a.begin(), a.end(), b.begin());
}

// Parses an exact-size heap copy of `s` with every scan path available in this build and requires the same status
// and the same raw index arrays as the scalar reference. Returns the number of paths compared.
int compare_scans(const string& s) {
  std::unique_ptr<char[]> exact(new char[s.size() ? s.size() : 1]);
  if (!s.empty()) std::memcpy(exact.get(), s.data(), s.size());
  const string_view in(exact.get(), s.size());
  Message ref, got;
  const Status rs = detail::parse_as(Scan::scalar, in, ref);
  int compared = 0;
  for (Scan k : kAllScans) {
    if (!detail::scan_available(k)) continue;
    const Status gs = detail::parse_as(k, in, got);
    REQUIRE(gs.code == rs.code);
    REQUIRE(gs.pos == rs.pos);
    REQUIRE(same_span(MessageAccess::seg_begin(got), MessageAccess::seg_begin(ref)));
    REQUIRE(same_span(MessageAccess::seg_end(got), MessageAccess::seg_end(ref)));
    REQUIRE(same_span(MessageAccess::seg_term(got), MessageAccess::seg_term(ref)));
    REQUIRE(same_span(MessageAccess::first(got), MessageAccess::first(ref)));
    REQUIRE(same_span(MessageAccess::field_begin(got), MessageAccess::field_begin(ref)));
    REQUIRE(same_span(MessageAccess::tags(got), MessageAccess::tags(ref)));  // tags too
    REQUIRE(got.body() == ref.body());
    ++compared;
  }
  return compared;
}

}  // namespace

// frugal: verifies DES-017
TEST_CASE("vector scan index equals the scalar reference on samples and fixtures") {
  int compared = 0;
  for (const string& s : seeds()) compared += compare_scans(s);
  for (const char* f : testutil::kFixtureFiles) {
    for (const string& r : testutil::fixture_records(f)) compared += compare_scans(r);
  }
  CHECK(detail::scan_available(Scan::scalar));
  if (detail::scan_available(Scan::sse2)) CHECK(compared > 0);
}

// frugal: verifies DES-017
TEST_CASE("vector scan index equals the scalar reference on seeded fuzz mutations") {
  const std::vector<string> pool = seeds();
  std::mt19937_64 rng(0x5CA11ULL);
  for (int it = 0; it < kFuzzIterations; ++it) {
    string s = pool[rng() % pool.size()];
    mutate(s, rng, pool);
    compare_scans(s);
  }
}

// frugal: verifies DES-017
TEST_CASE("vector scan index equals the scalar reference on edge shapes around the vector widths") {
  const string head = "MSH|^~\\&|";
  const char alpha[] = {'a', '|', '\r', '\n', 'b', '|'};
  std::mt19937_64 rng(77);
  // every length 0..130 over uniform and mixed fillers
  for (std::size_t len = 0; len <= 130; ++len) {
    for (char fill : {'a', '|', '\r', '\n'}) compare_scans(head + string(len, fill));
    compare_scans(head + string(len, '\r') + "PID|1");
    string alt;
    for (std::size_t i = 0; i < len; ++i) alt += (i & 1) ? '\n' : '\r';
    compare_scans(head + alt + "x");
    compare_scans(head + alt);
    string rnd;
    for (std::size_t i = 0; i < len; ++i) rnd += alpha[rng() % sizeof alpha];
    compare_scans(head + rnd);
    compare_scans(head + rnd + "\r");
  }
  // one delimiter at every offset across several vectors (and a lone terminator run crossing each boundary)
  for (std::size_t at = 0; at < 140; ++at) {
    for (char d : {'|', '\r', '\n'}) {
      string s = head + string(140, 'a');
      s[head.size() + at] = d;
      compare_scans(s);
      compare_scans(s + "PID|x");
    }
    for (std::size_t run = 1; run <= 40; run += 3) {
      string s = head + string(at, 'a');
      for (std::size_t i = 0; i < run; ++i) s += (rng() & 1) ? '\r' : '\n';
      s += "PID|1|2";
      compare_scans(s);
      compare_scans(s + string(run, '\r'));
    }
  }
  // BOM and MLLP framing at several lengths
  for (std::size_t len = 0; len < 100; ++len) {
    const string body = head + string(len, 'x') + "\rPID|a|b\r";
    compare_scans("\xEF\xBB\xBF" + body);
    compare_scans("\x0B" + body + "\x1C\x0D");
    compare_scans("\xEF\xBB\xBF\x0B" + body + "\x1C");
  }
}

// frugal: verifies DES-018
TEST_CASE("vector scan index equals the scalar reference for every field and terminator density per block") {
  const string head = "MSH|^~\\&|";
  // block-aligned body: the head is padded so the pattern starts on a 32-byte boundary of the buffer
  const std::size_t pad = (32 - head.size() % 32) % 32;
  std::mt19937_64 rng(0xDE515ULL);
  for (std::size_t blocks = 1; blocks <= 3; ++blocks) {
    const std::size_t n = 32 * blocks;
    for (char mark : {'|', '\r', '\n'}) {
      for (std::size_t cnt = 0; cnt <= 32; ++cnt) {
        for (int shape = 0; shape < 6; ++shape) {
          string body(n, 'a');
          for (std::size_t i = 0; i < cnt; ++i) {
            std::size_t at = 0;
            switch (shape) {
              case 0: at = i; break;                              // first cnt of block 0
              case 1: at = n - 1 - i; break;                      // last cnt of the final block
              case 2: at = (32 * i) / (cnt ? cnt : 1); break;     // spread over the first block
              case 3: at = 2 * i; break;                          // alternating, crossing blocks when cnt > 16
              case 4: at = 32 - cnt / 2 + i; break;               // a run straddling the first boundary
              default: at = rng() % n; break;                     // random
            }
            if (at < n) body[at] = mark;
          }
          compare_scans(head + string(pad, 'a') + body);
          compare_scans(head + string(pad, 'a') + body + "\rPID|1|2");
        }
      }
    }
    // every single-bit position in a block, for both mark kinds at once (one terminator and one separator)
    for (std::size_t x = 0; x < n; ++x) {
      for (std::size_t y : {std::size_t{0}, std::size_t{1}, n / 2, n - 1}) {
        string body(n, 'a');
        body[x] = '|';
        body[y] = (y & 1) ? '\n' : '\r';
        compare_scans(head + string(pad, 'a') + body);
      }
    }
  }
  // every field count 0..40 inside one segment and every terminator-run length around boundaries
  for (std::size_t cnt = 0; cnt <= 40; ++cnt) {
    string s = head;
    for (std::size_t i = 0; i < cnt; ++i) s += "|x";
    compare_scans(s);
    compare_scans(s + "\r" + s);
  }
}

// frugal: verifies DES-017
TEST_CASE("inline accessors, MSH flag and segment tags match a naive reference on fuzzed messages") {
  std::vector<string> pool = seeds();
  pool.push_back(string("MSH|^~\\&|a\rMSH|b|c\rMSH\rMSHX|1\rOBX\0|1|2\rOBX|1\rPID\r|x\rOB\rO", 55));
  pool.push_back("MSH|^~\\&\rMSH|^~\\&|1\rOBX|1|NM|x||1~2^3\rOBXY|\rPV1|1\rOBR||\rZ");
  std::mt19937_64 rng(0xACCE55ULL);
  const string_view names[] = {"OBX", "PID", "PV1", "OBR", "MSH", "OB", "Z"};
  std::size_t msh_later = 0, checked = 0;
  Message m;
  for (int it = 0; it < 6000; ++it) {
    string s = pool[rng() % pool.size()];
    if (it % 3) mutate(s, rng, pool);
    if (!parse(s, m).ok()) continue;
    ++checked;
    const string_view body = m.body();
    const char fs = m.separators().field;
    std::size_t p = 0, i = 0;
    while (p < body.size()) {
      std::size_t q = body.find_first_of("\r\n", p);
      if (q == string_view::npos) q = body.size();
      const string_view seg = body.substr(p, q - p);
      std::vector<string_view> toks;  // tokens after the name
      std::size_t a = seg.find(fs);
      const string_view name = seg.substr(0, a);
      while (a != string_view::npos) {
        const std::size_t b = seg.find(fs, a + 1);
        toks.push_back(seg.substr(a + 1, b == string_view::npos ? string_view::npos : b - a - 1));
        a = b;
      }
      const bool msh = name == "MSH" && !toks.empty();
      if (i > 0 && name == "MSH") ++msh_later;
      REQUIRE(i < m.segment_count());
      REQUIRE(m.segment(i) == seg);
      REQUIRE(m.segment_name(i) == name);
      REQUIRE(m.field_count(i) == toks.size() + (msh ? 1 : 0));
      REQUIRE(m.field(i, 0).empty());
      for (std::size_t n = 1; n <= toks.size() + 3; ++n) {
        string_view want;
        if (msh) want = n == 1 ? string_view(&fs, 1) : (n - 2 < toks.size() ? toks[n - 2] : string_view{});
        else want = n - 1 < toks.size() ? toks[n - 1] : string_view{};
        REQUIRE(m.field(i, n) == want);
      }
      std::uint32_t want_tag = 0;
      for (std::size_t j = 0; j < name.size() && j < 4; ++j) want_tag |= static_cast<std::uint32_t>(static_cast<unsigned char>(name[j])) << (8 * j);
      REQUIRE(m.tag(i) == want_tag);
      REQUIRE(m.is_segment(i, segment_tag("OBX")) == (name == "OBX"));
      REQUIRE(m.is_segment(i, segment_tag("MSH")) == (name == "MSH"));
      for (string_view nm : names) {
        std::uint32_t t = 0;
        for (std::size_t j = 0; j < nm.size(); ++j) t |= static_cast<std::uint32_t>(static_cast<unsigned char>(nm[j])) << (8 * j);
        REQUIRE(m.is_segment(i, t) == (name == nm));
      }
      p = q;
      while (p < body.size() && (body[p] == '\r' || body[p] == '\n')) ++p;
      ++i;
    }
    REQUIRE(i == m.segment_count());
    REQUIRE(m.segment(i).empty());
    REQUIRE(m.field_count(i) == 0);
    REQUIRE(m.tag(i) == 0);
    REQUIRE_FALSE(m.is_segment(i, segment_tag("OBX")));
  }
  CHECK(checked > 1000);
  CHECK(msh_later > 100);
}

// frugal: verifies DES-017
TEST_CASE("vector scan segment tags equal the scalar reference for short, empty and truncated names at any offset") {
  const string head = "MSH|^~\\&|";
  const char* const names[] = {"", "A", "AB", "ABC", "ABCD", "ABCDE", "OBX", "Z\xFF\x80"};
  for (const char* nm : names) {
    for (std::size_t pad = 0; pad < 70; ++pad) {
      for (const char* tail : {"", "|", "\r", "|x", "\r\n", "\rZ"}) {
        compare_scans(head + string(pad, 'a') + "\r" + nm + tail);
        compare_scans(head + string(pad, '|') + "\r" + nm + tail);
      }
    }
  }
}
