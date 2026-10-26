// f32-only micro-benchmark of hl7core::decode_floats in its own program (no other kernels, so layout is not perturbed).
// Rows: tiny/<shape> (one token per field, < 16 bytes), short/<shape> (4 tokens joined by '~', < 16 bytes), long/<shape> (300 tokens
// per field). Output: id  tokens/field  min cycles/token (TSC reference cycles, minimum over reps).
// Usage: hl7core_floats_bench [--reps=N] [--filter=SUBSTR] [--cpu=N] [--list]
// Each row is checked against std::from_chars (and detail::ref_f32 for the D2 range rules) before timing; a mismatch aborts.
// Build: -DHL7CORE_BUILD_MICROBENCH=ON (target hl7core_floats_bench). Define FB_OLD for a tree without the D2 counters.
#include <algorithm>
#include <charconv>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <string_view>
#include <vector>

#include <sched.h>
#include <x86intrin.h>

#include "hl7core/engine.hpp"
#include "hl7core/text.hpp"

namespace {

struct Rng {  // splitmix64
  std::uint64_t s;
  explicit Rng(std::uint64_t seed) : s(seed) {}
  std::uint64_t next() {
    std::uint64_t z = (s += 0x9e3779b97f4a7c15ull);
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ull;
    z = (z ^ (z >> 27)) * 0x94d049bb133111ebull;
    return z ^ (z >> 31);
  }
  unsigned below(unsigned n) { return static_cast<unsigned>((next() >> 33) % n); }
};

enum Sign { kNone, kNeg, kMix, kPlusMix };

// Token with ni integer and nf fraction digits; the leading digit is in [first, 9] (first >= 2 puts an 8-digit mantissa above 2^24).
std::string gen(Rng& r, unsigned ni, unsigned nf, Sign sg, unsigned first = 1) {
  std::string s;
  if (sg == kNeg || (sg == kMix && r.below(2)) || (sg == kPlusMix && r.below(3) == 0)) s += '-';
  else if (sg == kPlusMix && r.below(2)) s += '+';
  for (unsigned i = 0; i < ni + nf; ++i) {
    if (i == ni) s += '.';
    s += static_cast<char>('0' + (i == 0 ? first + r.below(10 - first) : r.below(10)));
  }
  return s;
}

struct Row {
  std::string id;
  unsigned tokens = 0;  // per field
  std::vector<char> buf;
  std::vector<std::pair<std::size_t, std::size_t>> fields;  // offset, length
};

template <class G>
Row make(const char* id, unsigned tokens, unsigned nfields, std::uint64_t seed, G&& g) {
  Row row;
  row.id = id;
  row.tokens = tokens;
  Rng r(seed);
  for (unsigned f = 0; f < nfields; ++f) {
    const std::size_t off = row.buf.size();
    for (unsigned t = 0; t < tokens; ++t) {
      if (t) row.buf.push_back('~');
      const std::string s = g(r);
      row.buf.insert(row.buf.end(), s.begin(), s.end());
    }
    row.fields.emplace_back(off, row.buf.size() - off);
  }
  return row;
}

// frugal: REQ-059
void check(const Row& row) {
  const hl7core::Separators seps;
  float out[1024];
  for (const auto& [off, len] : row.fields) {
    const std::string_view fv(row.buf.data() + off, len);
    hl7core::NumberCount c;
    const std::size_t n = hl7core::decode_floats(fv, seps, out, 1024, c);
    std::vector<float> want;
    std::size_t too_wide = 0, rounded = 0;
    for (std::size_t i = 0; i <= fv.size();) {
      std::size_t e = fv.find('~', i);
      if (e == std::string_view::npos) e = fv.size();
      const std::string_view tok = fv.substr(i, e - i);
      i = e + 1;
      if (tok.empty()) continue;
#ifdef FB_OLD
      float f = 0;
      const char* b = tok.data() + (tok[0] == '+');
      if (std::from_chars(b, tok.data() + tok.size(), f).ec == std::errc()) want.push_back(f);
#else
      const auto rr = hl7core::detail::ref_f32(tok);
      if (rr.ok()) want.push_back(rr.value), rounded += rr.rounded;
      else ++too_wide;
#endif
    }
    bool ok = n == want.size() && c.parsed == want.size() && c.bad == 0;
#ifndef FB_OLD
    ok = ok && c.too_wide == too_wide && c.rounded == rounded;
#else
    (void)too_wide, (void)rounded;
#endif
    for (std::size_t i = 0; ok && i < n; ++i) ok = std::memcmp(&out[i], &want[i], sizeof(float)) == 0;
    if (!ok) {
      std::fprintf(stderr, "MISMATCH row %s field '%.*s'\n", row.id.c_str(), static_cast<int>(len), fv.data());
      std::abort();
    }
  }
}

// frugal: REQ-059
double run(const Row& row, int reps) {
  const hl7core::Separators seps;
  float out[1024];
  std::size_t sink = 0;
  double best = 1e300;
  for (int k = -2; k < reps; ++k) {
    hl7core::NumberCount c;
    const std::uint64_t t0 = __rdtsc();
    for (const auto& [off, len] : row.fields) sink += hl7core::decode_floats(std::string_view(row.buf.data() + off, len), seps, out, 1024, c);
    const std::uint64_t t1 = __rdtsc();
    if (k >= 0) best = std::min(best, static_cast<double>(t1 - t0));
  }
  if (sink == 1) std::fputc(0, stderr);  // keep the results live
  return best / (static_cast<double>(row.fields.size()) * row.tokens);
}

std::vector<Row> rows() {
  std::vector<Row> v;
  struct Shape { const char* id; unsigned ni, nf; Sign sg; };
  const Shape tiny[] = {{"1", 1, 0, kMix}, {"-12", 2, 0, kNeg}, {"123", 3, 0, kMix}, {"1.5", 1, 1, kMix}, {"12.25", 2, 2, kMix},
                        {"-123456", 6, 0, kNeg}, {"123456.7", 6, 1, kMix}, {"7", 1, 0, kPlusMix}};
  std::uint64_t seed = 1;
  static std::vector<std::string> names;  // stable storage for ids
  names.reserve(64);
  for (const auto& s : tiny) {
    names.push_back(std::string("tiny/") + s.id);
    v.push_back(make(names.back().c_str(), 1, 8192, seed++, [&](Rng& r) { return gen(r, s.ni, s.nf, s.sg); }));
  }
  const Shape shortS[] = {{"i1", 1, 0, kMix}, {"i2", 2, 0, kMix}, {"f1", 1, 1, kMix}};
  for (const auto& s : shortS) {
    names.push_back(std::string("short4/") + s.id);
    v.push_back(make(names.back().c_str(), 4, 8192, seed++, [&](Rng& r) { return gen(r, s.ni, s.nf, s.sg); }));
  }
  struct Long { const char* id; unsigned ni, nf; Sign sg; unsigned first; };
  const Long lng[] = {{"d1", 1, 0, kNone, 1}, {"i3", 3, 0, kMix, 1}, {"f3", 2, 1, kMix, 1}, {"f7", 3, 4, kMix, 1},
                      {"f8big", 2, 6, kMix, 2}, {"i8big", 8, 0, kNone, 2}, {"f8small", 2, 6, kNone, 0}, {"i8small", 8, 0, kNone, 0},
                      {"wide9", 3, 6, kMix, 1}, {"wide10i", 10, 0, kNone, 1}};
  for (const auto& s : lng) {
    names.push_back(std::string("long/") + s.id);
    v.push_back(make(names.back().c_str(), 300, 100, seed++, [&](Rng& r) { std::string t = gen(r, s.ni, s.nf, s.sg, s.first ? s.first : 1);
      if (!s.first) t[1] = '0';  // 8 digits "10xxxxxx": mantissa <= 2^24
      return t; }));
  }
  names.push_back("long/wave");
  v.push_back(make(names.back().c_str(), 300, 100, seed++, [](Rng& r) {
    if (r.below(10000) == 0) return gen(r, 2, 6, kMix, 2);
    const unsigned ni = 1 + r.below(4);
    const unsigned nf = 1 + r.below(std::min(6u, 7 - ni));
    return gen(r, ni, nf, kMix);
  }));
  return v;
}

}  // namespace

int main(int argc, char** argv) {
  int reps = 200, cpu = -1;
  bool list = false;
  std::string filter;
  for (int i = 1; i < argc; ++i) {
    const std::string a = argv[i];
    if (a.rfind("--reps=", 0) == 0) reps = std::atoi(a.c_str() + 7);
    else if (a.rfind("--filter=", 0) == 0) filter = a.substr(9);
    else if (a.rfind("--cpu=", 0) == 0) cpu = std::atoi(a.c_str() + 6);
    else if (a == "--list") list = true;
    else { std::fprintf(stderr, "usage: %s [--reps=N] [--filter=S] [--cpu=N] [--list]\n", argv[0]); return 2; }
  }
  if (cpu >= 0) {
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(cpu, &set);
    if (sched_setaffinity(0, sizeof set, &set) != 0) std::perror("sched_setaffinity");
  }
  const std::vector<Row> all = rows();
  for (const Row& r : all) {
    if (!filter.empty() && r.id.find(filter) == std::string::npos) continue;
    if (list) { std::printf("%s\n", r.id.c_str()); continue; }
    check(r);
    std::printf("%-14s %4u %8.2f\n", r.id.c_str(), r.tokens, run(r, reps));
  }
  return 0;
}
