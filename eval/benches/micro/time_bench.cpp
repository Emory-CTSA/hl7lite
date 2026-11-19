// dt micro-benchmark of hl7core::decode_times (field-level decode with counters) against the same loop without counters, in its own
// program (no other kernels, so layout is not perturbed). Rows are <kind>/<shape>: kind `parse` = split on rep/comp and TimeParser::parse
// only (the pre-counter DtEngine::decode), `brief` = decode_times_brief (parsed/bad/first bad: what DtEngine::decode uses), `count` =
// decode_times (the same plus the TimeCount tallies); shapes: one token per field (t14, t14off,
// t14fo = fraction + offset, t8, t12, t4), 4 tokens joined by '~' (m14, mix = random precision, bad = a quarter malformed), and local-zone
// t14 (America/New_York). Output: id  tokens/field  min cycles/token (TSC reference cycles, minimum over reps).
// Usage: hl7core_time_bench [--reps=N] [--filter=SUBSTR] [--cpu=N] [--list]
// Each row is checked token by token against TimeParser::parse_reference (values and counts) before timing; a mismatch aborts.
// Build: -DHL7CORE_BUILD_MICROBENCH=ON (target hl7core_time_bench).
#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <string_view>
#include <vector>

#include <sched.h>
#include <x86intrin.h>

#include "hl7core/parse/parsers/message.hpp"
#include "hl7core/parse/sites/profile.hpp"
#include "hl7core/parse/parsers/time.hpp"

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

// A valid timestamp of `nd` date/time digits (4, 6, 8, 10, 12, 14), optional fraction (1..9 digits) and offset.
std::string gen(Rng& r, unsigned nd, bool frac, bool off) {
  char b[48];
  const unsigned y = 1990 + r.below(40), mo = 1 + r.below(12), d = 1 + r.below(28), h = r.below(24), mi = r.below(60), s = r.below(60);
  int n = std::snprintf(b, sizeof b, "%04u%02u%02u%02u%02u%02u", y, mo, d, h, mi, s);
  n = static_cast<int>(nd);
  std::string t(b, static_cast<std::size_t>(n));
  if (frac) {
    t += '.';
    for (unsigned i = 1 + r.below(9); i; --i) t += static_cast<char>('0' + r.below(10));
  }
  if (off) {
    static const char* const kOff[] = {"-0500", "-0400", "+0000", "+0100", "+0530", "-0800", "+0545"};
    t += kOff[r.below(7)];
  }
  return t;
}

struct Row {
  std::string id;
  unsigned tokens = 0;
  bool ny = false;
  std::vector<char> buf;
  std::vector<std::pair<std::size_t, std::size_t>> fields;
};

template <class G>
Row make(const char* id, unsigned tokens, unsigned nfields, bool ny, std::uint64_t seed, G&& g) {
  Row row;
  row.id = id;
  row.tokens = tokens;
  row.ny = ny;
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

std::vector<Row> rows() {
  std::vector<Row> v;
  static std::vector<std::string> names;
  names.reserve(64);
  std::uint64_t seed = 1;
  auto add = [&](const char* id, unsigned tokens, bool ny, auto&& g) {
    names.push_back(id);
    v.push_back(make(names.back().c_str(), tokens, tokens == 1 ? 8192u : 2048u, ny, seed++, g));
  };
  const unsigned kS[6] = {4, 6, 8, 10, 12, 14};
  add("t14", 1, false, [](Rng& r) { return gen(r, 14, false, false); });
  add("t14off", 1, false, [](Rng& r) { return gen(r, 14, false, true); });
  add("t14fo", 1, false, [](Rng& r) { return gen(r, 14, true, true); });
  add("t12", 1, false, [](Rng& r) { return gen(r, 12, false, false); });
  add("t8", 1, false, [](Rng& r) { return gen(r, 8, false, false); });
  add("t4", 1, false, [](Rng& r) { return gen(r, 4, false, false); });
  add("t14ny", 1, true, [](Rng& r) { return gen(r, 14, false, false); });
  add("m14", 4, false, [](Rng& r) { return gen(r, 14, false, r.below(2)); });
  add("mix", 4, false, [&](Rng& r) { return gen(r, kS[r.below(6)], r.below(4) == 0, r.below(3) == 0); });
  add("bad", 4, false, [&](Rng& r) {
    std::string s = gen(r, 14, false, false);
    if (r.below(4) == 0) s[r.below(14)] = 'x';
    return s;
  });
  return v;
}

// frugal: REQ-059
void check(const Row& row, const hl7core::TimeParser& tp) {
  const hl7core::Separators seps;
  std::int64_t out[64];
  for (const auto& [off, len] : row.fields) {
    const std::string_view fv(row.buf.data() + off, len);
    hl7core::TimeCount c;
    const std::size_t n = hl7core::decode_times(tp, fv, seps, out, 64, c);
    std::vector<std::int64_t> want;
    std::size_t bad = 0;
    for (std::size_t i = 0; i <= fv.size();) {
      std::size_t e = fv.find('~', i);
      if (e == std::string_view::npos) e = fv.size();
      const std::string_view tok = fv.substr(i, e - i);
      i = e + 1;
      if (tok.empty()) continue;
      const hl7core::TimeValue t = tp.parse_reference(tok);
      if (t.ok()) want.push_back(t.utc_ns);
      else ++bad;
    }
    std::size_t shapes = 0;
    for (std::size_t k : c.digits) shapes += k;
    bool ok = n == want.size() && c.parsed == want.size() && c.bad == bad && shapes == c.parsed;
    for (std::size_t i = 0; ok && i < n; ++i) ok = out[i] == want[i];
    if (!ok) {
      std::fprintf(stderr, "MISMATCH row %s field '%.*s'\n", row.id.c_str(), static_cast<int>(len), fv.data());
      std::abort();
    }
  }
}

// The timed calls go through out-of-line functions (as a caller in another translation unit does).
__attribute__((noinline)) std::size_t parse_one(const hl7core::TimeParser& tp, std::string_view field, const hl7core::Separators& seps,
                                                std::int64_t* out, std::size_t cap, std::size_t& bad) {
  std::size_t parsed = 0;  // the pre-counter DtEngine::decode loop
  const std::size_t n = field.size();
  std::size_t i = 0;
  while (i < n) {
    if (field[i] == seps.rep || field[i] == seps.comp) {
      ++i;
      continue;
    }
    std::size_t e = i + 1;
    while (e < n && field[e] != seps.rep && field[e] != seps.comp) ++e;
    const hl7core::TimeValue v = tp.parse(field.substr(i, e - i));
    if (v.ok()) {
      if (parsed < cap) out[parsed] = v.utc_ns;
      ++parsed;
    } else {
      ++bad;
    }
    i = e;
  }
  return parsed;
}
__attribute__((noinline)) std::size_t brief_one(const hl7core::TimeParser& tp, std::string_view field, const hl7core::Separators& seps,
                                                std::int64_t* out, std::size_t cap, hl7core::TimeBrief& c) {
  return hl7core::decode_times_brief(tp, field, seps, out, cap, c);
}
__attribute__((noinline)) std::size_t count_one(const hl7core::TimeParser& tp, std::string_view field, const hl7core::Separators& seps,
                                                std::int64_t* out, std::size_t cap, hl7core::TimeCount& c) {
  return hl7core::decode_times(tp, field, seps, out, cap, c);
}

// frugal: REQ-059
double run(const Row& row, const hl7core::TimeParser& tp, char kind, int reps) {
  const hl7core::Separators seps;
  std::int64_t out[64];
  std::size_t sink = 0;
  double best = 1e300;
  for (int k = -2; k < reps; ++k) {
    hl7core::TimeCount c;
    hl7core::TimeBrief br;
    std::size_t bad = 0;
    const std::uint64_t t0 = __rdtsc();
    for (const auto& [off, len] : row.fields) {
      const std::string_view fv(row.buf.data() + off, len);
      if (kind == 'c') sink += count_one(tp, fv, seps, out, 64, c);
      else if (kind == 'b') sink += brief_one(tp, fv, seps, out, 64, br);
      else sink += parse_one(tp, fv, seps, out, 64, bad);
    }
    const std::uint64_t t1 = __rdtsc();
    sink += bad + c.bad + br.bad;
    if (k >= 0) best = std::min(best, static_cast<double>(t1 - t0));
  }
  if (sink == 1) std::fputc(0, stderr);  // keep the results live
  return best / (static_cast<double>(row.fields.size()) * row.tokens);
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
  const hl7core::LoadResult utc = hl7core::load_profile(R"({"profile_format":1,"name":"t"})");
  const hl7core::LoadResult ny = hl7core::load_profile(R"({"profile_format":1,"name":"t","tz":{"zone":"America/New_York"}})");
  if (!utc.ok() || !ny.ok()) { std::fprintf(stderr, "profile load failed\n"); return 2; }
  const hl7core::TimeParser tp_utc(*utc.profile), tp_ny(*ny.profile);
  const std::vector<Row> all = rows();
  for (const Row& r : all) {
    const hl7core::TimeParser& tp = r.ny ? tp_ny : tp_utc;
    for (const char* kind : {"parse", "brief", "count"}) {
      const std::string id = std::string(kind) + "/" + r.id;
      if (!filter.empty() && id.find(filter) == std::string::npos) continue;
      if (list) { std::printf("%s\n", id.c_str()); continue; }
      check(r, tp);
      std::printf("%-14s %4u %8.2f\n", id.c_str(), r.tokens, run(r, tp, kind[0], reps));
    }
  }
  return 0;
}
