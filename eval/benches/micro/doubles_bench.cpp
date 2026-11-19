// Double vs float32 engine on the same data (ISS-072, REQ-043/REQ-059): decode_numbers_f64 next to decode_floats(float*) on
// decimal-heavy and integer long fields (300 tokens per field, '~' separated). Rows print: id  tokens/field  f64 cycles/token
// f32 cycles/token  f64/f32 ratio  f64 callback-sink cycles/token (for_each_number_f64; TSC reference cycles, minimum over reps). Every field is checked against std::from_chars<double>
// (f64) and <float> (f32) before timing; a mismatch aborts. Tokens have at most 7 digits so both engines convert them all.
// Usage: hl7core_doubles_bench [--reps=N] [--filter=SUBSTR] [--cpu=N] [--list]
// Build: -DHL7CORE_BUILD_MICROBENCH=ON (target hl7core_doubles_bench).
#include <algorithm>
#include <charconv>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include <sched.h>
#include <x86intrin.h>

#include "hl7core/parse/parsers/text.hpp"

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

enum Sign { kNone, kNeg, kMix, kPm, kPlus };  // kPm: every token carries '+' or '-' (fixed-width signed fields); kPlus: every token starts with '+'

std::string gen(Rng& r, unsigned ni, unsigned nf, Sign sg) {
  std::string s;
  if (sg == kNeg || (sg == kMix && r.below(2)) || (sg == kPm && r.below(2))) s += '-';
  else if (sg == kPm || sg == kPlus) s += '+';
  for (unsigned i = 0; i < ni + nf; ++i) {
    if (i == ni) s += '.';
    s += static_cast<char>('0' + (i == 0 ? 1 + r.below(9) : r.below(10)));
  }
  return s;
}

struct Row {
  std::string id;
  unsigned tokens = 0;
  std::vector<char> buf;
  std::vector<std::pair<std::size_t, std::size_t>> fields;
};

template <class G>
Row make(std::string id, unsigned tokens, unsigned nfields, std::uint64_t seed, G&& g) {
  Row row;
  row.id = std::move(id);
  row.tokens = tokens;
  Rng r(seed);
  for (unsigned f = 0; f < nfields; ++f) {
    const std::size_t off = row.buf.size();
    for (unsigned t = 0; t < tokens; ++t) {
      if (t) row.buf.push_back('~');
      std::string s;
      if constexpr (std::is_invocable_v<G&, Rng&, unsigned>) s = g(r, t);
      else s = g(r);
      row.buf.insert(row.buf.end(), s.begin(), s.end());
    }
    row.fields.emplace_back(off, row.buf.size() - off);
  }
  return row;
}

struct Cb {};  // f64 through the callback sink (for_each_number_f64) instead of the array sink

// Timed calls go through out-of-line functions (see ints_bench.cpp).
__attribute__((noinline)) std::size_t decode_one(std::string_view f, const hl7core::Separators& seps, double* out, hl7core::NumberCounts& c) {
  return hl7core::decode_numbers_f64(f, seps, out, 1024, c);
}
__attribute__((noinline)) std::size_t decode_one(std::string_view f, const hl7core::Separators& seps, float* out, hl7core::NumberCounts& c) {
  return hl7core::decode_floats(f, seps, out, 1024, c);
}
__attribute__((noinline)) std::size_t decode_cb(std::string_view f, const hl7core::Separators& seps, double* out, hl7core::NumberCounts& c) {
  std::size_t n = 0;
  c = hl7core::for_each_number_f64(f, seps, [&](double v) { out[n++ & 1023] = v; });
  return n;
}

// frugal: REQ-059
template <class T>
void check_t(const Row& row) {
  using V = std::conditional_t<std::is_same_v<T, Cb>, double, T>;
  const hl7core::Separators seps;
  V out[1024];
  for (const auto& [off, len] : row.fields) {
    const std::string_view fv(row.buf.data() + off, len);
    hl7core::NumberCounts c;
    std::size_t n;
    if constexpr (std::is_same_v<T, Cb>) n = decode_cb(fv, seps, out, c);
    else if constexpr (std::is_same_v<T, double>) n = hl7core::decode_numbers_f64(fv, seps, out, 1024, c);
    else n = hl7core::decode_floats(fv, seps, out, 1024, c);
    std::size_t k = 0;
    bool ok = c.bad == 0;
    for (std::size_t i = 0; i <= fv.size() && ok;) {
      std::size_t e = fv.find('~', i);
      if (e == std::string_view::npos) e = fv.size();
      const std::string_view tok = fv.substr(i, e - i);
      i = e + 1;
      if (tok.empty()) continue;
      V want{};
      std::from_chars(tok.data() + (tok[0] == '+'), tok.data() + tok.size(), want);
      ok = k < n && std::memcmp(&out[k], &want, sizeof(V)) == 0;
      ++k;
    }
    if (!ok || k != n) {
      std::fprintf(stderr, "MISMATCH row %s field '%.*s'\n", row.id.c_str(), static_cast<int>(len), fv.data());
      std::abort();
    }
  }
}

// frugal: REQ-059
template <class T>
double run_t(const Row& row, int reps) {
  using V = std::conditional_t<std::is_same_v<T, Cb>, double, T>;
  const hl7core::Separators seps;
  V out[1024];
  std::size_t sink = 0;
  double best = 1e300;
  for (int k = -2; k < reps; ++k) {
    hl7core::NumberCounts c;
    const std::uint64_t t0 = __rdtsc();
    for (const auto& [off, len] : row.fields) {
      const std::string_view fv(row.buf.data() + off, len);
      if constexpr (std::is_same_v<T, Cb>) sink += decode_cb(fv, seps, out, c);
      else sink += decode_one(fv, seps, out, c);
    }
    const std::uint64_t t1 = __rdtsc();
    if (k >= 0) best = std::min(best, static_cast<double>(t1 - t0));
  }
  if (sink == 1) std::fputc(0, stderr);
  return best / (static_cast<double>(row.fields.size()) * row.tokens);
}

std::vector<Row> rows() {
  std::vector<Row> v;
  std::uint64_t seed = 1;
  const char* const pct[] = {"p0", "p50", "p100"};
  const Sign pcs[] = {kNone, kMix, kNeg};
  struct Shape { unsigned ni, nf; };
  for (const Shape s : {Shape{1, 1}, Shape{2, 2}, Shape{3, 3}, Shape{4, 3}, Shape{1, 6}})  // fixed-shape decimals (K > 0 locks in f32)
    for (unsigned k = 0; k < 3; ++k)
      v.push_back(make("fix/i" + std::to_string(s.ni) + "f" + std::to_string(s.nf) + "/" + pct[k], 300, 100, seed++,
                       [=](Rng& r) { return gen(r, s.ni, s.nf, pcs[k]); }));
  for (unsigned ni = 1; ni <= 4; ++ni)  // integers (K = 0 locks in both)
    v.push_back(make("int/i" + std::to_string(ni) + "/p0", 300, 100, seed++, [=](Rng& r) { return gen(r, ni, 0, kNone); }));
  for (const Shape s : {Shape{2, 0}, Shape{3, 0}, Shape{1, 2}, Shape{2, 3}})  // +/- on every token: the per-token sign mode
    v.push_back(make("pm/i" + std::to_string(s.ni) + "f" + std::to_string(s.nf), 300, 100, seed++, [=](Rng& r) { return gen(r, s.ni, s.nf, kPm); }));
  v.push_back(make("fix/i2f2/pp", 300, 100, seed++, [](Rng& r) { return gen(r, 2, 2, kPlus); }));  // constant '+' on every token
  for (const Shape s : {Shape{2, 2}, Shape{1, 1}})  // short fields (24 tokens: a few lock groups, then the tail)
    v.push_back(make("mid/i" + std::to_string(s.ni) + "f" + std::to_string(s.nf), 24, 1000, seed++, [=](Rng& r) { return gen(r, s.ni, s.nf, kNone); }));
  // shape changes mid-field: runs of 40 tokens of i2f2, i1f1, a negative i3f3 and integers, in turn
  v.push_back(make("chg/dec", 320, 100, seed++, [](Rng& r, unsigned t) {
    switch ((t / 40) % 4) {
      case 0: return gen(r, 2, 2, kNone);
      case 1: return gen(r, 1, 1, kNone);
      case 2: return gen(r, 3, 3, kNeg);
      default: return gen(r, 3, 0, kNone);
    }
  }));
  for (unsigned k = 0; k < 3; ++k)  // variable-length decimals
    v.push_back(make(std::string("var/") + pct[k], 300, 100, seed++, [=](Rng& r) {
      const unsigned ni = 1 + r.below(4);
      return gen(r, ni, 1 + r.below(std::min(6u, 7 - ni)), pcs[k]);
    }));
  // waveform-like: runs of one shape (80%), else random shapes; 8% integers; 28% negative
  v.push_back(make("wave/real", 300, 100, seed++, [s = std::pair<unsigned, unsigned>{1, 1}, left = 0u, rnd = false](Rng& r, unsigned t) mutable {
    if (t == 0) left = 0;
    if (!left) {
      left = 1 + r.below(127);
      rnd = r.below(5) == 0;
      const unsigned ni = 1 + r.below(4);
      s = {ni, 1 + r.below(std::min(6u, 7 - ni))};
    }
    --left;
    unsigned ni = s.first, nf = s.second;
    if (rnd) {
      ni = 1 + r.below(4);
      nf = 1 + r.below(std::min(6u, 7 - ni));
    }
    if (r.below(100) < 8) nf = 0;
    return gen(r, ni, nf, r.below(100) < 28 ? kNeg : kNone);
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
    check_t<double>(r);
    check_t<float>(r);
    check_t<Cb>(r);
    const double d = run_t<double>(r, reps), f = run_t<float>(r, reps), cb = run_t<Cb>(r, reps);
    std::printf("%-14s %4u %8.2f %8.2f %6.2f %8.2f\n", r.id.c_str(), r.tokens, d, f, d / f, cb);
  }
  return 0;
}
