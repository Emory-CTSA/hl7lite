// Integer-engine micro-benchmark of hl7core::decode_ints<int16_t|uint16_t|int32_t|uint32_t> in its own program (no other kernels, so
// layout is not perturbed). Rows are named <kind>/<engine>/<shape>: tiny (one token per field, < 16 bytes), short4 (4 tokens joined
// by '~', < 16 bytes), mid (16..40 bytes), long (300 tokens per field). Output: id  tokens/field  min cycles/token (TSC reference
// cycles, minimum over reps). Usage: hl7core_ints_bench [--reps=N] [--filter=SUBSTR] [--cpu=N] [--list]
// Each row is checked token by token against detail::ref_int (values and counters) before timing; a mismatch aborts.
// Build: -DHL7CORE_BUILD_MICROBENCH=ON (target hl7core_ints_bench).
#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include <sched.h>
#include <x86intrin.h>

#include "hl7core/parse/dispatch/engines/registry.hpp"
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

enum Sign { kNone, kNeg, kMix, kPlusMix };
enum Eng { kI16, kU16, kI32, kU32 };   // u32 rows back with the engine (nm_u32, ISS-212)

// frugal: ISS-212
struct EngInfo {
  const char* name;
  bool is_signed;
  unsigned long long max;
};
const EngInfo kEng[4] = {{"i16", true, 32767}, {"u16", false, 65535}, {"i32", true, 2147483647ull}, {"u32", false, 4294967295ull}};

// Token of n digits (no leading zero except for n = 1) whose value fits the engine (n digits capped at the engine maximum, so a
// five-digit i16 token is 10000..32767); a sign per `sg` (kPlusMix: '+' on half of the unsigned tokens).
std::string gen(Rng& r, Eng e, unsigned n, Sign sg) {
  unsigned long long lo = 1, hi = 9;
  for (unsigned i = 1; i < n; ++i) lo *= 10, hi = hi * 10 + 9;
  if (n == 1) lo = 0;
  if (lo <= kEng[e].max) hi = std::min(hi, kEng[e].max);  // wider shapes than the engine holds stay unclamped (counted bad)
  const unsigned long long v = lo + (r.next() >> 1) % (hi - lo + 1);
  std::string s;
  if (sg == kNeg || (sg == kMix && r.below(2))) s += '-';
  else if (sg == kPlusMix && r.below(2)) s += '+';
  return s + std::to_string(v);
}

struct Row {
  std::string id;
  Eng eng = kI16;
  unsigned tokens = 0;  // per field
  std::vector<char> buf;
  std::vector<std::pair<std::size_t, std::size_t>> fields;  // offset, length
};

template <class G>
Row make(std::string id, Eng e, unsigned tokens, unsigned nfields, std::uint64_t seed, G&& g) {
  Row row;
  row.id = std::move(id);
  row.eng = e;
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

// frugal: REQ-059
template <class I>
void check_t(const Row& row) {
  const hl7core::Separators seps;
  I out[1024];
  for (const auto& [off, len] : row.fields) {
    const std::string_view fv(row.buf.data() + off, len);
    hl7core::IntCount c;
    const std::size_t n = hl7core::decode_ints<I>(fv, seps, out, 1024, c);
    std::vector<I> want;
    std::size_t bad = 0;
    for (std::size_t i = 0; i <= fv.size();) {
      std::size_t e = fv.find('~', i);
      if (e == std::string_view::npos) e = fv.size();
      const std::string_view tok = fv.substr(i, e - i);
      i = e + 1;
      if (tok.empty()) continue;
      const auto rr = hl7core::detail::ref_int<I>(tok);
      if (rr.ok()) want.push_back(rr.value);
      else ++bad;
    }
    bool ok = n == want.size() && c.parsed == want.size() && c.bad == bad;
    for (std::size_t i = 0; ok && i < n; ++i) ok = out[i] == want[i];
    if (!ok) {
      std::fprintf(stderr, "MISMATCH row %s field '%.*s'\n", row.id.c_str(), static_cast<int>(len), fv.data());
      std::abort();
    }
  }
}

// The timed call goes through an out-of-line function (as a caller in another translation unit does): inlining decode_ints into the
// timing loop lets the compiler keep the counters in registers and makes the rows depend on whether the kernels happen to be inlined.
template <class I>
__attribute__((noinline)) std::size_t decode_one(std::string_view f, const hl7core::Separators& seps, I* out, hl7core::IntCount& c) {
  return hl7core::decode_ints<I>(f, seps, out, 1024, c);
}

// frugal: REQ-059
template <class I>
double run_t(const Row& row, int reps) {
  const hl7core::Separators seps;
  I out[1024];
  std::size_t sink = 0;
  double best = 1e300;
  for (int k = -2; k < reps; ++k) {
    hl7core::IntCount c;
    const std::uint64_t t0 = __rdtsc();
    for (const auto& [off, len] : row.fields) sink += decode_one<I>(std::string_view(row.buf.data() + off, len), seps, out, c);
    const std::uint64_t t1 = __rdtsc();
    if (k >= 0) best = std::min(best, static_cast<double>(t1 - t0));
  }
  if (sink == 1) std::fputc(0, stderr);  // keep the results live
  return best / (static_cast<double>(row.fields.size()) * row.tokens);
}

void check(const Row& r) {
  switch (r.eng) {
    case kI16: check_t<std::int16_t>(r); break;
    case kU16: check_t<std::uint16_t>(r); break;
    case kI32: check_t<std::int32_t>(r); break;
    default: check_t<std::uint32_t>(r); break;
  }
}
double run(const Row& r, int reps) {
  switch (r.eng) {
    case kI16: return run_t<std::int16_t>(r, reps);
    case kU16: return run_t<std::uint16_t>(r, reps);
    case kI32: return run_t<std::int32_t>(r, reps);
    default: return run_t<std::uint32_t>(r, reps);
  }
}

// Row-id prefixes as literals: the parity matrix (tools/codegen/data/engine_parity.yaml) names them as bench evidence.
const char* const kTinyPrefix[4] = {"tiny/i16/", "tiny/u16/", "tiny/i32/", "tiny/u32/"};
const char* const kShortPrefix[4] = {"short4/i16/", "short4/u16/", "short4/i32/", "short4/u32/"};
const char* const kMidPrefix[4] = {"mid/i16/", "mid/u16/", "mid/i32/", "mid/u32/"};
const char* const kLongPrefix[4] = {"long/i16/", "long/u16/", "long/i32/", "long/u32/"};

std::vector<Row> rows() {
  std::vector<Row> v;
  std::uint64_t seed = 1;
  for (int ei = 0; ei < 4; ++ei) {
    const Eng e = static_cast<Eng>(ei);
    const bool sgd = kEng[e].is_signed;
    const Sign mixed = sgd ? kMix : kPlusMix;  // unsigned engines get '+' prefixes instead of '-'
    // tiny: one token, shapes of 1,2,3,4,5,6,8,9,10 digits, unsigned (u) and signed (s)
    for (const unsigned d : {1u, 2u, 3u, 4u, 5u, 6u, 8u, 9u, 10u})
      for (const bool s : {false, true})
        v.push_back(make(std::string(kTinyPrefix[ei]) + "t" + std::to_string(d) + (s ? "s" : "u"), e, 1, 8192, seed++,
                         [=](Rng& r) { return gen(r, e, d, s ? mixed : kNone); }));
    // short4: four tokens joined by '~', under 16 bytes
    for (const unsigned d : {1u, 2u, 3u})
      v.push_back(make(std::string(kShortPrefix[ei]) + "i" + std::to_string(d), e, 4, 8192, seed++,
                       [=](Rng& r) { return gen(r, e, d, kNone); }));
    v.push_back(make(std::string(kShortPrefix[ei]) + "var", e, 4, 8192, seed++, [=](Rng& r) { return gen(r, e, 1 + r.below(2), mixed); }));
    // mid: 16..40 bytes
    v.push_back(make(std::string(kMidPrefix[ei]) + "i3", e, 6, 4096, seed++, [=](Rng& r) { return gen(r, e, 3, kNone); }));
    v.push_back(make(std::string(kMidPrefix[ei]) + "var", e, 6, 4096, seed++, [=](Rng& r) { return gen(r, e, 1 + r.below(4), mixed); }));
    // long: 300 tokens per field. dN/pP = N digits, P% negative (signed engines); var = random 1..5 digits; run = the same in runs of ~24
    const char* const pct[] = {"p0", "p50", "p100"};
    const Sign pcs[] = {kNone, kMix, kNeg};
    for (unsigned d = 1; d <= 5; ++d)
      for (unsigned k = 0; k < (sgd ? 3u : 1u); ++k)
        v.push_back(make(std::string(kLongPrefix[ei]) + "d" + std::to_string(d) + "/" + pct[k], e, 300, 100, seed++,
                         [=](Rng& r) { return gen(r, e, d, pcs[k]); }));
    for (unsigned k = 0; k < (sgd ? 3u : 1u); ++k) {
      v.push_back(make(std::string(kLongPrefix[ei]) + "var/" + pct[k], e, 300, 100, seed++,
                       [=](Rng& r) { return gen(r, e, 1 + r.below(5), pcs[k]); }));
      v.push_back(make(std::string(kLongPrefix[ei]) + "run/" + pct[k], e, 300, 100, seed++,
                       [=, d = 1u](Rng& r, unsigned t) mutable {
                         if (t == 0 || r.below(24) == 0) d = 1 + r.below(5);
                         return gen(r, e, d, pcs[k]);
                       }));
    }
    // realistic waveform-like integers: small magnitudes (1..4 digits, mostly 2-3), 30% negative on signed engines
    v.push_back(make(std::string(kLongPrefix[ei]) + "real", e, 300, 100, seed++,
                     [=](Rng& r) { return gen(r, e, 1 + r.below(4), sgd && r.below(100) < 30 ? kNeg : kNone); }));
    // wide values of the 32-bit engines: 6..10 digits
    if (ei >= 2)
      v.push_back(make(std::string(kLongPrefix[ei]) + "wide", e, 300, 100, seed++, [=](Rng& r) { return gen(r, e, 6 + r.below(5), mixed); }));
  }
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
    std::printf("%-22s %4u %8.2f\n", r.id.c_str(), r.tokens, run(r, reps));
  }
  return 0;
}
