// Micro-benchmarks for the hl7core text layer (plan dynamic-dazzling-rivest, S1): ns/token and TSC cycles/token of
//   number  for_each_number_f64 on OBX.5-style text, per regime (token shape x separator)
//   split   for_each_split (memchr) on short component strings
//   record  RecordSplitter::next over a mapped multi-message buffer (LF and CRLF)
//   time    TimeParser::parse on valid timestamps
// Each pass runs over a >= warm-MB buffer (L3-resident after the first pass) and a cold-MB buffer (larger than L3);
// the figure is the median of >= 9 timed passes after one untimed pass. Inputs come from a fixed-seed RNG.
// Cycles are TSC reference cycles (constant rate), not core cycles: under turbo they differ; ns/token is the
// primary figure. To add a variant, append a {name, function} entry to the kXxxVariants list of that benchmark.
// Build: -DHL7CORE_BUILD_MICROBENCH=ON (target hl7core_simd_bench). Usage: hl7core_simd_bench [--filter=SUBSTR]
//   [--warm-mb=N] [--cold-mb=N] [--reps=N] [--no-cold] (a trailing $ anchors the filter at the row end). Row: eval/benches/regime/variant, tokens/pass, warm ns cyc MB/s, cold.
#include <algorithm>
#include <bit>
#include <cmath>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <functional>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <sched.h>
#include <unistd.h>

#if defined(__x86_64__) || defined(__i386__)
#include <x86intrin.h>
#define HAVE_TSC 1
#else
#define HAVE_TSC 0
#endif

#include "hl7core/parse/framing/framing.hpp"
#include "hl7core/io/mapped_file.hpp"
#include "hl7core/parse/dispatch/engines/registry.hpp"
#include "hl7core/parse/sites/profile.hpp"
#include "hl7core/parse/parsers/text.hpp"
#include "hl7core/parse/parsers/time.hpp"
#include "../../tests/core/text_helpers.hpp"  // unescape() left the product API (R13)

using namespace hl7core;
using std::size_t;
using std::string;
using std::string_view;

namespace {

// ── infrastructure ───────────────────────────────────────────────────────────────────────────────────────────────
struct Rng {  // splitmix64: deterministic, fast
  std::uint64_t s;
  explicit Rng(std::uint64_t seed) : s(seed) {}
  std::uint64_t next() {
    std::uint64_t z = (s += 0x9E3779B97F4A7C15ull);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBull;
    return z ^ (z >> 31);
  }
  unsigned below(unsigned n) { return static_cast<unsigned>((next() >> 33) % n); }
  unsigned range(unsigned lo, unsigned hi) { return lo + below(hi - lo + 1); }
};

struct Options {
  string filter;
  size_t warm_mb = 4, cold_mb = 64;
  int reps = 0;  // 0: 11 warm, 9 cold
  bool cold = true;
  int cpu = -1;  // --cpu=N: pin the process to that logical CPU (sched_setaffinity)
};
Options g_opt;

volatile double g_sink_d;
volatile std::uint64_t g_sink_u;

inline std::uint64_t tsc() {
#if HAVE_TSC
  return __rdtsc();
#else
  return 0;
#endif
}

struct Timing {
  double ns = 0, cyc = 0;  // median pass
};

// One untimed pass, then reps timed passes; returns the median (by ns) pass.
Timing measure(const std::function<void()>& pass, int reps) {
  pass();
  std::vector<Timing> t(static_cast<size_t>(reps));
  for (auto& x : t) {
    const auto a = std::chrono::steady_clock::now();
    const std::uint64_t c0 = tsc();
    pass();
    const std::uint64_t c1 = tsc();
    const auto b = std::chrono::steady_clock::now();
    x.ns = std::chrono::duration<double, std::nano>(b - a).count();
    x.cyc = static_cast<double>(c1 - c0);
  }
  std::sort(t.begin(), t.end(), [](const Timing& l, const Timing& r) { return l.ns < r.ns; });
  return t[t.size() / 2];
}

double tsc_mhz() {
#if HAVE_TSC
  const auto a = std::chrono::steady_clock::now();
  const std::uint64_t c0 = tsc();
  while (std::chrono::steady_clock::now() - a < std::chrono::milliseconds(100)) {}
  const std::uint64_t c1 = tsc();
  const auto b = std::chrono::steady_clock::now();
  return static_cast<double>(c1 - c0) / std::chrono::duration<double, std::micro>(b - a).count();
#else
  return 0;
#endif
}

// Per-regime input: one contiguous buffer, a list of (offset, length) units, and the bytes it covers.
struct Unit {
  std::uint32_t off, len;
};
struct Data {
  string buf;
  std::vector<Unit> units;
  string_view view(const Unit& u) const { return string_view(buf.data() + u.off, u.len); }
};

// --filter=S: rows whose id contains S; a trailing '$' anchors S at the end of the id (e.g. "/w32$").
bool selected(const string& id) {
  const string& f = g_opt.filter;
  if (f.empty()) return true;
  if (f.back() == '$') {
    const size_t n = f.size() - 1;
    return id.size() >= n && id.compare(id.size() - n, n, f, 0, n) == 0;
  }
  return id.find(f) != string::npos;
}

// Prints one row. `tokens` and `bytes` are per pass for the warm and cold buffer.
void row(const string& id, const Timing& w, double w_tok, double w_bytes, const Timing* c, double c_tok) {
  char line[256];
  int n = std::snprintf(line, sizeof line, "%-44s tok=%-8.0f warm %7.2f ns %7.2f cyc %7.0f MB/s", id.c_str(), w_tok,
                        w.ns / w_tok, w.cyc / w_tok, w_bytes / w.ns * 1e3);
  if (c) std::snprintf(line + n, sizeof line - static_cast<size_t>(n), "  cold %7.2f ns %7.2f cyc", c->ns / c_tok, c->cyc / c_tok);
  std::puts(line);
  std::fflush(stdout);
}

// Runs `pass(data)` for the warm and cold data sets of one (regime, variant) and prints the row.
// `make(bytes)` builds the data set; `count(data)` returns the tokens per pass.
template <class Make, class Pass, class Count>
void run_row(const string& id, Make&& make, Pass&& pass, Count&& count, Data* warm_cache, Data* cold_cache) {
  if (!selected(id)) return;
  Data& w = *warm_cache;
  if (w.units.empty()) w = make(g_opt.warm_mb << 20);
  const int wr = g_opt.reps ? g_opt.reps : 11, cr = g_opt.reps ? g_opt.reps : 9;
  const Timing tw = measure([&] { pass(w); }, wr);
  if (!g_opt.cold) {
    row(id, tw, count(w), static_cast<double>(w.buf.size()), nullptr, 0);
    return;
  }
  Data& c = *cold_cache;
  if (c.units.empty()) c = make(g_opt.cold_mb << 20);
  const Timing tc = measure([&] { pass(c); }, cr);
  row(id, tw, count(w), static_cast<double>(w.buf.size()), &tc, count(c));
}

// ── number: for_each_number_f64 ──────────────────────────────────────────────────────────────────────────────────
using NumFn = size_t (*)(string_view, const Separators&, double&);
struct NumVariant {
  const char* name;
  NumFn fn;
};
// One explicit window variant through the callback (the for_each_number_f64 path).
template <detail::NumWin W>
size_t walk_sum(string_view s, const Separators& sp, double& sum) {
  double acc = 0;
  auto f = [&](double v) { acc += v; };
  detail::CallSink<decltype(f)> sink{f};
  const NumberCounts c = detail::number_walk_as<W>(s, sp, sink);
  sum += acc;
  return c.parsed + c.bad;
}
// The same variant through the bulk array sink (the decode_numbers_f64 path), then a sum over the array.
template <detail::NumWin W>
size_t bulk_sum(string_view s, const Separators& sp, double& sum) {
  static std::vector<double> buf;
  if (buf.size() < s.size() / 2 + 1) buf.resize(s.size() / 2 + 1);
  detail::ArraySink sink{buf.data(), buf.size()};
  const NumberCounts c = detail::number_walk_as<W>(s, sp, sink);
  double a[4] = {0, 0, 0, 0};  // 4 accumulators: an array consumer is not bound by one add chain
  size_t i = 0;
  for (; i + 4 <= sink.n; i += 4)
    for (int j = 0; j < 4; ++j) a[j] += buf[i + static_cast<size_t>(j)];
  for (; i < sink.n; ++i) a[0] += buf[i];
  sum += (a[0] + a[1]) + (a[2] + a[3]);
  return c.parsed + c.bad;
}

// Extension point: add the SIMD variants here (each must return parsed + bad and add every double to sum).
// w16 = the 16-byte SSE2 window (the pre-S2 path), w32 = 32-byte AVX2 window with shape dispatch (equal-length
// stride, batched mask walk, per token; S2); bulk_* = the same through decode_numbers_f64's array sink. Dropped S2
// variants and their numbers: docs/DESIGN.md (DES-024 notes).
const NumVariant kNumberVariants[] = {
    {"w16", walk_sum<detail::NumWin::w16>},
    {"bulk_w16", bulk_sum<detail::NumWin::w16>},
    {"w32", walk_sum<detail::NumWin::w32>},
    {"bulk_w32", bulk_sum<detail::NumWin::w32>},
#ifndef SIMD_BENCH_S2  // -DSIMD_BENCH_S2: the same source against the S2 text.hpp (before/after comparisons)
    {"lock4", walk_sum<detail::NumWin::lock4>},
    {"lock8", walk_sum<detail::NumWin::lock8>},
    {"bulk_lock4", bulk_sum<detail::NumWin::lock4>},
    {"bulk_lock8", bulk_sum<detail::NumWin::lock8>},
#endif
    {"current", [](string_view s, const Separators& sp, double& sum) -> size_t {
       double acc = 0;
       const NumberCounts c = for_each_number_f64(s, sp, [&](double v) { acc += v; });
       sum += acc;
       return c.parsed + c.bad;
     }},
    {"split_ref", [](string_view s, const Separators& sp, double& sum) -> size_t {
       double acc = 0;
       const NumberCounts c = detail::for_each_number_split(s, sp, [&](double v) { acc += v; });
       sum += acc;
       return c.parsed + c.bad;
     }},
};

void add_digits(Rng& r, unsigned n, string& out, bool lead_nonzero) {
  for (unsigned i = 0; i < n; ++i) out.push_back(static_cast<char>('0' + (i == 0 && lead_nonzero ? 1 + r.below(9) : r.below(10))));
}

struct NumRegime {
  string name;
  bool short_fields;                       // fields under 16 bytes (no window)
  std::function<void(Rng&, string&)> tok;  // appends one token
  std::function<void(Rng&, string&, char)> field = nullptr;  // when set: appends one whole field (sep given)
};

std::vector<NumRegime> number_regimes() {
  std::vector<NumRegime> v;
  for (unsigned L = 1; L <= 8; ++L)
    v.push_back({"int_L" + std::to_string(L), false, [L](Rng& r, string& o) { add_digits(r, L, o, L > 1); }});
  v.push_back({"int_mixed1-5", false, [](Rng& r, string& o) { add_digits(r, r.range(1, 5), o, true); }});
  v.push_back({"int_signed1-5", false, [](Rng& r, string& o) {
                 if (r.below(2)) o.push_back('-');
                 add_digits(r, r.range(1, 5), o, true);
               }});
  v.push_back({"int_neg_L4", false, [](Rng& r, string& o) {  // uniform signed: '-' + 3 digits (4 bytes)
                 o.push_back('-');
                 add_digits(r, 3, o, true);
               }});
  v.push_back({"int_shape_chg", false, [k = 0u](Rng& r, string& o) mutable {  // L2 and L6 runs of 24 tokens
                 add_digits(r, (k++ / 24) % 2 ? 6 : 2, o, true);
               }});
  // blocks of 8..64 tokens of one shape, cycling int L2, decimal d.dd, signed -ddd, int L6
  v.push_back({"mixed_shapes", false, [left = 0u, shape = 0u](Rng& r, string& o) mutable {
                 if (!left) {
                   left = r.range(8, 64);
                   shape = (shape + 1) % 4;
                 }
                 --left;
                 switch (shape) {
                   case 0: add_digits(r, 2, o, true); break;
                   case 1: add_digits(r, 1, o, true); o.push_back('.'); add_digits(r, 2, o, false); break;
                   case 2: o.push_back('-'); add_digits(r, 3, o, true); break;
                   default: add_digits(r, 6, o, true); break;
                 }
               }});
  v.push_back({"dec_fixed2", false, [](Rng& r, string& o) {
                 add_digits(r, r.range(1, 4), o, true);
                 o.push_back('.');
                 add_digits(r, 2, o, false);
               }});
  v.push_back({"dec_varfrac", false, [](Rng& r, string& o) {
                 if (r.below(4) == 0) o.push_back('-');
                 add_digits(r, r.range(1, 3), o, true);
                 o.push_back('.');
                 add_digits(r, r.range(1, 4), o, false);
               }});
  // real waveform fields hold integer tokens among the decimals (63% of NA fields in the owner's data): d.ddd tokens, signed, with P% integer tokens of 1-3 digits;
  // dec_embed_zero10: the integer tokens are all "0"
  for (const unsigned P : {2u, 10u, 40u})
    v.push_back({"dec_embed_int" + std::to_string(P), false, [P](Rng& r, string& o) {
                   if (r.below(4) == 0) o.push_back('-');
                   if (r.below(100) < P) {
                     add_digits(r, r.range(1, 3), o, true);
                   } else {
                     add_digits(r, 1, o, true);
                     o.push_back('.');
                     add_digits(r, 3, o, false);
                   }
                 }});
  v.push_back({"dec_embed_zero10", false, [](Rng& r, string& o) {
                 if (r.below(100) < 10) {
                   o.push_back('0');
                 } else {
                   if (r.below(4) == 0) o.push_back('-');
                   add_digits(r, 1, o, true);
                   o.push_back('.');
                   add_digits(r, 3, o, false);
                 }
               }});
  v.push_back({"dec_sig3-12", false, [](Rng& r, string& o) {
                 if (r.below(4) == 0) o.push_back('-');
                 const unsigned sig = r.range(3, 12), dot = r.range(1, sig - 1);
                 add_digits(r, dot, o, true);
                 o.push_back('.');
                 add_digits(r, sig - dot, o, false);
               }});
  v.push_back({"short_fields", true, [](Rng& r, string& o) { add_digits(r, r.range(1, 3), o, true); }});
  // S2b: fields of 4-8 equal tokens only (a lock barely amortizes its sniff), L3 and L6
  for (const unsigned L : {3u, 6u})
    v.push_back({"int_L" + std::to_string(L) + "_f4-8", false, nullptr, [L](Rng& r, string& o, char sep) {
                   for (unsigned i = 0, n = r.range(4, 8); i < n; ++i) {
                     if (i) o.push_back(sep);
                     add_digits(r, L, o, true);
                   }
                 }});
  // S2b: unsigned blocks of 8-64 tokens of one random length L1-L8 (a re-sniff at every block)
  v.push_back({"int_chg8-64", false, [left = 0u, L = 1u](Rng& r, string& o) mutable {
                 if (!left) {
                   left = r.range(8, 64);
                   L = r.range(1, 8);
                 }
                 --left;
                 add_digits(r, L, o, L > 1);
               }});
  // Field-size sweep: every field has exactly N tokens of L digits (field = N*(L+1)-1 bytes), so cost per field can be
  // read against N (fixed cost per field = intercept, per-token cost = slope) for each path and L.
  for (const unsigned L : {1u, 3u, 6u})
    for (const unsigned N : {1u, 2u, 3u, 4u, 5u, 6u, 8u, 12u, 16u, 32u})
      v.push_back({"fld_L" + std::to_string(L) + "_n" + std::to_string(N), N * (L + 1) - 1 < 16, nullptr,
                   [L, N](Rng& r, string& o, char sep) {
                     for (unsigned i = 0; i < N; ++i) {
                       if (i) o.push_back(sep);
                       add_digits(r, L, o, true);
                     }
                   }});
  // S2b: L4 runs (64-512 tokens) with one junk token ("12a4") in the middle of each field
  v.push_back({"int_L4_bad1", false, nullptr, [](Rng& r, string& o, char sep) {
                 const unsigned n = r.range(64, 512);
                 for (unsigned i = 0; i < n; ++i) {
                   if (i) o.push_back(sep);
                   if (i == n / 2) o += "12a4";
                   else add_digits(r, 4, o, true);
                 }
               }});
  return v;
}

Data make_number_data(const NumRegime& rg, char sep, size_t bytes) {
  Rng r(0x5EED0001u ^ (static_cast<std::uint64_t>(sep) << 8) ^ std::hash<string>()(rg.name));
  Data d;
  d.buf.reserve(bytes + 8192);
  while (d.buf.size() < bytes) {
    const size_t off = d.buf.size();
    if (rg.field) {
      rg.field(r, d.buf, sep);
    } else if (rg.short_fields) {
      // 1-3 tokens of 1-3 digits: at most 3*3 + 2 = 11 bytes
      const unsigned n = r.range(1, 3);
      for (unsigned i = 0; i < n; ++i) {
        if (i) d.buf.push_back(sep);
        rg.tok(r, d.buf);
      }
    } else {
      const unsigned n = r.range(64, 512);  // a waveform-style OBX.5 run
      for (unsigned i = 0; i < n; ++i) {
        if (i) d.buf.push_back(sep);
        rg.tok(r, d.buf);
      }
    }
    d.units.push_back({static_cast<std::uint32_t>(off), static_cast<std::uint32_t>(d.buf.size() - off)});
    d.buf.push_back('|');  // the byte after a field exists, as in a message
  }
  d.buf.append(64, ' ');
  return d;
}

void bench_number() {
  const Separators base;
  for (const NumRegime& rg : number_regimes()) {
    for (const char sep : {'~', '^'}) {
      Separators sp = base;
      Data warm, cold;
      std::uint64_t ntok_w = 0, ntok_c = 0;
      for (const NumVariant& nv : kNumberVariants) {
        const string id = "number/" + rg.name + (sep == '~' ? "~" : "^") + "/" + nv.name;
        auto pass = [&](const Data& d) {
          double sum = 0;
          size_t n = 0;
          for (const Unit& u : d.units) n += nv.fn(d.view(u), sp, sum);
          g_sink_d = sum;
          g_sink_u = n;
        };
        auto count = [&](const Data& d) -> double {
          std::uint64_t& slot = &d == &warm ? ntok_w : ntok_c;
          if (!slot) {
            double s = 0;
            for (const Unit& u : d.units) slot += nv.fn(d.view(u), sp, s);
          }
          return static_cast<double>(slot);
        };
        run_row(id, [&](size_t b) { return make_number_data(rg, sep, b); }, pass, count, &warm, &cold);
      }
    }
  }
}

// ── split: for_each_split on short component strings ───────────────────────────────────────────────────────────
using SplitFn = size_t (*)(string_view, char, std::uint64_t&);
struct SplitVariant {
  const char* name;
  SplitFn fn;  // returns the piece count, adds a checksum of the pieces
};
// for_each_split: split_memchr is the previous form (one memchr per piece), current is the shipped one (S5-F: separator masks).
const SplitVariant kSplitVariants[] = {
    {"memchr", [](string_view s, char sep, std::uint64_t& acc) -> size_t {
       size_t n = 0;
       detail::split_memchr(s, sep, [&](string_view p) {
         ++n;
         acc += p.size() + (p.empty() ? 0u : static_cast<unsigned char>(p[0]));
       });
       return n;
     }},
    {"current", [](string_view s, char sep, std::uint64_t& acc) -> size_t {
       size_t n = 0;
       for_each_split(s, sep, [&](string_view p) {
         ++n;
         acc += p.size() + (p.empty() ? 0u : static_cast<unsigned char>(p[0]));
       });
       return n;
     }},
};

struct SplitRegime {
  const char* name;
  unsigned len_lo, len_hi, comp_lo, comp_hi;
};
const SplitRegime kSplitRegimes[] = {
    {"len5-60_c2-11", 5, 60, 2, 11},
    {"tiny5-20_c2-6", 5, 20, 2, 6},
    {"long30-60_c2-4", 30, 60, 2, 4},
    {"short5-30_c1-3", 5, 30, 1, 3},     // fields of 1-3 pieces
    {"huge1000-4000_c2-4", 1000, 4000, 2, 4},  // very long pieces: memchr territory
    {"tiny2-8_c3-8", 2, 8, 3, 8},        // many empty or one-byte pieces
};

Data make_split_data(const SplitRegime& rg, size_t bytes) {
  Rng r(0x5EED0002u ^ std::hash<string>()(rg.name));
  Data d;
  d.buf.reserve(bytes + 4096);
  while (d.buf.size() < bytes) {
    const unsigned total = r.range(rg.len_lo, rg.len_hi);
    unsigned nc = r.range(rg.comp_lo, rg.comp_hi);
    if (nc - 1 > total) nc = total + 1;
    std::vector<unsigned> lens(nc, 0);
    for (unsigned i = 0; i < total - (nc - 1); ++i) ++lens[r.below(nc)];
    const size_t off = d.buf.size();
    for (unsigned c = 0; c < nc; ++c) {
      if (c) d.buf.push_back('^');
      for (unsigned i = 0; i < lens[c]; ++i) d.buf.push_back(static_cast<char>('A' + r.below(26)));
    }
    d.units.push_back({static_cast<std::uint32_t>(off), static_cast<std::uint32_t>(d.buf.size() - off)});
    d.buf.push_back('|');
  }
  d.buf.append(64, ' ');
  return d;
}

void bench_split() {
  for (const SplitRegime& rg : kSplitRegimes) {
    Data warm, cold;
    std::uint64_t ntok_w = 0, ntok_c = 0;
    for (const SplitVariant& sv : kSplitVariants) {
      const string id = string("split/") + rg.name + "/" + sv.name;
      auto pass = [&](const Data& d) {
        std::uint64_t acc = 0;
        size_t n = 0;
        for (const Unit& u : d.units) n += sv.fn(d.view(u), '^', acc);
        g_sink_u = acc + n;
      };
      auto count = [&](const Data& d) -> double {
        std::uint64_t& slot = &d == &warm ? ntok_w : ntok_c;
        if (!slot) {
          std::uint64_t a = 0;
          for (const Unit& u : d.units) slot += sv.fn(d.view(u), '^', a);
        }
        return static_cast<double>(slot);
      };
      run_row(id, [&](size_t b) { return make_split_data(rg, b); }, pass, count, &warm, &cold);
    }
  }
}

// ── record: RecordSplitter::next over a mapped buffer ────────────────────────────────────────────────────────────
using RecFn = size_t (*)(string_view, std::uint64_t&);  // returns the record count
struct RecVariant {
  const char* name;
  RecFn fn;
};

// The RecordSplitter algorithm before S5-R (one memchr per LF, scalar chain test): the baseline row "memchr".
struct RefSplitter {
  string_view data_;
  size_t pos_ = 0;
  explicit RefSplitter(string_view d) : data_(d) {}
  bool next(string_view& rec) {
    const char* const base = data_.data();
    const size_t n = data_.size();
    while (pos_ < n) {
      const size_t start = pos_;
      size_t piece_end = n, resume = n, scan = start;
      while (scan < n) {
        const void* q = std::memchr(base + scan, '\n', n - scan);
        if (!q) break;
        const size_t k = static_cast<size_t>(static_cast<const char*>(q) - base);
        const size_t run_start = (k > start && base[k - 1] == '\r') ? k - 1 : k;
        size_t e = k + 1, terms = 1;
        for (;;) {
          if (e < n && base[e] == '\n') { ++e; ++terms; }
          else if (e + 1 < n && base[e] == '\r' && base[e + 1] == '\n') { e += 2; ++terms; }
          else break;
        }
        if (terms >= 2) {
          piece_end = run_start;
          resume = e;
          break;
        }
        scan = k + 1;
      }
      pos_ = resume;
      size_t b = start, e = piece_end;
      while (b < e && (base[b] == '\r' || base[b] == '\n')) ++b;
      while (e > b && (base[e - 1] == '\r' || base[e - 1] == '\n')) --e;
      if (e > b) {
        rec = string_view(base + b, e - b);
        return true;
      }
    }
    return false;
  }
};

// Extension point: add a SIMD splitter here.
const RecVariant kRecordVariants[] = {
    {"memchr", [](string_view data, std::uint64_t& acc) -> size_t {
       RefSplitter sp(data);
       string_view rec;
       size_t n = 0;
       while (sp.next(rec)) {
         ++n;
         acc += rec.size();
       }
       return n;
     }},
    {"current", [](string_view data, std::uint64_t& acc) -> size_t {
       RecordSplitter sp(data);
       string_view rec;
       size_t n = 0;
       while (sp.next(rec)) {
         ++n;
         acc += rec.size();
       }
       return n;
     }},
};

struct RecRegime {
  const char* name;
  const char* eol;      // segment terminator
  bool wave;            // one 4 KB segment per message
  unsigned seg_lo = 0, seg_hi = 0;  // segment length range override (0: the default 20-90)
  bool mixed = false;   // random terminator per segment
};
const RecRegime kRecordRegimes[] = {
    {"adt_lf", "\n", false}, {"adt_crlf", "\r\n", false}, {"wave_lf", "\n", true}, {"wave_crlf", "\r\n", true},
    {"tiny_lf", "\n", false, 1, 6},          // 15-25 segments of 1-6 bytes per message
    {"mixed_eol", "\n", false, 0, 0, true},  // random LF / CRLF per segment and per blank line (the `other` counter)
};

// A temp file mapped through MappedFile (unlinked at once); the buffer is the file's bytes.
struct MappedData {
  MappedFile file;
  size_t records = 0;
};

string make_record_text(const RecRegime& rg, size_t bytes) {
  Rng r(0x5EED0003u ^ std::hash<string>()(rg.name));
  string t;
  t.reserve(bytes + 8192);
  const string eol = rg.eol;
  while (t.size() < bytes) {
    const unsigned segs = rg.wave ? 6 : r.range(15, 25);
    for (unsigned s = 0; s < segs; ++s) {
      const unsigned len = rg.wave && s == segs - 1 ? 4096 : rg.seg_lo ? r.range(rg.seg_lo, rg.seg_hi) : r.range(20, 90);
      const char* tags[] = {"MSH", "PID", "PV1", "OBR", "OBX", "NTE"};
      t += tags[s % 6];
      t.push_back('|');
      for (unsigned i = 0; i < len; ++i) t.push_back(r.below(12) == 0 ? '|' : static_cast<char>('A' + r.below(26)));
      t += rg.mixed ? (r.below(2) ? "\n" : "\r\n") : eol;
    }
    t += rg.mixed ? (r.below(2) ? "\n" : "\r\n") : eol;  // blank line: message boundary
  }
  return t;
}

bool map_text(const string& text, MappedFile& mf) {
  const char* td = std::getenv("TMPDIR");
  string path = string(td && *td ? td : "/tmp") + "/hl7core_simd_bench_XXXXXX";
  const int fd = mkstemp(path.data());
  if (fd < 0) return false;
  size_t done = 0;
  while (done < text.size()) {
    const ssize_t w = ::write(fd, text.data() + done, text.size() - done);
    if (w <= 0) break;
    done += static_cast<size_t>(w);
  }
  ::close(fd);
  const bool ok = done == text.size() && mf.open(path.c_str());
  ::unlink(path.c_str());
  return ok;
}

void bench_record() {
  for (const RecRegime& rg : kRecordRegimes) {
    for (const RecVariant& rv : kRecordVariants) {
      const string id = string("record/") + rg.name + "/" + rv.name;
      if (!selected(id)) continue;
      MappedFile warm, cold;
      if (!map_text(make_record_text(rg, g_opt.warm_mb << 20), warm)) { std::printf("%s: map failed\n", id.c_str()); continue; }
      std::uint64_t acc = 0;
      const size_t nw = rv.fn(warm.view(), acc);
      const int wr = g_opt.reps ? g_opt.reps : 11, cr = g_opt.reps ? g_opt.reps : 9;
      const Timing tw = measure([&] { std::uint64_t a = 0; g_sink_u = rv.fn(warm.view(), a) + a; }, wr);
      if (!g_opt.cold) {
        row(id, tw, static_cast<double>(nw), static_cast<double>(warm.view().size()), nullptr, 0);
        continue;
      }
      if (!map_text(make_record_text(rg, g_opt.cold_mb << 20), cold)) { std::printf("%s: map failed\n", id.c_str()); continue; }
      const size_t nc = rv.fn(cold.view(), acc);
      const Timing tc = measure([&] { std::uint64_t a = 0; g_sink_u = rv.fn(cold.view(), a) + a; }, cr);
      row(id, tw, static_cast<double>(nw), static_cast<double>(warm.view().size()), &tc, static_cast<double>(nc));
    }
  }
}

// ── escape: Message::has_escape() (S4) ─────────────────────────────────────────────────────────────────────────────────
// Corpus files (eval/benches/corpus/<name>.hl7, or $HL7CORE_BENCH_CORPUS/<name>.hl7): the first warm-MB bytes cut at a record boundary. Rows
// escape/<corpus>/<variant>, per record: parse = Message parse only (tokenize cost, with the flag in the scan);
// unesc_all = parse + unescape() of every field (what a handler without the flag does); unesc_guarded = the same behind has_escape().
std::uint64_t unescape_fields(const Message& m) {
  std::uint64_t n = 0;
  string out;
  for (size_t i = 0; i < m.segment_count(); ++i)
    m.for_each_field(i, [&](size_t, string_view f) { n += testutil::unescape(f, m.separators(), out); });
  return n;
}
void bench_escape() {
  const char* env = std::getenv("HL7CORE_BENCH_CORPUS");
  const string dir = env && *env ? env : "eval/benches/corpus";
  for (const char* name : {"adt", "vitals", "alarm", "lab", "waveform", "mixed"}) {
    if (!selected(string("escape/") + name + "/")) continue;
    std::ifstream f(dir + "/" + name + ".hl7", std::ios::binary);
    if (!f) { std::printf("escape/%s: corpus file missing in %s\n", name, dir.c_str()); continue; }
    string text(g_opt.warm_mb << 20, '\0');
    f.read(text.data(), static_cast<std::streamsize>(text.size()));
    text.resize(static_cast<size_t>(f.gcount()));
    std::vector<string_view> recs;
    {
      RecordSplitter sp(text);
      string_view r;
      while (sp.next(r)) recs.push_back(r);
      if (!recs.empty()) recs.pop_back();  // the last record may be cut by the prefix
    }
    Message m;
    size_t esc = 0, bytes = 0;
    for (const string_view r : recs) {
      if (parse(r, m).ok()) esc += m.has_escape();
      bytes += r.size();
    }
    std::printf("# escape/%s: %zu records, %zu bytes, %zu with an escape outside MSH-2\n", name, recs.size(), bytes, esc);
    const auto run = [&](const char* variant, auto&& per_record) {
      const string id = string("escape/") + name + "/" + variant;
      if (!selected(id)) return;
      const int wr = g_opt.reps ? g_opt.reps : 11;
      const Timing tw = measure([&] {
        std::uint64_t a = 0;
        for (const string_view r : recs)
          if (parse(r, m).ok()) a += per_record(m);
        g_sink_u = a;
      }, wr);
      row(id, tw, static_cast<double>(recs.size()), static_cast<double>(bytes), nullptr, 0);
    };
    run("parse", [](const Message& x) { return x.segment_count(); });
    {  // the opt-out: no escape scan
      const string id = string("escape/") + name + "/parse_noflag";
      if (selected(id)) {
        const Timing tw = measure([&] {
          std::uint64_t acc = 0;
          for (const string_view r : recs)
            if (parse(r, m, ParseOptions{false}).ok()) acc += m.segment_count();
          g_sink_u = acc;
        }, g_opt.reps ? g_opt.reps : 11);
        row(id, tw, static_cast<double>(recs.size()), static_cast<double>(bytes), nullptr, 0);
      }
    }
    run("unesc_all", [](const Message& x) { return unescape_fields(x); });
    run("unesc_guarded", [](const Message& x) { return x.has_escape() ? unescape_fields(x) : 0; });
  }
}

// ── time: TimeParser::parse ────────────────────────────────────────────────────────────────────────────────────────
using TimeFn = std::int64_t (*)(const TimeParser&, string_view);  // returns utc_ns (0 on error)
struct TimeVariant {
  const char* name;
  TimeFn fn;
};
// Extension point: add the SIMD digit parse here (needs a way to select it; today only the library parser exists).
const TimeVariant kTimeVariants[] = {
    {"reference", [](const TimeParser& tp, string_view s) -> std::int64_t { return tp.parse_reference(s).utc_ns; }},
    {"current", [](const TimeParser& tp, string_view s) -> std::int64_t { return tp.parse(s).utc_ns; }},
};

struct TimeRegime {
  const char* name;
  int kind;  // 0 YYYYMMDDHHMMSS+ZZZZ, 1 local 14 digits, 2 with .SSSS fraction + offset, 3 YYYYMMDDHHMM+1 digit (13), 4 YYYYMMDD+1 digit (9): odd digit counts, always too_short (time.hpp)
};
const TimeRegime kTimeRegimes[] = {
    {"ts14_offset", 0}, {"ts14_local_NY", 1}, {"ts14_frac_offset", 2},
    {"ts14_frac9_offset", 5},   // 9 fraction digits + offset
    {"ts14_local_dst", 6},      // local times within 3 days of a NY transition (gaps and folds are rejected, as in real data)
};

void put2(string& o, unsigned v) {
  o.push_back(static_cast<char>('0' + v / 10));
  o.push_back(static_cast<char>('0' + v % 10));
}

string make_ts(Rng& r, int kind) {
  string s = std::to_string(1990 + r.below(41));
  if (kind == 6) {  // second Sunday of March (8-14) or first Sunday of November (1-7), +-3 days
    const bool mar = r.below(2) == 0;
    put2(s, mar ? 3 : 11);
    put2(s, mar ? r.range(5, 17) : r.range(1, 10));
  } else {
    put2(s, r.range(1, 12));
    put2(s, r.range(1, 28));
  }
  if (kind == 4) return s + static_cast<char>('0' + r.below(10));
  put2(s, r.range(0, 23));
  put2(s, r.range(0, 59));
  if (kind == 3) return s + static_cast<char>('0' + r.below(10));
  put2(s, r.range(0, 59));
  if (kind == 2 || kind == 5) {
    s.push_back('.');
    for (unsigned i = kind == 5 ? 9 : r.range(1, 4); i; --i) s.push_back(static_cast<char>('0' + r.below(10)));
  }
  if (kind == 0 || kind == 2 || kind == 5) {
    static const char* offs[] = {"-0500", "-0400", "+0000", "+0100", "+0530", "-0800"};
    s += offs[r.below(6)];
  }
  return s;
}

Data make_time_data(const TimeRegime& rg, const TimeParser& tp, size_t bytes) {
  Rng r(0x5EED0004u ^ std::hash<string>()(rg.name));
  Data d;
  d.buf.reserve(bytes + 4096);
  // Rejected input belongs in the data: a few too-short timestamps (kinds 3, 4: 13 and 9 digits;
  // the even short forms 4..12 parse at reduced precision) come first, then the
  // regime's own. Local-time regimes also hit DST gap and fold times now and then (about 0.02%); those stay as well.
  constexpr unsigned kShortFirst = 16;
  while (d.buf.size() < bytes) {
    const string s = make_ts(r, d.units.size() < kShortFirst ? 3 + static_cast<int>(d.units.size() % 2) : rg.kind);
    if (d.units.size() < kShortFirst && tp.parse(s).err != TimeErr::too_short) {  // the premise of these rows
      std::fprintf(stderr, "time/%s: '%s' should be too_short\n", rg.name, s.c_str());
      std::abort();
    }
    d.units.push_back({static_cast<std::uint32_t>(d.buf.size()), static_cast<std::uint32_t>(s.size())});
    d.buf += s;
    d.buf.push_back('|');
  }
  d.buf.append(64, ' ');
  return d;
}

void bench_time() {
  const LoadResult lr = load_profile(R"({"profile_format":1,"name":"bench","tz":{"zone":"America/New_York"}})");
  if (!lr.ok()) { std::puts("time: profile load failed"); return; }
  const TimeParser tp(*lr.profile);
  if (tp.setup_error() != TimeErr::ok) { std::puts("time: zone setup failed"); return; }
  for (const TimeRegime& rg : kTimeRegimes) {
    Data warm, cold;
    for (const TimeVariant& tv : kTimeVariants) {
      const string id = string("time/") + rg.name + "/" + tv.name;
      auto pass = [&](const Data& d) {
        std::uint64_t acc = 0;  // wraps by design: a sink, and a signed sum of ns timestamps overflows (UBSan)
        for (const Unit& u : d.units) acc += static_cast<std::uint64_t>(tv.fn(tp, d.view(u)));
        g_sink_u = acc;
      };
      auto count = [&](const Data& d) -> double { return static_cast<double>(d.units.size()); };
      run_row(id, [&](size_t b) { return make_time_data(rg, tp, b); }, pass, count, &warm, &cold);
    }
  }
}

// ---- T0 (plan velvety-petting-dream): scalar string-to-int conversion, SWAR vs lookup tables, 1-10 digits ----------------
// Every row is one pass over '~'-separated tokens of one digit-count setup; the token length comes from a 16-byte SIMD
// compare + movemask + tzcnt (same for every variant, so the "len_only" row is the loop floor), the sign is skipped
// branch-free, the value goes to a uint32 array (no consumer chain). Cycles per token (TSC) is the row's "cyc" column.
// Modes: id ints/<setup>+k/<variant> (token offset and length given: independent iterations, conversion throughput; what a
// shape-locked array or a window's mask walk hands to the converter), +kp (plus L1 pressure), +w (length from the separator mask
// of a 32-byte window, tzcnt/blsr walk), no suffix (length from a 16-byte SIMD compare + tzcnt per token, a latency chain
// through the pointer), +p (chain plus pressure).
// "+p" rows touch one line of a 40 KB array per token, so the tables compete for L1 as they would next to a consumer.
// Lookup variants take pre-validated digits (the window/lock tests validate in the real paths); swar_valid is the shipped
// detail::swar_int, which validates as it converts; swar_nov is the same arithmetic without the validity mask.
#ifdef __BMI2__
struct IntTab {
  alignas(64) std::uint8_t t2[256];
  alignas(64) std::uint16_t t3[4096];
  alignas(64) std::uint16_t t4[65536];
  std::unordered_map<std::uint16_t, std::uint16_t> um;
  IntTab() {
    for (unsigned k = 0; k < 256; ++k) t2[k] = static_cast<std::uint8_t>((k & 15) * 10 + (k >> 4));
    for (unsigned k = 0; k < 4096; ++k) t3[k] = static_cast<std::uint16_t>((k & 15) * 100 + ((k >> 4) & 15) * 10 + (k >> 8));
    for (unsigned k = 0; k < 65536; ++k)
      t4[k] = static_cast<std::uint16_t>((k & 15) * 1000 + ((k >> 4) & 15) * 100 + ((k >> 8) & 15) * 10 + (k >> 12));
    for (unsigned k = 0; k < 65536; ++k)  // valid keys only (all four nibbles 0..9)
      if ((k & 15) < 10 && ((k >> 4) & 15) < 10 && ((k >> 8) & 15) < 10 && (k >> 12) < 10) um[static_cast<std::uint16_t>(k)] = t4[k];
  }
};
const IntTab& itab() {
  static const IntTab t;
  return t;
}
inline std::uint64_t ld8(const char* q) {
  std::uint64_t w;
  std::memcpy(&w, q, 8);
  return w;
}
inline std::uint64_t norm8(const char* q, unsigned m) { return ld8(q) << (8 * (8 - m)); }  // m 1..8: digits at the top, zero bytes below
inline unsigned pxt(std::uint64_t w, std::uint32_t mask) { return _pext_u32(static_cast<std::uint32_t>(w), mask); }

// first r (1..2) digits
inline std::uint64_t head12(const char* q, unsigned r) {
  if (r == 1) return static_cast<unsigned>(q[0]) & 15u;
  std::uint16_t x;
  std::memcpy(&x, q, 2);
  return itab().t2[pxt(x, 0x0F0Fu)];
}
inline std::uint64_t swar8(std::uint64_t x) {  // x: digit values 0..9, first digit in the lowest of 8 bytes
  std::uint64_t y = ((x & 0x0F0F0F0F0F0F0F0Full) * 2561) >> 8;
  y = ((y & 0x00FF00FF00FF00FFull) * 6553601) >> 16;
  return ((y & 0x0000FFFF0000FFFFull) * 42949672960001ull) >> 32;
}

struct VLen {
  static std::uint64_t run(const char*, unsigned n) { return n; }
};
struct VSwarValid {  // shipped detail::swar_int; the validity result is used (an invalid token yields 0xFFFFFFFF)
  static std::uint64_t run(const char* q, unsigned n) {
    std::uint64_t v;
    if (n <= 8) return detail::swar_int(q, n, v) ? v : 0xFFFFFFFFull;
    std::uint64_t h, t;
    const bool ok = detail::swar_int(q, n - 8, h) & detail::swar_int(q + n - 8, 8, t);
    return ok ? h * 100000000ull + t : 0xFFFFFFFFull;
  }
};
// swar_nov_chk: the same as VSwarValid but validity ignored (what the earlier "swar_valid" rows measured after the compiler dropped the
// unused validity test); kept as the no-validity reference of the shipped function.
struct VSwarIntNoChk {
  static std::uint64_t run(const char* q, unsigned n) {
    std::uint64_t v;
    if (n <= 8) {
      detail::swar_int(q, n, v);
      return v;
    }
    std::uint64_t h, t;
    detail::swar_int(q, n - 8, h);
    detail::swar_int(q + n - 8, 8, t);
    return h * 100000000ull + t;
  }
};
struct VSwarNov {
  static std::uint64_t run(const char* q, unsigned n) {
    if (n <= 4) {
      std::uint32_t w4;
      std::memcpy(&w4, q, 4);
      std::uint32_t y = (w4 ^ 0x30303030u) << (8 * (4 - n));
      y = ((y & 0x0F0F0F0Fu) * 2561u) >> 8;
      return ((y & 0x00FF00FFu) * 6553601u) >> 16;
    }
    if (n <= 8) return swar8((ld8(q) ^ 0x3030303030303030ull) << (8 * (8 - n)));
    return run(q, n - 8) * 100000000ull + swar8(ld8(q + n - 8) ^ 0x3030303030303030ull);
  }
};
// Fusions (T0): branch-free SWAR. swar8_flat: one 8-digit SWAR for every length up to 8 (no length-dependent branch);
// swar4x2: two independent 4-digit SWAR halves (2 multiplies each, no chain of three) combined with one multiply-add.
struct VSwar8Flat {
  static std::uint64_t run(const char* q, unsigned n) {
    if (n <= 8) return swar8((ld8(q) ^ 0x3030303030303030ull) << (8 * (8 - n)));
    return run(q, n - 8) * 100000000ull + swar8(ld8(q + n - 8) ^ 0x3030303030303030ull);
  }
};
struct VSwar4x2 {
  static std::uint64_t half(std::uint32_t x) {  // x: 4 digit values, first digit in the lowest byte
    x = ((x & 0x0F0F0F0Fu) * 2561u) >> 8;
    return ((x & 0x00FF00FFu) * 6553601u) >> 16;
  }
  static std::uint64_t eight(std::uint64_t w) {
    return half(static_cast<std::uint32_t>(w)) * 10000u + half(static_cast<std::uint32_t>(w >> 32));
  }
  static std::uint64_t run(const char* q, unsigned n) {
    if (n <= 8) return eight((ld8(q) ^ 0x3030303030303030ull) << (8 * (8 - n)));
    return run(q, n - 8) * 100000000ull + eight(ld8(q + n - 8) ^ 0x3030303030303030ull);
  }
};
// Further fusions. The first step of swar8 masks with 0x0F, so the '0' xor is redundant for digits (and shifted-in zero bytes
// stay zero): swar8_nx drops it. swar8_hd also replaces the second 8-digit SWAR of a 9-10 digit token (head of 1-2 digits)
// by scalar arithmetic. t4_swar converts the leading 4 digits with one table lookup and the trailing 4 with a 32-bit SWAR
// (the two run in parallel: a lookup and two multiplies).
struct VSwar8Nx {
  static std::uint64_t run(const char* q, unsigned n) {
    if (n <= 8) return swar8(ld8(q) << (8 * (8 - n)));
    return run(q, n - 8) * 100000000ull + swar8(ld8(q + n - 8));
  }
};
struct VSwar8Hd {
  static std::uint64_t run(const char* q, unsigned n) {
    if (n <= 8) return swar8(ld8(q) << (8 * (8 - n)));
    std::uint64_t h = static_cast<unsigned>(q[0]) & 15u;
    if (n == 10) h = h * 10 + (static_cast<unsigned>(q[1]) & 15u);
    return h * 100000000ull + swar8(ld8(q + n - 8));
  }
};
struct VT4Swar {
  static std::uint64_t one(std::uint64_t w) {
    std::uint32_t x = static_cast<std::uint32_t>(w >> 32);
    x = ((x & 0x0F0F0F0Fu) * 2561u) >> 8;
    x = ((x & 0x00FF00FFu) * 6553601u) >> 16;
    return static_cast<std::uint64_t>(itab().t4[pxt(w, 0x0F0F0F0Fu)]) * 10000u + x;
  }
  static std::uint64_t run(const char* q, unsigned n) {
    if (n <= 8) return one(norm8(q, n));
    std::uint64_t h = static_cast<unsigned>(q[0]) & 15u;
    if (n == 10) h = h * 10 + (static_cast<unsigned>(q[1]) & 15u);
    return h * 100000000ull + one(ld8(q + n - 8));
  }
};
struct VLutT4 {  // two 4-digit lookups (128 KB table)
  static std::uint64_t one(std::uint64_t w) {
    const auto& t = itab().t4;
    return static_cast<std::uint64_t>(t[pxt(w, 0x0F0F0F0Fu)]) * 10000u + t[pxt(w >> 32, 0x0F0F0F0Fu)];
  }
  static std::uint64_t run(const char* q, unsigned n) {
    if (n <= 8) return one(norm8(q, n));
    return head12(q, n - 8) * 100000000ull + one(ld8(q + n - 8));
  }
};
// With validity (branch-free: an invalid token yields 0xFFFFFFFF, as a flag value the caller would test). The digit test is the
// swar_int one, on the bytes of the token only: the '0' xor turns digits into 0..9, the bytes shifted in are zero, the bytes
// shifted out are gone, and ((x & 0x7F..) + 0x76..) | x has a high bit exactly where a byte is above 9.
inline bool digits_ok(std::uint64_t x) {
  return ((((x & 0x7F7F7F7F7F7F7F7Full) + 0x7676767676767676ull) | x) & 0x8080808080808080ull) == 0;
}
inline std::uint64_t valid_or(bool ok, std::uint64_t v) { return ok ? v : 0xFFFFFFFFull; }
struct VSwar8NxV {
  static std::uint64_t run(const char* q, unsigned n) {
    if (n <= 8) {
      const std::uint64_t x = (ld8(q) ^ 0x3030303030303030ull) << (8 * (8 - n));
      return valid_or(digits_ok(x), swar8(x));
    }
    const std::uint64_t t = ld8(q + n - 8) ^ 0x3030303030303030ull;
    const std::uint64_t h = run(q, n - 8);
    return valid_or(digits_ok(t) && h != 0xFFFFFFFFull, h * 100000000ull + swar8(t));
  }
};
struct VSwar8HdV {
  static std::uint64_t run(const char* q, unsigned n) {
    if (n <= 8) {
      const std::uint64_t x = (ld8(q) ^ 0x3030303030303030ull) << (8 * (8 - n));
      return valid_or(digits_ok(x), swar8(x));
    }
    const unsigned d0 = static_cast<unsigned char>(q[0]) - static_cast<unsigned>('0');
    const unsigned d1 = static_cast<unsigned char>(q[1]) - static_cast<unsigned>('0');
    const std::uint64_t t = ld8(q + n - 8) ^ 0x3030303030303030ull;
    const bool ok = d0 <= 9 && (n == 9 || d1 <= 9) && digits_ok(t);
    const std::uint64_t h = n == 10 ? d0 * 10 + d1 : d0;
    return valid_or(ok, h * 100000000ull + swar8(t));
  }
};
struct VLutT4V {
  static std::uint64_t run(const char* q, unsigned n) {
    if (n <= 8) {
      const std::uint64_t w = ld8(q);
      const std::uint64_t x = (w ^ 0x3030303030303030ull) << (8 * (8 - n));
      return valid_or(digits_ok(x), VLutT4::one(w << (8 * (8 - n))));
    }
    const unsigned d0 = static_cast<unsigned char>(q[0]) - static_cast<unsigned>('0');
    const unsigned d1 = static_cast<unsigned char>(q[1]) - static_cast<unsigned>('0');
    const std::uint64_t w = ld8(q + n - 8);
    const bool ok = d0 <= 9 && (n == 9 || d1 <= 9) && digits_ok(w ^ 0x3030303030303030ull);
    const std::uint64_t h = n == 10 ? d0 * 10 + d1 : d0;
    return valid_or(ok, h * 100000000ull + VLutT4::one(w));
  }
};
struct VLutT3 {  // pair + two triples (256 B + 8 KB tables)
  static std::uint64_t one(std::uint64_t w) {
    const auto& t = itab();
    return t.t2[pxt(w, 0x0F0Fu)] * 1000000ull + t.t3[pxt(w >> 16, 0x0F0F0Fu)] * 1000ull + t.t3[pxt(w >> 40, 0x0F0F0Fu)];
  }
  static std::uint64_t run(const char* q, unsigned n) {
    if (n <= 8) return one(norm8(q, n));
    return head12(q, n - 8) * 100000000ull + one(ld8(q + n - 8));
  }
};
struct VLutT2 {  // four pair lookups (256 B table)
  static std::uint64_t one(std::uint64_t w) {
    const auto& t = itab().t2;
    return t[pxt(w, 0x0F0Fu)] * 1000000ull + t[pxt(w >> 16, 0x0F0Fu)] * 10000ull + t[pxt(w >> 32, 0x0F0Fu)] * 100ull + t[pxt(w >> 48, 0x0F0Fu)];
  }
  static std::uint64_t run(const char* q, unsigned n) {
    if (n <= 8) return one(norm8(q, n));
    return head12(q, n - 8) * 100000000ull + one(ld8(q + n - 8));
  }
};
struct VLutP5 {  // 5-digit group = pair * 1000 + triple; up to 10 digits as two 5-digit halves
  static std::uint64_t g5(std::uint64_t w5) {
    const auto& t = itab();
    return t.t2[pxt(w5, 0x0F0Fu)] * 1000ull + t.t3[pxt(w5 >> 16, 0x0F0F0Fu)];
  }
  static std::uint64_t run(const char* q, unsigned n) {
    if (n <= 5) return g5(norm8(q, n) >> 24);
    return g5(norm8(q, n - 5) >> 24) * 100000ull + g5(ld8(q + n - 5) & 0xFFFFFFFFFFull);
  }
};
struct VUMap {  // std::unordered_map<4 nibbles, value>: the floor
  static std::uint64_t one(std::uint64_t w) {
    const auto& m = itab().um;
    return static_cast<std::uint64_t>(m.find(static_cast<std::uint16_t>(pxt(w, 0x0F0F0F0Fu)))->second) * 10000u +
           m.find(static_cast<std::uint16_t>(pxt(w >> 32, 0x0F0F0F0Fu)))->second;
  }
  static std::uint64_t run(const char* q, unsigned n) {
    if (n <= 8) return one(norm8(q, n));
    return head12(q, n - 8) * 100000000ull + one(ld8(q + n - 8));
  }
};

constexpr unsigned kPress = 40960;
template <class V, bool Press>
std::uint64_t ints_pass(const Data& d, std::uint32_t* out) {
  static const std::vector<unsigned char> pb(kPress, 1);
  const char* p = d.buf.data();
  const std::uint32_t n = static_cast<std::uint32_t>(d.units.size());
  const __m128i sep = _mm_set1_epi8('~');
  std::uint64_t acc = 0;
  unsigned pi = 0;
  for (std::uint32_t i = 0; i < n; ++i) {
    const unsigned tl = static_cast<unsigned>(std::countr_zero(
        static_cast<unsigned>(_mm_movemask_epi8(_mm_cmpeq_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i*>(p)), sep)))));
    const unsigned neg = *p == '-', sg = neg | (*p == '+');
    const std::uint32_t u = static_cast<std::uint32_t>(V::run(p + sg, tl - sg));
    out[i] = (u ^ (0u - neg)) + neg;
    p += tl + 1;
    if constexpr (Press) {
      acc += pb[pi];
      pi += 320;
      if (pi >= kPress) pi -= kPress;
    }
  }
  return acc + out[n / 2];
}

// Same work with the token offset and length given (as a window's separator mask would give them): iterations are
// independent, so this measures conversion throughput; the pass above includes the load-to-tzcnt-to-pointer latency chain.
template <class V, bool Press>
std::uint64_t ints_pass_known(const Data& d, std::uint32_t* out) {
  static const std::vector<unsigned char> pb(kPress, 1);
  const char* const base = d.buf.data();
  const std::size_t n = d.units.size();
  std::uint64_t acc = 0;
  unsigned pi = 0;
  for (std::size_t i = 0; i < n; ++i) {
    const char* const p = base + d.units[i].off;
    const unsigned tl = d.units[i].len;
    const unsigned neg = *p == '-', sg = neg | (*p == '+');
    const std::uint32_t u = static_cast<std::uint32_t>(V::run(p + sg, tl - sg));
    out[i] = (u ^ (0u - neg)) + neg;
    if constexpr (Press) {
      acc += pb[pi];
      pi += 320;
      if (pi >= kPress) pi -= kPress;
    }
  }
  return acc + out[n / 2];
}

// Length from the separator mask of a 32-byte window (as number_window32 gets it): tokens are walked with tzcnt/blsr, the
// window restarts after the last separator it holds. Empty tokens (the '~' padding after the last real token) are skipped.
// out needs n + 32 slots (a window may convert up to 32 padding positions it then skips).
template <class V, bool Press>
std::uint64_t ints_pass_win(const Data& d, std::uint32_t* out) {
  static const std::vector<unsigned char> pb(kPress, 1);
  const char* p = d.buf.data();
  const std::size_t n = d.units.size();
  const __m256i sep = _mm256_set1_epi8('~');
  std::uint64_t acc = 0;
  unsigned pi = 0;
  std::size_t i = 0;
  while (i < n) {
    std::uint32_t m = static_cast<std::uint32_t>(
        _mm256_movemask_epi8(_mm256_cmpeq_epi8(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(p)), sep)));
    unsigned s = 0;
    while (m) {
      const unsigned e = static_cast<unsigned>(std::countr_zero(m));
      m &= m - 1;
      const char* const t = p + s;
      const unsigned tl = e - s;
      if (tl) {
        const unsigned neg = *t == '-', sg = neg | (*t == '+');
        const std::uint32_t u = static_cast<std::uint32_t>(V::run(t + sg, tl - sg));
        out[i++] = (u ^ (0u - neg)) + neg;
        if constexpr (Press) {
          acc += pb[pi];
          pi += 320;
          if (pi >= kPress) pi -= kPress;
        }
      }
      s = e + 1;
    }
    p += s;
  }
  return acc + out[n / 2];
}

#if HL7CORE_NUMBER_WINDOW32
// ---- SIMD reductions on shape-locked arrays (N digits, one separator), 8 tokens per output vector -----------------------------
// Same layout machinery as the locked kernels in text.hpp (constant offsets, two 16-byte loads per 256-bit vector, one layout
// test per group, vpshufb into token lanes). L = token length including a sign byte. Sign modes: 0 none; 1 every token starts with
// '-' (constant mask: one negate); 2 every token starts with '+' or '-' (fixed-width fields): the layout test accepts either, the
// sign byte is broadcast over its lane with one vpshufb, compared with '-' and applied as (v ^ m) - m.
// L <= 4: simd_l8 = lock8 layout (8 tokens in 32-bit lanes, two reduction steps, no combine). L >= 5: two registers X, Y of 4
// tokens in 8-byte lanes, each reduced in 32-bit lanes to (high 4, low 4 digits) dwords, then combined: d0 = 64-bit multiply/add
// per register (the double kernels' step) + blend + vpermd; d1 = packus_epi32 + madd_epi16(10000,1) + permute4x64; d1b = two
// shuffle_ps (high and low dwords) + mullo_epi32 + add + permute4x64. The layout test is included in every row.
template <unsigned L, unsigned T>
struct SignCtl {
  unsigned char b[32];
};
template <unsigned L, unsigned T>
constexpr SignCtl<L, T> make_sign_ctl() {  // per lane: the byte holding the token's sign (first token byte), broadcast over the lane slot
  SignCtl<L, T> c{};
  constexpr unsigned W = T == 8 ? 4 : 8;
  for (unsigned h = 0; h < 2; ++h)
    for (unsigned j = 0; j < 16 / W; ++j)
      for (unsigned k = 0; k < W; ++k) c.b[16 * h + j * W + k] = static_cast<unsigned char>(j * W + (W - L));
  return c;
}
template <unsigned L, unsigned T>
inline constexpr SignCtl<L, T> kSignCtl = make_sign_ctl<L, T>();

// Token vector reduced in 32-bit lanes; sm receives the per-token '-' mask when Mode == 2 (qword masks for T = 4, dword for T = 8).
template <unsigned L, unsigned T, int Mode>
inline __m256i simd_reduce(const __m256i* x, __m256i& sm) {
  constexpr const detail::LockGeo& g = detail::kLockGeo<L, T>;
  __m256i t = _mm256_shuffle_epi8(x[0], _mm256_loadu_si256(reinterpret_cast<const __m256i*>(g.shuf[0])));
  if constexpr (g.nv == 2) t = _mm256_or_si256(t, _mm256_shuffle_epi8(x[1], _mm256_loadu_si256(reinterpret_cast<const __m256i*>(g.shuf[1]))));
  if constexpr (Mode == 2)
    sm = _mm256_cmpeq_epi8(_mm256_shuffle_epi8(t, _mm256_loadu_si256(reinterpret_cast<const __m256i*>(kSignCtl<L, T>.b))), _mm256_set1_epi8('-'));
  else
    sm = _mm256_setzero_si256();
  t = _mm256_subs_epu8(t, _mm256_set1_epi8('0'));  // digits 0..9; sign and zero bytes 0
  t = _mm256_maddubs_epi16(t, _mm256_set1_epi16(0x010A));
  return _mm256_madd_epi16(t, _mm256_set1_epi32(0x00010064));
}
inline __m256i neg_lanes32(__m256i v, __m256i m) { return _mm256_sub_epi32(_mm256_xor_si256(v, m), m); }

// Layout test of mode 2: digits and separators exact (as lock_ok), token-start bytes '+' or '-'.
struct PmLv {
  __m256i lo[2], rng[2], nstart[2];
};
template <unsigned L, unsigned T>
inline PmLv pm_lv(char sep) {
  constexpr const detail::LockGeo& g = detail::kLockGeo<L, T>;
  PmLv lv{};
  for (unsigned v = 0; v < g.nv; ++v) {
    const __m256i cl = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(g.cls[v]));
    const __m256i md = _mm256_cmpeq_epi8(cl, _mm256_setzero_si256()), ms = _mm256_cmpeq_epi8(cl, _mm256_set1_epi8(1)),
                  mt = _mm256_cmpeq_epi8(cl, _mm256_set1_epi8(2)), ma = _mm256_cmpeq_epi8(cl, _mm256_set1_epi8(3));
    lv.lo[v] = _mm256_or_si256(_mm256_and_si256(md, _mm256_set1_epi8('0')), _mm256_and_si256(ms, _mm256_set1_epi8(sep)));
    lv.rng[v] = _mm256_or_si256(_mm256_or_si256(_mm256_and_si256(md, _mm256_set1_epi8(9)), ma), mt);  // token starts: any (tested below)
    lv.nstart[v] = _mm256_andnot_si256(mt, _mm256_set1_epi8(-1));
  }
  return lv;
}
template <unsigned L, unsigned T>
inline __m256i pm_ok(const __m256i* x, const PmLv& lv) {
  constexpr unsigned nv = detail::kLockGeo<L, T>.nv;
  __m256i ok = _mm256_set1_epi8(-1);
  for (unsigned v = 0; v < nv; ++v) {
    const __m256i u = _mm256_sub_epi8(x[v], lv.lo[v]);
    const __m256i base = _mm256_cmpeq_epi8(_mm256_min_epu8(u, lv.rng[v]), u);
    const __m256i sg = _mm256_or_si256(_mm256_cmpeq_epi8(x[v], _mm256_set1_epi8('-')), _mm256_cmpeq_epi8(x[v], _mm256_set1_epi8('+')));
    ok = _mm256_and_si256(ok, _mm256_and_si256(base, _mm256_or_si256(sg, lv.nstart[v])));
  }
  return ok;
}

// One locked kernel: the layout vectors of its shape and the conversion of 8 tokens to 8 int32 (sign applied, token order).
template <unsigned L, int Var, int Mode>  // Var: 0 d0, 1 d1, 2 d1b (ignored for L <= 4)
struct SimdK {
  static constexpr unsigned S = L + 1, T = L <= 4 ? 8 : 4;
  detail::LockVec lv;
  PmLv pv;
  SimdK() : lv(detail::lock_vec<L, T>('~', Mode == 1 ? '-' : 0)), pv(pm_lv<L, T>('~')) {}
  __attribute__((always_inline)) inline __m256i ok(const __m256i* x) const {
    if constexpr (Mode == 2) return pm_ok<L, T>(x, pv);
    else return detail::lock_ok<L, T>(x, lv);
  }
  // Converts the 8 tokens at q (S bytes apart) into v; false when the layout test fails (v unspecified).
  __attribute__((always_inline)) inline bool conv8(const char* q, __m256i& v) const {
    const __m256i neg1 = _mm256_set1_epi8(-1);
    if constexpr (T == 8) {
      __m256i x[2], sm;
      detail::lock_load<L, 8>(q, x);
      if (_mm256_movemask_epi8(ok(x)) != -1) return false;
      v = simd_reduce<L, 8, Mode>(x, sm);
      if constexpr (Mode == 1) v = neg_lanes32(v, neg1);
      if constexpr (Mode == 2) v = neg_lanes32(v, sm);
      return true;
    } else {
      __m256i a[2], b[2], sx, sy;
      detail::lock_load<L, 4>(q, a);
      detail::lock_load<L, 4>(q + 4 * S, b);
      if (_mm256_movemask_epi8(_mm256_and_si256(ok(a), ok(b))) != -1) return false;
      const __m256i X = simd_reduce<L, 4, Mode>(a, sx), Y = simd_reduce<L, 4, Mode>(b, sy);
      if constexpr (Var == 0) {
        const __m256i m = _mm256_set1_epi64x(10000);
        __m256i xs = _mm256_add_epi64(_mm256_mul_epu32(X, m), _mm256_srli_epi64(X, 32));
        __m256i ys = _mm256_add_epi64(_mm256_mul_epu32(Y, m), _mm256_srli_epi64(Y, 32));
        if constexpr (Mode == 1) {
          xs = _mm256_sub_epi64(_mm256_setzero_si256(), xs);
          ys = _mm256_sub_epi64(_mm256_setzero_si256(), ys);
        }
        if constexpr (Mode == 2) {
          xs = _mm256_sub_epi64(_mm256_xor_si256(xs, sx), sx);
          ys = _mm256_sub_epi64(_mm256_xor_si256(ys, sy), sy);
        }
        v = _mm256_permutevar8x32_epi32(_mm256_blend_epi32(xs, _mm256_slli_epi64(ys, 32), 0xAA), _mm256_setr_epi32(0, 2, 4, 6, 1, 3, 5, 7));
      } else {
        if constexpr (Var == 1) {
          v = _mm256_madd_epi16(_mm256_packus_epi32(X, Y), _mm256_set1_epi32(0x00012710));
        } else {
          const __m256 xf = _mm256_castsi256_ps(X), yf = _mm256_castsi256_ps(Y);
          const __m256i h = _mm256_castps_si256(_mm256_shuffle_ps(xf, yf, 0x88)), l = _mm256_castps_si256(_mm256_shuffle_ps(xf, yf, 0xDD));
          v = _mm256_add_epi32(_mm256_mullo_epi32(h, _mm256_set1_epi32(10000)), l);
        }
        if constexpr (Mode == 1) v = neg_lanes32(v, neg1);
        if constexpr (Mode == 2) v = neg_lanes32(v, _mm256_packs_epi32(sx, sy));  // same token order as v
        v = _mm256_permute4x64_epi64(v, 0xD8);
      }
      return true;
    }
  }
  // Scalar conversion of the token at q (sign included): the 32-bit value as two's complement.
  static std::uint32_t one(const char* q) {
    const unsigned neg = Mode != 0 && *q == '-', sg = Mode != 0;
    const std::uint32_t u = static_cast<std::uint32_t>(VSwar8Hd::run(q + sg, L - sg));
    return (u ^ (0u - neg)) + neg;
  }
};

template <unsigned L, int Var, int Mode>
std::uint64_t simd_pass(const Data& d, std::uint32_t* out) {
  constexpr unsigned S = L + 1;
  const SimdK<L, Var, Mode> k;
  const char* q = d.buf.data();
  const std::size_t n = d.units.size();
  std::size_t i = 0;
  while (i + 8 <= n) {
    __m256i v;
    if (!k.conv8(q, v)) break;
    _mm256_storeu_si256(reinterpret_cast<__m256i*>(out + i), v);
    q += 8 * S;
    i += 8;
  }
  for (; i < n; ++i, q += S) out[i] = k.one(q);  // scalar tail
  return out[n / 2];
}

// 16-bit output (U16 = false: int16_t, true: uint16_t), 16 tokens per iteration from two 8-token conversions. A block whose
// layout test or range test fails goes through the scalar path (stored values stay dense, bad tokens are only counted); the
// next block is tried with the vector path again. Returns the number of values stored; bad = tokens not stored.
template <unsigned L, int Var, int Mode, bool U16>
std::size_t simd_pass16(const Data& d, std::uint16_t* out, std::uint64_t& bad) {
  constexpr unsigned S = L + 1;
  const SimdK<L, Var, Mode> k;
  const char* q = d.buf.data();
  const std::size_t n = d.units.size();
  std::size_t i = 0, j = 0;
  const __m256i c32768 = _mm256_set1_epi32(32768), c65535 = _mm256_set1_epi32(65535);
  auto scalar = [&](std::size_t cnt) {  // convert cnt tokens at q, one by one, with the range test
    for (std::size_t t = 0; t < cnt; ++t, q += S) {
      const std::uint32_t u = k.one(q);
      const std::int32_t v = static_cast<std::int32_t>(u);
      bool ok = true;
      for (unsigned b = 0; b < L; ++b) {  // the same layout the vector test applies: sign byte (if any), then digits
        const unsigned c = static_cast<unsigned char>(q[b]);
        ok &= (Mode != 0 && b == 0) ? (c == '-' || c == '+') : (c - '0' <= 9);
      }
      ok &= q[L] == '~';
      ok &= U16 ? (v >= 0 && v <= 65535) : (v >= -32768 && v <= 32767);
      if (ok) out[j++] = static_cast<std::uint16_t>(v);
      else ++bad;
    }
  };
  while (i + 16 <= n) {
    __m256i v0, v1;
    bool fast = k.conv8(q, v0) && k.conv8(q + 8 * S, v1);
    if (fast) {
      __m256i in0, in1;
      if constexpr (U16) {
        in0 = _mm256_cmpeq_epi32(_mm256_min_epu32(v0, c65535), v0);
        in1 = _mm256_cmpeq_epi32(_mm256_min_epu32(v1, c65535), v1);
      } else {
        const __m256i w0 = _mm256_add_epi32(v0, c32768), w1 = _mm256_add_epi32(v1, c32768);
        in0 = _mm256_cmpeq_epi32(_mm256_min_epu32(w0, c65535), w0);
        in1 = _mm256_cmpeq_epi32(_mm256_min_epu32(w1, c65535), w1);
      }
      fast = _mm256_movemask_epi8(_mm256_and_si256(in0, in1)) == -1;
    }
    if (fast) {
      const __m256i pk = U16 ? _mm256_packus_epi32(v0, v1) : _mm256_packs_epi32(v0, v1);
      _mm256_storeu_si256(reinterpret_cast<__m256i*>(out + j), _mm256_permute4x64_epi64(pk, 0xD8));
      j += 16;
      q += 16 * S;
    } else {
      scalar(16);
    }
    i += 16;
  }
  scalar(n - i);
  return j;
}
#endif

struct IntSetup {
  string name;
  int sgn;                               // 0 unsigned, 1 half the tokens carry '-', 2 every token '-', 3 every token '+' or '-' (fixed width)
  std::function<unsigned(Rng&)> digits;  // digit count of the next token
  std::uint32_t cap = 0;                 // when set: largest value generated (16-bit rows use 32767 so every token is in range)
};
Data make_int_data(const IntSetup& s, size_t bytes) {
  Rng r(0x5EED0007u ^ std::hash<string>()(s.name));
  Data d;
  d.buf.reserve(bytes + 4096);
  while (d.buf.size() < bytes) {
    const unsigned nd = s.digits(r);
    const std::uint32_t off = static_cast<std::uint32_t>(d.buf.size());
    const std::uint32_t lo = nd == 1 ? 0u : static_cast<std::uint32_t>(std::pow(10.0, nd - 1) + 0.5);
    const std::uint32_t hi = nd == 10 ? 4294967295u : static_cast<std::uint32_t>(std::pow(10.0, nd) + 0.5) - 1u;
    const std::uint32_t hi2 = s.cap && s.cap < hi ? s.cap : hi;
    if (s.sgn == 1 ? r.below(2) != 0 : s.sgn == 2) d.buf.push_back('-');
    else if (s.sgn == 3) d.buf.push_back(r.below(2) ? '-' : '+');
    d.buf += std::to_string(lo + r.below(hi2 - lo + 1));
    d.units.push_back({off, static_cast<std::uint32_t>(d.buf.size()) - off});
    d.buf.push_back('~');
  }
  d.buf.append(64, '~');
  return d;
}
std::uint32_t int_ref(const char*& p) {  // naive reference conversion of the token at p; advances past '~'
  const bool neg = *p == '-';
  if (*p == '-' || *p == '+') ++p;
  std::uint64_t v = 0;
  while (*p != '~') v = v * 10 + static_cast<unsigned>(*p++ - '0');
  ++p;
  return static_cast<std::uint32_t>(neg ? 0u - static_cast<std::uint32_t>(v) : v);
}
template <class V>
void int_check(const IntSetup& s, const char* name) {
  const Data d = make_int_data(s, 1 << 16);
  std::vector<std::uint32_t> out(d.units.size()), outk(d.units.size()), outw(d.units.size() + 64);
  ints_pass<V, false>(d, out.data());
  ints_pass_known<V, false>(d, outk.data());
  ints_pass_win<V, false>(d, outw.data());
  const char* p = d.buf.data();
  for (std::uint32_t i = 0; i < d.units.size(); ++i) {
    const char* t = p;
    if (int_ref(p) != out[i] || out[i] != outk[i] || out[i] != outw[i]) {
      std::fprintf(stderr, "ints/%s/%s: token %u '%.*s' converted to %u\n", s.name.c_str(), name, i, static_cast<int>(p - t - 1), t, out[i]);
      std::abort();
    }
  }
}
template <class V, bool Press, int Mode>  // Mode: 0 length from a SIMD compare (pointer chain), 1 length given, 2 window mask
void int_row(const string& id, const IntSetup& s, Data& warm, Data& cold) {
  run_row(id, [&](size_t b) { return make_int_data(s, b); },
          [&](const Data& d) {
            static std::vector<std::uint32_t> out;
            if (out.size() < d.units.size() + 64) out.resize(d.units.size() + 64);
            if constexpr (Mode == 0) g_sink_u = ints_pass<V, Press>(d, out.data());
            else if constexpr (Mode == 1) g_sink_u = ints_pass_known<V, Press>(d, out.data());
            else g_sink_u = ints_pass_win<V, Press>(d, out.data());
          },
          [](const Data& d) { return static_cast<double>(d.units.size()); }, &warm, &cold);
}
// All variants of one mode: id = ints/<setup><mode>/<variant>; modes: "" chain, "+p" chain + L1 pressure, "/k" ...
template <bool Press, int Mode>
void int_rows(const string& base, const IntSetup& s, Data& warm, Data& cold) {
  int_row<VLen, Press, Mode>(base + "/len_only", s, warm, cold);
  int_row<VSwarValid, Press, Mode>(base + "/swar_valid", s, warm, cold);
  int_row<VSwarIntNoChk, Press, Mode>(base + "/swar_int_nochk", s, warm, cold);
  int_row<VSwarNov, Press, Mode>(base + "/swar_nov", s, warm, cold);
  int_row<VSwar8Flat, Press, Mode>(base + "/swar8_flat", s, warm, cold);
  int_row<VSwar8Nx, Press, Mode>(base + "/swar8_nx", s, warm, cold);
  int_row<VSwar8Hd, Press, Mode>(base + "/swar8_hd", s, warm, cold);
  int_row<VSwar4x2, Press, Mode>(base + "/swar4x2", s, warm, cold);
  int_row<VT4Swar, Press, Mode>(base + "/t4_swar", s, warm, cold);
  int_row<VSwar8NxV, Press, Mode>(base + "/swar8_nx_v", s, warm, cold);
  int_row<VSwar8HdV, Press, Mode>(base + "/swar8_hd_v", s, warm, cold);
  int_row<VLutT4, Press, Mode>(base + "/lut_t4", s, warm, cold);
  int_row<VLutT4V, Press, Mode>(base + "/lut_t4_v", s, warm, cold);
  int_row<VLutT3, Press, Mode>(base + "/lut_t3", s, warm, cold);
  int_row<VLutT2, Press, Mode>(base + "/lut_t2", s, warm, cold);
  int_row<VLutP5, Press, Mode>(base + "/lut_p5x2", s, warm, cold);
  if constexpr (!Press) int_row<VUMap, Press, Mode>(base + "/umap", s, warm, cold);
}
#if HL7CORE_NUMBER_WINDOW32
template <unsigned L, int Var, int Mode>
void simd_row(const string& id, const IntSetup& s, Data& warm, Data& cold) {
  {  // exactness against the naive reference on a small data set
    const Data d = make_int_data(s, 1 << 16);
    std::vector<std::uint32_t> out(d.units.size() + 8);
    simd_pass<L, Var, Mode>(d, out.data());
    const char* p = d.buf.data();
    for (std::size_t i = 0; i < d.units.size(); ++i)
      if (int_ref(p) != out[i]) {
        std::fprintf(stderr, "%s: token %zu converted to %u\n", id.c_str(), i, out[i]);
        std::abort();
      }
  }
  run_row(id, [&](size_t b) { return make_int_data(s, b); },
          [&](const Data& d) {
            static std::vector<std::uint32_t> out;
            if (out.size() < d.units.size() + 8) out.resize(d.units.size() + 8);
            g_sink_u = simd_pass<L, Var, Mode>(d, out.data());
          },
          [](const Data& d) { return static_cast<double>(d.units.size()); }, &warm, &cold);
}
template <unsigned L, int Mode>
void simd_rows(const IntSetup& s, Data& warm, Data& cold) {
  const string b = "ints/" + s.name + "+k/";
  if constexpr (L <= 4) {
    simd_row<L, 0, Mode>(b + "simd_l8", s, warm, cold);
  } else {
    simd_row<L, 0, Mode>(b + "simd_d0", s, warm, cold);
    simd_row<L, 1, Mode>(b + "simd_d1", s, warm, cold);
    simd_row<L, 2, Mode>(b + "simd_d1b", s, warm, cold);
  }
}
// uniform shapes: u<N> unsigned (L = N), n<N> all '-' (mode 1, L = N + 1), p<N> '+'/'-' per token (mode 2, L = N + 1)
void simd_dispatch(const IntSetup& s, Data& warm, Data& cold) {
  if (s.name.size() != 2 || s.name[1] < '1' || s.name[1] > '8') return;
  const unsigned N = static_cast<unsigned>(s.name[1] - '0');
  if (s.name[0] == 'u') {
    switch (N) {
      case 1: simd_rows<1, 0>(s, warm, cold); break;
      case 2: simd_rows<2, 0>(s, warm, cold); break;
      case 3: simd_rows<3, 0>(s, warm, cold); break;
      case 4: simd_rows<4, 0>(s, warm, cold); break;
      case 5: simd_rows<5, 0>(s, warm, cold); break;
      case 6: simd_rows<6, 0>(s, warm, cold); break;
      case 7: simd_rows<7, 0>(s, warm, cold); break;
      default: simd_rows<8, 0>(s, warm, cold); break;
    }
  } else if (s.name[0] == 'n') {
    switch (N) {
      case 1: simd_rows<2, 1>(s, warm, cold); break;
      case 2: simd_rows<3, 1>(s, warm, cold); break;
      case 3: simd_rows<4, 1>(s, warm, cold); break;
      case 4: simd_rows<5, 1>(s, warm, cold); break;
      case 5: simd_rows<6, 1>(s, warm, cold); break;
      case 6: simd_rows<7, 1>(s, warm, cold); break;
      case 7: simd_rows<8, 1>(s, warm, cold); break;
      default: break;
    }
  } else if (s.name[0] == 'p') {
    switch (N) {
      case 1: simd_rows<2, 2>(s, warm, cold); break;
      case 2: simd_rows<3, 2>(s, warm, cold); break;
      case 3: simd_rows<4, 2>(s, warm, cold); break;
      case 4: simd_rows<5, 2>(s, warm, cold); break;
      case 5: simd_rows<6, 2>(s, warm, cold); break;
      case 6: simd_rows<7, 2>(s, warm, cold); break;
      case 7: simd_rows<8, 2>(s, warm, cold); break;
      default: break;
    }
  }
}
#endif
// ---- 16-bit typed output (int16_t / uint16_t): scalar (validating converter + range test, dense stores) and SIMD ------------------
template <class V, bool U16>
std::size_t ints_pass16(const Data& d, std::uint16_t* out, std::uint64_t& bad) {
  const char* const base = d.buf.data();
  const std::size_t n = d.units.size();
  std::size_t j = 0;
  for (std::size_t i = 0; i < n; ++i) {
    const char* const p = base + d.units[i].off;
    const unsigned tl = d.units[i].len;
    const unsigned neg = *p == '-', sg = neg | (*p == '+');
    const std::uint64_t u = V::run(p + sg, tl - sg);
    const std::int64_t sv = neg ? -static_cast<std::int64_t>(u) : static_cast<std::int64_t>(u);
    const bool ok = u != 0xFFFFFFFFull && (U16 ? (sv >= 0 && sv <= 65535) : (sv >= -32768 && sv <= 32767));
    if (ok) out[j++] = static_cast<std::uint16_t>(sv);
    else ++bad;
  }
  return j;
}
// Naive reference: dense values of the tokens that are plain integers in range, bad = the others.
template <bool U16>
std::size_t ref16(const Data& d, std::vector<std::uint16_t>& out, std::uint64_t& bad) {
  out.clear();
  bad = 0;
  for (const Unit& u : d.units) {
    const char* p = d.buf.data() + u.off;
    const char* const e = p + u.len;
    bool neg = false, ok = p != e;
    if (*p == '-' || *p == '+') neg = *p++ == '-', ok = p != e;
    std::int64_t v = 0;
    for (; p != e; ++p) {
      if (static_cast<unsigned>(*p - '0') > 9) ok = false;
      else v = v * 10 + (*p - '0');
    }
    if (neg) v = -v;
    ok = ok && (U16 ? (v >= 0 && v <= 65535) : (v >= -32768 && v <= 32767));
    if (ok) out.push_back(static_cast<std::uint16_t>(v));
    else ++bad;
  }
  return out.size();
}
template <class V, bool U16>
void row16(const string& id, const IntSetup& s, Data& warm, Data& cold) {
  {
    const Data d = make_int_data(s, 1 << 16);
    std::vector<std::uint16_t> out(d.units.size() + 16), ref;
    std::uint64_t bad = 0, rbad = 0;
    const std::size_t m = ints_pass16<V, U16>(d, out.data(), bad);
    ref16<U16>(d, ref, rbad);
    if (m != ref.size() || bad != rbad || !std::equal(ref.begin(), ref.end(), out.begin())) {
      std::fprintf(stderr, "%s: typed output differs from the reference\n", id.c_str());
      std::abort();
    }
  }
  run_row(id, [&](size_t b) { return make_int_data(s, b); },
          [&](const Data& d) {
            static std::vector<std::uint16_t> out;
            if (out.size() < d.units.size() + 16) out.resize(d.units.size() + 16);
            std::uint64_t bad = 0;
            g_sink_u = ints_pass16<V, U16>(d, out.data(), bad) + bad;
          },
          [](const Data& d) { return static_cast<double>(d.units.size()); }, &warm, &cold);
}
#if HL7CORE_NUMBER_WINDOW32
// SIMD typed kernel, checked on clean data and on data with corrupted tokens (a bad digit, an all-9 token, a flipped sign).
template <unsigned L, int Mode, bool U16>
void simd16_row(const string& id, const IntSetup& s, Data& warm, Data& cold) {
  {
    Data d = make_int_data(s, 1 << 17);
    for (int pass = 0; pass < 2; ++pass) {
      if (pass == 1)
        for (std::size_t t = 0; t < d.units.size(); ++t) {
          char* tok = d.buf.data() + d.units[t].off;
          const unsigned len = d.units[t].len, sg = Mode != 0;
          if (t % 53 == 5) tok[len - 1] = 'x';
          else if (t % 71 == 7) std::memset(tok + sg, '9', len - sg);
          else if (Mode != 0 && t % 89 == 3) tok[0] = tok[0] == '-' ? '+' : '-';
        }
      std::vector<std::uint16_t> out(d.units.size() + 16), ref;
      std::uint64_t bad = 0, rbad = 0;
      const std::size_t m = simd_pass16<L, 1, Mode, U16>(d, out.data(), bad);
      ref16<U16>(d, ref, rbad);
      if (m != ref.size() || bad != rbad || !std::equal(ref.begin(), ref.end(), out.begin())) {
        std::fprintf(stderr, "%s: SIMD typed output differs from the reference (%s data): stored %zu/%zu bad %llu/%llu\n", id.c_str(),
                     pass ? "corrupted" : "clean", m, ref.size(), static_cast<unsigned long long>(bad), static_cast<unsigned long long>(rbad));
        std::abort();
      }
    }
  }
  run_row(id, [&](size_t b) { return make_int_data(s, b); },
          [&](const Data& d) {
            static std::vector<std::uint16_t> out;
            if (out.size() < d.units.size() + 16) out.resize(d.units.size() + 16);
            std::uint64_t bad = 0;
            g_sink_u = simd_pass16<L, 1, Mode, U16>(d, out.data(), bad) + bad;
          },
          [](const Data& d) { return static_cast<double>(d.units.size()); }, &warm, &cold);
}
template <unsigned L, int Mode>
void simd16_rows(const IntSetup& s, Data& warm, Data& cold) {
  const string b = "ints/" + s.name + "+k16/";
  simd16_row<L, Mode, false>(b + "simd16s", s, warm, cold);
  if constexpr (Mode == 0) simd16_row<L, Mode, true>(b + "simd16u", s, warm, cold);  // negative tokens are bad for uint16
}
// a<N>: unsigned N digits (L = N); b<N>: every token '-' (L = N + 1); c<N>: '+'/'-' per token (L = N + 1); values <= 32767
void simd16_dispatch(const IntSetup& s, Data& warm, Data& cold) {
  if (s.name.size() != 2 || s.name[1] < '1' || s.name[1] > '5') return;
  const unsigned N = static_cast<unsigned>(s.name[1] - '0');
  if (s.name[0] == 'a') {
    switch (N) {
      case 1: simd16_rows<1, 0>(s, warm, cold); break;
      case 2: simd16_rows<2, 0>(s, warm, cold); break;
      case 3: simd16_rows<3, 0>(s, warm, cold); break;
      case 4: simd16_rows<4, 0>(s, warm, cold); break;
      default: simd16_rows<5, 0>(s, warm, cold); break;
    }
  } else if (s.name[0] == 'b') {
    switch (N) {
      case 1: simd16_rows<2, 1>(s, warm, cold); break;
      case 2: simd16_rows<3, 1>(s, warm, cold); break;
      case 3: simd16_rows<4, 1>(s, warm, cold); break;
      case 4: simd16_rows<5, 1>(s, warm, cold); break;
      default: simd16_rows<6, 1>(s, warm, cold); break;
    }
  } else if (s.name[0] == 'c') {
    switch (N) {
      case 1: simd16_rows<2, 2>(s, warm, cold); break;
      case 2: simd16_rows<3, 2>(s, warm, cold); break;
      case 3: simd16_rows<4, 2>(s, warm, cold); break;
      case 4: simd16_rows<5, 2>(s, warm, cold); break;
      default: simd16_rows<6, 2>(s, warm, cold); break;
    }
  }
}
#endif
void bench_ints16(const IntSetup& s, Data& warm, Data& cold) {
  const string b = "ints/" + s.name + "+k16/";
  row16<VSwarValid, false>(b + "swar_valid_16", s, warm, cold);
  row16<VSwar8HdV, false>(b + "swar8_hd_v_16", s, warm, cold);
  row16<VLutT4V, false>(b + "lut_t4_v_16", s, warm, cold);
#if HL7CORE_NUMBER_WINDOW32
  simd16_dispatch(s, warm, cold);
#endif
}

// ---- production decode_ints over the whole buffer (one big field: sniff, lock, block fallback, scalar tier, tails) ---------------
template <class I>
void prod_row(const string& id, const IntSetup& s, Data& warm, Data& cold) {
  {  // against a naive reference on a small data set
    const Data d = make_int_data(s, 1 << 16);
    std::vector<I> out(d.units.size() + 16), ref;
    IntCount c;
    const std::size_t m = decode_ints<I>(string_view(d.buf.data(), d.buf.size()), Separators{}, out.data(), out.size(), c);
    std::size_t bad = 0;
    for (const Unit& u : d.units) {
      const char* p = d.buf.data() + u.off;
      const char* const e = p + u.len;
      bool neg = false, ok = p != e;
      if (*p == '-' || *p == '+') neg = *p++ == '-', ok = p != e;
      long long v = 0;
      for (; p != e; ++p) {
        if (static_cast<unsigned>(*p - '0') > 9) ok = false;
        else v = v * 10 + (*p - '0');
      }
      if (neg) v = -v;
      ok = ok && v >= static_cast<long long>(std::numeric_limits<I>::min()) && v <= static_cast<long long>(std::numeric_limits<I>::max());
      if (ok) ref.push_back(static_cast<I>(v));
      else ++bad;
    }
    if (m != ref.size() || c.bad != bad || c.parsed != ref.size() || !std::equal(ref.begin(), ref.end(), out.begin())) {
      std::fprintf(stderr, "%s: decode_ints differs from the reference (stored %zu/%zu bad %zu/%zu)\n", id.c_str(), m, ref.size(), c.bad, bad);
      std::abort();
    }
  }
  run_row(id, [&](size_t b) { return make_int_data(s, b); },
          [&](const Data& d) {
            static std::vector<I> out;
            if (out.size() < d.units.size() + 16) out.resize(d.units.size() + 16);
            IntCount c;
            g_sink_u = decode_ints<I>(string_view(d.buf.data(), d.buf.size()), Separators{}, out.data(), out.size(), c) + c.bad;
          },
          [](const Data& d) { return static_cast<double>(d.units.size()); }, &warm, &cold);
}
void prod_rows(const IntSetup& s, Data& warm, Data& cold) {
  const string b = "ints/" + s.name + "+kd/";
  if (s.cap) {  // 16-bit setups
    prod_row<std::int16_t>(b + "prod_i16", s, warm, cold);
    if (s.sgn == 0) prod_row<std::uint16_t>(b + "prod_u16", s, warm, cold);
  } else {
    if (s.name != "u10") prod_row<std::int32_t>(b + "prod_i32", s, warm, cold);
    if (s.sgn == 0) prod_row<std::uint32_t>(b + "prod_u32", s, warm, cold);
  }
}

template <class V>
void valid_check(const char* name) {  // a bad byte anywhere in a 1..10 digit token must give the flag value 0xFFFFFFFF
  static const char bad[] = {'x', ':', '/', ' ', '-', '.', '\0'};
  for (unsigned n = 1; n <= 10; ++n)
    for (unsigned pos = 0; pos < n; ++pos)
      for (const char c : bad) {
        char b[48];
        std::memset(b, '~', sizeof b);
        for (unsigned i = 0; i < n; ++i) b[i] = static_cast<char>('0' + (i * 7 + 3) % 10);
        b[pos] = c;
        if (V::run(b, n) != 0xFFFFFFFFull) {
          std::fprintf(stderr, "%s: n=%u bad byte 0x%02x at %u not flagged\n", name, n, static_cast<unsigned>(static_cast<unsigned char>(c)), pos);
          std::abort();
        }
      }
}
void bench_ints() {
  valid_check<VSwarValid>("swar_valid");
  valid_check<VSwar8NxV>("swar8_nx_v");
  valid_check<VSwar8HdV>("swar8_hd_v");
  valid_check<VLutT4V>("lut_t4_v");
  std::vector<IntSetup> setups;
  for (unsigned n = 1; n <= 10; ++n) setups.push_back({"u" + std::to_string(n), 0, [n](Rng&) { return n; }});
  for (unsigned n = 1; n <= 9; ++n) setups.push_back({"s" + std::to_string(n), 1, [n](Rng&) { return n; }});
  for (unsigned n = 1; n <= 7; ++n) setups.push_back({"n" + std::to_string(n), 2, [n](Rng&) { return n; }});  // all '-': locked sign
  for (unsigned n = 1; n <= 7; ++n) setups.push_back({"p" + std::to_string(n), 3, [n](Rng&) { return n; }});  // '+'/'-' per token
  for (unsigned n = 1; n <= 5; ++n) setups.push_back({"a" + std::to_string(n), 0, [n](Rng&) { return n; }, 32767u});  // 16-bit rows: unsigned,
  for (unsigned n = 1; n <= 5; ++n) setups.push_back({"b" + std::to_string(n), 2, [n](Rng&) { return n; }, 32767u});  // every '-',
  for (unsigned n = 1; n <= 5; ++n) setups.push_back({"c" + std::to_string(n), 3, [n](Rng&) { return n; }, 32767u});  // '+'/'-' per token
  setups.push_back({"mix1-5", 0, [](Rng& r) { return r.range(1, 5); }});
  setups.push_back({"mix1-8", 0, [](Rng& r) { return r.range(1, 8); }});
  setups.push_back({"mix1-5s", 1, [](Rng& r) { return r.range(1, 5); }});
  for (const IntSetup& s : setups) {
    int_check<VSwarValid>(s, "swar_valid");
    int_check<VSwarIntNoChk>(s, "swar_int_nochk");
    int_check<VSwarNov>(s, "swar_nov");
    int_check<VSwar8Flat>(s, "swar8_flat");
    int_check<VSwar8Nx>(s, "swar8_nx");
    int_check<VSwar8Hd>(s, "swar8_hd");
    int_check<VSwar4x2>(s, "swar4x2");
    int_check<VT4Swar>(s, "t4_swar");
    int_check<VSwar8NxV>(s, "swar8_nx_v");
    int_check<VSwar8HdV>(s, "swar8_hd_v");
    int_check<VLutT4>(s, "lut_t4");
    int_check<VLutT4V>(s, "lut_t4_v");
    int_check<VLutT3>(s, "lut_t3");
    int_check<VLutT2>(s, "lut_t2");
    int_check<VLutP5>(s, "lut_p5x2");
    int_check<VUMap>(s, "umap");
    Data warm, cold;
    if (s.cap) {  // 16-bit typed setups only run the typed rows
      bench_ints16(s, warm, cold);
      prod_rows(s, warm, cold);
      continue;
    }
    prod_rows(s, warm, cold);
    int_rows<false, 1>("ints/" + s.name + "+k", s, warm, cold);    // length given: conversion throughput
    int_rows<true, 1>("ints/" + s.name + "+kp", s, warm, cold);    // length given + L1 pressure
    int_rows<false, 2>("ints/" + s.name + "+w", s, warm, cold);    // length from a 32-byte window's separator mask
    int_rows<false, 0>("ints/" + s.name, s, warm, cold);           // length from a SIMD compare per token (pointer chain)
#if HL7CORE_NUMBER_WINDOW32
    simd_dispatch(s, warm, cold);
#endif
    int_rows<true, 0>("ints/" + s.name + "+p", s, warm, cold);     // chain + L1 pressure
  }
}
// ---- S3b B0: scalar decimal -> float (candidates for the decode_floats scalar tier), cycles per token ------------------------------
// Tokens are [-]digits.digits with at most 12 digits; the sign is handled by the pass (as ints_pass), the variant converts the unsigned
// body. A value is exact when it has <= 8 digits and a mantissa <= 2^24: float(m) / 10^f is then the correctly rounded float of the decimal
// (what from_chars gives); every other token falls back to from_chars (no variant rejects a valid token).
constexpr float kPow10f[] = {1e0f, 1e1f, 1e2f, 1e3f, 1e4f, 1e5f, 1e6f, 1e7f, 1e8f, 1e9f, 1e10f};
HL7CORE_NOINLINE float float_fallback(const char* t, unsigned n) {
  float v = 0;
  std::from_chars(t, t + n, v);
  return v;
}
struct FFromChars {  // std::from_chars<float> for every token
  static float run(const char* t, unsigned n) {
    float v = 0;
    std::from_chars(t, t + n, v);
    return v;
  }
};
struct FByte {  // byte loop (the shape of the double fast path), float division
  static float run(const char* t, unsigned n) {
    std::uint32_t m = 0;
    unsigned nd = 0, fr = 0;
    bool dot = false;
    for (unsigned i = 0; i < n; ++i) {
      const unsigned d = static_cast<unsigned char>(t[i]) - static_cast<unsigned>('0');
      if (d <= 9) {
        m = m * 10 + d;
        ++nd;
        fr += dot;
      } else if (t[i] == '.' && !dot) {
        dot = true;
      } else {
        return float_fallback(t, n);
      }
    }
    if (nd - 1 >= 8 || m > (1u << 24)) return float_fallback(t, n);
    return static_cast<float>(m) / kPow10f[fr];
  }
};
struct FSwar {  // 8-byte word: dot found by a SWAR byte compare, removed by shifting the digits after it down, SWAR validity + value
  static float run(const char* t, unsigned n) {
    if (n > 8) return float_fallback(t, n);
    std::uint64_t w;
    std::memcpy(&w, t, 8);
    const std::uint64_t x = w ^ 0x2E2E2E2E2E2E2E2Eull;  // '.' bytes become 0
    const std::uint64_t z = ~(((x & 0x7F7F7F7F7F7F7F7Full) + 0x7F7F7F7F7F7F7F7Full) | x) & 0x8080808080808080ull;
    const std::uint64_t zm = z & (((std::uint64_t{1} << (8 * n & 63)) - 1) | (n == 8 ? ~std::uint64_t{0} : 0));
    const unsigned k = static_cast<unsigned>(std::countr_zero(zm)) >> 3;  // dot byte index, 8 when none
    const unsigned dot = k < 8;
    const std::uint64_t lo = (std::uint64_t{1} << (8 * k & 63)) - 1;
    const std::uint64_t w2 = dot ? (w & lo) | (((w >> (8 * k)) >> 8) << (8 * k)) : w;
    const unsigned nd = n - dot, fr = dot ? n - 1 - k : 0;
    if (nd - 1 >= 8) return float_fallback(t, n);  // no digit at all
    const std::uint64_t y = (w2 ^ 0x3030303030303030ull) << (8 * (8 - nd));
    if (!detail::digits_ok8(y)) return float_fallback(t, n);
    const std::uint64_t m = detail::swar_value(y);
    if (m > (1u << 24)) return float_fallback(t, n);
    return static_cast<float>(static_cast<std::int32_t>(m)) / kPow10f[fr];
  }
};

struct FloatSetup {
  string name;
  int sgn;                                  // 0 unsigned, 1 half the tokens '-', 2 every token '-'
  std::function<void(Rng&, string&)> body;  // appends the next token without its sign
  unsigned digits;                          // nominal digit count (reporting)
};
void add_dec(Rng& r, unsigned a, unsigned b, string& o) {  // a integer digits (no leading zero unless a == 1), '.', b fraction digits
  for (unsigned i = 0; i < a; ++i) o.push_back(static_cast<char>('0' + (i == 0 && a > 1 ? 1 + r.below(9) : r.below(10))));
  if (b) {
    o.push_back('.');
    for (unsigned i = 0; i < b; ++i) o.push_back(static_cast<char>('0' + r.below(10)));
  }
}
Data make_float_data(const FloatSetup& s, size_t bytes) {
  Rng r(0x5EED0009u ^ std::hash<string>()(s.name));
  Data d;
  d.buf.reserve(bytes + 4096);
  while (d.buf.size() < bytes) {
    const std::uint32_t off = static_cast<std::uint32_t>(d.buf.size());
    if (s.sgn == 1 ? r.below(2) != 0 : s.sgn == 2) d.buf.push_back('-');
    s.body(r, d.buf);
    d.units.push_back({off, static_cast<std::uint32_t>(d.buf.size()) - off});
    d.buf.push_back('~');
  }
  d.buf.append(64, '~');
  return d;
}
template <class V>
std::uint64_t floats_pass_known(const Data& d, float* out) {
  const char* const base = d.buf.data();
  const std::size_t n = d.units.size();
  for (std::size_t i = 0; i < n; ++i) {
    const char* const p = base + d.units[i].off;
    const unsigned tl = d.units[i].len;
    const unsigned neg = *p == '-';
    out[i] = std::bit_cast<float>(std::bit_cast<std::uint32_t>(V::run(p + neg, tl - neg)) | (neg << 31));
  }
  return static_cast<std::uint64_t>(out[n / 2]);
}
template <class V>
std::uint64_t floats_pass(const Data& d, float* out) {  // token length from a 16-byte compare per token (pointer chain)
  const char* p = d.buf.data();
  const std::size_t n = d.units.size();
  const __m128i sep = _mm_set1_epi8('~');
  for (std::size_t i = 0; i < n; ++i) {
    const unsigned tl = static_cast<unsigned>(std::countr_zero(
        static_cast<unsigned>(_mm_movemask_epi8(_mm_cmpeq_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i*>(p)), sep)))));
    const unsigned neg = *p == '-';
    out[i] = std::bit_cast<float>(std::bit_cast<std::uint32_t>(V::run(p + neg, tl - neg)) | (neg << 31));
    p += tl + 1;
  }
  return static_cast<std::uint64_t>(out[n / 2]);
}
template <class V>
void float_check(const FloatSetup& s, const char* name) {  // bit-identical to from_chars on the whole token
  const Data d = make_float_data(s, 1 << 16);
  std::vector<float> a(d.units.size() + 64), b(d.units.size() + 64);
  floats_pass_known<V>(d, a.data());
  floats_pass<V>(d, b.data());
  for (std::size_t i = 0; i < d.units.size(); ++i) {
    const char* t = d.buf.data() + d.units[i].off;
    float ref = 0;
    std::from_chars(t, t + d.units[i].len, ref);
    if (std::bit_cast<std::uint32_t>(ref) != std::bit_cast<std::uint32_t>(a[i]) ||
        std::bit_cast<std::uint32_t>(ref) != std::bit_cast<std::uint32_t>(b[i])) {
      std::fprintf(stderr, "floats/%s/%s: token %zu '%.*s' gives %.9g / %.9g, from_chars %.9g\n", s.name.c_str(), name, i,
                   static_cast<int>(d.units[i].len), t, a[i], b[i], ref);
      std::abort();
    }
  }
}
template <class V, bool Known>
void float_row(const string& id, const FloatSetup& s, Data& warm, Data& cold) {
  run_row(id, [&](size_t b) { return make_float_data(s, b); },
          [&](const Data& d) {
            static std::vector<float> out;
            if (out.size() < d.units.size() + 64) out.resize(d.units.size() + 64);
            g_sink_u = Known ? floats_pass_known<V>(d, out.data()) : floats_pass<V>(d, out.data());
          },
          [](const Data& d) { return static_cast<double>(d.units.size()); }, &warm, &cold);
}
// production decode_floats over the whole buffer (one big field), against from_chars token by token
template <SimdTier T>
void float_prod_row(const string& id, const FloatSetup& s, Data& warm, Data& cold) {
  {
    const Data d = make_float_data(s, 1 << 16);
    std::vector<float> out(d.units.size() + 16);
    NumberCounts c;
    const std::size_t m = detail::decode_floats_impl<T>(string_view(d.buf.data(), d.buf.size()), Separators{}, out.data(), out.size(), c);
    std::vector<float> ref;
    std::size_t wide = 0;   // tokens the D2 range rules refuse (ref_f32 is the reference: from_chars bits for the rest)
    for (const Unit& u : d.units) {
      const auto r = detail::ref_f32(string_view(d.buf.data() + u.off, u.len));
      if (r.verdict == Verdict::ok) ref.push_back(r.value);
      else if (r.verdict == Verdict::too_wide) ref.push_back(r.value), ++wide;
    }
    bool same = m == ref.size() && c.parsed == ref.size() && c.too_wide == wide && c.bad == d.units.size() - ref.size();
    for (std::size_t i = 0; same && i < m; ++i) same = std::bit_cast<std::uint32_t>(out[i]) == std::bit_cast<std::uint32_t>(ref[i]);
    if (!same) {
      std::fprintf(stderr, "%s: decode_floats differs from from_chars (stored %zu/%zu)\n", id.c_str(), m, ref.size());
      std::abort();
    }
  }
  run_row(id, [&](size_t b) { return make_float_data(s, b); },
          [&](const Data& d) {
            static std::vector<float> out;
            if (out.size() < d.units.size() + 16) out.resize(d.units.size() + 16);
            NumberCounts c;
            g_sink_u = detail::decode_floats_impl<T>(string_view(d.buf.data(), d.buf.size()), Separators{}, out.data(), out.size(), c) + c.bad;
          },
          [](const Data& d) { return static_cast<double>(d.units.size()); }, &warm, &cold);
}
void bench_floats() {
  std::vector<FloatSetup> setups;
  // fu<d>: d digits (sign excluded), unsigned, fraction 1 digit for d = 2, else 2; fs<d>: half '-'; fn<d>: every '-' with 3 fraction digits (d >= 4)
  for (unsigned dg = 2; dg <= 8; ++dg) {
    const unsigned b = dg == 2 ? 1 : 2;
    setups.push_back({"fu" + std::to_string(dg), 0, [dg, b](Rng& r, string& o) { add_dec(r, dg - b, b, o); }, dg});
    setups.push_back({"fs" + std::to_string(dg), 1, [dg, b](Rng& r, string& o) { add_dec(r, dg - b, b, o); }, dg});
  }
  for (unsigned dg = 4; dg <= 8; ++dg)
    setups.push_back({"fn" + std::to_string(dg), 2, [dg](Rng& r, string& o) { add_dec(r, dg - 3, 3, o); }, dg});
  for (const unsigned dg : {9u, 12u})  // beyond the exact-float limit: the fallback tier
    setups.push_back({"fl" + std::to_string(dg), 0, [dg](Rng& r, string& o) { add_dec(r, dg - 2, 2, o); }, dg});
  setups.push_back({"fmix-i1-4", 0, [](Rng& r, string& o) { add_dec(r, r.range(1, 4), 2, o); }, 4});            // variable integer part, 2 fraction digits
  setups.push_back({"fmix-var", 1, [](Rng& r, string& o) { add_dec(r, r.range(1, 3), r.range(1, 4), o); }, 4});  // variable both, half signed
  setups.push_back({"fmix-di", 1, [](Rng& r, string& o) {                                                         // integers and decimals mixed
                      if (r.below(2)) add_dec(r, r.range(1, 5), 0, o);
                      else add_dec(r, r.range(1, 3), r.range(1, 3), o);
                    }, 4});
  setups.push_back({"fover", 0, [](Rng& r, string& o) { add_dec(r, r.range(1, 7), 1, o); }, 6});  // 2-8 digits: many above 2^24
  for (const FloatSetup& s : setups) {
    float_check<FFromChars>(s, "from_chars");
    float_check<FByte>(s, "byte");
    float_check<FSwar>(s, "swar");
    Data warm, cold;
    float_row<FFromChars, true>("floats/" + s.name + "+k/from_chars", s, warm, cold);
    float_row<FByte, true>("floats/" + s.name + "+k/byte", s, warm, cold);
    float_row<FSwar, true>("floats/" + s.name + "+k/swar", s, warm, cold);
    float_prod_row<detail::kF32Tier>("floats/" + s.name + "+kd/prod_f32", s, warm, cold);
    float_prod_row<SimdTier::scalar>("floats/" + s.name + "+kd/prod_f32_scalar", s, warm, cold);
    float_row<FFromChars, false>("floats/" + s.name + "/from_chars", s, warm, cold);
    float_row<FByte, false>("floats/" + s.name + "/byte", s, warm, cold);
    float_row<FSwar, false>("floats/" + s.name + "/swar", s, warm, cold);
  }
}
#else
void bench_ints() { std::puts("ints: needs BMI2 (-march=x86-64-v3)"); }
void bench_floats() {}
#endif

// ---- S3a C0: tiny fields (under 16 bytes), cycles per field --------------------------------------------------------------------------
// Independent fields in one buffer ('|' after each, as in a message), one API call per field: the per-field fixed cost shows in the
// 1-token rows, the per-token cost in the n-token sweep (t<n>d1: n one-digit tokens, 2n-1 bytes). Rows tiny/<setup>/<api>:
// cb = for_each_number_f64 (callback), bulk = decode_numbers_f64, i16 / i32 = decode_ints, f32 = decode_floats.
struct TinySetup {
  string name;
  unsigned tokens;                          // tokens per field (0: varies)
  bool ints;                                // integer-only fields: the decode_ints rows run too
  std::function<void(Rng&, string&)> field;
};
Data make_tiny_data(const TinySetup& s, size_t bytes) {
  Rng r(0x5EED000Bu ^ std::hash<string>()(s.name));
  Data d;
  d.buf.reserve(bytes + 4096);
  while (d.buf.size() < bytes) {
    const std::uint32_t off = static_cast<std::uint32_t>(d.buf.size());
    string f;
    s.field(r, f);
    d.buf += f;
    d.units.push_back({off, static_cast<std::uint32_t>(f.size())});
    d.buf.push_back('|');
  }
  d.buf.append(64, ' ');
  return d;
}
std::uint64_t tiny_pass_cb(const Data& d) {
  const Separators sp;
  double sum = 0;
  std::uint64_t n = 0;
  for (const Unit& u : d.units) n += for_each_number_f64(d.view(u), sp, [&](double v) { sum += v; }).parsed;
  g_sink_d = sum;
  return n;
}
std::uint64_t tiny_pass_bulk(const Data& d) {
  const Separators sp;
  double out[64];
  std::uint64_t n = 0;
  NumberCounts c;
  for (const Unit& u : d.units) n += decode_numbers_f64(d.view(u), sp, out, 64, c) + c.bad;
  g_sink_d = out[0];
  return n;
}
template <class I>
std::uint64_t tiny_pass_ints(const Data& d) {
  const Separators sp;
  I out[64];
  std::uint64_t n = 0;
  IntCount c;
  for (const Unit& u : d.units) n += decode_ints<I>(d.view(u), sp, out, 64, c) + c.bad;
  g_sink_d = out[0];
  return n;
}
std::uint64_t tiny_pass_f32(const Data& d) {
  const Separators sp;
  float out[64];
  std::uint64_t n = 0;
  NumberCounts c;
  for (const Unit& u : d.units) n += decode_floats(d.view(u), sp, out, 64, c) + c.bad;
  g_sink_d = out[0];
  return n;
}
#if HL7CORE_NUMBER_WINDOW32
// Candidate T-e (measured once): the field copied into a zero-padded local with a separator appended, then the float window over the copy.
std::uint64_t tiny_pass_f32_win(const Data& d) {
  const __m256i vrep = _mm256_set1_epi8('~'), vcomp = _mm256_set1_epi8('^');
  float out[64];
  std::uint64_t n = 0;
  for (const Unit& u : d.units) {
    alignas(32) char loc[96] = {};
    std::memcpy(loc, d.buf.data() + u.off, u.len);
    loc[u.len] = '~';
    const char* p = loc;
    std::size_t j = 0;
    NumberCounts c;
    n += detail::floats_window(p, vrep, vcomp, out, j, c);
  }
  g_sink_d = out[0];
  return n;
}
#endif
template <class Pass>
void tiny_row(const string& id, const TinySetup& s, Pass&& pass, Data& warm, Data& cold) {
  run_row(id, [&](size_t b) { return make_tiny_data(s, b); }, pass, [](const Data& d) { return static_cast<double>(d.units.size()); }, &warm, &cold);
}
void bench_tiny() {
  const auto dig = [](Rng& r, unsigned n, string& o, bool lead = false) {
    for (unsigned i = 0; i < n; ++i) o.push_back(static_cast<char>('0' + (i == 0 && lead && n > 1 ? 1 + r.below(9) : r.below(10))));
  };
  std::vector<TinySetup> v;
  v.push_back({"t1d1", 1, true, [dig](Rng& r, string& o) { dig(r, 1, o); }});
  v.push_back({"t1i3", 1, true, [dig](Rng& r, string& o) { dig(r, 3, o, true); }});
  v.push_back({"t1i3s", 1, true, [dig](Rng& r, string& o) { o.push_back('-'); dig(r, 2, o, true); }});
  v.push_back({"t1i6", 1, true, [dig](Rng& r, string& o) { dig(r, 6, o, true); }});
  v.push_back({"t1x4", 1, false, [dig](Rng& r, string& o) { dig(r, 2, o, true); o.push_back('.'); dig(r, 1, o); }});          // 98.6
  v.push_back({"t1x5s", 1, false, [dig](Rng& r, string& o) { o.push_back('-'); dig(r, 1, o); o.push_back('.'); dig(r, 2, o); }});  // -0.85
  v.push_back({"t1x6", 1, false, [dig](Rng& r, string& o) { dig(r, 2, o, true); o.push_back('.'); dig(r, 3, o); }});          // 12.345
  v.push_back({"t1x12", 1, false, [dig](Rng& r, string& o) { dig(r, 6, o, true); o.push_back('.'); dig(r, 5, o); }});         // 12 bytes
  v.push_back({"t2i2", 2, true, [dig](Rng& r, string& o) { dig(r, 2, o, true); o.push_back('~'); dig(r, 2, o, true); }});
  v.push_back({"t2x3", 2, false, [dig](Rng& r, string& o) { dig(r, 1, o); o.push_back('.'); dig(r, 1, o); o.push_back('~'); dig(r, 1, o); o.push_back('.'); dig(r, 1, o); }});
  for (const unsigned n : {1u, 2u, 3u, 4u, 5u, 6u, 8u})  // n one-digit tokens: 1, 3, 5, 7, 9, 11, 15 bytes
    v.push_back({"t" + std::to_string(n) + "d1", n, true, [dig, n](Rng& r, string& o) {
                   for (unsigned i = 0; i < n; ++i) {
                     if (i) o.push_back('~');
                     dig(r, 1, o);
                   }
                 }});
  v.push_back({"t8d1m", 8, true, [dig](Rng& r, string& o) {  // the same with a random separator (repetition or component) per token
                 for (unsigned i = 0; i < 8; ++i) {
                   if (i) o.push_back(r.below(2) ? '~' : '^');
                   dig(r, 1, o);
                 }
               }});
  v.push_back({"tbad", 1, false, [](Rng& r, string& o) { o += r.below(2) ? "abc" : "1e5"; }});
  v.push_back({"tmix", 0, false, [dig](Rng& r, string& o) {  // 1-4 tokens of random shape, at most 15 bytes
                 const unsigned n = r.range(1, 4);
                 for (unsigned i = 0; i < n; ++i) {
                   if (i) o.push_back('~');
                   if (r.below(5) == 0) o.push_back('-');
                   dig(r, r.range(1, 2), o, true);
                   if (r.below(2)) {
                     o.push_back('.');
                     dig(r, r.range(1, 2), o);
                   }
                 }
                 if (o.size() > 15) o.resize(15);
               }});
  for (const TinySetup& s : v) {
    Data warm, cold;
    const string b = "tiny/" + s.name + "/";
    tiny_row(b + "cb", s, tiny_pass_cb, warm, cold);
    tiny_row(b + "bulk", s, tiny_pass_bulk, warm, cold);
    tiny_row(b + "f32", s, tiny_pass_f32, warm, cold);
#if HL7CORE_NUMBER_WINDOW32
    if (s.ints && s.tokens >= 3) tiny_row(b + "f32_win", s, tiny_pass_f32_win, warm, cold);
#endif
    if (s.ints) {
      tiny_row(b + "i16", s, tiny_pass_ints<std::int16_t>, warm, cold);
      tiny_row(b + "i32", s, tiny_pass_ints<std::int32_t>, warm, cold);
    }
  }
}

}  // namespace

int main(int argc, char** argv) {
  for (int i = 1; i < argc; ++i) {
    const string a = argv[i];
    if (a.rfind("--filter=", 0) == 0) g_opt.filter = a.substr(9);
    else if (a.rfind("--warm-mb=", 0) == 0) g_opt.warm_mb = static_cast<size_t>(std::atoi(a.c_str() + 10));
    else if (a.rfind("--cold-mb=", 0) == 0) g_opt.cold_mb = static_cast<size_t>(std::atoi(a.c_str() + 10));
    else if (a.rfind("--reps=", 0) == 0) g_opt.reps = std::atoi(a.c_str() + 7);
    else if (a == "--no-cold") g_opt.cold = false;
    else if (a.rfind("--cpu=", 0) == 0) g_opt.cpu = std::atoi(a.c_str() + 6);
    else { std::fprintf(stderr, "usage: %s [--filter=S] [--warm-mb=N] [--cold-mb=N] [--reps=N] [--no-cold] [--cpu=N]\n", argv[0]); return 2; }
  }
  if (g_opt.cpu >= 0) {
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(g_opt.cpu, &set);
    if (sched_setaffinity(0, sizeof set, &set) != 0) std::perror("sched_setaffinity");
  }
  std::printf("hl7core_simd_bench cpu=%d warm=%zuMB cold=%zuMB reps=%s tsc=%.0f MHz (cycles are TSC ref cycles)\n", g_opt.cpu, g_opt.warm_mb,
               g_opt.cold_mb, g_opt.reps ? std::to_string(g_opt.reps).c_str() : "11/9", tsc_mhz());
  if (g_opt.filter.rfind("split/", 0) == 0) {
    bench_split();
    return 0;
  }
  if (g_opt.filter.rfind("record/", 0) == 0) {
    bench_record();
    return 0;
  }
  if (g_opt.filter.rfind("time/", 0) == 0) {
    bench_time();
    return 0;
  }
  if (g_opt.filter.rfind("escape/", 0) == 0) {
    bench_escape();
    return 0;
  }
  if (g_opt.filter.rfind("tiny/", 0) == 0) {  // a group filter skips the other groups' setup and self-checks
    bench_tiny();
    return 0;
  }
  if (g_opt.filter.rfind("number/", 0) == 0 || g_opt.filter.rfind("/w16", 0) == 0) {
    bench_number();
    return 0;
  }
  if (g_opt.filter.rfind("floats/", 0) == 0) {
    bench_floats();
    return 0;
  }
  bench_number();
  bench_ints();
  bench_floats();
  bench_tiny();
  bench_split();
  bench_record();
  bench_escape();
  bench_time();
  return 0;
}
