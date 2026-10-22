// Micro-benchmarks for the hl7core text layer (plan dynamic-dazzling-rivest, S1): ns/token and TSC cycles/token of
//   number  for_each_number on OBX.5-style text, per regime (token shape x separator)
//   split   for_each_split (memchr) on short component strings
//   record  RecordSplitter::next over a mapped multi-message buffer (LF and CRLF)
//   time    TimeParser::parse on valid timestamps
// Each pass runs over a >= warm-MB buffer (L3-resident after the first pass) and a cold-MB buffer (larger than L3);
// the figure is the median of >= 9 timed passes after one untimed pass. Inputs come from a fixed-seed RNG.
// Cycles are TSC reference cycles (constant rate), not core cycles: under turbo they differ; ns/token is the
// primary figure. To add a variant, append a {name, function} entry to the kXxxVariants list of that benchmark.
// Build: -DHL7CORE_BUILD_MICROBENCH=ON (target hl7core_simd_bench). Usage: hl7core_simd_bench [--filter=SUBSTR]
//   [--warm-mb=N] [--cold-mb=N] [--reps=N] [--no-cold] (a trailing $ anchors the filter at the row end). Row: bench/regime/variant, tokens/pass, warm ns cyc MB/s, cold.
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include <unistd.h>

#if defined(__x86_64__) || defined(__i386__)
#include <x86intrin.h>
#define HAVE_TSC 1
#else
#define HAVE_TSC 0
#endif

#include "hl7core/corpus.hpp"
#include "hl7core/profile.hpp"
#include "hl7core/text.hpp"
#include "hl7core/time.hpp"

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

// ── number: for_each_number ──────────────────────────────────────────────────────────────────────────────────────
using NumFn = size_t (*)(string_view, const Separators&, double&);
struct NumVariant {
  const char* name;
  NumFn fn;
};
// One explicit window variant through the callback (the for_each_number path).
template <detail::NumWin W>
size_t walk_sum(string_view s, const Separators& sp, double& sum) {
  double acc = 0;
  auto f = [&](double v) { acc += v; };
  detail::CallSink<decltype(f)> sink{f};
  const NumberCount c = detail::number_walk_as<W>(s, sp, sink);
  sum += acc;
  return c.parsed + c.bad;
}
// The same variant through the bulk array sink (the decode_numbers path), then a sum over the array.
template <detail::NumWin W>
size_t bulk_sum(string_view s, const Separators& sp, double& sum) {
  static std::vector<double> buf;
  if (buf.size() < s.size() / 2 + 1) buf.resize(s.size() / 2 + 1);
  detail::ArraySink sink{buf.data(), buf.size()};
  const NumberCount c = detail::number_walk_as<W>(s, sp, sink);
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
// stride, batched mask walk, per token; S2); bulk_* = the same through decode_numbers' array sink. Dropped S2
// variants and their numbers: docs/DESIGN.md (DES-024 notes).
const NumVariant kNumberVariants[] = {
    {"w16", walk_sum<detail::NumWin::w16>},
    {"w32", walk_sum<detail::NumWin::w32>},
    {"bulk_w32", bulk_sum<detail::NumWin::w32>},
    {"current", [](string_view s, const Separators& sp, double& sum) -> size_t {
       double acc = 0;
       const NumberCount c = for_each_number(s, sp, [&](double v) { acc += v; });
       sum += acc;
       return c.parsed + c.bad;
     }},
    {"split_ref", [](string_view s, const Separators& sp, double& sum) -> size_t {
       double acc = 0;
       const NumberCount c = detail::for_each_number_split(s, sp, [&](double v) { acc += v; });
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
  v.push_back({"dec_sig3-12", false, [](Rng& r, string& o) {
                 if (r.below(4) == 0) o.push_back('-');
                 const unsigned sig = r.range(3, 12), dot = r.range(1, sig - 1);
                 add_digits(r, dot, o, true);
                 o.push_back('.');
                 add_digits(r, sig - dot, o, false);
               }});
  v.push_back({"short_fields", true, [](Rng& r, string& o) { add_digits(r, r.range(1, 3), o, true); }});
  return v;
}

Data make_number_data(const NumRegime& rg, char sep, size_t bytes) {
  Rng r(0x5EED0001u ^ (static_cast<std::uint64_t>(sep) << 8) ^ std::hash<string>()(rg.name));
  Data d;
  d.buf.reserve(bytes + 8192);
  while (d.buf.size() < bytes) {
    const size_t off = d.buf.size();
    if (rg.short_fields) {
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
// Extension point: add window-walk variants here.
const SplitVariant kSplitVariants[] = {
    {"memchr", [](string_view s, char sep, std::uint64_t& acc) -> size_t {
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
// Extension point: add a SIMD splitter here.
const RecVariant kRecordVariants[] = {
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
};
const RecRegime kRecordRegimes[] = {
    {"adt_lf", "\n", false}, {"adt_crlf", "\r\n", false}, {"wave_lf", "\n", true}, {"wave_crlf", "\r\n", true},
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
      const unsigned len = rg.wave && s == segs - 1 ? 4096 : r.range(20, 90);
      const char* tags[] = {"MSH", "PID", "PV1", "OBR", "OBX", "NTE"};
      t += tags[s % 6];
      t.push_back('|');
      for (unsigned i = 0; i < len; ++i) t.push_back(r.below(12) == 0 ? '|' : static_cast<char>('A' + r.below(26)));
      t += eol;
    }
    t += eol;  // blank line: message boundary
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

// ── time: TimeParser::parse ────────────────────────────────────────────────────────────────────────────────────────
using TimeFn = std::int64_t (*)(const TimeParser&, string_view);  // returns utc_ns (0 on error)
struct TimeVariant {
  const char* name;
  TimeFn fn;
};
// Extension point: add the SIMD digit parse here (needs a way to select it; today only the library parser exists).
const TimeVariant kTimeVariants[] = {
    {"current", [](const TimeParser& tp, string_view s) -> std::int64_t { return tp.parse(s).utc_ns; }},
};

struct TimeRegime {
  const char* name;
  int kind;  // 0 YYYYMMDDHHMMSS+ZZZZ, 1 local 14 digits, 2 with .SSSS fraction + offset, 3 YYYYMMDDHHMM, 4 YYYYMMDD
};
const TimeRegime kTimeRegimes[] = {
    {"ts14_offset", 0}, {"ts14_local_NY", 1}, {"ts14_frac_offset", 2},  // kinds 3 and 4 are rejected by TimeParser (too_short)
};

void put2(string& o, unsigned v) {
  o.push_back(static_cast<char>('0' + v / 10));
  o.push_back(static_cast<char>('0' + v % 10));
}

string make_ts(Rng& r, int kind) {
  string s = std::to_string(1990 + r.below(41));
  put2(s, r.range(1, 12));
  put2(s, r.range(1, 28));
  if (kind == 4) return s;
  put2(s, r.range(0, 23));
  put2(s, r.range(0, 59));
  if (kind == 3) return s;
  put2(s, r.range(0, 59));
  if (kind == 2) {
    s.push_back('.');
    for (unsigned i = r.range(1, 4); i; --i) s.push_back(static_cast<char>('0' + r.below(10)));
  }
  if (kind == 0 || kind == 2) {
    static const char* offs[] = {"-0500", "-0400", "+0000", "+0100", "+0530", "-0800"};
    s += offs[r.below(6)];
  }
  return s;
}

Data make_time_data(const TimeRegime& rg, const TimeParser& tp, size_t bytes) {
  Rng r(0x5EED0004u ^ std::hash<string>()(rg.name));
  Data d;
  d.buf.reserve(bytes + 4096);
  size_t rejected = 0;
  while (d.buf.size() < bytes) {
    const string s = make_ts(r, rg.kind);
    if (!tp.parse(s).ok()) {  // keep valid timestamps only (drops DST gap / fold local times)
      if (++rejected > 1000 + 10 * d.units.size()) std::abort();  // a regime the parser rejects would spin forever
      continue;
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
        std::int64_t acc = 0;
        for (const Unit& u : d.units) acc += tv.fn(tp, d.view(u));
        g_sink_u = static_cast<std::uint64_t>(acc);
      };
      auto count = [&](const Data& d) -> double { return static_cast<double>(d.units.size()); };
      run_row(id, [&](size_t b) { return make_time_data(rg, tp, b); }, pass, count, &warm, &cold);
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
    else { std::fprintf(stderr, "usage: %s [--filter=S] [--warm-mb=N] [--cold-mb=N] [--reps=N] [--no-cold]\n", argv[0]); return 2; }
  }
  std::printf("hl7core_simd_bench warm=%zuMB cold=%zuMB reps=%s tsc=%.0f MHz (cycles are TSC ref cycles)\n", g_opt.warm_mb,
              g_opt.cold_mb, g_opt.reps ? std::to_string(g_opt.reps).c_str() : "11/9", tsc_mhz());
  bench_number();
  bench_split();
  bench_record();
  bench_time();
  return 0;
}
