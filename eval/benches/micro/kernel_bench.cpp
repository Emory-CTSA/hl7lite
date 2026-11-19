// kernel_bench (ISS-220, R24): one row per tiered kernel x SimdTier x input class, every tier this build compiles, in one binary
// (per-call SimdTier, ISS-307). A measurement record only: nothing reads it at run time and it selects nothing (owner Q4 2026-11-14:
// the highest compiled tier runs unless >= 2 machines show a consistent loss).
//   decode_ints_i32   decode_ints<int32_t, T>                  (detail::kIntsTiers)        short, na_list
//   decode_floats     decode_floats<T>                         (detail::kF32Tiers)         short, na_list
//   number_walk_f64   detail::number_walk_as<NumWin> (array)   (detail::kF64Tiers: scalar = NumWin::scalar, sse2 = w16,
//                                                               avx2 = lock8)              short, na_list
//   for_each_split    for_each_split<T> ('^'; '|' on messages) (detail::kSplitTiers)       short, na_list, message
//   delim_mask16      detail::delim_mask16<T> (^ ~ &), 16-byte blocks (detail::kDelimTiers) short, na_list, message
//   find_boundary     detail::find_boundary<T> over the whole message stream (detail::kBoundaryTiers)  message
//   parse_as          detail::parse_as(Scan)                   (the scan paths of the build)  message
//   valid_utf8_as     detail::valid_utf8_as(Scan)              (the scan paths of the build)  short, na_list, message
// Inputs come from a fixed-seed splitmix64 generator: short fields (< 16 bytes), long NA lists ('^'-separated numbers), long
// messages (MSH/PID/OBR + OBX NM/NA/ST, CR, LF or CRLF segments, a blank line between messages). Each input class fills half the
// L2 size read at run time (input plus kernel output stay L2-resident), so the pass size is never a literal.
// Timing: one untimed pass, then the best (lowest ns) of --reps passes; ns per op (op: one call; delim_mask16 one 16-byte block;
// find_boundary one boundary search), ns and TSC reference cycles per input byte. One JSON line per row, with provenance (-march,
// CPU model, compiler, TSC MHz).
// --check: every tier's output equals the scalar tier's on every bench input (unit by unit); prints mismatches, exits 1 on any.
// Build: -DHL7CORE_BUILD_MICROBENCH=ON (target hl7core_kernel_bench). Usage: hl7core_kernel_bench [--check] [--reps=N] [--filter=S]
//   (S: a substring of kernel/tier/input).
// frugal: ISS-220
#include <algorithm>
#include <bit>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <initializer_list>
#include <iterator>
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include <unistd.h>

#if defined(__x86_64__) || defined(__i386__)
#include <cpuid.h>
#include <x86intrin.h>
#define HAVE_TSC 1
#else
#define HAVE_TSC 0
#endif

#include "hl7core/parse/records/batch.hpp"
#include "hl7core/parse/framing/framing.hpp"
#include "hl7core/parse/parsers/message.hpp"
#include "hl7core/parse/dispatch/slicer.hpp"
#include "hl7core/parse/parsers/text.hpp"

#ifndef HL7CORE_MARCH
#define HL7CORE_MARCH "unknown"
#endif

using namespace hl7core;
using std::size_t;
using std::string;
using std::string_view;
using detail::TierSet;
using detail::tier_bit;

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
  int reps = 11;
  bool check = false;
};
Options g_opt;
volatile std::uint64_t g_sink;

inline std::uint64_t tsc() {
#if HAVE_TSC
  return __rdtsc();
#else
  return 0;
#endif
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

// The L2 size in bytes of this machine (sysconf, else sysfs cpu0), 0 when neither reports it.
// frugal: ISS-220
size_t l2_bytes() {
#ifdef _SC_LEVEL2_CACHE_SIZE
  if (const long v = sysconf(_SC_LEVEL2_CACHE_SIZE); v > 0) return static_cast<size_t>(v);
#endif
  for (int i = 0;; ++i) {
    const string dir = "/sys/devices/system/cpu/cpu0/cache/index" + std::to_string(i) + "/";
    std::ifstream lv(dir + "level");
    if (!lv) return 0;
    int level = 0;
    lv >> level;
    if (level != 2) continue;
    std::ifstream sz(dir + "size");
    string s;
    sz >> s;  // e.g. "2048K"
    char* end = nullptr;
    const unsigned long long v = std::strtoull(s.c_str(), &end, 10);
    const unsigned long long mul = (end && *end == 'M') ? 1ull << 20 : (end && *end == 'K') ? 1ull << 10 : 1ull;
    return static_cast<size_t>(v * mul);
  }
}

string cpu_model() {
#if HAVE_TSC
  unsigned r[12] = {};
  if (__get_cpuid(0x80000000u, &r[0], &r[1], &r[2], &r[3]) && r[0] >= 0x80000004u) {
    for (unsigned k = 0; k < 3; ++k) __get_cpuid(0x80000002u + k, &r[4 * k], &r[4 * k + 1], &r[4 * k + 2], &r[4 * k + 3]);
    char b[49] = {};
    std::memcpy(b, r, 48);
    string s(b);
    s.erase(0, s.find_first_not_of(' '));
    while (!s.empty() && s.back() == ' ') s.pop_back();
    if (!s.empty()) return s;
  }
#endif
  std::ifstream f("/proc/cpuinfo");
  for (string line; std::getline(f, line);)
    if (line.rfind("model name", 0) == 0 && line.find(':') != string::npos) return line.substr(line.find(':') + 2);
  return "unknown";
}

const char* compiler() {
#if defined(__clang__)
  return "clang " __clang_version__;
#elif defined(__GNUC__)
  return "gcc " __VERSION__;
#else
  return "unknown";
#endif
}

string json_str(const string& s) {
  string o;
  for (char ch : s) {
    if (ch == '"' || ch == '\\') o += '\\';
    if (static_cast<unsigned char>(ch) >= 0x20) o += ch;
  }
  return o;
}

const char* tier_name(SimdTier t) { return t == SimdTier::avx2 ? "avx2" : t == SimdTier::sse2 ? "sse2" : "scalar"; }

// ── inputs ───────────────────────────────────────────────────────────────────────────────────────────────────────
enum Kind : unsigned { kShort = 1, kNa = 2, kMsg = 4 };
enum class Flavor { ints, floats, text };
const char* kind_name(Kind k) { return k == kShort ? "short" : k == kNa ? "na_list" : "message"; }

struct Unit {
  size_t off, len;
};
struct Input {
  string buf;
  std::vector<Unit> units;
  size_t max_unit = 0, bytes = 0;
  string_view view(const Unit& u) const { return string_view(buf.data() + u.off, u.len); }
};

// Coverage floor when the L2 size is unknown (--check only): enough units for every token shape of the generators.
constexpr size_t kMinUnits = 64;

template <class Gen>
Input make_input(std::uint64_t seed, size_t target, const char* gap, Gen&& gen) {
  Input in;
  Rng r(seed);
  while (in.bytes < target || in.units.size() < kMinUnits) {
    const string u = gen(r);
    in.units.push_back({in.buf.size(), u.size()});
    in.buf += u;
    in.buf += gap;
    in.bytes += u.size();
    in.max_unit = std::max(in.max_unit, u.size());
  }
  return in;
}

void add_digits(Rng& r, unsigned n, string& o) {
  for (unsigned i = 0; i < n; ++i) o += static_cast<char>('0' + (i == 0 && n > 1 ? r.range(1, 9) : r.below(10)));
}
string int_token(Rng& r) {
  string o;
  const unsigned s = r.below(64);
  if (s == 0) return o;          // an empty token
  if (s == 1) return "1a";       // a bad token
  if (r.below(8) == 0) o += '-';
  add_digits(r, r.range(1, 6), o);
  return o;
}
string float_token(Rng& r) {
  string o;
  const unsigned s = r.below(64);
  if (s == 0) return o;
  if (s == 1) return "N/A";
  if (r.below(8) == 0) o += '-';
  add_digits(r, r.range(1, 4), o);
  if (r.below(4) != 0) {
    o += '.';
    add_digits(r, r.range(1, 4), o);
  }
  return o;
}
string na_list(Rng& r, bool ints) {
  string o;
  for (unsigned i = 0, n = r.range(16, 1024); i < n; ++i) {
    if (i) o += '^';
    o += ints ? int_token(r) : float_token(r);
  }
  return o;
}
const char* const kWords[] = {"mg/dL", "NEG", "Final", "10*3/uL", "\xC2\xB0" "C", "\xC2\xB5g/L", "ABC^DEF", "H", "L", "N",
                              "POS^Confirmed", "a&b", "x~y", "note"};
string short_text(Rng& r) {
  if (r.below(64) == 0) return "37.5\xB0";  // a Latin-1 byte: invalid UTF-8
  string o = kWords[r.below(std::size(kWords))];
  if (r.below(4) == 0) {
    const string w = kWords[r.below(std::size(kWords))];
    if (o.size() + 1 + w.size() < 16) o += '^' + w;
  }
  return o;
}
string short_num(Rng& r, bool ints) {
  string o = ints ? int_token(r) : float_token(r);
  if (r.below(8) == 0) {
    const string w = ints ? int_token(r) : float_token(r);
    if (o.size() + 1 + w.size() < 16) o += '^' + w;
  }
  return o;
}
string message(Rng& r) {
  static const char* const kTerms[] = {"\r", "\r", "\r", "\n", "\r\n"};
  const string t = kTerms[r.below(std::size(kTerms))];
  string m = "MSH|^~\\&|KB|LAB|RCV|FAC|20261117120000||ORU^R01|";
  add_digits(r, 8, m);
  m += "|P|2.5" + t + "PID|1||";
  add_digits(r, 8, m);
  m += "^^^HOSP^MR||TEST^PATIENT||19700101|U" + t + "OBR|1|";
  add_digits(r, 6, m);
  m += "||PANEL^Panel^L|||20261117120000" + t;
  for (unsigned i = 1, k = r.range(4, 40); i <= k; ++i) {
    m += "OBX|" + std::to_string(i);
    const unsigned s = r.below(8);
    if (s < 2) {
      m += "|NA|WAVE^Wave^L||" + na_list(r, false) + "|mV|||||F";
    } else if (s < 6) {
      m += "|NM|CODE^Name^LN||" + float_token(r) + "|mg/dL|1-10|N|||F";
    } else {
      m += "|ST|NOTE^Note^L||";
      for (unsigned w = 0, nw = r.range(1, 12); w < nw; ++w) m += (w ? " " : "") + string(kWords[r.below(std::size(kWords))]);
      m += "||||||F";
    }
    m += t;
  }
  return m;
}

struct Inputs {
  Input short_int, short_float, short_text, na_int, na_float, msg;
  const Input& get(Flavor f, Kind k) const {
    if (k == kMsg) return msg;
    if (k == kNa) return f == Flavor::ints ? na_int : na_float;
    return f == Flavor::ints ? short_int : f == Flavor::floats ? short_float : short_text;
  }
};

Inputs make_inputs(size_t target) {
  Inputs in;
  in.short_int = make_input(0x2200001, target, "", [](Rng& r) { return short_num(r, true); });
  in.short_float = make_input(0x2200002, target, "", [](Rng& r) { return short_num(r, false); });
  in.short_text = make_input(0x2200003, target, "", short_text);
  in.na_int = make_input(0x2200004, target, "", [](Rng& r) { return na_list(r, true); });
  in.na_float = make_input(0x2200005, target, "", [](Rng& r) { return na_list(r, false); });
  in.msg = make_input(0x2200006, target, "\n\n", message);
  return in;
}

// ── kernels ──────────────────────────────────────────────────────────────────────────────────────────────────────
// Each: kName, kTiers, kFlavor, kKinds, kWhole (one unit: the whole buffer); K(max_unit, kind); run<T>(unit) -> ops, folding its
// result into acc and keeping this unit's output for same() (keep: also the outputs a timed pass would not store).
const Separators kSeps{};

constexpr TierSet kScanTiers = tier_bit(SimdTier::scalar) | (detail::scan_available(detail::Scan::sse2) ? tier_bit(SimdTier::sse2) : 0u) |
                               (detail::scan_available(detail::Scan::avx2) ? tier_bit(SimdTier::avx2) : 0u);

struct KernelBase {
  std::uint64_t acc = 0;
  bool keep = false;
};

// frugal: ISS-220
struct IntsK : KernelBase {
  static constexpr const char* kName = "decode_ints_i32";
  static constexpr TierSet kTiers = detail::kIntsTiers;
  static constexpr Flavor kFlavor = Flavor::ints;
  static constexpr unsigned kKinds = kShort | kNa;
  static constexpr bool kWhole = false;
  std::vector<std::int32_t> out;
  NumberCounts c;
  size_t n = 0;
  IntsK(size_t max_unit, Kind) : out(max_unit / 2 + 1) {}
  template <SimdTier T>
  size_t run(string_view u) {
    n = decode_ints<std::int32_t, T>(u, kSeps, out.data(), out.size(), c);
    acc += n + c.bad + (n ? static_cast<std::uint32_t>(out[0]) : 0u);
    return 1;
  }
  bool same(const IntsK& o) const { return n == o.n && c == o.c && std::equal(out.begin(), out.begin() + n, o.out.begin()); }
};

// frugal: ISS-220
struct FloatsK : KernelBase {
  static constexpr const char* kName = "decode_floats";
  static constexpr TierSet kTiers = detail::kF32Tiers;
  static constexpr Flavor kFlavor = Flavor::floats;
  static constexpr unsigned kKinds = kShort | kNa;
  static constexpr bool kWhole = false;
  std::vector<float> out;
  NumberCounts c;
  size_t n = 0;
  FloatsK(size_t max_unit, Kind) : out(max_unit / 2 + 1) {}
  template <SimdTier T>
  size_t run(string_view u) {
    n = decode_floats<T>(u, kSeps, out.data(), out.size(), c);
    acc += n + c.bad + (n ? std::bit_cast<std::uint32_t>(out[0]) : 0u);
    return 1;
  }
  bool same(const FloatsK& o) const {
    return n == o.n && c == o.c && (n == 0 || std::memcmp(out.data(), o.out.data(), n * sizeof(float)) == 0);
  }
};

// frugal: ISS-220
struct F64K : KernelBase {
  static constexpr const char* kName = "number_walk_f64";
  static constexpr TierSet kTiers = detail::kF64Tiers;
  static constexpr Flavor kFlavor = Flavor::floats;
  static constexpr unsigned kKinds = kShort | kNa;
  static constexpr bool kWhole = false;
  std::vector<double> out;
  NumberCounts c;
  size_t n = 0;
  F64K(size_t max_unit, Kind) : out(max_unit / 2 + 1) {}
  template <SimdTier T>
  static constexpr detail::NumWin win() {  // the three mapped windows (owner 2026-11-17 Q2)
    return T == SimdTier::avx2 ? detail::NumWin::lock8 : T == SimdTier::sse2 ? detail::NumWin::w16 : detail::NumWin::scalar;
  }
  template <SimdTier T>
  size_t run(string_view u) {
    detail::ArraySink sink{out.data(), out.size()};
    c = detail::number_walk_as<win<T>()>(u, kSeps, sink);
    n = sink.n;
    acc += n + c.bad + (n ? std::bit_cast<std::uint64_t>(out[0]) : 0u);
    return 1;
  }
  bool same(const F64K& o) const {
    return n == o.n && c == o.c && (n == 0 || std::memcmp(out.data(), o.out.data(), n * sizeof(double)) == 0);
  }
};

// frugal: ISS-220
struct SplitK : KernelBase {
  static constexpr const char* kName = "for_each_split";
  static constexpr TierSet kTiers = detail::kSplitTiers;
  static constexpr Flavor kFlavor = Flavor::text;
  static constexpr unsigned kKinds = kShort | kNa | kMsg;
  static constexpr bool kWhole = false;
  char sep;
  size_t pieces = 0;
  std::vector<std::pair<size_t, size_t>> got;
  SplitK(size_t, Kind k) : sep(k == kMsg ? kSeps.field : kSeps.comp) {}
  template <SimdTier T>
  size_t run(string_view u) {
    pieces = 0;
    got.clear();
    const char* base = u.data();
    for_each_split<T>(u, sep, [&](string_view p) {
      acc += p.size();
      ++pieces;
      if (keep) got.emplace_back(static_cast<size_t>(p.data() - base), p.size());
    });
    return 1;
  }
  bool same(const SplitK& o) const { return pieces == o.pieces && got == o.got; }
};

// frugal: ISS-220
struct DelimK : KernelBase {
  static constexpr const char* kName = "delim_mask16";
  static constexpr TierSet kTiers = detail::kDelimTiers;
  static constexpr Flavor kFlavor = Flavor::text;
  static constexpr unsigned kKinds = kShort | kNa | kMsg;
  static constexpr bool kWhole = false;
  std::vector<unsigned> masks;
  DelimK(size_t, Kind) {}
  template <SimdTier T>
  size_t run(string_view u) {
    masks.clear();
    size_t blocks = 0;
    for (size_t from = 0; from < u.size(); from += 16, ++blocks) {
      const unsigned m = detail::delim_mask16<T>(u.data(), from, u.size(), kSeps.comp, kSeps.rep, kSeps.sub);
      acc += m;
      if (keep) masks.push_back(m);
    }
    return blocks;
  }
  bool same(const DelimK& o) const { return masks == o.masks; }
};

// frugal: ISS-220
struct BoundaryK : KernelBase {
  static constexpr const char* kName = "find_boundary";
  static constexpr TierSet kTiers = detail::kBoundaryTiers;
  static constexpr Flavor kFlavor = Flavor::text;
  static constexpr unsigned kKinds = kMsg;
  static constexpr bool kWhole = true;
  std::vector<size_t> at;
  BoundaryK(size_t, Kind) {}
  template <SimdTier T>
  size_t run(string_view u) {
    at.clear();
    size_t calls = 0;
    for (size_t from = 0;;) {
      const size_t k = detail::find_boundary<T>(u.data(), u.size(), from);
      ++calls;
      acc += k;
      if (keep) at.push_back(k);
      if (k >= u.size()) break;
      from = k + 1;
    }
    return calls;
  }
  bool same(const BoundaryK& o) const { return at == o.at; }
};

template <class A, class B>
bool same_span(A a, B b) {
  return a.size() == b.size() && std::equal(a.begin(), a.end(), b.begin());
}

// frugal: ISS-220
struct ParseK : KernelBase {
  static constexpr const char* kName = "parse_as";
  static constexpr TierSet kTiers = kScanTiers;
  static constexpr Flavor kFlavor = Flavor::text;
  static constexpr unsigned kKinds = kMsg;
  static constexpr bool kWhole = false;
  Message m;
  Status s;
  ParseK(size_t, Kind) {}
  template <SimdTier T>
  size_t run(string_view u) {
    s = detail::parse_as(T, u, m);
    acc += static_cast<std::uint64_t>(s.ok()) + m.segment_count();
    return 1;
  }
  bool same(const ParseK& o) const {
    using A = detail::MessageAccess;
    return s.code == o.s.code && s.pos == o.s.pos && same_span(A::seg_begin(m), A::seg_begin(o.m)) &&
           same_span(A::seg_end(m), A::seg_end(o.m)) && same_span(A::seg_term(m), A::seg_term(o.m)) &&
           same_span(A::first(m), A::first(o.m)) && same_span(A::field_begin(m), A::field_begin(o.m));
  }
};

// frugal: ISS-220
struct Utf8K : KernelBase {
  static constexpr const char* kName = "valid_utf8_as";
  static constexpr TierSet kTiers = kScanTiers;
  static constexpr Flavor kFlavor = Flavor::text;
  static constexpr unsigned kKinds = kShort | kNa | kMsg;
  static constexpr bool kWhole = false;
  bool r = false;
  Utf8K(size_t, Kind) {}
  template <SimdTier T>
  size_t run(string_view u) {
    r = detail::valid_utf8_as(T, u);
    acc += r;
    return 1;
  }
  bool same(const Utf8K& o) const { return r == o.r; }
};

// ── drivers ──────────────────────────────────────────────────────────────────────────────────────────────────────
bool selected(const string& id) { return g_opt.filter.empty() || id.find(g_opt.filter) != string::npos; }

std::vector<Unit> units_of(const Input& x, bool whole) { return whole ? std::vector<Unit>{{0, x.buf.size()}} : x.units; }

struct Prov {
  string cpu;
  double mhz = 0;
};

// frugal: ISS-220
template <class K>
void time_kernel(const Inputs& in, const Prov& prov) {
  for (Kind kind : {kShort, kNa, kMsg}) {
    if (!(K::kKinds & kind)) continue;
    const Input& x = in.get(K::kFlavor, kind);
    const std::vector<Unit> units = units_of(x, K::kWhole);
    const size_t bytes = K::kWhole ? x.buf.size() : x.bytes;
    detail::for_each_tier<K::kTiers>([&](auto t) {
      constexpr SimdTier T = decltype(t)::value;
      const string id = string(K::kName) + "/" + tier_name(T) + "/" + kind_name(kind);
      if (!selected(id)) return;
      K k(K::kWhole ? x.buf.size() : x.max_unit, kind);
      const auto pass = [&] {
        size_t ops = 0;
        for (const Unit& u : units) ops += k.template run<T>(x.view(u));
        g_sink = k.acc;
        return ops;
      };
      const size_t ops = pass();  // untimed: brings the input and the scratch into cache
      double best_ns = std::numeric_limits<double>::infinity(), best_cyc = 0;
      for (int i = 0; i < g_opt.reps; ++i) {
        const auto a = std::chrono::steady_clock::now();
        const std::uint64_t c0 = tsc();
        pass();
        const std::uint64_t c1 = tsc();
        const auto b = std::chrono::steady_clock::now();
        const double ns = std::chrono::duration<double, std::nano>(b - a).count();
        if (ns < best_ns) {
          best_ns = ns;
          best_cyc = static_cast<double>(c1 - c0);
        }
      }
      char cyc[32];
      if (HAVE_TSC) std::snprintf(cyc, sizeof cyc, "%.4f", best_cyc / static_cast<double>(bytes));
      else std::snprintf(cyc, sizeof cyc, "null");
      std::printf(
          "{\"kernel\":\"%s\",\"tier\":\"%s\",\"input\":\"%s\",\"ops\":%zu,\"bytes\":%zu,\"ns_op\":%.3f,\"ns_byte\":%.4f,"
          "\"cyc_byte\":%s,\"reps\":%d,\"march\":\"%s\",\"cpu\":\"%s\",\"compiler\":\"%s\",\"tsc_mhz\":%.0f}\n",
          K::kName, tier_name(T), kind_name(kind), ops, bytes, ops ? best_ns / static_cast<double>(ops) : 0.0,
          best_ns / static_cast<double>(bytes), cyc, g_opt.reps, json_str(HL7CORE_MARCH).c_str(), json_str(prov.cpu).c_str(),
          json_str(compiler()).c_str(), prov.mhz);
      std::fflush(stdout);
    });
  }
}

struct CheckTally {
  size_t rows = 0, units = 0, bad = 0;
};

// Every non-scalar tier against the scalar tier, unit by unit.
// frugal: ISS-220
template <class K>
void check_kernel(const Inputs& in, CheckTally& tally) {
  for (Kind kind : {kShort, kNa, kMsg}) {
    if (!(K::kKinds & kind)) continue;
    const Input& x = in.get(K::kFlavor, kind);
    const std::vector<Unit> units = units_of(x, K::kWhole);
    const size_t max_unit = K::kWhole ? x.buf.size() : x.max_unit;
    detail::for_each_tier<K::kTiers>([&](auto t) {
      constexpr SimdTier T = decltype(t)::value;
      if constexpr (T != SimdTier::scalar) {
        const string id = string(K::kName) + "/" + tier_name(T) + "/" + kind_name(kind);
        if (!selected(id)) return;
        ++tally.rows;
        K ref(max_unit, kind), got(max_unit, kind);
        ref.keep = got.keep = true;
        size_t bad = 0;
        for (size_t i = 0; i < units.size(); ++i) {
          const string_view u = x.view(units[i]);
          ref.template run<SimdTier::scalar>(u);
          got.template run<T>(u);
          ++tally.units;
          if (!got.same(ref) && bad++ == 0) std::printf("MISMATCH %s unit %zu len %zu\n", id.c_str(), i, u.size());
        }
        if (bad > 1) std::printf("MISMATCH %s: %zu units in all\n", id.c_str(), bad);
        tally.bad += bad;
      }
    });
  }
}

template <class... K>
struct Kernels {
  static void time(const Inputs& in, const Prov& p) { (time_kernel<K>(in, p), ...); }
  static void check(const Inputs& in, CheckTally& t) { (check_kernel<K>(in, t), ...); }
};
using All = Kernels<IntsK, FloatsK, F64K, SplitK, DelimK, BoundaryK, ParseK, Utf8K>;

}  // namespace

// frugal: ISS-220
int main(int argc, char** argv) {
  for (int i = 1; i < argc; ++i) {
    const string a = argv[i];
    if (a == "--check") g_opt.check = true;
    else if (a.rfind("--reps=", 0) == 0) g_opt.reps = std::atoi(a.c_str() + 7);
    else if (a.rfind("--filter=", 0) == 0) g_opt.filter = a.substr(9);
    else {
      std::fprintf(stderr, "usage: %s [--check] [--reps=N] [--filter=S]\n", argv[0]);
      return 2;
    }
  }
  if (g_opt.reps < 1) {
    std::fprintf(stderr, "kernel_bench: --reps must be >= 1\n");
    return 2;
  }
  const size_t l2 = l2_bytes();
  if (l2 == 0 && !g_opt.check) {
    std::fprintf(stderr, "kernel_bench: L2 size unknown (sysconf and sysfs); timing needs it for the pass size\n");
    return 2;
  }
  const Inputs in = make_inputs(l2 / 2);  // half the L2: the input and the kernel output stay L2-resident
  if (g_opt.check) {
    CheckTally t;
    All::check(in, t);
    std::printf("kernel_bench --check: %zu rows, %zu units, %zu mismatches (march %s)\n", t.rows, t.units, t.bad, HL7CORE_MARCH);
    return t.bad ? 1 : 0;
  }
  All::time(in, Prov{cpu_model(), tsc_mhz()});
  return 0;
}
