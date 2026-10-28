// Micro-benchmark of the P5 engines (tod, code, cmp, i64, dec), in their own program (no other kernels, so layout is not perturbed). Rows are
// <engine>/<variant>/<shape>: variant `ref` = the scalar oracle loop (what the SWAR/table path must beat or the engine keeps the oracle),
// `eng` = Engine::decode (the array sink), `full` = the companion/tally form (tod: decode_full; cmp: decode_sn). Output: id  tokens/field
// min cycles/token (TSC reference cycles, minimum over reps).
// Usage: hl7core_engines_bench [--reps=N] [--filter=SUBSTR] [--cpu=N] [--list]
// Each row is checked against the scalar oracle (values and counts) before timing; a mismatch aborts.
// Build: -DHL7CORE_BUILD_MICROBENCH=ON (target hl7core_engines_bench).
#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <sched.h>
#include <x86intrin.h>

#include "hl7core/engine.hpp"

namespace {

using namespace hl7core;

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

// One timed variant over a corpus of fields. `fn` decodes one field and returns a checksum-ish count (keeps the work live); `want` is the
// oracle's answer for the same field (compared by `check`).
struct Row {
  std::string id;
  unsigned tokens = 0;
  std::vector<char> buf;
  std::vector<std::pair<std::size_t, std::size_t>> fields;
  std::function<std::size_t(std::string_view)> fn;
  std::function<bool(std::string_view)> check;  // true when the engine path agrees with the oracle on this field
};

template <class G>
void fill(Row& row, unsigned tokens, unsigned nfields, std::uint64_t seed, G&& g) {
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
}

// ---- tod ---------------------------------------------------------------------------------------------------------------------------------------------------

// A valid TM of `nd` digits (2, 4, 6), a fraction of `nf` digits (0..4) and an optional offset.
std::string gen_tod(Rng& r, unsigned nd, unsigned nf, bool off) {
  char b[24];
  std::snprintf(b, sizeof b, "%02u%02u%02u", r.below(24), r.below(60), r.below(60));
  std::string t(b, nd);
  if (nf) {
    t += '.';
    for (unsigned i = 0; i < nf; ++i) t += static_cast<char>('0' + r.below(10));
  }
  if (off) {
    static const char* const kOff[] = {"-0500", "-0400", "+0000", "+0100", "+0530", "-0800", "+0545"};
    t += kOff[r.below(7)];
  }
  return t;
}

// The reference loop: split on rep/comp, parse_tod_reference on each token (values and counts as decode_tods).
std::size_t tod_ref_loop(std::string_view field, const Separators& seps, std::int64_t* out, std::size_t cap, std::size_t& bad) {
  std::size_t parsed = 0;
  const std::size_t n = field.size();
  std::size_t i = 0;
  while (i < n) {
    if (field[i] == seps.rep || field[i] == seps.comp) {
      ++i;
      continue;
    }
    std::size_t e = i + 1;
    while (e < n && field[e] != seps.rep && field[e] != seps.comp) ++e;
    const TodValue v = parse_tod_reference(field.substr(i, e - i));
    if (v.ok()) {
      if (parsed < cap) out[parsed] = v.ns;
      ++parsed;
    } else {
      ++bad;
    }
    i = e;
  }
  return parsed;
}

void add_tod(std::vector<Row>& rows, const char* shape, unsigned tokens, std::uint64_t seed, const std::function<std::string(Rng&)>& g) {
  const Tod tod;
  const Separators seps;
  for (const char* variant : {"ref", "eng", "full"}) {
    Row row;
    row.id = std::string("tod/") + variant + "/" + shape;
    fill(row, tokens, tokens == 1 ? 8192u : 2048u, seed, g);
    const std::string v = variant;
    row.fn = [tod, seps, v](std::string_view f) -> std::size_t {
      std::int64_t ns[64];
      if (v == "ref") {
        std::size_t bad = 0;
        return tod_ref_loop(f, seps, ns, 64, bad) + bad;
      }
      if (v == "eng") return tod.decode(f, seps, ns, 64).parsed;
      std::uint8_t dg[64];
      std::int16_t off[64];
      TodCount c;
      return tod.decode_full(f, seps, TodOut{ns, dg, off}, 64, c) + c.with_offset;
    };
    row.check = [tod, seps](std::string_view f) {
      std::int64_t a[64], b[64];
      std::size_t bad = 0;
      const std::size_t np = tod_ref_loop(f, seps, a, 64, bad);
      const ValueCount c = tod.decode(f, seps, b, 64);
      return c.parsed == np && c.bad == bad && std::equal(a, a + std::min<std::size_t>(np, 64), b);
    };
    rows.push_back(std::move(row));
  }
}

// ---- code ----------------------------------------------------------------------------------------------------------------------------------------------------

// Reference loop: split on rep/comp, linear-scan index of each token (the oracle), stored as u16 like Code16.
std::size_t code_ref_loop(const CodeTableView& t, std::string_view field, const Separators& seps, std::uint16_t* out, std::size_t cap, std::size_t& unknown) {
  std::size_t parsed = 0;
  const std::size_t n = field.size();
  std::size_t i = 0;
  while (i < n) {
    if (field[i] == seps.rep || field[i] == seps.comp) {
      ++i;
      continue;
    }
    std::size_t e = i + 1;
    while (e < n && field[e] != seps.rep && field[e] != seps.comp) ++e;
    const std::size_t x = code_index_reference(t, field.substr(i, e - i));
    if (parsed < cap) out[parsed] = static_cast<std::uint16_t>(x);
    ++parsed;
    unknown += x == kCodeUnknown;
    i = e;
  }
  return parsed;
}

// `shape` names the dictionary: table `table` of v251 (or v291); 10% of the tokens are not in it.
void add_code(std::vector<Row>& rows, const char* shape, const char* version, unsigned table, unsigned tokens, std::uint64_t seed) {
  const CodeTableView tv = code_table(code_version_index(version), table);
  if (tv.empty()) {
    std::fprintf(stderr, "code bench: table %u missing in %s\n", table, version);
    std::abort();
  }
  const Separators seps;
  for (const char* variant : {"ref", "eng"}) {
    Row row;
    row.id = std::string("code/") + variant + "/" + shape + "_" + std::to_string(tv.count);
    fill(row, tokens, tokens == 1 ? 8192u : 2048u, seed, [&tv](Rng& r) {
      if (r.below(10) == 0) return std::string("ZZ") + std::to_string(r.below(100));
      return std::string(tv.code(r.below(tv.count)));
    });
    const Code16 eng(tv);
    const std::string v = variant;
    row.fn = [tv, eng, seps, v](std::string_view f) -> std::size_t {
      std::uint16_t out[64];
      if (v == "ref") {
        std::size_t unk = 0;
        return code_ref_loop(tv, f, seps, out, 64, unk) + unk;
      }
      return eng.decode(f, seps, out, 64).unknown;
    };
    row.check = [tv, eng, seps](std::string_view f) {
      std::uint16_t a[64], b[64];
      std::size_t unk = 0;
      const std::size_t np = code_ref_loop(tv, f, seps, a, 64, unk);
      const ValueCount c = eng.decode(f, seps, b, 64);
      return c.parsed == np && c.unknown == unk && c.bad == 0 && std::equal(a, a + std::min<std::size_t>(np, 64), b);
    };
    rows.push_back(std::move(row));
  }
}

// ---- cmp -----------------------------------------------------------------------------------------------------------------------------------------------------

std::size_t cmp_ref_loop(std::string_view field, const Separators& seps, std::uint8_t* out, std::size_t cap, std::size_t& bad) {
  std::size_t parsed = 0;
  const std::size_t n = field.size();
  std::size_t i = 0;
  while (i < n) {
    if (field[i] == seps.rep || field[i] == seps.comp) {
      ++i;
      continue;
    }
    std::size_t e = i + 1;
    while (e < n && field[e] != seps.rep && field[e] != seps.comp) ++e;
    const int op = cmp_op_reference(field.substr(i, e - i));
    if (op < 0) {
      ++bad;
    } else {
      if (parsed < cap) out[parsed] = static_cast<std::uint8_t>(op);
      ++parsed;
    }
    i = e;
  }
  return parsed;
}

// Comparator tokens (`tok` shapes; a tenth are not comparators in `bad`) and whole SN fields (`sn` shapes: decode_sn with the f32 numbers).
void add_cmp(std::vector<Row>& rows, const char* shape, unsigned tokens, std::uint64_t seed, bool bad_tenth) {
  const Cmp cmp;
  const Separators seps;
  for (const char* variant : {"ref", "eng"}) {
    Row row;
    row.id = std::string("cmp/") + variant + "/" + shape;
    fill(row, tokens, tokens == 1 ? 8192u : 2048u, seed, [bad_tenth](Rng& r) {
      static const char* const k[] = {"<", "<=", "=", ">=", ">", "<>"};
      return bad_tenth && r.below(10) == 0 ? std::string("=<") : std::string(k[r.below(6)]);
    });
    const std::string v = variant;
    row.fn = [cmp, seps, v](std::string_view f) -> std::size_t {
      std::uint8_t out[64];
      if (v == "ref") {
        std::size_t bad = 0;
        return cmp_ref_loop(f, seps, out, 64, bad) + bad;
      }
      return cmp.decode(f, seps, out, 64).parsed;
    };
    row.check = [cmp, seps](std::string_view f) {
      std::uint8_t a[64], b[64];
      std::size_t bad = 0;
      const std::size_t np = cmp_ref_loop(f, seps, a, 64, bad);
      const ValueCount c = cmp.decode(f, seps, b, 64);
      return c.parsed == np && c.bad == bad && std::equal(a, a + std::min<std::size_t>(np, 64), b);
    };
    rows.push_back(std::move(row));
  }
}

void add_sn(std::vector<Row>& rows, const char* shape, unsigned tokens, std::uint64_t seed, const std::function<std::string(Rng&)>& g) {
  const Separators seps;
  Row row;
  row.id = std::string("cmp/sn/") + shape;
  fill(row, tokens, tokens == 1 ? 8192u : 2048u, seed, g);
  row.fn = [seps](std::string_view f) -> std::size_t {
    SnValue out[16];
    SnCount c;
    return decode_sn(f, seps, out, 16, c) + c.bad;
  };
  row.check = [seps](std::string_view f) {  // every generated repetition is a valid SN
    SnValue out[16];
    SnCount c;
    decode_sn(f, seps, out, 16, c);
    return c.bad == 0 && c.parsed >= 1;
  };
  rows.push_back(std::move(row));
}

// i64 and dec (ISS-097, ISS-078): `ref` = the oracle (reference() per token), `eng` = Engine::decode. Rows are checked value for value.
template <class E>
std::size_t wide_ref_loop(const E& e, std::string_view f, const Separators& seps, typename E::value_type* out, std::size_t cap, ValueCount& c) {
  c = ValueCount{};
  std::size_t i = 0;
  while (i < f.size()) {
    if (f[i] == seps.rep || f[i] == seps.comp) {
      ++i;
      continue;
    }
    std::size_t t = i + 1;
    while (t < f.size() && f[t] != seps.rep && f[t] != seps.comp) ++t;
    const auto r = e.reference(f.substr(i, t - i));
    if (r.verdict == Verdict::bad) {
      ++c.bad;
    } else {
      if (c.parsed < cap) out[c.parsed] = r.value;
      ++c.parsed;
      c.too_wide += r.verdict == Verdict::too_wide;
    }
    i = t;
  }
  return c.parsed;
}

template <class E>
void add_wide(std::vector<Row>& rows, const char* name, const char* shape, unsigned tokens, std::uint64_t seed, const std::function<std::string(Rng&)>& g) {
  const E e;
  const Separators seps;
  for (const char* variant : {"ref", "eng"}) {
    Row row;
    row.id = std::string(name) + "/" + variant + "/" + shape;
    fill(row, tokens, tokens == 1 ? 8192u : 2048u, seed, g);
    const std::string v = variant;
    row.fn = [e, seps, v](std::string_view f) -> std::size_t {
      typename E::value_type out[64];
      ValueCount c;
      if (v == "ref") return wide_ref_loop(e, f, seps, out, 64, c) + c.bad;
      c = e.decode(f, seps, out, 64);
      return c.parsed + c.bad;
    };
    row.check = [e, seps](std::string_view f) {
      typename E::value_type a[64], b[64];
      ValueCount ca;
      wide_ref_loop(e, f, seps, a, 64, ca);
      const ValueCount cb = e.decode(f, seps, b, 64);
      const std::size_t n = std::min<std::size_t>(ca.parsed, 64);
      return ca.parsed == cb.parsed && ca.bad == cb.bad && ca.too_wide == cb.too_wide && std::memcmp(a, b, n * sizeof a[0]) == 0;
    };
    rows.push_back(std::move(row));
  }
}

std::string digits_n(Rng& r, unsigned n) {
  std::string s;
  for (unsigned k = 0; k < n; ++k) s += static_cast<char>('0' + (k == 0 ? 1 + r.below(9) : r.below(10)));
  return s;
}

std::vector<Row> make_rows() {
  std::vector<Row> v;
  std::uint64_t seed = 1;
  add_wide<I64>(v, "i64", "d4", 1, seed++, [](Rng& r) { return digits_n(r, 4); });
  add_wide<I64>(v, "i64", "d9", 1, seed++, [](Rng& r) { return (r.below(2) ? "-" : "") + digits_n(r, 9); });
  add_wide<I64>(v, "i64", "d18", 1, seed++, [](Rng& r) { return digits_n(r, 18); });
  add_wide<I64>(v, "i64", "d19", 1, seed++, [](Rng& r) { return "1" + digits_n(r, 18); });   // 19 digits: the range-checked path
  add_wide<I64>(v, "i64", "m4d6", 4, seed++, [](Rng& r) { return digits_n(r, 6); });
  add_wide<Dec>(v, "dec", "money", 1, seed++, [](Rng& r) { return digits_n(r, 1 + r.below(5)) + "." + digits_n(r, 2); });
  add_wide<Dec>(v, "dec", "int", 1, seed++, [](Rng& r) { return digits_n(r, 6); });
  add_wide<Dec>(v, "dec", "d18", 1, seed++, [](Rng& r) { return "-" + digits_n(r, 12) + "." + digits_n(r, 6); });
  add_wide<Dec>(v, "dec", "wide", 1, seed++, [](Rng& r) { return digits_n(r, 22) + "." + digits_n(r, 4); });   // too_wide: rounded by the oracle
  add_wide<Dec>(v, "dec", "m4", 4, seed++, [](Rng& r) { return digits_n(r, 4) + "." + digits_n(r, 2); });
  add_cmp(v, "tok", 1, seed++, false);
  add_cmp(v, "tokbad", 1, seed++, true);
  add_cmp(v, "m4", 4, seed++, false);
  add_sn(v, "lt5", 1, seed++, [](Rng& r) { return std::string(r.below(2) ? "<" : ">=") + "^" + std::to_string(1 + r.below(99)); });
  add_sn(v, "range", 1, seed++, [](Rng& r) { return "^" + std::to_string(r.below(100)) + "^-^" + std::to_string(100 + r.below(100)); });
  add_sn(v, "dec", 1, seed++, [](Rng& r) { return ">=^" + std::to_string(r.below(100)) + "." + std::to_string(r.below(100)) + "^/^" + std::to_string(1 + r.below(256)); });
  add_code(v, "tri", "v251", 136, 1, seed++);        // Y/N: 2 codes
  add_code(v, "t", "v251", 125, 1, seed++);          // OBX.2 value types
  add_code(v, "t", "v251", 119, 1, seed++);          // ORC.1 order control: tens of codes
  add_code(v, "t", "v251", 550, 1, seed++);          // the largest closed table of 2.5.1: hundreds of codes
  add_code(v, "m", "v251", 125, 4, seed++);
  add_tod(v, "t6", 1, seed++, [](Rng& r) { return gen_tod(r, 6, 0, false); });
  add_tod(v, "t6f", 1, seed++, [](Rng& r) { return gen_tod(r, 6, 1 + r.below(4), false); });
  add_tod(v, "t6off", 1, seed++, [](Rng& r) { return gen_tod(r, 6, 0, true); });
  add_tod(v, "t4", 1, seed++, [](Rng& r) { return gen_tod(r, 4, 0, false); });
  add_tod(v, "t2", 1, seed++, [](Rng& r) { return gen_tod(r, 2, 0, false); });
  add_tod(v, "m6", 4, seed++, [](Rng& r) { return gen_tod(r, 6, 0, false); });
  add_tod(v, "mix", 4, seed++, [](Rng& r) { return gen_tod(r, 2 * (1 + r.below(3)), 0, false); });
  add_tod(v, "bad", 4, seed++, [](Rng& r) {
    std::string s = gen_tod(r, 6, 0, false);
    if (r.below(4) == 0) s[r.below(6)] = 'x';
    return s;
  });
  return v;
}

double run(const Row& row, int reps) {
  std::size_t sink = 0;
  double best = 1e300;
  for (int k = -2; k < reps; ++k) {
    const std::uint64_t t0 = __rdtsc();
    for (const auto& [off, len] : row.fields) sink += row.fn(std::string_view(row.buf.data() + off, len));
    const std::uint64_t t1 = __rdtsc();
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
  const std::vector<Row> all = make_rows();
  for (const Row& r : all) {
    if (!filter.empty() && r.id.find(filter) == std::string::npos) continue;
    if (list) { std::printf("%s\n", r.id.c_str()); continue; }
    for (const auto& [off, len] : r.fields) {
      const std::string_view fv(r.buf.data() + off, len);
      if (!r.check(fv)) {
        std::fprintf(stderr, "MISMATCH row %s field '%.*s'\n", r.id.c_str(), static_cast<int>(len), fv.data());
        std::abort();
      }
    }
    std::printf("%-22s %4u %8.2f\n", r.id.c_str(), r.tokens, run(r, reps));
  }
  return 0;
}
