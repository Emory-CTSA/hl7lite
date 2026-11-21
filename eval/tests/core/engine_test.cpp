// Engine conformance (D13, S1d): one generic test instantiated over Engines (engine.hpp). For every engine, every token of a shared
// pool (valid, boundary, decimal, exponent, date, junk, empty) is checked reference vs decode, alone and in fields: tiny (< 16 bytes)
// and long, uniform arrays of every length, `~ ^ &` separators, empty and bad tokens, capacity limits. Inputs and outputs live in
// exact-size heap buffers (a read past the input or a write past the capacity is an ASan finding); a canary array checks that nothing
// at or past `cap` is touched. Adding an engine to Engines adds it here with no edit (docs/ENGINES.md).
#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <random>
#include <span>
#include <string>
#include <vector>

#include "hl7core/parse/dispatch/engines/registry.hpp"
#include "hl7core/parse/parse_batch.hpp"
#include "hl7core/parse/sites/site.hpp"

using namespace hl7core;
using std::string;
using std::string_view;

namespace {

const std::vector<string>& pool() {
  static const std::vector<string> p = {
      // integers and boundaries
      "0", "1", "-1", "+7", "-0", "007", "12", "123", "1234", "32767", "32768", "-32768", "-32769", "65535", "99999", "2147483647",
      "2147483648", "-2147483648", "-2147483649", "4294967295", "12345678901", "0000000000000000001",
      // decimals, exponents, float boundaries
      "1.5", "-2.25", ".5", "5.", "+.5", "0.000001", "3.14159265", "16777216", "16777217", "1.00000001", "123456789.5", "1e3", "-1.5E-2", "1e", "1e+",
      "1e39", "1e400", "9007199254740993", "0.1", "100.0",
      // float32 range rules (REQ-059)
      "16777215", "-16777217", "12345678.0", "1234567.8", "20.123456", "0.000012345678", "1.234567e5", "1.2345678e5", "0.16777217",
      "99999999999999999999999",
      // int64 / dec boundaries (ISS-097, ISS-078): 18/19 digits, INT64 limits, zeros
      "9223372036854775807", "9223372036854775808", "-9223372036854775808", "-9223372036854775809", "999999999999999999", "1000000000000000000",
      "123456789012345678", "1234567890123456789", "0.1234567890123456789", "-0.00", "+0.0", "00000000000000000000042", "1.50", "-.5e", "123456789012345678.9",
      // junk
      "", "-", "+", ".", "--1", "1-", "1 2", " 1", "abc", "1a", "0x10", "nan", "inf", "1,5", "1/2",
      // timestamps
      "2024", "202401", "20240101", "2024010112", "202401011230", "20240101123045", "20240101123045.5", "20240101123045.123456789",
      "20240101123045-0400", "20240101123045.25+0100", "20240101-0400", "19700101", "1969123123", "20240229", "20230229", "20241301", "2024010124",
      "20240310", "2024031002", "2024110101", "2024010", "202401011", "20240101123", "2024010112300", "20240101123045.", "99991231235959",
      "10000101000000", "00000101000000",
      // times of day (TM): forms, boundaries, offsets, junk
      "00", "23", "24", "0000", "2359", "2360", "000000", "235959", "235960", "240000", "123456.7", "235959.9999", "235959.99999", "120000.", "1200.5",
      "12+0100", "1200-0500", "120000.5+0530", "120000+2400", "120000+0160", "120000-0359", "120000+0544", "120000+0100x", "12000", "1",
      // codes (a dictionary hit, a near miss by case and length, and a repeated one)
      "F", "M", "O", "N", "Y", "y", "NM", "ST", "nm", "FM", "NNM",
      // SN comparators and near misses
      "<", "<=", "=", ">=", ">", "<>", "=<", "=>", "!=", "<<", "<=>", "==",
  };
  return p;
}

// The dictionary the code engine is conformance-tested with: letters, a few numbers and timestamps that are also in the pool, and one repeated code.
const std::string_view kCodes[] = {"F", "M", "N", "Y", "NM", "ST", "12", "1.5", "20240101", "-", "Y", "20240101123045"};
CodeTableView test_codes() { return CodeTableView{kCodes, nullptr, static_cast<std::uint16_t>(sizeof kCodes / sizeof kCodes[0]), 0, false}; }
EngineContext test_context(const TimeParser& tp) {
  EngineContext c(tp);
  c.code = test_codes();
  return c;
}

struct Buf {  // exact-size heap copy
  std::unique_ptr<char[]> d;
  size_t n;
  explicit Buf(string_view s) : d(new char[s.empty() ? 1 : s.size()]), n(s.size()) {
    if (!s.empty()) std::memcpy(d.get(), s.data(), s.size());
  }
  string_view view() const { return {d.get(), n}; }
};

template <class T>
struct Expected {
  std::vector<T> v;
  ValueCount c;
  std::uint8_t first_err = 0;
  size_t first_pos = 0;
};

// The oracle: split on rep/comp, skip empty tokens, reference() each token.
template <class E>
Expected<typename E::value_type> expect(const E& e, string_view s, const Separators& sp) {
  Expected<typename E::value_type> x;
  size_t i = 0;
  while (i < s.size()) {
    if (s[i] == sp.rep || s[i] == sp.comp) {
      ++i;
      continue;
    }
    size_t t = i;
    while (t < s.size() && s[t] != sp.rep && s[t] != sp.comp) ++t;
    const auto r = e.reference(s.substr(i, t - i));
    if (r.verdict == Verdict::ok) {
      x.v.push_back(r.value);
      ++x.c.parsed;
      if (r.rounded) ++x.c.rounded;
    } else if (r.verdict == Verdict::too_wide) {  // f32: stored as the nearest float, also in parsed
      x.v.push_back(r.value);
      ++x.c.parsed;
      ++x.c.too_wide;
    } else if (r.verdict == Verdict::unknown) {  // code: not in the table, stored as index 1, also in parsed
      x.v.push_back(r.value);
      ++x.c.parsed;
      ++x.c.unknown;
    } else {
      if (x.c.bad == 0) x.first_err = r.err_class, x.first_pos = i;
      ++x.c.bad;
    }
    i = t;
  }
  return x;
}

// Returns an empty string when decode agrees with the oracle, else what differed.
template <class E>
string check(const E& e, string_view s, const Separators& sp, size_t cap) {
  using T = typename E::value_type;
  const Buf in(s);
  const auto x = expect(e, in.view(), sp);
  const size_t slack = 17;  // canary region past cap
  std::vector<T> out(cap + slack);
  std::memset(out.data(), 0xA5, out.size() * sizeof(T));
  const std::vector<T> orig = out;
  // exact-size output: the array decode may only write [0, cap)
  std::unique_ptr<T[]> exact(new T[cap ? cap : 1]);
  const ValueCount c = e.decode(in.view(), sp, exact.get(), cap);
  std::copy(exact.get(), exact.get() + cap, out.begin());
  const size_t stored = std::min(cap, x.v.size());
  char msg[200];
  if (c.parsed != x.c.parsed || c.bad != x.c.bad || c.too_wide != x.c.too_wide || c.rounded != x.c.rounded || c.unknown != x.c.unknown) {
    std::snprintf(msg, sizeof msg, "counts parsed %zu/%zu bad %zu/%zu wide %zu/%zu rounded %zu/%zu unknown %zu/%zu (len %zu cap %zu)", c.parsed, x.c.parsed,
                  c.bad, x.c.bad, c.too_wide, x.c.too_wide, c.rounded, x.c.rounded, c.unknown, x.c.unknown, s.size(), cap);
    return msg;
  }
  for (size_t k = 0; k < stored; ++k)
    if (std::memcmp(&exact[k], &x.v[k], sizeof(T)) != 0) {
      std::snprintf(msg, sizeof msg, "value %zu differs (len %zu cap %zu)", k, s.size(), cap);
      return msg;
    }
  if (E::kCaps.reports_bad_pos && x.c.bad > 0 && (c.first_bad_pos != x.first_pos || c.err_class != x.first_err)) {
    std::snprintf(msg, sizeof msg, "first bad pos %zu/%zu err %u/%u", c.first_bad_pos, x.first_pos, c.err_class, x.first_err);
    return msg;
  }
  // canary: decode into a larger buffer; [0, stored) must be right and nothing at or past cap may change
  std::vector<T> big(cap + slack);
  std::memset(big.data(), 0xA5, big.size() * sizeof(T));
  const ValueCount c2 = e.decode(in.view(), sp, big.data(), cap);
  if (!(c2 == c)) return "counts differ between exact and larger buffer";
  for (size_t k = cap; k < big.size(); ++k)
    if (std::memcmp(&big[k], &orig[cap], sizeof(T)) != 0) {
      std::snprintf(msg, sizeof msg, "write past cap at %zu (len %zu cap %zu)", k, s.size(), cap);
      return msg;
    }
  return {};
}

template <class E>
void check_all_caps(const E& e, string_view s, const Separators& sp, std::vector<string>& fails) {
  const size_t n = expect(e, s, sp).v.size();
  for (size_t cap : {size_t{0}, size_t{1}, n ? n - 1 : 0, n, n + 1, n + 20}) {
    const string m = check(e, s, sp, cap);
    if (!m.empty() && fails.size() < 8) fails.push_back(string(E::kCaps.name) + ": [" + string(s.substr(0, 60)) + "] " + m);
  }
}

template <class E>
void conformance(const E& e, std::vector<string>& fails) {
  const std::vector<string>& p = pool();
  // separator sets: the standard ones, and ones that are number characters
  const Separators std_sp{};
  Separators odd = std_sp;
  odd.rep = '.';
  odd.comp = '-';
  const string seps[] = {"~", "^", "&", "~^", "^~&"};
  // 1. every token alone, each separator-wrapped form (tiny fields)
  for (const string& t : p) {
    for (const string& w : {t, "~" + t, t + "^", "^" + t + "~", t + "&" + t}) check_all_caps(e, w, std_sp, fails);
    // number characters as separators, tiny (< 16 bytes) and long fields
    check_all_caps(e, t + string(16, '.'), odd, fails);
    check_all_caps(e, t + "." + t, odd, fails);   // tiny: the '.' is the separator, not a decimal point
    check_all_caps(e, string(1, '-') + t + string(15, '-'), odd, fails);
  }
  // 2. uniform arrays of every length with each separator (locked shapes, tiny to long fields)
  for (const string& t : p) {
    if (t.empty()) continue;
    for (const string& sep : seps)
      for (size_t n : {2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 32, 33, 64}) {
        string f = t;
        for (size_t k = 1; k < n; ++k) f += sep[k % sep.size()] + t;
        check_all_caps(e, f, std_sp, fails);
      }
  }
  // 3. a corrupted token inside a uniform array, at every position
  for (const char* t : {"123", "4.5", "20240101123045", "20240101"}) {
    const string tok = t;
    for (size_t n : {8, 20}) {
      for (size_t at = 0; at < n; ++at) {
        for (const char* bad : {"x", "", "1e", "99999999999999999999", "20241301"}) {
          string f;
          for (size_t k = 0; k < n; ++k) f += (k ? "~" : "") + (k == at ? string(bad) : tok);
          check_all_caps(e, f, std_sp, fails);
        }
      }
    }
  }
  // 4. random token soup, short and long, every separator
  std::mt19937 rng(1234 + static_cast<unsigned>(E::kId));
  for (int it = 0; it < 1500; ++it) {
    string f;
    const size_t ntok = 1 + rng() % (it % 3 ? 6 : 40);
    for (size_t k = 0; k < ntok; ++k) {
      if (k) f += "~^&"[rng() % 3];
      f += p[rng() % p.size()];
    }
    check_all_caps(e, f, std_sp, fails);
  }
  // 5. empty, only separators
  for (const char* f : {"", "~", "^~^", "~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~"}) check_all_caps(e, f, std_sp, fails);
}

}  // namespace

TEST_CASE("engines: registry, ids and names", "[engine]") {
  CHECK(string(engine_name(EngineId::f32)) == "f32");
  CHECK(engine_from_name("dt") == EngineId::dt);
  CHECK(engine_from_name("i64") == EngineId::i64);
  CHECK(engine_from_name("nope") == EngineId::none);
  for (size_t i = 1; i < kEngineIdCount; ++i) CHECK(engine_from_name(engine_name(static_cast<EngineId>(i))) == static_cast<EngineId>(i));
  CHECK(engine_instantiated(EngineId::i64));
  CHECK(engine_instantiated(EngineId::dec));
  CHECK(!engine_instantiated(EngineId::none));
  CHECK(engine_ops(EngineId::none) == nullptr);
  size_t n = 0;
  Engines::for_each_type([&](auto t) {
    using E = typename decltype(t)::type;
    ++n;
    CHECK(engine_instantiated(E::kId));
    CHECK(string(E::kCaps.name) == engine_name(E::kId));
    CHECK(E::kCaps.elem_bytes == sizeof(typename E::value_type));
    const EngineOps* o = engine_ops(E::kId);
    REQUIRE(o != nullptr);
    CHECK(o->id == E::kId);
    CHECK(o->caps.elem_bytes == E::kCaps.elem_bytes);
  });
  CHECK(n == Engines::size);
}

// caps.simd is the tier decode runs in this build, from the build macros: decode_ints and decode_floats have no sse2 tier, so an
// SSE2 build reports scalar for them (ISS-210: it reported sse2); f64 has sse2 (w16) and avx2 (lock8); the rest are scalar.
// frugal: verifies ISS-210
TEST_CASE("engines: caps.simd is the tier the kernel runs in this build", "[engine]") {
  constexpr SimdTier lock_tier = HL7CORE_NUMBER_WINDOW32 ? SimdTier::avx2 : SimdTier::scalar;
  constexpr SimdTier f64_tier = HL7CORE_NUMBER_WINDOW32 ? SimdTier::avx2 : HL7CORE_NUMBER_WINDOW ? SimdTier::sse2 : SimdTier::scalar;
  CHECK(I16::kCaps.simd == lock_tier);
  CHECK(I32::kCaps.simd == lock_tier);
  CHECK(U16::kCaps.simd == lock_tier);
  CHECK(U32::kCaps.simd == lock_tier);
  CHECK(F32::kCaps.simd == lock_tier);
  CHECK(F64::kCaps.simd == f64_tier);
  Engines::for_each_type([&](auto t) {
    using E = typename decltype(t)::type;
    INFO(E::kCaps.name);
    if (E::kCaps.kind != ValueKind::i16 && E::kCaps.kind != ValueKind::i32 && E::kCaps.kind != ValueKind::u16 && E::kCaps.kind != ValueKind::u32 &&
        E::kCaps.kind != ValueKind::f32 && E::kCaps.kind != ValueKind::f64)
      CHECK(E::kCaps.simd == SimdTier::scalar);
    CHECK(engine_ops(E::kId)->caps.simd == E::kCaps.simd);
  });
}

TEST_CASE("engines: visit and type-erased ops agree with the typed engine", "[engine]") {
  const LoadResult lr = load_site(R"({"profile_format":1,"name":"t","tz":{"zone":"America/New_York"}})");
  REQUIRE(lr.ok());
  const TimeParser tp(lr.site->tz);
  const Engines::Set set{test_context(tp)};
  const Separators sp{};
  const string_view field = "12~20240101123045^7.5";
  for (const EngineId id : {EngineId::i16, EngineId::i32, EngineId::i64, EngineId::u16, EngineId::u32, EngineId::f32, EngineId::f64, EngineId::dt, EngineId::dec, EngineId::tod, EngineId::code, EngineId::cmp}) {
    const EngineOps* o = engine_ops(id);
    REQUIRE(o != nullptr);
    alignas(8) unsigned char raw[16 * 8] = {};   // up to 16-byte elements (dec)
    alignas(8) unsigned char raw2[16 * 8] = {};
    const ValueCount a = o->decode(set.erased(id), field, sp, raw, 8);
    const ValueCount b = Engines::visit(set, id, [&](const auto& e) {
      using T = typename std::decay_t<decltype(e)>::value_type;
      return e.decode(field, sp, reinterpret_cast<T*>(raw2), 8);
    });
    CHECK(a == b);
    CHECK(std::memcmp(raw, raw2, sizeof raw) == 0);
    CHECK(a.parsed + a.bad == 3);  // f32: the 14-digit timestamp is too_wide (stored, in parsed)
  }
  CHECK(Engines::visit(set, EngineId::none, [](const auto&) { return 7; }) == 0);  // not instantiated -> R{}
  unsigned char v[8] = {};
  CHECK(engine_ops(EngineId::dt)->reference(set.erased(EngineId::dt), "20240101", v) == Verdict::ok);
  std::int64_t ns;
  std::memcpy(&ns, v, 8);
  CHECK(ns == 1704085200LL * 1000000000);
  CHECK(engine_ops(EngineId::dt)->reference(set.erased(EngineId::dt), "x", v) == Verdict::bad);
}

// frugal: verifies REQ-059 (f32 too_wide / rounded vs reference)
TEST_CASE("engines: generic conformance over every registered engine", "[engine]") {
  const LoadResult lr = load_site(R"({"profile_format":1,"name":"t","tz":{"zone":"America/New_York"}})");
  REQUIRE(lr.ok());
  const TimeParser tp(lr.site->tz);
  const Engines::Set set{test_context(tp)};
  Engines::for_each_type([&](auto t) {
    using E = typename decltype(t)::type;
    INFO(E::kCaps.name);
    static_assert(Engine<E>);
    std::vector<string> fails;
    conformance(set.template get<E>(), fails);
    for (const string& f : fails) std::fprintf(stderr, "  %s\n", f.c_str());
    CHECK(fails.empty());
  });
  // the narrow code column (u8) is the same engine with another element width; not in the registry, so it is run here
  {
    std::vector<string> fails;
    conformance(Code8(test_codes()), fails);
    for (const string& f : fails) std::fprintf(stderr, "  %s\n", f.c_str());
    CHECK(fails.empty());
  }
}

// frugal: verifies ISS-212
TEST_CASE("engines: u16 / u32 edges (unsigned integer NM overrides)", "[engine]") {
  CHECK(engine_instantiated(EngineId::u32));
  CHECK(engine_from_name("u32") == EngineId::u32);
  CHECK(static_cast<int>(EngineId::u32) == 9);   // the unreleased id it had before step 5d
  const auto one = [](const auto& e, string_view tok) {
    using T = typename std::decay_t<decltype(e)>::value_type;
    const auto in = std::make_unique<char[]>(tok.size());   // exact-size input (ASan)
    std::memcpy(in.get(), tok.data(), tok.size());
    T v{};
    const ValueCount c = e.decode(string_view(in.get(), tok.size()), Separators{}, &v, 1);
    return std::pair<bool, std::uint64_t>{c.parsed == 1 && c.bad == 0, static_cast<std::uint64_t>(v)};
  };
  using P = std::pair<bool, std::uint64_t>;
  const U16 u16;
  const U32 u32;
  // accepted: 0, max, a leading '+' and leading zeros (the decode_ints grammar; -0 is 0)
  for (const auto& [t, v] : std::vector<std::pair<string_view, std::uint64_t>>{{"0", 0}, {"65535", 65535}, {"+7", 7}, {"007", 7}, {"-0", 0}})
    CHECK(one(u16, t) == P{true, v});
  for (const auto& [t, v] : std::vector<std::pair<string_view, std::uint64_t>>{
           {"0", 0}, {"4294967295", 4294967295ull}, {"+12345", 12345}, {"000123456", 123456}, {"65536", 65536}, {"-0", 0}})
    CHECK(one(u32, t) == P{true, v});
  // bad: negative, max + 1, junk, decimals (never too_wide: the int engines keep their exact range)
  for (const string_view t : {"-1", "65536", "-65535", "1.5", "1e3", "+", "12a"}) {
    INFO(t);
    CHECK(!one(u16, t).first);
  }
  for (const string_view t : {"-1", "4294967296", "-4294967295", "99999999999", "1.0", "+"}) {
    INFO(t);
    CHECK(!one(u32, t).first);
  }
}

TEST_CASE("engines: dt floor-divides to coarser units", "[engine]") {
  const LoadResult lr = load_site(R"({"profile_format":1,"name":"t","tz":{"zone":"UTC"}})");
  REQUIRE(lr.ok());
  const TimeParser tp(lr.site->tz);
  const DtEngine<1000000000> sec(tp);
  const DtEngine<1000000> ms(tp);
  CHECK(sec.reference("20240101123045.9").value == 1704112245);
  CHECK(ms.reference("20240101123045.9").value == 1704112245900);
  CHECK(sec.reference("19691231235959.5").value == -1);  // floor, not truncation
  std::int64_t out[2];
  CHECK(sec.decode("19691231235959.5~20240101", Separators{}, out, 2).parsed == 2);
  CHECK(out[0] == -1);
}

// A batch whose OBX.5 NM values are decoded by the extract callback: parse_batch reports the counters and the first too_wide (REQ-066).
// frugal: verifies REQ-066
TEST_CASE("parse_batch reports too_wide count and the batch error flag; parsing continues") {
  const string good = "MSH|^~\\&|A|B\rOBX|1|NM|X||12.5\rOBX|2|NM|Y||16777217\r";
  const string wide = "MSH|^~\\&|A|B\rOBX|1|NM|X||1\rOBX|2|NM|Y||123456789012345678901234567890\rOBX|3|NM|Z||7\r";
  const string junk = "MSH|^~";   // quarantined, the batch goes on
  const std::vector<string_view> recs{good, wide, junk, good};
  Message m;
  std::size_t decoded = 0;
  std::vector<float> got;
  auto run = [&](std::span<const string_view> r) {
    return parse_batch(string_view(), r, m,
        [&](std::size_t i, const Message& mm, BatchReport& rep) {
          for (std::size_t s = 0; s < mm.segment_count(); ++s) {
            if (!mm.is_segment(s, segment_tag("OBX"))) continue;
            const string_view f = mm.field(s, 5);
            float out[4];
            const ValueCount c = F32{}.decode(f, mm.separators(), out, 4);
            decoded += c.parsed;
            got.push_back(out[0]);
            rep.add_values(i, static_cast<std::uint32_t>(f.data() - r[i].data()), c.rounded, c.too_wide, c.bad);
          }
        },
        [](const Quarantine&) {});
  };
  BatchReport r = run(recs);
  CHECK(r.records == 4);
  CHECK(r.parsed == 3);
  CHECK(r.quarantined == 1);
  CHECK(decoded == 2 + 3 + 2);                 // every OBX.5 of every parsed record, the wide one included (stored as the nearest float)
  CHECK(r.values.too_wide == 1);
  CHECK(r.values.rounded == 2);                       // 16777217 in both good records
  CHECK(r.values.bad == 0);
  CHECK(r.error);
  CHECK(r.first_too_wide.index == 1);
  CHECK(recs[1].substr(r.first_too_wide.pos, 6) == "123456");   // the field of the first too_wide value
  const std::vector<string_view> clean{good, good};
  r = run(clean);
  CHECK(r.values.too_wide == 0);
  CHECK_FALSE(r.error);
  CHECK(r.first_too_wide.index == BatchReport::kNoIndex);
  CHECK(r.parsed == 2);
  // plain two-argument callbacks still compile and the report counts records
  const BatchReport r2 = parse_batch(string_view(), std::span<const string_view>(clean), m, [](std::size_t, const Message&) {}, [](const Quarantine&) {});
  CHECK((r2.parsed == 2 && !r2.error));
}
