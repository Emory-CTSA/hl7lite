// Value engines (D13, S1d; plan velvety-petting-dream): the unit the router dispatches to. Each engine is one small
// header-only type with the same interface (the `Engine` concept below); the adapters here only wrap the existing
// decoders (decode_ints, decode_floats, decode_numbers_f64, TimeParser) and change no behavior.
//
//   value_type                              element type written to the output array
//   kId, kCaps                              EngineId and EngineCaps (static constexpr)
//   ValueCount decode(field, seps, out, cap) const
//                                           array sink: tokens split on seps.rep / seps.comp, empty tokens skipped; the
//                                           first min(parsed, cap) values are stored, counting continues past a full array
//                                           (stored == min(c.parsed, cap)); nothing at or past out + cap is written
//   EngineResult<value_type> reference(token) const
//                                           the scalar oracle for ONE token (no separators inside): the verdict and value
//                                           every optimized path is compared to by the conformance test
//
// Engines are objects built from an EngineContext (the dt engine holds the profile's TimeParser, the others are
// stateless). EngineList<...> is the only place engines are listed; it yields visit() (inlined dispatch on an id),
// ops() (type-erased table for generic callers) and the id <-> name strings. See docs/ENGINES.md.
#pragma once

#include <array>
#include <cerrno>
#include <cmath>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <vector>

#include "hl7core/generated/hl7/engine_ids.hpp"
#include "hl7core/parse/parsers/message.hpp"
#include "hl7core/parse/parsers/text.hpp"
#include "hl7core/parse/parsers/time.hpp"
#include "hl7core/parse/dispatch/engines/code.hpp"
#include "hl7core/parse/dispatch/engines/cmp.hpp"
#include "hl7core/parse/parsers/decoders/dec.hpp"

namespace hl7core {

// EngineId, kEngineIdCount and kEngineNames are generated from tools/data/engine_ids.yaml (REQ-060).
enum class ValueKind : std::uint8_t { none = 0, i16, i32, i64, f32, f64, epoch_ns, u16, u32, tod_ns, code_idx, cmp_op, dec };


// Result of one decode call. Fields an engine cannot produce stay 0. first_bad_pos is a byte offset into the field (never
// input text), meaningful only when bad > 0 and the engine's caps.reports_bad_pos is set. err_class: dt only, the TimeErr
// of the first bad token.
// frugal: ISS-222  the counts are a NumberCounts base (parsed, bad, too_wide, rounded, empty); one counting type
struct ValueCount : NumberCounts {
  std::size_t first_bad_pos = 0;
  std::uint8_t err_class = 0;
  std::size_t unknown = 0;        // code: tokens not in the table (stored as index 1, also in parsed)
  friend bool operator==(const ValueCount&, const ValueCount&) = default;
};

enum class Verdict : std::uint8_t { ok, bad, too_wide, unknown };

// Outcome of reference(token). `value` is meaningful for Verdict::ok, for Verdict::too_wide of the f32 engine (nearest float) and for
// Verdict::unknown of the code engine (index 1).
template <class T>
struct EngineResult {
  T value{};
  Verdict verdict = Verdict::bad;
  bool rounded = false;       // ok, but stored as the nearest representable value
  std::uint8_t err_class = 0; // dt: TimeErr
  bool ok() const { return verdict == Verdict::ok; }
};

struct EngineCaps {
  const char* name;
  ValueKind kind;
  std::size_t elem_bytes;
  bool callback_sink;      // has for_each(field, seps, f)
  bool reports_bad_pos;    // fills ValueCount::first_bad_pos
  SimdTier simd;           // the tier decode runs in this build (its kernel's default tier); scalar for engines without vector code
};

// What engines are built from. The time parser must outlive the engines.
struct EngineContext {
  const TimeParser* time = nullptr;
  CodeTableView code;  // the dictionary of the code engine (empty: every token is "not in table")
  EngineContext() = default;
  explicit EngineContext(const TimeParser& t) : time(&t) {}
};

template <class E>
concept Engine = requires(const E& e, std::string_view s, const Separators& sp, typename E::value_type* out, std::size_t cap,
                          const EngineContext& ctx) {
  typename E::value_type;
  E(ctx);
  { E::kId } -> std::convertible_to<EngineId>;
  { E::kCaps } -> std::convertible_to<EngineCaps>;
  { e.decode(s, sp, out, cap) } -> std::same_as<ValueCount>;
  { e.reference(s) } -> std::same_as<EngineResult<typename E::value_type>>;
};

namespace detail {

// [+-]digits{1,} that fits I (the decode_ints grammar); anything else is bad.
template <class I>
inline EngineResult<I> ref_int(std::string_view t) {
  EngineResult<I> r;
  std::size_t i = 0;
  bool neg = false;
  if (!t.empty() && (t[0] == '+' || t[0] == '-')) neg = t[0] == '-', i = 1;
  if (i == t.size()) return r;
  unsigned long long m = 0;
  bool over = false;
  for (; i < t.size(); ++i) {
    const unsigned d = static_cast<unsigned char>(t[i]) - static_cast<unsigned>('0');
    if (d > 9) return r;
    if (m < (1ull << 40)) m = m * 10 + d; else over = true;
  }
  const long long sv = neg ? -static_cast<long long>(m) : static_cast<long long>(m);
  if (over || sv < static_cast<long long>(std::numeric_limits<I>::min()) || sv > static_cast<long long>(std::numeric_limits<I>::max()))
    return r;
  r.value = static_cast<I>(sv);
  r.verdict = Verdict::ok;
  return r;
}

inline bool ref_is_dig(char c) { return c >= '0' && c <= '9'; }

// [+-](digits[.digits]|.digits)[e[+-]digits] converted by strtof; non-finite and range errors are bad (the decode_floats grammar).
// D2 rules (REQ-059), from the digit string (integer + fraction digits, leading zeros dropped, "0" = 1): exponent form = bad;
// integer beyond int32 = too_wide, magnitude > 2^24 = rounded; decimal > 8 significant digits = too_wide, mantissa > 2^24 = rounded.
// A too_wide token carries its nearest float in `value`.
// frugal: REQ-059
inline EngineResult<float> ref_f32(std::string_view t) {
  EngineResult<float> r;
  if (t.empty()) return r;
  std::size_t i = 0, nd = 0;
  std::string ds;
  bool neg = false, dot = false, ex = false;
  if (t[0] == '+' || t[0] == '-') neg = t[0] == '-', ++i;
  while (i < t.size() && ref_is_dig(t[i])) ds.push_back(t[i++]), ++nd;
  if (i < t.size() && t[i] == '.') {
    dot = true;
    ++i;
    while (i < t.size() && ref_is_dig(t[i])) ds.push_back(t[i++]), ++nd;
  }
  if (nd == 0) return r;
  if (i < t.size() && (t[i] == 'e' || t[i] == 'E')) {
    ex = true;
    ++i;
    if (i < t.size() && (t[i] == '+' || t[i] == '-')) ++i;
    std::size_t ne = 0;
    while (i < t.size() && ref_is_dig(t[i])) ++i, ++ne;
    if (!ne) return r;
  }
  if (i != t.size()) return r;
  const std::size_t z0 = ds.find_first_not_of('0');
  const std::string sg = z0 == std::string::npos ? std::string("0") : ds.substr(z0);  // significant digits
  const unsigned long long mag = sg.size() <= 18 ? std::stoull(sg) : ~0ull;
  if (ex) return r;  // exponent forms are bad
  bool round = false, wide = false;
  if (dot) {
    wide = sg.size() > 8;
    round = mag > (1ull << 24);
  } else {
    wide = mag > (neg ? 2147483648ull : 2147483647ull);
    round = mag > (1ull << 24);
  }
  const std::string z(t);
  errno = 0;
  const float f = std::strtof(z.c_str(), nullptr);
  if (errno == ERANGE && f == 0) return r;
  if (!std::isfinite(f) && !wide) return r;
  r.value = f;  // too_wide is stored as the nearest float (+-infinity beyond the float range)
  r.verdict = wide ? Verdict::too_wide : Verdict::ok;
  r.rounded = round && !wide;
  return r;
}

}  // namespace detail

// ---- adapters ---------------------------------------------------------------------------------------------------------

// int16_t / uint16_t / int32_t / uint32_t: wraps decode_ints. Out-of-range integers are `bad` (the int engines keep their exact ranges).
template <class I, EngineId Id, ValueKind Kind>
class IntEngine {
 public:
  using value_type = I;
  static constexpr EngineId kId = Id;
  static constexpr EngineCaps kCaps{kEngineNames[static_cast<std::size_t>(Id)], Kind, sizeof(I), false, false, detail::kIntsTier};  // frugal: ISS-210
  IntEngine() = default;
  explicit IntEngine(const EngineContext&) {}
  ValueCount decode(std::string_view field, const Separators& seps, I* out, std::size_t cap) const {
    NumberCounts c;
    decode_ints<I>(field, seps, out, cap, c);
    return ValueCount{c};
  }
  EngineResult<I> reference(std::string_view token) const { return detail::ref_int<I>(token); }
};
using I16 = IntEngine<std::int16_t, EngineId::i16, ValueKind::i16>;
using I32 = IntEngine<std::int32_t, EngineId::i32, ValueKind::i32>;
using U16 = IntEngine<std::uint16_t, EngineId::u16, ValueKind::u16>;
// frugal: ISS-212  u32 (id 9) is back (owner 2026-11-08): the nm_u32 plan of the 5-9 digit integer NM overrides (target uint32).
using U32 = IntEngine<std::uint32_t, EngineId::u32, ValueKind::u32>;

// float32: wraps decode_floats with the D2 range rules (REQ-059). A too_wide token is stored as the nearest float (also in parsed, output
// aligned with the tokens); the caller decides what too_wide > 0 means.
// frugal: REQ-059
class F32 {
 public:
  using value_type = float;
  static constexpr EngineId kId = EngineId::f32;
  static constexpr EngineCaps kCaps{"f32", ValueKind::f32, sizeof(float), false, false, detail::kF32Tier};  // frugal: ISS-210
  F32() = default;
  explicit F32(const EngineContext&) {}
  ValueCount decode(std::string_view field, const Separators& seps, float* out, std::size_t cap) const {
    NumberCounts c;
    decode_floats(field, seps, out, cap, c);
    return ValueCount{c};
  }
  // frugal: ISS-236  decode() that also reports the bad token starts and the empty positions (decode_floats_marked); out of line, as
  // decode() is behind the engine table, so the decode loops stay out of the caller
  HL7CORE_NOINLINE ValueCount decode_marked(std::string_view field, const Separators& seps, float* out, std::size_t cap,
                                            std::vector<std::size_t>& bad_at, std::size_t& empty) const {
    NumberCounts c;
    decode_floats_marked(field, seps, out, cap, c, bad_at, empty);
    return ValueCount{c};
  }
  EngineResult<float> reference(std::string_view token) const { return detail::ref_f32(token); }
};

// double: wraps the existing double engine (decode_numbers_f64); reached only through the router (D4).
class F64 {
 public:
  using value_type = double;
  static constexpr EngineId kId = EngineId::f64;
  static constexpr EngineCaps kCaps{"f64", ValueKind::f64, sizeof(double), false, false, detail::kF64Tier};  // frugal: ISS-210
  F64() = default;
  explicit F64(const EngineContext&) {}
  ValueCount decode(std::string_view field, const Separators& seps, double* out, std::size_t cap) const {
    NumberCounts c;
    decode_numbers_f64(field, seps, out, cap, c);
    return ValueCount{c};
  }
  EngineResult<double> reference(std::string_view token) const {
    EngineResult<double> r;
    if (parse_double(token, r.value)) r.verdict = Verdict::ok;
    return r;
  }
};

namespace detail {
// Tokens of `field` split on seps.rep / seps.comp, empty ones skipped: f(token, offset).
template <class F>
inline void for_each_token_at(std::string_view field, const Separators& seps, F&& f) {
  const std::size_t n = field.size();
  std::size_t i = 0;
  while (i < n) {
    if (field[i] == seps.rep || field[i] == seps.comp) {
      ++i;
      continue;
    }
    std::size_t e = i + 1;
    while (e < n && field[e] != seps.rep && field[e] != seps.comp) ++e;
    f(field.substr(i, e - i), i);
    i = e;
  }
}
}  // namespace detail

// int64: decimal integer tokens [+-]digits that fit int64 (dec.hpp has the rules); anything else, including a value beyond the range, is `bad`.
// Tokens are split like the other engines; stream/bulk array sink only. reference() is i64_parse_reference, the oracle of the SWAR i64_parse.
// frugal: ISS-097
// frugal: REQ-061
class I64 {
 public:
  using value_type = std::int64_t;
  static constexpr EngineId kId = EngineId::i64;
  static constexpr EngineCaps kCaps{"i64", ValueKind::i64, sizeof(std::int64_t), false, true, SimdTier::scalar};
  I64() = default;
  explicit I64(const EngineContext&) {}
  ValueCount decode(std::string_view field, const Separators& seps, std::int64_t* out, std::size_t cap) const {
    ValueCount c;
    detail::for_each_token_at(field, seps, [&](std::string_view t, std::size_t at) {
      const I64Parse p = i64_parse(t);
      if (p.status != NumStatus::ok) {
        if (c.bad == 0) c.first_bad_pos = at;
        ++c.bad;
        return;
      }
      if (c.parsed < cap) out[c.parsed] = p.value;
      ++c.parsed;
    });
    return c;
  }
  EngineResult<std::int64_t> reference(std::string_view token) const {
    EngineResult<std::int64_t> r;
    const I64Parse p = i64_parse_reference(token);
    if (p.status == NumStatus::ok) r.value = p.value, r.verdict = Verdict::ok;
    return r;
  }
};

// dec: exact scaled decimal, DecValue{int64 mantissa, int8 scale} (dec.hpp has the layout and rules). More than 18 significant digits is too_wide:
// stored as the nearest representable value, counted in `parsed` and `too_wide` (the f32 rule); exponent forms and junk are `bad`.
// frugal: ISS-078
// frugal: REQ-061
class Dec {
 public:
  using value_type = DecValue;
  static constexpr EngineId kId = EngineId::dec;
  static constexpr EngineCaps kCaps{"dec", ValueKind::dec, sizeof(DecValue), false, true, SimdTier::scalar};
  Dec() = default;
  explicit Dec(const EngineContext&) {}
  ValueCount decode(std::string_view field, const Separators& seps, DecValue* out, std::size_t cap) const {
    ValueCount c;
    detail::for_each_token_at(field, seps, [&](std::string_view t, std::size_t at) {
      const DecParse p = dec_parse(t);
      if (p.status == NumStatus::bad) {
        if (c.bad == 0) c.first_bad_pos = at;
        ++c.bad;
        return;
      }
      if (c.parsed < cap) out[c.parsed] = p.value;
      ++c.parsed;
      c.too_wide += p.status == NumStatus::too_wide;
    });
    return c;
  }
  EngineResult<DecValue> reference(std::string_view token) const {
    EngineResult<DecValue> r;
    const DecParse p = dec_parse_reference(token);
    if (p.status == NumStatus::bad) return r;
    r.value = p.value;
    r.verdict = p.status == NumStatus::too_wide ? Verdict::too_wide : Verdict::ok;
    return r;
  }
};

// dt: DTM / TS.1 / DT / short DTM via TimeParser, output int64 UTC time in units of Div nanoseconds (floor division; 1 = ns).
// Tokens are split on seps.rep / seps.comp like the number engines. reference() is TimeParser::parse_reference (the scalar
// oracle of the fast parse() that decode() uses).
template <std::int64_t Div = 1>
class DtEngine {
 public:
  using value_type = std::int64_t;
  static constexpr EngineId kId = EngineId::dt;
  static constexpr EngineCaps kCaps{"dt", ValueKind::epoch_ns, sizeof(std::int64_t), false, true, SimdTier::scalar};
  explicit DtEngine(const EngineContext& c) : tp_(c.time) {}
  explicit DtEngine(const TimeParser& tp) : tp_(&tp) {}
  ValueCount decode(std::string_view field, const Separators& seps, std::int64_t* out, std::size_t cap) const {
    TimeBrief t;
    const std::size_t stored = decode_times_brief(*tp_, field, seps, out, cap, t);
    if constexpr (Div != 1)
      for (std::size_t k = 0; k < stored; ++k) out[k] = scale(out[k]);
    ValueCount c;
    c.parsed = t.parsed;
    c.bad = t.bad;
    c.first_bad_pos = t.first_bad_pos;
    c.err_class = static_cast<std::uint8_t>(t.first_err);
    return c;
  }
  EngineResult<std::int64_t> reference(std::string_view token) const {
    EngineResult<std::int64_t> r;
    const TimeValue v = tp_->parse_reference(token);
    if (v.ok()) {
      r.value = scale(v.utc_ns);
      r.verdict = Verdict::ok;
    } else {
      r.err_class = static_cast<std::uint8_t>(v.err);
    }
    return r;
  }

 private:
  static std::int64_t scale(std::int64_t ns) {
    if constexpr (Div == 1) {
      return ns;
    } else {
      const std::int64_t q = ns / Div;
      return (ns % Div != 0 && ns < 0) ? q - 1 : q;
    }
  }
  const TimeParser* tp_;
};
using Dt = DtEngine<1>;

// tod: HL7 TM -> int64 nanoseconds since midnight (wall clock as written, see time.hpp parse_tod). decode() stores the nanoseconds; the companions
// (digits given, zone offset) and the TodCount tallies come from decode_tods / decode_full. The offset repair tolerance is the profile's
// (EngineContext::time), 0 without one. reference() is parse_tod_reference, the scalar oracle of the SWAR parse_tod that decode() uses.
// frugal: ISS-079
class Tod {
 public:
  using value_type = std::int64_t;
  static constexpr EngineId kId = EngineId::tod;
  static constexpr EngineCaps kCaps{"tod", ValueKind::tod_ns, sizeof(std::int64_t), false, true, SimdTier::scalar};
  Tod() = default;
  explicit Tod(const EngineContext& c) : snap_(c.time ? c.time->repair_snap_minutes() : 0) {}
  ValueCount decode(std::string_view field, const Separators& seps, std::int64_t* out, std::size_t cap) const {
    TimeBrief t;
    decode_tods_brief(snap_, field, seps, TodOut{out, nullptr, nullptr}, cap, t);
    ValueCount c;
    c.parsed = t.parsed;
    c.bad = t.bad;
    c.first_bad_pos = t.first_bad_pos;
    c.err_class = static_cast<std::uint8_t>(t.first_err);
    return c;
  }
  // With companions and tallies; null columns are skipped. Returns the number stored.
  std::size_t decode_full(std::string_view field, const Separators& seps, const TodOut& out, std::size_t cap, TodCount& c) const {
    return decode_tods(snap_, field, seps, out, cap, c);
  }
  TodValue parse(std::string_view token) const { return parse_tod(token, snap_); }
  EngineResult<std::int64_t> reference(std::string_view token) const {
    EngineResult<std::int64_t> r;
    const TodValue v = parse_tod_reference(token, snap_);
    if (v.ok()) {
      r.value = v.ns;
      r.verdict = Verdict::ok;
    } else {
      r.err_class = static_cast<std::uint8_t>(v.err);
    }
    return r;
  }

 private:
  int snap_ = 0;
};

// code: closed HL7 table value -> dictionary index (code.hpp): 0 absent (no token), 1 not in the table, 2 + position of the code. Every non-empty
// token is stored (output aligned with the tokens) and counted in `parsed`; a token that is not in the table is index 1 and also counted in
// `unknown`. Over a tri-state dictionary ([N, Y]) the indexes read 2 = false, 3 = true (Tri). T is the column width: Code16 is the registered
// engine (`code`), Code8 the u8 column for dictionaries of at most 254 codes (code_width() == 1); Code8 counts a code whose index does not fit as
// `bad`. The dictionary comes from EngineContext::code or the constructor and must outlive the engine. Lookup: an open-addressing hash of the
// first 8 bytes and the length, built once at construction; reference() is the linear scan (code_index_reference), the oracle of decode().
// frugal: ISS-080
template <class T, ValueKind Kind>
class CodeEngine {
 public:
  using value_type = T;
  static constexpr EngineId kId = EngineId::code;
  static constexpr EngineCaps kCaps{"code", Kind, sizeof(T), false, true, SimdTier::scalar};
  CodeEngine() = default;
  explicit CodeEngine(const EngineContext& c) : CodeEngine(c.code) {}
  explicit CodeEngine(const CodeTableView& v) : table_(v) {
    std::size_t cap = 4;
    while (cap < 2 * static_cast<std::size_t>(v.count)) cap *= 2;
    slots_.assign(cap, 0);
    for (std::size_t i = 0; i < v.count; ++i) {
      std::size_t h = hash(v.code(i)) & (cap - 1);
      if (find_in(v.code(i)) != 0) continue;  // a repeated code keeps its first position
      while (slots_[h] != 0) h = (h + 1) & (cap - 1);
      slots_[h] = static_cast<std::uint16_t>(i + 1);
    }
  }
  const CodeTableView& table() const { return table_; }

  // The index of one token: 0 empty, 1 unknown, 2 + position (a size_t, before the column width is applied).
  std::size_t index(std::string_view token) const {
    if (token.empty()) return kCodeAbsent;
    const std::size_t f = find_in(token);
    return f ? kCodeFirst + f - 1 : kCodeUnknown;
  }

  ValueCount decode(std::string_view field, const Separators& seps, T* out, std::size_t cap) const {
    ValueCount c;
    const std::size_t n = field.size();
    std::size_t i = 0;
    while (i < n) {
      if (field[i] == seps.rep || field[i] == seps.comp) {
        ++i;
        continue;
      }
      std::size_t e = i + 1;
      while (e < n && field[e] != seps.rep && field[e] != seps.comp) ++e;
      const std::size_t x = index(field.substr(i, e - i));
      if (x > std::numeric_limits<T>::max()) {
        if (c.bad == 0) c.first_bad_pos = i;
        ++c.bad;
      } else {
        if (c.parsed < cap) out[c.parsed] = static_cast<T>(x);
        ++c.parsed;
        c.unknown += x == kCodeUnknown;
      }
      i = e;
    }
    return c;
  }
  EngineResult<T> reference(std::string_view token) const {
    EngineResult<T> r;
    const std::size_t x = code_index_reference(table_, token);
    if (x > std::numeric_limits<T>::max()) return r;  // bad: the index does not fit the column
    r.value = static_cast<T>(x);
    r.verdict = x == kCodeUnknown ? Verdict::unknown : Verdict::ok;
    return r;
  }

 private:
  // Hash of the first 8 bytes and the length; shorter tokens use overlapping loads (no read outside the token, no variable-length memcpy).
  static std::uint32_t hash(std::string_view t) {
    const char* p = t.data();
    const std::size_t n = t.size();
    std::uint64_t w;
    if (n >= 8) {
      std::memcpy(&w, p, 8);
    } else if (n >= 4) {
      std::uint32_t a, b;
      std::memcpy(&a, p, 4);
      std::memcpy(&b, p + n - 4, 4);
      w = a | static_cast<std::uint64_t>(b) << 32;
    } else if (n >= 2) {
      std::uint16_t a, b;
      std::memcpy(&a, p, 2);
      std::memcpy(&b, p + n - 2, 2);
      w = a | static_cast<std::uint64_t>(b) << 16;
    } else {
      w = n ? static_cast<unsigned char>(p[0]) : 0;
    }
    w = (w ^ (static_cast<std::uint64_t>(n) << 58)) * 0x9E3779B97F4A7C15ull;
    return static_cast<std::uint32_t>(w >> 32);
  }
  // slot value of the code equal to `t` (position + 1), 0 when none
  std::size_t find_in(std::string_view t) const {
    if (table_.count <= kLinearMax) {  // a handful of codes (Y/N): a scan beats the hash
      for (std::size_t i = 0; i < table_.count; ++i)
        if (table_.code(i) == t) return i + 1;
      return 0;
    }
    if (slots_.empty()) return 0;
    const std::size_t mask = slots_.size() - 1;
    for (std::size_t h = hash(t) & mask; slots_[h] != 0; h = (h + 1) & mask)
      if (table_.code(slots_[h] - 1u) == t) return slots_[h];
    return 0;
  }
  static constexpr std::size_t kLinearMax = 4;  // measured crossover (engines_bench code/*): at 2 codes the scan wins, at 25 the hash wins by 2x
  CodeTableView table_;
  std::vector<std::uint16_t> slots_;
};
using Code16 = CodeEngine<std::uint16_t, ValueKind::code_idx>;
using Code8 = CodeEngine<std::uint8_t, ValueKind::code_idx>;

// cmp: the SN comparator (SN.1) -> u8 CmpOp (1 < , 2 <=, 3 =, 4 >=, 5 >, 6 <>; cmp.hpp). Tokens are split on seps.rep / seps.comp like the other
// engines (the plan `sn_cmp` hands it SN.1 alone; the numbers SN.2/SN.4 go to f32, SN.3 to the sn_sep target). Empty tokens are
// skipped (no comparator = CmpOp::none, the column default); a token that is not one of the six texts is `bad`.
// frugal: ISS-081
class Cmp {
 public:
  using value_type = std::uint8_t;
  static constexpr EngineId kId = EngineId::cmp;
  static constexpr EngineCaps kCaps{"cmp", ValueKind::cmp_op, sizeof(std::uint8_t), false, true, SimdTier::scalar};
  Cmp() = default;
  explicit Cmp(const EngineContext&) {}
  ValueCount decode(std::string_view field, const Separators& seps, std::uint8_t* out, std::size_t cap) const {
    ValueCount c;
    const std::size_t n = field.size();
    std::size_t i = 0;
    while (i < n) {
      if (field[i] == seps.rep || field[i] == seps.comp) {
        ++i;
        continue;
      }
      std::size_t e = i + 1;
      while (e < n && field[e] != seps.rep && field[e] != seps.comp) ++e;
      const int op = cmp_op(field.substr(i, e - i));
      if (op < 0) {
        if (c.bad == 0) c.first_bad_pos = i;
        ++c.bad;
      } else {
        if (c.parsed < cap) out[c.parsed] = static_cast<std::uint8_t>(op);
        ++c.parsed;
      }
      i = e;
    }
    return c;
  }
  EngineResult<std::uint8_t> reference(std::string_view token) const {
    EngineResult<std::uint8_t> r;
    const int op = cmp_op_reference(token);
    if (op >= 0) {
      r.value = static_cast<std::uint8_t>(op);
      r.verdict = Verdict::ok;
    }
    return r;
  }
};

// ---- id <-> name -----------------------------------------------------------------------------------------------------

inline const char* engine_name(EngineId id) {
  const auto i = static_cast<std::size_t>(id);
  return i < kEngineIdCount ? kEngineNames[i] : "none";
}
// "none" for an unknown name (and for "none").
inline EngineId engine_from_name(std::string_view s) {
  for (std::size_t i = 1; i < kEngineIdCount; ++i)
    if (s == kEngineNames[i]) return static_cast<EngineId>(i);
  return EngineId::none;
}

// ---- registry --------------------------------------------------------------------------------------------------------

// One row of the type-erased table: `eng` is the engine object (Set::erased(id)), `out` an array of caps.elem_bytes elements.
struct EngineOps {
  EngineId id;
  EngineCaps caps;
  ValueCount (*decode)(const void* eng, std::string_view field, const Separators& seps, void* out, std::size_t cap);
  Verdict (*reference)(const void* eng, std::string_view token, void* out);  // writes the value on ok
};

namespace detail {
template <class E>
ValueCount ops_decode(const void* eng, std::string_view field, const Separators& seps, void* out, std::size_t cap) {
  return static_cast<const E*>(eng)->decode(field, seps, static_cast<typename E::value_type*>(out), cap);
}
template <class E>
Verdict ops_reference(const void* eng, std::string_view token, void* out) {
  const auto r = static_cast<const E*>(eng)->reference(token);
  if (r.ok()) *static_cast<typename E::value_type*>(out) = r.value;
  return r.verdict;
}
template <class... Es>
constexpr bool ids_distinct() {
  constexpr std::array<EngineId, sizeof...(Es)> ids{Es::kId...};
  for (std::size_t i = 0; i < ids.size(); ++i) {
    if (ids[i] == EngineId::none) return false;
    for (std::size_t j = i + 1; j < ids.size(); ++j)
      if (ids[i] == ids[j]) return false;
  }
  return true;
}
}  // namespace detail

// The only place engines are listed. `Set` is the engine objects built from one context; hot code calls
// List::visit(set, id, f) and gets f(engine) instantiated and inlined per engine (no indirect call).
template <Engine... Es>
struct EngineList {
  static_assert(detail::ids_distinct<Es...>(), "EngineList: duplicate or none EngineId");
  static constexpr std::size_t size = sizeof...(Es);

  class Set {
   public:
    explicit Set(const EngineContext& c) : e_(Es(c)...) {}
    template <class E>
    const E& get() const { return std::get<E>(e_); }
    const void* erased(EngineId id) const {
      const void* r = nullptr;
      ((id == Es::kId ? (r = &std::get<Es>(e_), true) : false) || ...);
      return r;
    }
   private:
    std::tuple<Es...> e_;
  };

  static constexpr bool has(EngineId id) { return ((id == Es::kId) || ...); }

  // Calls f(engine) for the engine with this id (a compare chain over a handful of ids; the compiler folds it into a
  // switch and inlines each branch). All branches must return the same type; an id not in the list returns R{}.
  template <class F>
  static decltype(auto) visit(const Set& s, EngineId id, F&& f) {
    using R = std::invoke_result_t<F&, const std::tuple_element_t<0, std::tuple<Es...>>&>;
    if constexpr (std::is_void_v<R>) {
      ((id == Es::kId ? (f(s.template get<Es>()), true) : false) || ...);
    } else {
      R r{};
      ((id == Es::kId ? (r = f(s.template get<Es>()), true) : false) || ...);
      return r;
    }
  }

  // f(std::type_identity<E>{}) for every engine, in list order (the generic harnesses).
  template <class F>
  static void for_each_type(F&& f) { (f(std::type_identity<Es>{}), ...); }

  // nullptr for an id that is not instantiated (none).
  static const EngineOps* ops(EngineId id) {
    static constexpr std::array<EngineOps, sizeof...(Es)> table{
        EngineOps{Es::kId, Es::kCaps, &detail::ops_decode<Es>, &detail::ops_reference<Es>}...};
    for (const EngineOps& o : table)
      if (o.id == id) return &o;
    return nullptr;
  }
};

// The registered engines (every id of engine_ids.yaml except none; a retired id, engine_ids.yaml `retired`, would have none).
using Engines = EngineList<I16, I32, I64, U16, U32, F32, F64, Dt, Dec, Tod, Code16, Cmp>;

inline const EngineOps* engine_ops(EngineId id) { return Engines::ops(id); }
inline bool engine_instantiated(EngineId id) { return Engines::has(id); }

static_assert(Engine<I16> && Engine<I32> && Engine<U16> && Engine<U32> && Engine<F32> && Engine<F64> && Engine<Dt> && Engine<Tod> && Engine<I64> && Engine<Dec> && Engine<Code16> && Engine<Code8> && Engine<Cmp>);

}  // namespace hl7core
