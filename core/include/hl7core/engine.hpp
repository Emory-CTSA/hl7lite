// Value engines (D13, S1d; plan velvety-petting-dream): the unit the router dispatches to. Each engine is one small
// header-only type with the same interface (the `Engine` concept below); the adapters here only wrap the existing
// decoders (decode_ints, decode_floats, decode_numbers(double*), TimeParser) and change no behavior.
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
#include <limits>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>

#include "hl7core/generated/engine_ids.hpp"
#include "hl7core/message.hpp"
#include "hl7core/text.hpp"
#include "hl7core/time.hpp"

namespace hl7core {

// EngineId, kEngineIdCount and kEngineNames are generated from tools/data/engine_ids.yaml (REQ-060).
enum class ValueKind : std::uint8_t { none = 0, i16, i32, i64, f32, f64, epoch_ns, u16, u32 };
enum class SimdTier : std::uint8_t { scalar, sse2, avx2 };


// Result of one decode call. Fields an engine cannot produce stay 0. first_bad_pos is a byte offset into the field (never
// input text), meaningful only when bad > 0 and the engine's caps.reports_bad_pos is set. err_class: dt only, the TimeErr
// of the first bad token.
struct ValueCount {
  std::size_t parsed = 0;         // tokens that parsed (stored up to the capacity)
  std::size_t bad = 0;            // non-empty tokens that did not parse
  std::size_t too_wide = 0;       // valid but not representable (beyond the type's range; engines that count it)
  std::size_t rounded = 0;        // stored as the nearest representable value (float32 mantissa above 2^24)
  std::size_t first_bad_pos = 0;
  std::uint8_t err_class = 0;
  friend bool operator==(const ValueCount&, const ValueCount&) = default;
};

enum class Verdict : std::uint8_t { ok, bad, too_wide };

// Outcome of reference(token). `value` is meaningful for Verdict::ok only.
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
  SimdTier simd;           // best tier compiled into this build
};

// What engines are built from. The time parser must outlive the engines.
struct EngineContext {
  const TimeParser* time = nullptr;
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

inline constexpr SimdTier kBuildTier =
#if HL7CORE_NUMBER_WINDOW32
    SimdTier::avx2;
#elif HL7CORE_NUMBER_WINDOW
    SimdTier::sse2;
#else
    SimdTier::scalar;
#endif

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
// D2 rules (REQ-059), from the digit string (integer + fraction digits, leading zeros dropped, "0" = 1): exponent form > 7 significant
// digits = too_wide; integer beyond int32 = too_wide, magnitude > 2^24 = rounded; decimal > 8 significant digits = too_wide, mantissa > 2^24 = rounded.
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
  bool round = false;
  if (ex) {
    if (sg.size() > 7) r.verdict = Verdict::too_wide;
  } else if (dot) {
    if (sg.size() > 8) r.verdict = Verdict::too_wide;
    round = mag > (1ull << 24);
  } else {
    if (mag > (neg ? 2147483648ull : 2147483647ull)) r.verdict = Verdict::too_wide;
    round = mag > (1ull << 24);
  }
  if (r.verdict == Verdict::too_wide) return r;
  const std::string z(t);
  errno = 0;
  const float f = std::strtof(z.c_str(), nullptr);
  if (!std::isfinite(f) || (errno == ERANGE && f == 0)) return r;
  r.value = f;
  r.verdict = Verdict::ok;
  r.rounded = round;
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
  static constexpr EngineCaps kCaps{kEngineNames[static_cast<std::size_t>(Id)], Kind, sizeof(I), false, false, detail::kBuildTier};
  IntEngine() = default;
  explicit IntEngine(const EngineContext&) {}
  ValueCount decode(std::string_view field, const Separators& seps, I* out, std::size_t cap) const {
    NumberCount c;
    decode_ints<I>(field, seps, out, cap, c);
    return ValueCount{c.parsed, c.bad, 0, 0, 0, 0};
  }
  EngineResult<I> reference(std::string_view token) const { return detail::ref_int<I>(token); }
};
using I16 = IntEngine<std::int16_t, EngineId::i16, ValueKind::i16>;
using I32 = IntEngine<std::int32_t, EngineId::i32, ValueKind::i32>;
using U16 = IntEngine<std::uint16_t, EngineId::u16, ValueKind::u16>;
using U32 = IntEngine<std::uint32_t, EngineId::u32, ValueKind::u32>;

// float32: wraps decode_floats with the D2 range rules (REQ-059). A too_wide token is not stored (later tokens shift down); the caller
// must treat too_wide > 0 as an error.
// frugal: REQ-059
class F32 {
 public:
  using value_type = float;
  static constexpr EngineId kId = EngineId::f32;
  static constexpr EngineCaps kCaps{"f32", ValueKind::f32, sizeof(float), false, false, detail::kBuildTier};
  F32() = default;
  explicit F32(const EngineContext&) {}
  ValueCount decode(std::string_view field, const Separators& seps, float* out, std::size_t cap) const {
    NumberCount c;
    decode_floats(field, seps, out, cap, c);
    return ValueCount{c.parsed, c.bad, c.too_wide, c.rounded, 0, 0};
  }
  EngineResult<float> reference(std::string_view token) const { return detail::ref_f32(token); }
};

// double: wraps the existing double engine (decode_numbers(double*)); reached only through the router (D4).
class F64 {
 public:
  using value_type = double;
  static constexpr EngineId kId = EngineId::f64;
  static constexpr EngineCaps kCaps{"f64", ValueKind::f64, sizeof(double), false, false, detail::kBuildTier};
  F64() = default;
  explicit F64(const EngineContext&) {}
  ValueCount decode(std::string_view field, const Separators& seps, double* out, std::size_t cap) const {
    NumberCount c;
    decode_numbers(field, seps, out, cap, c);
    return ValueCount{c.parsed, c.bad, 0, 0, 0, 0};
  }
  EngineResult<double> reference(std::string_view token) const {
    EngineResult<double> r;
    if (parse_double(token, r.value)) r.verdict = Verdict::ok;
    return r;
  }
};

// int64 is declared (EngineId::i64, ValueKind::i64) and deliberately has no engine type: not instantiated until approved.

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
      const TimeValue v = tp_->parse(field.substr(i, e - i));
      if (v.ok()) {
        if (c.parsed < cap) out[c.parsed] = scale(v.utc_ns);
        ++c.parsed;
      } else {
        if (c.bad == 0) {
          c.first_bad_pos = i;
          c.err_class = static_cast<std::uint8_t>(v.err);
        }
        ++c.bad;
      }
      i = e;
    }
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

  // nullptr for an id that is not instantiated (none, i64).
  static const EngineOps* ops(EngineId id) {
    static constexpr std::array<EngineOps, sizeof...(Es)> table{
        EngineOps{Es::kId, Es::kCaps, &detail::ops_decode<Es>, &detail::ops_reference<Es>}...};
    for (const EngineOps& o : table)
      if (o.id == id) return &o;
    return nullptr;
  }
};

// The registered engines (i64 and dec are declared and not instantiated).
using Engines = EngineList<I16, I32, U16, U32, F32, F64, Dt>;

inline const EngineOps* engine_ops(EngineId id) { return Engines::ops(id); }
inline bool engine_instantiated(EngineId id) { return Engines::has(id); }

static_assert(Engine<I16> && Engine<I32> && Engine<U16> && Engine<U32> && Engine<F32> && Engine<F64> && Engine<Dt>);

}  // namespace hl7core
