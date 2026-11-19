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
// This header is the interface and what every engine shares; each engine is its own <name>_engine.hpp and registry.hpp lists them all.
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
#include "hl7core/parse/parsers/decoders/dec.hpp"

namespace hl7core {

// EngineId, kEngineIdCount and kEngineNames are generated from tools/codegen/data/engine_ids.yaml (REQ-060).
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

}  // namespace hl7core
