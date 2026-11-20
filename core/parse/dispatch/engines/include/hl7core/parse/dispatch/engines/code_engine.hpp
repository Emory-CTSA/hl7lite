// The closed-table code engine CodeEngine / Code16 / Code8 (dictionary in code.hpp): see engine.hpp for the Engine interface.
#pragma once

#include "hl7core/parse/dispatch/engines/engine.hpp"

// Dictionary size up to which a scan beats the hash. Measured at configure time on the build host (tools/calibrate) and compiled in as a
// PUBLIC definition of hl7core; HL7CORE_CALIBRATE=OFF uses the default 4. The result is the same for any value (docs/DESIGN.md).
// frugal: ISS-410
#ifndef HL7CORE_LINEAR_MAX
#define HL7CORE_LINEAR_MAX 4
#endif

namespace hl7core {

// code: closed HL7 table value -> dictionary index (code.hpp): 0 absent (no token), 1 not in the table, 2 + position of the code. Every non-empty
// token is stored (output aligned with the tokens) and counted in `parsed`; a token that is not in the table is index 1 and also counted in
// `unknown`. Over a tri-state dictionary ([N, Y]) the indexes read 2 = false, 3 = true (Tri). T is the column width: Code16 is the registered
// engine (`code`), Code8 the u8 column for dictionaries of at most 254 codes (code_width() == 1); Code8 counts a code whose index does not fit as
// `bad`. The dictionary comes from EngineContext::code or the constructor and must outlive the engine. Lookup: an open-addressing hash of the
// first 8 bytes and the length, built once at construction; reference() is the linear scan (code_index_reference), the oracle of decode().
// frugal: ISS-080
template <class T, ValueKind Kind, std::size_t LinearMax = HL7CORE_LINEAR_MAX>  // LinearMax: forced only by tests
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
    if (table_.count <= LinearMax) {  // a handful of codes (Y/N): a scan beats the hash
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
  CodeTableView table_;
  std::vector<std::uint16_t> slots_;
};
using Code16 = CodeEngine<std::uint16_t, ValueKind::code_idx>;
using Code8 = CodeEngine<std::uint8_t, ValueKind::code_idx>;

}  // namespace hl7core
