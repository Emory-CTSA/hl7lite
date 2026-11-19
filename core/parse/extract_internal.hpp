// Private to the ParsePlanExtractor translation units (extract.cpp, extract_put.cpp, extract_decode.cpp, extract_prepare.cpp):
// the file-local helpers (internal linkage, one copy per unit, as when they were one file) and the always-inline text cell members.
#pragma once

#include "hl7core/parse/extract.hpp"

#include <algorithm>
#include <bit>
#include <cassert>
#include <cmath>
#include <cstring>
#include <limits>
#include <new>
#include <optional>
#include <stdexcept>
#include <type_traits>

#include "hl7core/generated/hl7/routing_tables.hpp"

#if defined(HL7CORE_HAVE_SSE2)   // frugal: ISS-291 (HL7CORE_FORCE_SCALAR covers list_gaps)
#include <emmintrin.h>
#endif

namespace hl7core {
namespace {

// Tgt (the index into generated::kPlanRoutingTargets) and kTargets come from engine_ids.yaml (ISS-227); the order is checked by
// eval/tests/python/unit/test_engine_ids.py and the count here.
static_assert(kTargetCount == std::size(generated::kPlanRoutingTargets));

struct Slot {
  bool have = false;
  float f = 0;
  double d = 0;
  std::int32_t i = 0;
  std::uint8_t op = 0, prec = 0;
  std::int16_t zone = 0;
  std::int64_t ns = 0;
  std::int64_t l = 0;          // int64 / dec mantissa
  std::int8_t scale = 0;       // dec
  bool wide = false;           // dec: more than 18 significant digits (stored rounded, the raw text is also kept)
  std::uint32_t idx = 0;       // code index
  std::string_view raw;        // code: the token (stored when idx == 1)
};

// frugal: ISS-236
// Up to N elements of T on the stack, only the first n value-initialized (put() reads entries below the plan size only): a call no
// longer zeroes all N whatever the plan size. T is trivially destructible, so nothing is destroyed.
template <class T, unsigned N>
class FirstN {
 public:
  explicit FirstN(unsigned n) {
    for (unsigned k = 0; k < n; ++k) ::new (static_cast<void*>(&u_[k].v)) T();
  }
  T& operator[](std::size_t k) { return u_[k].v; }
  const T& operator[](std::size_t k) const { return u_[k].v; }

 private:
  static_assert(std::is_trivially_destructible_v<T>);
  union U {
    U() {}
    T v;
  } u_[N];
};

// frugal: ISS-236  plan target ids index kTargets directly (no per-call name lookup on the store path): the routing table's target
// names (engine_policy.yaml targets) and kTargets (engine_ids.yaml targets) must be the same list in the same order.
constexpr bool routing_targets_match() {
  if (std::size(generated::kPlanRoutingTargets) != kTargetCount) return false;
  for (std::size_t i = 0; i < kTargetCount; ++i)
    if (std::string_view(generated::kPlanRoutingTargets[i]) != std::string_view(kTargets[i].name)) return false;
  return true;
}
static_assert(routing_targets_match(), "routing_tables.hpp targets and engine_ids.hpp kTargets differ: regenerate both");

// The target this extract layer can decode with the given engine, else t_none (date32, b64, mismatches).
// frugal: ISS-227  a table lookup (kTargets[t].engine; none = no decoder here) plus the one kept rule: float_list takes whole fields (comp 0)
[[maybe_unused]] Tgt supported(const ParsePlanEntry& e) {
  if (e.target >= kTargetCount) return t_none;
  const EngineId want = kTargets[e.target].engine;
  if (want == EngineId::none || e.engine != static_cast<std::uint8_t>(want)) return t_none;
  if (e.target == t_flist && e.comp != 0) return t_none;
  return static_cast<Tgt>(e.target);
}

[[maybe_unused]] bool group_ok(const RecordBatch& b, std::size_t pos, const TargetColumns& tc) {
  if (tc.n == 0 || pos + tc.n > b.column_count()) return false;
  for (unsigned j = 0; j < tc.n; ++j) {
    const ColumnDesc& d = b.column(pos + j).desc;
    if (d.type != tc.type[j] && !(j == 0 && tc.type[0] == HL7C_T_UINT8 && d.type == HL7C_T_UINT16 && tc.n == 2)) return false;   // code index: u8 or u16
    if (d.type == HL7C_T_LIST) {
      if (d.elem != tc.elem) return false;
    } else if (!d.nullable) {
      return false;
    }
  }
  return true;
}

// frugal: ISS-234  the columns of a group with optional members (TargetColumns::opt; dt: precision, zone) that a binding [pos, end) has:
// bit j = target column j is bound, in order, each a nullable scalar of its type; an absent optional one is skipped. 0 = no fit.
[[maybe_unused]] unsigned group_sub(const RecordBatch& b, std::size_t pos, std::size_t end, const TargetColumns& tc) {
  if (tc.opt == 0 || end > b.column_count()) return 0;
  unsigned bits = 0;
  for (unsigned j = 0; j < tc.n; ++j) {
    const ColumnDesc* d = pos < end ? &b.column(pos).desc : nullptr;
    if (d && d->type == tc.type[j] && d->nullable && d->type != HL7C_T_LIST) {
      bits |= 1u << j;
      ++pos;
    } else if (!((tc.opt >> j) & 1u)) {
      return 0;
    }
  }
  return bits;
}

// frugal: ISS-274  a zone outside +-1440 minutes: RecordBatch::append_dt's error, for a run write
[[maybe_unused]] [[gnu::cold, gnu::noinline]] void bad_zone(std::size_t c) {
  throw std::logic_error("zone minutes out of range (column " + std::to_string(c) + ")");
}

// frugal: ISS-231  a numeric scalar target that converts into a float column (Q3: a value takes its column's type). dec stays exact-only.
[[maybe_unused]] bool widens(Tgt t) { return t == t_i16 || t == t_u16 || t == t_i32 || t == t_u32 || t == t_i64 || t == t_float || t == t_double; }
// HL7C_T_FLOAT32 / HL7C_T_FLOAT64 for a nullable scalar float column at `pos`, else 0
[[maybe_unused]] std::uint8_t float_col(const RecordBatch& b, std::size_t pos) {
  if (pos >= b.column_count()) return 0;
  const ColumnDesc& d = b.column(pos).desc;
  return d.nullable && (d.type == HL7C_T_FLOAT32 || d.type == HL7C_T_FLOAT64) ? static_cast<std::uint8_t>(d.type) : 0;
}

// frugal: ISS-231
// How the first decodable entry of `p` fits the columns [col, col + ncols): 2 = its group, 1 = a numeric scalar into a float column, 0 = no.
[[maybe_unused]] int fit(const ParsePlanRef& p, const RecordBatch& b, std::size_t col, std::size_t ncols, bool have_time) {
  for (unsigned k = 0; k < p.n; ++k) {
    Tgt t = supported(p.e[k]);
    if (t == t_dt && !have_time) t = t_none;
    if (t == t_none) continue;
    const TargetColumns tc = kTargets[p.e[k].target].columns;   // frugal: ISS-236  supported() checked the id
    if ((tc.n <= ncols && group_ok(b, col, tc)) || group_sub(b, col, col + ncols, tc)) return 2;   // frugal: ISS-234
    return ncols >= 1 && widens(t) && float_col(b, col) ? 1 : 0;
  }
  return 0;
}

template <class F>
void each_token(std::string_view t, const Separators& s, F&& f) {
  std::size_t i = 0;
  while (i < t.size()) {
    if (t[i] == s.rep || t[i] == s.comp) {
      ++i;
      continue;
    }
    std::size_t e = i + 1;
    while (e < t.size() && t[e] != s.rep && t[e] != s.comp) ++e;
    f(t.substr(i, e - i));
    i = e;
  }
}

// frugal: ISS-211  `""` is the HL7 null: a whole field, repetition, component or list token that spells it is no value (counted empty)
[[maybe_unused]] bool hl7_null(std::string_view t) { return t.size() == 2 && t[0] == '"' && t[1] == '"'; }

// frugal: ISS-234  a narrowed plan item's part: the first repetition, then component `comp` (1-based; 0 = all of it)
[[maybe_unused]] std::string_view part(std::string_view f, const Separators& s, std::uint8_t comp) {
  f = f.substr(0, f.find(s.rep));
  for (unsigned i = 1; i < comp; ++i) {
    const std::size_t k = f.find(s.comp);
    if (k == std::string_view::npos) return {};
    f.remove_prefix(k + 1);
  }
  return comp ? f.substr(0, f.find(s.comp)) : f;
}

// frugal: ISS-211  an engine decode of `text` counted each `""` token bad: move those to empty (looked for only when something was bad)
[[maybe_unused]] void null_tokens(std::string_view text, const Separators& s, NumberCounts& c) {
  if (c.bad == 0 || text.find('"') == std::string_view::npos) return;
  each_token(text, s, [&](std::string_view tok) {
    if (c.bad && hl7_null(tok)) --c.bad, ++c.empty;
  });
}

// frugal: ISS-236  the list positions (separators + 1, empty ones included: Session's sample_tokens rule, ISS-233) the bulk decode stored nothing for, in order, each as position * 2 + is_bad: an empty
// one (a separator at either end or two in a row; looked for only with `empties`) and a rejected one (`bad`: the start offsets of the bad
// tokens, ascending, from decode_floats_marked). SSE2 tests 16 bytes per compare and counts the separators of a chunk with no gap at once.
[[maybe_unused]] void list_gaps(std::string_view t, const Separators& s, const std::vector<std::size_t>& bad, bool empties, std::vector<std::uint64_t>& g) {
  g.clear();
  std::size_t nb = 0, seps = 0, i = 0;
  bool prev = true;   // the byte before i is a separator; true at the start, where a separator ends an empty first position
#if defined(HL7CORE_HAVE_SSE2)
  const __m128i vr = _mm_set1_epi8(s.rep), vc = _mm_set1_epi8(s.comp);
  for (; i + 16 <= t.size(); i += 16) {
    if (!empties && nb == bad.size()) return;
    const __m128i v = _mm_loadu_si128(reinterpret_cast<const __m128i*>(t.data() + i));
    const unsigned m = static_cast<unsigned>(_mm_movemask_epi8(_mm_or_si128(_mm_cmpeq_epi8(v, vr), _mm_cmpeq_epi8(v, vc))));
    unsigned em = empties ? m & ((m << 1) | static_cast<unsigned>(prev)) : 0u;   // separators that end an empty position
    for (;;) {   // the gaps of this chunk in byte order (an empty one ends at a separator, a bad one starts at a non-separator)
      const unsigned be = em ? static_cast<unsigned>(std::countr_zero(em)) : 16u;
      const unsigned bb = nb < bad.size() && bad[nb] < i + 16 ? static_cast<unsigned>(bad[nb] - i) : 16u;
      if (be == bb) break;   // both 16: none left
      const unsigned at = be < bb ? be : bb;
      g.push_back((seps + static_cast<std::size_t>(std::popcount(m & ((1u << at) - 1u)))) * 2 + (be < bb ? 0u : 1u));
      if (be < bb) em &= em - 1u;
      else ++nb;
    }
    seps += static_cast<std::size_t>(std::popcount(m));
    prev = (m >> 15) & 1u;
  }
#endif
  for (; i < t.size(); ++i) {
    if (!empties && nb == bad.size()) return;
    const bool sep = t[i] == s.rep || t[i] == s.comp;
    if (sep) {
      if (prev && empties) g.push_back(seps * 2);
      ++seps;
    } else if (prev && nb < bad.size() && bad[nb] == i) {
      g.push_back(seps * 2 + 1);
      ++nb;
    }
    prev = sep;
  }
  if (empties && prev) g.push_back(seps * 2);   // a trailing separator (or no text): the last position is empty
}

[[maybe_unused]] std::uint8_t digits_given(std::string_view t) {
  unsigned n = 0;
  for (const char c : t) {
    if (c >= '0' && c <= '9') ++n;
    else if (c != '.') break;
  }
  return static_cast<std::uint8_t>(n > 255 ? 255 : n);
}

// frugal: ISS-236  digits_given of a token TimeParser::parse accepted (YYYY[MM[DD[HH[MM[SS[.f{1,9}]]]]]][+-ZZZZ]): its body length (the
// token less a trailing offset), less the '.' of a fraction (a body past 14 digits). No rescan.
[[maybe_unused]] std::uint8_t accepted_digits(std::string_view t) {
  const std::size_t n = t.size();
  const std::size_t body = n >= 5 && (t[n - 5] == '+' || t[n - 5] == '-') ? n - 5 : n;
  const auto d = static_cast<std::uint8_t>(body > 14 ? body - 1 : body);
  assert(d == digits_given(t));
  return d;
}

}  // namespace


namespace {
// frugal: ISS-271  the rare invalid-UTF-8 cell, out of the hot text path: counted, stored null (empty when not nullable)
[[maybe_unused]] [[gnu::cold, gnu::noinline]] void bad_utf8_cell(const Message& m, RecordBatch& b, std::size_t col, std::string_view txt, std::size_t n,
                                                BatchReport& rep, std::size_t record) {
  ++rep.bad_utf8;
  rep.first_bad_utf8.note(record, static_cast<std::uint32_t>(txt.data() - m.body().data()));
  if (b.column(col).desc.nullable) {
    if (n == 1) b.append_null(col);
    else b.append_null_repeat(col, n);
  } else {
    b.append_bytes_repeat_trusted(col, {}, n);
  }
}
}  // namespace

// frugal: ISS-271
[[gnu::always_inline]] inline void ParsePlanExtractor::text_cell(const Message& m, RecordBatch& b, std::size_t col, std::string_view txt, std::size_t n,
                                                            bool null, BatchReport& rep) {
  if (null) {
    if (n == 1) b.append_null(col);
    else b.append_null_repeat(col, n);
    return;
  }
  if (!trusted_text_ && !valid_utf8(txt)) [[unlikely]] {   // the one check of the cell; the trusted appenders below do not check again
    bad_utf8_cell(m, b, col, txt, n, rep, record_);
    return;
  }
  if (n == 1) b.append_bytes_trusted(col, txt);
  else b.append_bytes_repeat_trusted(col, txt, n);
}

namespace {
// frugal: ISS-273  an invalid UTF-8 run cell: counted as bad_utf8_cell counts it; nothing written (null, or "" when not nullable)
[[maybe_unused]] [[gnu::cold, gnu::noinline]] void bad_utf8_run(const Message& m, std::string_view txt, BatchReport& rep, std::size_t record) {
  ++rep.bad_utf8;
  rep.first_bad_utf8.note(record, static_cast<std::uint32_t>(txt.data() - m.body().data()));
}
}  // namespace

// frugal: ISS-304
[[gnu::always_inline]] inline void ParsePlanExtractor::run_text(const Message& m, RunCol& rc, std::size_t at, std::string_view txt, std::size_t n,
                                                           BatchReport& rep) {
  if (!trusted_text_ && !valid_utf8(txt)) [[unlikely]] {
    bad_utf8_run(m, txt, rep, record_);
    return;
  }
  if (n == 1) rc.put_bytes(at, txt);
  else rc.put_bytes_n(at, n, txt);
}

// frugal: ISS-273  store_program's text cell of item k: at the run row of its scope when k is a run item (a null writes nothing),
// else text_cell
[[gnu::always_inline]] inline void ParsePlanExtractor::text_cell_run(const Message& m, RecordBatch& b, std::uint32_t k, std::size_t col,
                                                                std::string_view txt, std::size_t n, bool null, BatchReport& rep) {
  if (const std::uint32_t r = irun_[k]) {
    if (!null) run_text(m, rc_[r - 1], scope_k_[esc_[k]], txt, n, rep);   // frugal: ISS-304
    return;
  }
  text_cell(m, b, col, txt, n, null, rep);
}

}  // namespace hl7core
