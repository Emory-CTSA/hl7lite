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

// Tgt (the index into generated::kRoutingTargets) and kTargets come from engine_ids.yaml (ISS-227); the order is checked by
// tests/unit/test_engine_ids.py and the count here.
static_assert(kTargetCount == std::size(generated::kRoutingTargets));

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
  if (std::size(generated::kRoutingTargets) != kTargetCount) return false;
  for (std::size_t i = 0; i < kTargetCount; ++i)
    if (std::string_view(generated::kRoutingTargets[i]) != std::string_view(kTargets[i].name)) return false;
  return true;
}
static_assert(routing_targets_match(), "routing_tables.hpp targets and engine_ids.hpp kTargets differ: regenerate both");

// The target this extract layer can decode with the given engine, else t_none (date32, b64, mismatches).
// frugal: ISS-227  a table lookup (kTargets[t].engine; none = no decoder here) plus the one kept rule: float_list takes whole fields (comp 0)
Tgt supported(const PlanEntry& e) {
  if (e.target >= kTargetCount) return t_none;
  const EngineId want = kTargets[e.target].engine;
  if (want == EngineId::none || e.engine != static_cast<std::uint8_t>(want)) return t_none;
  if (e.target == t_flist && e.comp != 0) return t_none;
  return static_cast<Tgt>(e.target);
}

bool group_ok(const RecordBatch& b, std::size_t pos, const TargetColumns& tc) {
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
unsigned group_sub(const RecordBatch& b, std::size_t pos, std::size_t end, const TargetColumns& tc) {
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
[[gnu::cold, gnu::noinline]] void bad_zone(std::size_t c) {
  throw std::logic_error("zone minutes out of range (column " + std::to_string(c) + ")");
}

// frugal: ISS-231  a numeric scalar target that converts into a float column (Q3: a value takes its column's type). dec stays exact-only.
bool widens(Tgt t) { return t == t_i16 || t == t_u16 || t == t_i32 || t == t_u32 || t == t_i64 || t == t_float || t == t_double; }
// HL7C_T_FLOAT32 / HL7C_T_FLOAT64 for a nullable scalar float column at `pos`, else 0
std::uint8_t float_col(const RecordBatch& b, std::size_t pos) {
  if (pos >= b.column_count()) return 0;
  const ColumnDesc& d = b.column(pos).desc;
  return d.nullable && (d.type == HL7C_T_FLOAT32 || d.type == HL7C_T_FLOAT64) ? static_cast<std::uint8_t>(d.type) : 0;
}

// frugal: ISS-231
// How the first decodable entry of `p` fits the columns [col, col + ncols): 2 = its group, 1 = a numeric scalar into a float column, 0 = no.
int fit(const PlanRef& p, const RecordBatch& b, std::size_t col, std::size_t ncols, bool have_time) {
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
bool hl7_null(std::string_view t) { return t.size() == 2 && t[0] == '"' && t[1] == '"'; }

// frugal: ISS-234  a narrowed plan item's part: the first repetition, then component `comp` (1-based; 0 = all of it)
std::string_view part(std::string_view f, const Separators& s, std::uint8_t comp) {
  f = f.substr(0, f.find(s.rep));
  for (unsigned i = 1; i < comp; ++i) {
    const std::size_t k = f.find(s.comp);
    if (k == std::string_view::npos) return {};
    f.remove_prefix(k + 1);
  }
  return comp ? f.substr(0, f.find(s.comp)) : f;
}

// frugal: ISS-211  an engine decode of `text` counted each `""` token bad: move those to empty (looked for only when something was bad)
void null_tokens(std::string_view text, const Separators& s, NumberCounts& c) {
  if (c.bad == 0 || text.find('"') == std::string_view::npos) return;
  each_token(text, s, [&](std::string_view tok) {
    if (c.bad && hl7_null(tok)) --c.bad, ++c.empty;
  });
}

// frugal: ISS-236  the list positions (separators + 1, empty ones included: Session's sample_tokens rule, ISS-233) the bulk decode stored nothing for, in order, each as position * 2 + is_bad: an empty
// one (a separator at either end or two in a row; looked for only with `empties`) and a rejected one (`bad`: the start offsets of the bad
// tokens, ascending, from decode_floats_marked). SSE2 tests 16 bytes per compare and counts the separators of a chunk with no gap at once.
void list_gaps(std::string_view t, const Separators& s, const std::vector<std::size_t>& bad, bool empties, std::vector<std::uint64_t>& g) {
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
std::uint8_t accepted_digits(std::string_view t) {
  const std::size_t n = t.size();
  const std::size_t body = n >= 5 && (t[n - 5] == '+' || t[n - 5] == '-') ? n - 5 : n;
  const auto d = static_cast<std::uint8_t>(body > 14 ? body - 1 : body);
  assert(d == digits_given(t));
  return d;
}

}  // namespace

// frugal: REQ-055
// frugal: REQ-064
// frugal: REQ-066
// frugal: ISS-084
// frugal: REQ-054
// frugal: ISS-098
// frugal: REQ-053
// frugal: ISS-231
// frugal: ISS-211
// frugal: ISS-233
// frugal: ISS-232
std::size_t PlanExtractor::put(PlanRef plan, std::string_view field, const Message& m, RecordBatch& b, std::size_t col, std::size_t ncols,
                               std::size_t record, std::uint32_t pos, BatchReport& rep, const ExtraCtx* x, const CodeTableView* codes) {
  // frugal: ISS-234  the fast path lives apart (put_fast, not inlined) so that this function's general path keeps its inlined slicer and
  // dt decode (gate regression: put grew past the inliner's limit and the dt path went out of line)
  if (!x && plan.n == 1 && !m.has_escape()) {
    std::size_t stored = 0;
    if (put_fast(plan, field, m, b, col, ncols, record, pos, rep, stored)) return stored;
  }
  return put_general(plan, field, m, b, col, ncols, record, pos, rep, x, codes);
}

// frugal: ISS-234  fast path: a one-entry float or dt plan with no extras whose slice is the whole field (a stream entry, or component 1
// of a field with no repetition or component separator; no escapes) and whose column group fits exactly. Same counts, columns and
// last_exact_ as the general path, without its per-entry tables. false = not this shape (nothing written).
bool PlanExtractor::put_fast(PlanRef plan, std::string_view field, const Message& m, RecordBatch& b, std::size_t col, std::size_t ncols,
                             std::size_t record, std::uint32_t pos, BatchReport& rep, std::size_t& stored) {
  const FastFit ff = fast_fit(plan, b, col, ncols);
  if (!ff.kind) return false;
  const Separators& seps = m.separators();
  if (ff.comp1)   // component 1: the whole field only when it has no repetition or component separator
    for (const char ch : field)
      if (ch == seps.rep || ch == seps.comp) return false;
  stored = put_fit(ff, plan.e[0], field, ff.comp1, seps, b, col, ncols, record, pos, rep);
  return true;
}

// frugal: ISS-234  put_fast's static shape test (everything but the slice): a one-entry float or dt plan whose column group fits
PlanExtractor::FastFit PlanExtractor::fast_fit(const PlanRef& plan, const RecordBatch& b, std::size_t col, std::size_t ncols) const {
  FastFit ff;
  if (plan.n != 1) return ff;
  const PlanEntry& e = plan.e[0];
  if (e.comp > 1 || (e.comp == 1 && e.sub != 0)) return ff;
  const Tgt t = supported(e);
  if (t == t_float) {
    if (ncols >= 1 && group_ok(b, col, kTargets[t_float].columns)) ff.kind = fast_f32;
  } else if (t == t_dt && ctx_.time) {
    if (ncols >= 3 && group_ok(b, col, kTargets[t_dt].columns)) ff.kind = fast_dt;
    else if ((ff.sub = static_cast<std::uint8_t>(group_sub(b, col, col + ncols, kTargets[t_dt].columns))) != 0) ff.kind = fast_dt;
  }
  ff.comp1 = e.comp == 1;
  return ff;
}

// frugal: ISS-274  the cells of a plan item: into its run columns (prc_, at row prc_k_) when it is a run item, else the batch's
// appenders. A run item's unwritten row is null (validity 0, zero slot), so a null writes nothing.
[[gnu::always_inline]] inline void PlanExtractor::cell_null(RecordBatch& b, std::size_t c) {
  if (!prc_) b.append_null(c);
}

[[gnu::always_inline]] inline void PlanExtractor::cell_f32(RecordBatch& b, std::size_t c, bool have, float v) {
  if (RunCol* r = prc_) {
    if (have) r[c - prc_col_].put(prc_k_, v);
    return;
  }
  if (have) b.append_f32(c, v);
  else b.append_null(c);
}

// a dt value (or null) into its group: all three columns (sub 0), or the members a group_sub binding has (bit j)
[[gnu::always_inline]] inline void PlanExtractor::cell_dt_group(RecordBatch& b, std::size_t at, unsigned sub, bool have, std::int64_t ns,
                                                                std::uint8_t prec, std::int16_t zone) {
  if (RunCol* r = prc_) {
    if (!have) return;
    r += at - prc_col_;
    if (sub == 0 && (zone < -1440 || zone > 1440)) [[unlikely]] bad_zone(at + 2);
    r->put(prc_k_, ns);
    if (sub == 0 || (sub & 2u)) (++r)->put(prc_k_, prec);
    if (sub == 0 || (sub & 4u)) (++r)->put(prc_k_, zone);
    return;
  }
  if (sub == 0) {
    if (have) b.append_dt(at, ns, prec, zone);
    else for (unsigned j = 0; j < 3; ++j) b.append_null(at + j);
    return;
  }
  if (have) b.append_int(at, ns);
  else b.append_null(at);
  ++at;
  if (sub & 2u) {
    if (have) b.append_u8(at, prec);
    else b.append_null(at);
    ++at;
  }
  if (sub & 4u) {
    if (have) b.append_i16(at, zone);
    else b.append_null(at);
  }
}

// frugal: ISS-274  run item k's cells after its row `at` (the scope's run row) was written: n more rows of its scope, copies
void PlanExtractor::run_repeat(const StoreBinding::Item& it, std::size_t k, std::size_t n) {
  if (n == 0) return;
  const std::size_t at = scope_k_[esc_[k]];
  RunCol* r = &rc_[irun_[k] - 1];
  for (std::size_t j = 0; j < it.ncols; ++j) r[j].copy_fixed(r[j], at, at + 1, n);
}

// frugal: ISS-274  run item k with no value in n rows of its scope: null (already: nothing to write), or its empty_from item's cells
void PlanExtractor::run_none(const StoreBinding& sb, std::size_t k, std::size_t n) {
  const StoreBinding::Item& it = sb.items[k];
  if (!it.empty_from) return;
  const std::size_t s = it.empty_from - 1u, at = scope_k_[esc_[k]];
  assert(irun_[s]);
  RunCol* d = &rc_[irun_[k] - 1];
  const RunCol* r = &rc_[irun_[s] - 1];
  for (std::size_t j = 0; j < it.ncols; ++j) d[j].copy_fixed(r[j], at, at, n);
}

// frugal: ISS-234  put_fast's write: `field` is the entry's whole slice; clean = it has no repetition or component separator (one token)
std::size_t PlanExtractor::put_fit(const FastFit& ff, const PlanEntry& e, std::string_view field, bool clean, const Separators& seps, RecordBatch& b,
                                   std::size_t col, std::size_t ncols, std::size_t record, std::uint32_t pos, BatchReport& rep) {
  NumberCounts nc;
  std::size_t undec = 0;
  bool have = false;
  if (hl7_null(field)) {   // frugal: ISS-211
    ++nc.empty;
    field = {};
  }
  std::size_t at = col;
  if (ff.kind == fast_f32) {
    float v = 0;
    if (!field.empty()) {
      ValueCount c;
      if (e.engine == static_cast<std::uint8_t>(EngineId::f32)) {   // frugal: ISS-258  the F32 engine directly: no table call, no buf_ copy
        c = set_.get<F32>().decode(field, seps, &v, 1);
        // a one-token field that is not the HL7 null (tested above) has no `""` token to move from bad to empty
        if (!clean) null_tokens(field, seps, c);
      } else {
        if (buf_.size() < 2) buf_.resize(2);
        c = engine_ops(static_cast<EngineId>(e.engine))->decode(set_.erased(static_cast<EngineId>(e.engine)), field, seps, buf_.data(), 1);
        null_tokens(field, seps, c);
        if (c.parsed != 0) std::memcpy(&v, buf_.data(), 4);
      }
      undec += c.parsed > 1 ? c.parsed - 1 : 0;
      nc.add(c);
      have = c.parsed != 0;
    }
    cell_f32(b, at, have, v);   // frugal: ISS-274
    ++at;
  } else {
    // frugal: ISS-259  the dt cell: one TimeValue parsed and resolved in place; one hl7_null test (above); accepted_digits only for a
    // group with the digits column (sub 0 = all three, or bit 1); counts in locals, added to the report once; a group exactly as wide as
    // the entry (no tail columns, no too_wide: add_values reduces to values.add) returns here
    TimeValue v;
    std::uint8_t dg = 0;
    if (!field.empty()) {
      if (clean) {   // one token that is not the HL7 null
        have = dt_token(field, true, v, rep);
        if (!time_apart_) ++(have ? nc.parsed : nc.bad);
        if (have && (ff.sub == 0 || (ff.sub & 2u))) dg = accepted_digits(field);
      } else {
        ValueCount c;
        have = dt_text(field, seps, v, dg, c, rep);
        undec += c.parsed > 1 ? c.parsed - 1 : 0;
        if (!time_apart_) nc.add(c);
      }
    }
    cell_dt_group(b, at, ff.sub, have, v.utc_ns, dg, static_cast<std::int16_t>(v.offset_minutes));   // frugal: ISS-274
    at += ff.sub ? static_cast<unsigned>(std::popcount(static_cast<unsigned>(ff.sub))) : 3u;
    if (at == col + ncols) {
      rep.values.add(nc);
      rep.undecoded += undec;
      last_exact_ = have && undec == 0 && nc.bad == 0 && nc.rounded == 0 && nc.too_wide == 0;
      return have ? 1 : 0;
    }
  }
  for (const std::size_t end = col + ncols; at < end; ++at) {
    if (b.column(at).desc.type == HL7C_T_LIST) b.end_list(at);
    else cell_null(b, at);   // frugal: ISS-274
  }
  if (!(nc == NumberCounts{})) rep.add_values(record, pos, nc);   // all zero: adds nothing
  rep.undecoded += undec;
  last_exact_ = have && undec == 0 && nc.bad == 0 && nc.rounded == 0 && nc.too_wide == 0;
  return have ? 1 : 0;
}

std::size_t PlanExtractor::put_general(PlanRef plan, std::string_view field, const Message& m, RecordBatch& b, std::size_t col, std::size_t ncols,
                                       std::size_t record, std::uint32_t pos, BatchReport& rep, const ExtraCtx* x, const CodeTableView* codes) {
  constexpr unsigned kMax = 8;
  // code / tristate dictionary of this field (the caller's, else the EngineContext's); an empty one means no decoder (text)
  const CodeTableView& ctab = codes ? *codes : ctx_.code;
  const Code16* code_eng = nullptr;
  std::optional<Code16> code_tmp;
  const unsigned n = plan.n < kMax ? plan.n : kMax;
  struct Asg {
    std::size_t at = 0;
    Tgt tgt = t_none;
    bool used = false, absorbed = false;
    std::uint8_t conv = 0;            // ISS-231: HL7C_T_FLOAT32/64 = the value converts into that one column
    std::uint8_t sub = 0;             // ISS-234: 0 = the whole group, else the bound columns of an optional-member group (group_sub)
    unsigned num[2] = {kMax, kMax};   // cmp: entries holding the two numbers
    unsigned sep = kMax;              // cmp: the entry holding SN.3 (ISS-232)
    TargetColumns tc{};
  };
  FirstN<Asg, kMax> a(n);   // frugal: ISS-236  entries k < n only (absorbed / used are read below n)
  std::size_t undec = plan.n > kMax && !x ? plan.n - kMax : 0, at = col;
  const std::size_t end = col + ncols;
  unsigned list_k = kMax;
  bool any = false;
  bool unplanned = false;   // frugal: ISS-234  without `x`: the field has text no plan entry names (not exact for the raw sibling)
  for (unsigned k = 0; k < n; ++k) {
    Asg& g = a[k];
    if (g.absorbed) continue;
    const PlanEntry& e = plan.e[k];
    g.tgt = supported(e);
    if (g.tgt == t_dt && !ctx_.time) g.tgt = t_none;
    if (g.tgt == t_flist && list_k != kMax) g.tgt = t_none;   // one list per binding
    if (g.tgt == t_code || g.tgt == t_tri) {
      if (ctab.empty()) g.tgt = t_none;
      else if (!code_eng) code_eng = ctab.refs ? &code_engine(ctab) : &code_tmp.emplace(ctab);
    }
    if (g.tgt == t_none) {   // with `x` the slices of this entry go to extras (counted there)
      undec += !x;
      continue;
    }
    g.tc = kTargets[e.target].columns;   // frugal: ISS-236  g.tgt != t_none: supported() checked the id
    if (g.tc.opt && (at + g.tc.n > end || !group_ok(b, at, g.tc))) {   // frugal: ISS-234  a group with optional members, some absent
      if (const unsigned bits = group_sub(b, at, end, g.tc)) {
        g.sub = static_cast<std::uint8_t>(bits);
        g.tc.n = static_cast<std::uint8_t>(std::popcount(bits));
      }
    }
    if (g.sub == 0 && (at + g.tc.n > end || !group_ok(b, at, g.tc) ||
        (g.tgt == t_code && b.column(at).desc.type == HL7C_T_UINT8 && code_width(ctab) != 1))) {   // a u8 index column cannot hold this table
      // frugal: ISS-232  Q3 everywhere (owner 2026-11-08): a numeric scalar converts into a float column for every item, not only siblings
      if (at < end && widens(g.tgt) && (g.conv = float_col(b, at)) != 0) {   // frugal: ISS-231
        g.tc.n = 1;
      } else {
        undec += !x;
        g.tgt = t_none;
        continue;
      }
    }
    g.at = at;
    at += g.tc.n;
    g.used = any = true;
    if (g.tgt == t_flist) list_k = k;
    if (g.tgt == t_cmp) {   // the group's columns take the entries that follow: up to two numbers and one SN.3 (ISS-232), in plan order
      for (unsigned j = k + 1, s = 0; j < n; ++j) {
        const Tgt t = supported(plan.e[j]);
        if (t == t_float && s < 2) g.num[s++] = j;
        else if (t == t_sep && g.sep == kMax) g.sep = j;
        else break;
        a[j].absorbed = true;
        a[j].tgt = t;
      }
    }
  }
  FirstN<Slot, kMax> slot(n);   // frugal: ISS-236  read only for used / absorbed entries, all below n
  NumberCounts nc;   // frugal: ISS-222
  const Separators& seps = m.separators();
  // Positions are 0-based; -1 = the whole (repetition: all of them; component / subcomponent: the whole field / component).
  const auto push = [&](std::int32_t rep0, std::int32_t comp0, std::int32_t sub0, std::string_view t, bool is_bad) {
    push_extra(b, x->col, x->segment, x->set_id, x->field, rep0, comp0, sub0, t, x->trusted);   // frugal: ISS-236, ISS-234
    ++pushed_;
    if (!is_bad) ++undec;   // a rejected token is counted `bad` by the engine, not `undecoded`
  };
  // a plan entry's own position (its comp / sub are 1-based, 0 = whole) in repetition rp
  const auto push_entry = [&](const PlanEntry& e, std::uint32_t rp, std::string_view t, bool is_bad) {
    if (e.comp == 0) return push(-1, -1, -1, t, is_bad);
    push(static_cast<std::int32_t>(rp), static_cast<std::int32_t>(e.comp) - 1, e.sub ? static_cast<std::int32_t>(e.sub) - 1 : -1, t, is_bad);
  };
  // frugal: ISS-211  the whole field is the HL7 null: every column of the item null, nothing to extras. With no column taking any
  // entry the field stays text (extras), as a field with no plan does.
  if (any && hl7_null(field)) {
    ++nc.empty;
    field = {};
  }
  if (x && plan.n == 0 && !field.empty()) push(-1, -1, -1, field, false);   // no plan: the whole field as text
  if ((any || x) && !field.empty()) {
    const auto count = [&](const ValueCount& c) {
      nc.add(c);
    };
    // P6c: one token of entry k decoded on its own into `o`; false = rejected (the caller keeps the text).
    // stored: the token becomes the slot's value (a dt value then advances the fold stream, ISS-119)
    const auto tok_decode = [&](unsigned k, std::string_view tok, Slot& o, bool stored = false) {
      const Tgt tgt = a[k].tgt;
      const EngineId id = static_cast<EngineId>(plan.e[k].engine);
      ValueCount c;
      bool ok = false;
      if (tgt == t_dt) {
        TimeValue v;
        if (!dt_token(tok, stored, v, rep)) {  // frugal: REQ-020, ISS-234
          ++c.bad;
        } else {
          ok = true;
          o.ns = v.utc_ns, o.zone = static_cast<std::int16_t>(v.offset_minutes), o.prec = digits_given(tok);
        }
        if (time_apart_) {   // frugal: ISS-234  counted in rep.time only
          o.have = ok;
          return ok;
        }
      } else if (tgt == t_tod) {
        std::int64_t ns = 0;
        std::uint8_t dg = 0;
        std::int16_t off = kNoZone;
        TodCount tc;
        ok = set_.get<Tod>().decode_full(tok, seps, TodOut{&ns, &dg, &off}, 1, tc) != 0;
        c.bad = tc.bad;
        if (ok) o.ns = ns, o.prec = dg, o.zone = off == kNoZone ? 0 : off;
      } else if (tgt == t_code || tgt == t_tri) {
        const std::size_t ix = code_eng->index(tok);
        ok = true;
        c.parsed = 1;
        o.idx = static_cast<std::uint32_t>(ix), o.raw = tok;
      } else if (tgt == t_sep) {   // frugal: ISS-232  SN.3: one of the five texts, else bad
        const int v = sn_sep(tok);
        ok = v > 0;
        if (ok) c.parsed = 1, o.op = static_cast<std::uint8_t>(v);
        else c.bad = 1, c.first_bad_pos = 0;
      } else {
        if (buf_.size() < 2) buf_.resize(2);
        c = engine_ops(id)->decode(set_.erased(id), tok, seps, buf_.data(), 1);
        void* out = buf_.data();
        if (c.parsed != 0) {
          ok = true;
          switch (tgt) {
            case t_float: std::memcpy(&o.f, out, 4); break;
            case t_double: std::memcpy(&o.d, out, 8); break;
            case t_i16: { std::int16_t v; std::memcpy(&v, out, 2); o.i = v; break; }
            case t_u16: { std::uint16_t v; std::memcpy(&v, out, 2); o.i = v; break; }
            case t_i32: std::memcpy(&o.i, out, 4); break;
            case t_u32: { std::uint32_t v; std::memcpy(&v, out, 4); o.l = v; break; }   // frugal: ISS-212  held in the int64 slot
            case t_cmp: std::memcpy(&o.op, out, 1); break;
            case t_i64: std::memcpy(&o.l, out, 8); break;
            case t_dec: { DecValue v; std::memcpy(&v, out, sizeof v); o.l = v.mantissa, o.scale = v.scale, o.wide = c.too_wide != 0; break; }
            default: break;
          }
        }
      }
      count(c);
      o.have = ok;
      return ok;
    };
    // Position of `tok` (a piece of `text`, the slice of entry k in repetition rp) in the extras: the entry's own component when it has
    // one; for a stream entry (comp 0) the whole field is -1/-1/-1, a piece of it counts repetitions and components inside the text.
    const auto push_tok = [&](unsigned k, std::uint32_t rp, std::string_view text, std::string_view tok, bool is_bad) {
      const PlanEntry& e = plan.e[k];
      if (e.comp != 0) return push_entry(e, rp, tok, is_bad);
      if (tok.size() == text.size()) return push(-1, -1, -1, tok, is_bad);
      std::uint32_t reps = 0, comps = 0;
      for (std::size_t i = 0, off = static_cast<std::size_t>(tok.data() - text.data()); i < off; ++i) {
        if (text[i] == seps.rep) ++reps, comps = 0;
        else if (text[i] == seps.comp) ++comps;
      }
      push(static_cast<std::int32_t>(reps), static_cast<std::int32_t>(comps), -1, tok, is_bad);
    };
    // frugal: ISS-231  the list decodes straight into the column's open list (Session's ISS-152 path): grow by the token count, decode;
    // no copy through a scratch vector and no per-item push
    // frugal: ISS-233  every position is kept (Q4): an empty or `""` token (counted empty) and a bad one (counted bad; with `keep_bad` its
    // text goes to extras at its position) hold NaN
    // frugal: ISS-236  one bulk decode for every list: it packs the stored values and reports where each bad token starts; only then are
    // the gaps found (list_gaps) and the values moved apart from the back, run by run, with NaN in each gap. No token is decoded twice.
    const auto list_decode = [&](unsigned k, std::string_view text, std::uint32_t rp, bool keep_bad) {
      // frugal: ISS-236  grow by a bound on the stored values ((size + 1) / 2 non-empty tokens) plus 16 spare slots, trim to the positions
      // after: the window and lock kernels run only with 16 free slots (cap - j >= 16), so with an exact capacity the last 16 tokens of
      // every list went to the scalar tier. The decode counts the positions (parsed + bad + empty), so no separate pass counts them.
      constexpr std::size_t kSpare = 16;
      const std::size_t cap = (text.size() + 1) / 2 + 1 + kSpare;
      float* out = b.list_grow_f32(a[k].at, cap);
      bad_at_.clear();
      std::size_t empties = 0;
      ValueCount c = set_.get<F32>().decode_marked(text, seps, out, cap, bad_at_, empties);
      const std::size_t nt = c.parsed + c.bad + empties;
      if (nt > cap) out = b.list_grow_f32(a[k].at, nt - cap) - cap;   // mostly empty positions: room for every one
      if (c.parsed != nt) {
        list_gaps(text, seps, bad_at_, empties != 0, gaps_);
        std::size_t j = nt, v = c.parsed;   // positions [0, j) still to place, values out[0, v) still packed
        for (std::size_t q = gaps_.size(); q-- > 0;) {
          const std::size_t p = static_cast<std::size_t>(gaps_[q] >> 1), run = j - p - 1;
          v -= run;
          std::memmove(out + p + 1, out + v, run * sizeof(float));
          out[p] = std::numeric_limits<float>::quiet_NaN();
          j = p;
        }
        c.empty += empties;
        // the bad tokens in text order: `""` is no value (empty, nothing to extras); the others go to extras at their position (push_tok's
        // rule, with the repetition / component count of a stream entry carried from one bad token to the next)
        const PlanEntry& e = plan.e[k];
        std::size_t scan = 0;
        std::uint32_t reps = 0, comps = 0;
        for (const std::size_t o : bad_at_) {
          std::size_t end_o = o;
          while (end_o < text.size() && text[end_o] != seps.rep && text[end_o] != seps.comp) ++end_o;
          const std::string_view tok = text.substr(o, end_o - o);
          if (hl7_null(tok)) {
            --c.bad, ++c.empty;
            continue;
          }
          if (!keep_bad) continue;
          if (e.comp != 0) {
            push_entry(e, rp, tok, true);
          } else if (tok.size() == text.size()) {
            push(-1, -1, -1, tok, true);
          } else {
            for (; scan < o; ++scan) {
              if (text[scan] == seps.rep) ++reps, comps = 0;
              else if (text[scan] == seps.comp) ++comps;
            }
            push(static_cast<std::int32_t>(reps), static_cast<std::int32_t>(comps), -1, tok, true);
          }
        }
      }
      if (cap > nt) b.list_trim_f32(a[k].at, cap - nt);
      slot[k].have = true;
      count(c);
    };
    const auto decode_store = [&](unsigned k, std::uint32_t rp, std::string_view text) {
      Slot& s = slot[k];
      if (a[k].tgt == t_flist) {
        if (s.have) return push_tok(k, rp, text, text, false);   // one list per field: a further slice is text
        return list_decode(k, text, rp, true);
      }
      each_token(text, seps, [&](std::string_view tok) {
        if (hl7_null(tok)) {   // frugal: ISS-211  a `""` repetition or component: no value, nothing to extras
          ++nc.empty;
          return;
        }
        Slot t;
        if (!tok_decode(k, tok, t, !s.have)) {
          push_tok(k, rp, text, tok, true);
        } else if (s.have) {
          push_tok(k, rp, text, tok, false);   // a further repetition of a scalar target
        } else {
          s = t;
          // exactness: a dec rounded to 18 digits, or a tristate token outside the table, keeps its exact text as well
          if ((a[k].tgt == t_dec && t.wide) || (a[k].tgt == t_tri && t.idx == kCodeUnknown)) push_tok(k, rp, text, tok, false);
        }
      });
    };
    const auto decode_one = [&](unsigned k, std::string_view text) {
      Slot& s = slot[k];
      const PlanEntry& e = plan.e[k];
      const Tgt tgt = a[k].tgt;
      if (s.have) {   // a second repetition of a scalar target
        ++undec;
        return;
      }
      if (tgt == t_flist) {
        list_decode(k, text, 0, false);
        return;
      }
      if (tgt == t_code || tgt == t_tri || tgt == t_sep) {   // frugal: ISS-232  t_sep: token by token like a code
        each_token(text, seps, [&](std::string_view tok) {
          if (hl7_null(tok)) {   // frugal: ISS-211
            ++nc.empty;
            return;
          }
          Slot t;
          tok_decode(k, tok, t);
          if (!s.have) s = t;
          else if (t.have) ++undec;   // a rejected token is counted bad, not also undecoded (ISS-232; code tokens always decode)
        });
        return;
      }
      if (buf_.size() < 2) buf_.resize(2);
      void* out = buf_.data();
      const EngineId id = static_cast<EngineId>(e.engine);
      ValueCount c;
      if (tgt == t_dt) {   // frugal: REQ-020, ISS-234  the stored value advances the fold stream, later tokens are only counted
        TimeValue v;
        std::uint8_t dg = 0;
        if (dt_text(text, seps, v, dg, c, rep)) s.have = true, s.ns = v.utc_ns, s.zone = static_cast<std::int16_t>(v.offset_minutes), s.prec = dg;
        undec += c.parsed > 1 ? c.parsed - 1 : 0;
        if (!time_apart_) count(c);
        return;
      }
      if (tgt == t_tod) {
        std::int64_t ns = 0;
        std::uint8_t dg = 0;
        std::int16_t off = kNoZone;
        TodCount tc;
        const std::size_t st = set_.get<Tod>().decode_full(text, seps, TodOut{&ns, &dg, &off}, 1, tc);
        if (st) s.have = true, s.ns = ns, s.prec = dg, s.zone = off == kNoZone ? 0 : off;
        undec += tc.parsed > 1 ? tc.parsed - 1 : 0;
        c.bad = tc.bad;
        null_tokens(text, seps, c);   // frugal: ISS-211
        count(c);
        return;
      }
      c = engine_ops(id)->decode(set_.erased(id), text, seps, out, 1);
      undec += c.parsed > 1 ? c.parsed - 1 : 0;
      null_tokens(text, seps, c);   // frugal: ISS-211
      count(c);
      if (c.parsed == 0) return;
      s.have = true;
      switch (tgt) {
        case t_float: std::memcpy(&s.f, out, 4); break;
        case t_double: std::memcpy(&s.d, out, 8); break;
        case t_i16: { std::int16_t v; std::memcpy(&v, out, 2); s.i = v; break; }
        case t_u16: { std::uint16_t v; std::memcpy(&v, out, 2); s.i = v; break; }
        case t_i32: std::memcpy(&s.i, out, 4); break;
        case t_u32: { std::uint32_t v; std::memcpy(&v, out, 4); s.l = v; break; }   // frugal: ISS-212
        case t_cmp: std::memcpy(&s.op, out, 1); break;
        case t_i64: std::memcpy(&s.l, out, 8); break;
        case t_dec: { DecValue v; std::memcpy(&v, out, sizeof v); s.l = v.mantissa, s.scale = v.scale; break; }
        default: break;
      }
    };
    slice_field(field, plan, seps, m.has_escape(), [&](std::uint32_t rp, std::uint8_t entry, std::string_view text) {
      if (entry < kMax && (a[entry].used || a[entry].absorbed)) {
        if (x) decode_store(entry, rp, text);
        else decode_one(entry, text);
      } else if (x) {   // an entry with no decoder or no column: its slice is stored as text
        push_entry(plan.e[entry], rp, text, false);
      }
      return true;
    });
    // The parts of the field the plan names no entry for (units, the SN separator, TS.2, ...): stored as text too (with `x`); without `x`
    // they only make the value inexact (frugal: ISS-234: the raw-text sibling then keeps the field, as for an undecoded part).
    const auto keep = [&](std::int32_t rep0, std::int32_t comp0, std::int32_t sub0, std::string_view t) {
      if (x) push(rep0, comp0, sub0, t, false);
      else if (!hl7_null(t)) unplanned = true;
    };
    {
      bool stream = plan.n == 0;   // no plan: already stored whole above
      for (unsigned k = 0; k < plan.n; ++k) stream = stream || plan.e[k].comp == 0;
      std::uint32_t rp = 0;
      for (std::size_t i = 0, n = field.size(); !stream && i <= n && !(unplanned && !x); ++rp) {
        std::size_t re = i;
        while (re < n && field[re] != seps.rep) ++re;
        std::uint32_t c = 1;
        for (std::size_t cs = i; cs <= re; ++c) {
          std::size_t ce = cs;
          while (ce < re && field[ce] != seps.comp) ++ce;
          bool whole = false, subs = false;
          for (unsigned k = 0; ce > cs && k < plan.n; ++k)
            if (plan.e[k].comp == c) (plan.e[k].sub == 0 ? whole : subs) = true;
          if (ce > cs && !whole && !subs) {
            keep(static_cast<std::int32_t>(rp), static_cast<std::int32_t>(c) - 1, -1, field.substr(cs, ce - cs));
          } else if (ce > cs && !whole) {   // some subcomponents are planned: the others are text
            std::uint32_t s = 1;
            for (std::size_t ss = cs; ss <= ce; ++s) {
              std::size_t se = ss;
              while (se < ce && field[se] != seps.sub) ++se;
              bool covered = false;
              for (unsigned k = 0; se > ss && k < plan.n; ++k) covered = covered || (plan.e[k].comp == c && plan.e[k].sub == s);
              if (se > ss && !covered) keep(static_cast<std::int32_t>(rp), static_cast<std::int32_t>(c) - 1, static_cast<std::int32_t>(s) - 1, field.substr(ss, se - ss));
              ss = se + 1;
            }
          }
          cs = ce + 1;
        }
        i = re + 1;
      }
    }
  }
  // Append, in column order.
  std::size_t stored = 0;
  for (unsigned k = 0; k < n; ++k) {
    const Asg& g = a[k];
    if (!g.used) continue;
    const Slot& s = slot[k];
    stored += s.have;
    if (g.conv) {   // frugal: ISS-231  the value takes its column's type; an inexact conversion counts rounded
      if (!s.have) {
        cell_null(b, g.at);   // frugal: ISS-274
        continue;
      }
      const double v = g.tgt == t_float ? s.f : g.tgt == t_double ? s.d : g.tgt == t_i64 || g.tgt == t_u32 ? static_cast<double>(s.l) : static_cast<double>(s.i);
      // int64 -> double is exact below 2^53; 2^63 itself is out of int64 range (no cast then)
      const bool src_exact = g.tgt != t_i64 || (v < 9223372036854775808.0 && static_cast<std::int64_t>(v) == s.l);
      if (g.conv == HL7C_T_FLOAT32) {
        const float f = static_cast<float>(v);
        nc.rounded += !src_exact || static_cast<double>(f) != v;
        cell_f32(b, g.at, true, f);   // frugal: ISS-274
      } else {
        nc.rounded += !src_exact;
        b.append_f64(g.at, v);
      }
      continue;
    }
    switch (g.tgt) {
      case t_float: cell_f32(b, g.at, s.have, s.f); break;   // frugal: ISS-274
      case t_double: if (s.have) b.append_f64(g.at, s.d); else b.append_null(g.at); break;
      case t_i16: if (s.have) b.append_i16(g.at, static_cast<std::int16_t>(s.i)); else b.append_null(g.at); break;
      case t_u16: if (s.have) b.append_u16(g.at, static_cast<std::uint16_t>(s.i)); else b.append_null(g.at); break;
      case t_i32: if (s.have) b.append_i32(g.at, s.i); else b.append_null(g.at); break;
      case t_u32: if (s.have) b.append_u32(g.at, static_cast<std::uint32_t>(s.l)); else b.append_null(g.at); break;   // frugal: ISS-212
      case t_dt: cell_dt_group(b, g.at, g.sub, s.have, s.ns, s.prec, s.zone); break;   // frugal: ISS-274
      case t_tod: if (s.have) b.append_tod(g.at, s.ns, s.prec, s.zone); else for (unsigned j = 0; j < 3; ++j) b.append_null(g.at + j); break;
      case t_cmp: {   // frugal: ISS-232  columns: comparator, SN.2, SN.3 separator, SN.4
        const Slot& n1 = slot[g.num[0] < kMax ? g.num[0] : 0];
        const Slot& n2 = slot[g.num[1] < kMax ? g.num[1] : 0];
        const Slot& sp = slot[g.sep < kMax ? g.sep : 0];
        const bool h1 = g.num[0] < kMax && n1.have, h2 = g.num[1] < kMax && n2.have, hs = g.sep < kMax && sp.have;
        if (!s.have && !h1 && !h2 && !hs) {
          for (unsigned j = 0; j < 4; ++j) b.append_null(g.at + j);
        } else {
          stored += (h1 || h2 || hs) && !s.have;
          b.append_cmp(g.at, s.have ? s.op : 0, h1 ? std::optional<float>(n1.f) : std::nullopt,
                       hs ? std::optional<std::uint8_t>(sp.op) : std::nullopt, h2 ? std::optional<float>(n2.f) : std::nullopt);
        }
        break;
      }
      case t_sep: if (s.have) b.append_u8(g.at, s.op); else b.append_null(g.at); break;   // SN.3 alone (no cmp group)
      case t_i64: if (s.have) b.append_i64(g.at, s.l); else b.append_null(g.at); break;
      case t_dec: if (s.have) b.append_dec(g.at, s.l, s.scale); else for (unsigned j = 0; j < 2; ++j) b.append_null(g.at + j); break;
      case t_code:
        if (s.have) b.append_code(g.at, s.idx, s.idx == kCodeUnknown ? s.raw : std::string_view{});
        else for (unsigned j = 0; j < 2; ++j) b.append_null(g.at + j);
        break;
      case t_tri:   // Tri: no -> 0, yes -> 1, anything else (token outside the table) -> 2 unknown
        if (s.have) b.append_tri(g.at, s.idx == static_cast<std::uint32_t>(Tri::no) ? 0 : s.idx == static_cast<std::uint32_t>(Tri::yes) ? 1 : 2);
        else b.append_null(g.at);
        break;
      case t_flist:   // the items were decoded into the open list (list_decode)
        b.end_list(g.at);
        break;
      default: break;
    }
  }
  for (std::size_t c = at; c < end; ++c) {
    if (b.column(c).desc.type == HL7C_T_LIST) b.end_list(c);
    else cell_null(b, c);   // frugal: ISS-274
  }
  rep.add_values(record, pos, nc);
  rep.undecoded += undec;
  last_exact_ = stored > 0 && undec == 0 && !unplanned && nc.bad == 0 && nc.rounded == 0 && nc.too_wide == 0;   // frugal: ISS-231, ISS-234
  return stored;
}

// frugal: ISS-234
// frugal: REQ-020
// frugal: ISS-199
[[gnu::always_inline]] inline bool PlanExtractor::dt_token(std::string_view tok, bool store, TimeValue& v, BatchReport& rep) {
  v = tres_->parse_text(tok);   // frugal: ISS-259  resolved in place (resolve_cell): no TimeValue copies; ISS-267  MSH-7's parse reused
  if (!v.ok() || v.offset_minutes < -1440 || v.offset_minutes > 1440) {
    ++rep.time[v.ok() ? static_cast<int>(TimeErr::bad_offset) : static_cast<int>(v.err)];
    return false;
  }
  if (!store) return true;
  if (v.gap_seconds > 0) ++rep.time[static_cast<int>(TimeCounter::gap_shifted)];   // an offset-less wall time inside a gap, moved
  const std::int64_t first = v.utc_ns;
  const TimeResolver::Rule rule = tres_->resolve_cell(v, tok);   // frugal: ISS-268  tok: a view into the begun Message's body() (rule 5 by its offset)
  if (v.utc_ns != first) ++rep.time[static_cast<int>(TimeCounter::fold_second)];   // the second occurrence of a fold time
  if (rule == TimeResolver::Rule::unresolved) ++rep.time[static_cast<int>(TimeCounter::fold_unresolved)];   // frugal: ISS-269  rule 6
  return true;
}

// frugal: ISS-234
// frugal: ISS-236  dt_text of a text with no repetition or component separator (the only token, parsed directly); `out` is written
// on a value only as far as the caller reads it (a failed parse leaves it unspecified)
bool PlanExtractor::dt_one(std::string_view text, TimeValue& out, std::uint8_t& digits, ValueCount& c, BatchReport& rep) {
  if (text.empty()) return false;
  if (hl7_null(text)) {   // frugal: ISS-211
    ++c.empty;
    return false;
  }
  if (!dt_token(text, true, out, rep)) {
    ++c.bad;
    return false;
  }
  ++c.parsed;
  digits = accepted_digits(text);
  return true;
}

bool PlanExtractor::dt_text(std::string_view text, const Separators& s, TimeValue& out, std::uint8_t& digits, ValueCount& c, BatchReport& rep) {
  bool have = false;
  bool one = true;   // frugal: ISS-236  no repetition or component separator: the text is the only token, parsed directly
  for (const char ch : text)
    if (ch == s.rep || ch == s.comp) {
      one = false;
      break;
    }
  if (one) return dt_one(text, out, digits, c, rep);
  each_token(text, s, [&](std::string_view tok) {
    if (hl7_null(tok)) {   // frugal: ISS-211
      ++c.empty;
      return;
    }
    TimeValue v;
    if (!dt_token(tok, !have, v, rep)) {
      ++c.bad;
      return;
    }
    ++c.parsed;
    if (!have) have = true, out = v, digits = accepted_digits(tok);
  });
  return have;
}

// frugal: ISS-234
// frugal: REQ-055
std::optional<TimeValue> PlanExtractor::decode_time(const Message& m, std::size_t seg, unsigned field, std::string_view text, BatchReport& rep) {
  if (!ctx_.time || text.empty() || hl7_null(text)) return std::nullopt;
  const PlanRef& p = plan(m, seg, field);
  unsigned k = 0;
  while (k < p.n && supported(p.e[k]) != t_dt) ++k;
  if (k == p.n) return std::nullopt;
  // as put() decodes a dt entry: its slices in order until one gives a value
  const Separators& seps = m.separators();
  ValueCount c;
  TimeValue v;
  std::uint8_t dg = 0;
  bool have = false;
  // frugal: ISS-236  one dt entry whose slice is the whole text (put_fast's shape: a stream entry, or component 1 of a text with no
  // repetition or component separator; no escapes): dt_text directly, no slicer
  const PlanEntry& e = p.e[k];
  bool whole = p.n == 1 && !m.has_escape() && (e.comp == 0 || (e.comp == 1 && e.sub == 0));
  if (whole && e.comp == 1)
    for (const char ch : text)
      if (ch == seps.rep || ch == seps.comp) {
        whole = false;
        break;
      }
  if (whole) {
    have = dt_text(text, seps, v, dg, c, rep);
  } else {
    slice_field(text, p, seps, m.has_escape(), [&](std::uint32_t, std::uint8_t entry, std::string_view t) {
      if (entry == k && !have) have = dt_text(t, seps, v, dg, c, rep);
      return true;
    });
  }
  if (!time_apart_) rep.values.add(c);
  // frugal: ISS-269  own stream: only for the message a store call has counted (never before its end check)
  if (counted_ && own_tres_ && tres_ == &*own_tres_ && tres_->mark().epoch == counted_epoch_) tres_->take_counts(rep.time, record_);
  if (!have) return std::nullopt;
  return v;
}

// frugal: ISS-353
std::optional<double> PlanExtractor::decode_number(const Message& m, std::size_t seg, unsigned field, std::string_view text, ValueCount& c) {
  c = ValueCount{};
  const PlanRef& p = plan(m, seg, field);
  for (unsigned k = 0; k < p.n; ++k) {
    const EngineId id = static_cast<EngineId>(p.e[k].engine);
    switch (id) {
      case EngineId::i16: case EngineId::i32: case EngineId::i64: case EngineId::u16: case EngineId::u32:
      case EngineId::f32: case EngineId::f64: case EngineId::dec: break;
      default: continue;
    }
    if (buf_.size() < 2) buf_.resize(2);
    void* out = buf_.data();
    c = engine_ops(id)->decode(set_.erased(id), text, m.separators(), out, 1);
    if (c.parsed != 1) return std::nullopt;
    switch (id) {
      case EngineId::i16: { std::int16_t v; std::memcpy(&v, out, 2); return v; }
      case EngineId::u16: { std::uint16_t v; std::memcpy(&v, out, 2); return v; }
      case EngineId::i32: { std::int32_t v; std::memcpy(&v, out, 4); return v; }
      case EngineId::u32: { std::uint32_t v; std::memcpy(&v, out, 4); return v; }
      case EngineId::i64: { std::int64_t v; std::memcpy(&v, out, 8); return static_cast<double>(v); }
      case EngineId::f32: { float v; std::memcpy(&v, out, 4); return v; }
      case EngineId::f64: { double v; std::memcpy(&v, out, 8); return v; }
      default: { DecValue v; std::memcpy(&v, out, sizeof v); return static_cast<double>(v.mantissa) * std::pow(10.0, -v.scale); }
    }
  }
  return std::nullopt;
}

namespace {
// frugal: ISS-270  armed over the write phase of a store call: if the call leaves by an exception (a throwing ScopeFill,
// bad_alloc, a column check), the cells of the open rows are cut back to rows(). Nothing runs per cell on the normal path.
struct OpenRowsGuard {
  RecordBatch& b;
  bool done = false;
  ~OpenRowsGuard() {
    if (!done) b.discard_runs();   // frugal: ISS-273  and the run token
  }
};
// frugal: ISS-267  beside OpenRowsGuard: a store call that leaves by an exception rolls its own fold stream back to the mark
struct FoldGuard {
  TimeResolver* r;
  TimeResolver::Mark m;
  bool done = false;
  ~FoldGuard() {
    if (!done && r) r->rollback(m);
  }
};
}  // namespace

// frugal: REQ-055
// frugal: REQ-064
// frugal: REQ-066
PlanExtractor::StoreResult PlanExtractor::store_message(const Message& m, RecordBatch& b, const StoreBinding& sb, BatchReport& rep,
                                                        std::size_t record, const RowMeta& meta) {
  b.trim_runs();   // frugal: ISS-273  a batch store_rows left runs open on: exact buffers for the appenders below
  if (sb.extras_col == StoreBinding::kNoExtras && lean(sb)) return store_lean(m, b, sb, rep, record, meta, nullptr);   // frugal: ISS-357
  // frugal: ISS-277  store_rows with no row list, every item message scope; the row stays open (the caller's end_row() closes it)
  return store_rows_impl(m, b, sb, 0, {}, rep, record, {}, meta, true);
}

// frugal: ISS-357
PlanExtractor::StoreResult PlanExtractor::store_message(const Message& m, RecordBatch& b, const StoreBinding& sb, BatchReport& rep,
                                                        std::size_t record, const RowMeta& meta, std::span<const std::string_view> fields) {
  b.trim_runs();
  if (sb.extras_col != StoreBinding::kNoExtras || !lean(sb) || fields.size() != lean_.size())
    throw std::invalid_argument("store_message: fields need a binding of text items and row metadata, one field per text item");
  return store_lean(m, b, sb, rep, record, meta, fields.data());
}

// frugal: ISS-357
bool PlanExtractor::lean(const StoreBinding& sb) {
  // the prepare key of prepared(): a versioned binding by address and version, else by its items (counted in prepares() alike)
  if (lean_sb_ && (sb.version != 0 ? &sb == lean_sb_ && sb.version == lean_ver_ : lean_key_ == sb.items)) return lean_ok_;
  lean_key_.assign(sb.items.begin(), sb.items.end());
  lean_.clear();
  lean_meta_.clear();
  lean_tags_ = {};
  lean_ok_ = true;
  for (std::size_t k = 0; k < sb.items.size(); ++k) {
    const StoreBinding::Item& it = sb.items[k];
    if (it.ncols != 1) {   // the general path checks or rejects it
      lean_ok_ = false;
    } else if (it.kind == StoreBinding::text && it.when == StoreBinding::always) {
      lean_.push_back({it.tag, it.field, static_cast<std::uint32_t>(k)});
      if (std::find(lean_tags_.begin(), lean_tags_.end(), it.tag) == lean_tags_.end()) {
        const auto free = std::find(lean_tags_.begin(), lean_tags_.end(), 0u);
        if (free == lean_tags_.end()) lean_ok_ = false;   // more bound tags than the segment filter holds
        else *free = it.tag;
      }
    } else if (it.kind >= StoreBinding::row_ordinal) {
      lean_meta_.push_back(static_cast<std::uint32_t>(k));
    } else {
      lean_ok_ = false;
    }
  }
  lean_sb_ = &sb;
  lean_ver_ = sb.version;
  if (lean_ok_) ++prepares_;   // a binding the general path takes is counted by prepared()
  return lean_ok_;
}

// frugal: ISS-357
PlanExtractor::StoreResult PlanExtractor::store_lean(const Message& m, RecordBatch& b, const StoreBinding& sb, BatchReport& rep,
                                                     std::size_t record, const RowMeta& meta, const std::string_view* given) {
  record_ = record;
  StoreResult r;
  const std::size_t n = lean_.size();
  // a text item's cell from its field text f (non-empty): store_text's rule without extras (a kNoExtras text item: the first
  // repetition / component part; "" and `""` null in a nullable column, kept in a non-nullable one; invalid UTF-8 null + bad_utf8)
  const auto cell = [&](const LeanItem& li, std::string_view f) {
    const StoreBinding::Item& it = sb.items[li.k];
    if (it.col >= b.column_count()) return false;
    const ColumnDesc& d = b.column(it.col).desc;
    if (d.type != HL7C_T_STRING) return false;
    const std::string_view txt = it.first_rep || it.comp ? part(f, m.separators(), it.comp) : f;
    text_cell(m, b, it.col, txt, 1, d.nullable && (txt.empty() || hl7_null(txt)), rep);
    return true;
  };
  if (given) {   // the caller's fields (store_message with fields)
    for (std::size_t j = 0; j < n; ++j) {
      if (!given[j].empty() && cell(lean_[j], given[j])) ++r.typed;
      else null_item(b, sb.items[lean_[j].k], 1);
    }
  } else {
    lean_done_.assign(n, 0);
    std::size_t left = n;
    const auto [t0, t1, t2, t3] = lean_tags_;
    for (std::size_t i = 0, nseg = m.segment_count(); i < nseg && left; ++i) {
      const std::uint32_t tag = m.tag(i);
      if (tag != t0 && tag != t1 && tag != t2 && tag != t3) continue;   // a segment with no bound field
      const Message::FieldCursor fc = m.fields(i);
      for (std::size_t j = 0; j < n; ++j) {
        const LeanItem& li = lean_[j];
        if (li.tag != tag || lean_done_[j]) continue;
        const std::string_view f = fc.field(li.field);
        if (f.empty()) continue;   // the first non-empty occurrence (as store_segment): a later segment of the tag may have it
        --left;
        lean_done_[j] = cell(li, f) ? 1 : 2;
        if (lean_done_[j] == 1) ++r.typed;
      }
    }
    for (std::size_t j = 0; j < n; ++j)
      if (lean_done_[j] != 1) null_item(b, sb.items[lean_[j].k], 1);
  }
  for (const std::uint32_t k : lean_meta_) {
    const StoreBinding::Item& it = sb.items[k];
    switch (it.kind) {
      case StoreBinding::row_ordinal: b.append_i32(it.col, meta.ordinal); break;
      case StoreBinding::row_segment: b.append_i32(it.col, -1); break;
      case StoreBinding::record_length: b.append_int(it.col, meta.length); break;
      default: b.append_int(it.col, meta.offset); break;   // record_offset
    }
  }
  return r;
}

namespace {
// frugal: ISS-310, ISS-283  every column covered by exactly one item or the extras column; row metadata int64 for record_offset, else int32
// seen: scratch, resized to the column count and cleared here
PlanExtractor::StoreStatus check_binding(const PlanExtractor::StoreBinding& sb, const RecordBatch& b, std::size_t len,
                                         std::vector<unsigned char>& seen) {
  using SB = PlanExtractor::StoreBinding;
  using SE = PlanExtractor::StoreError;
  const std::size_t n = b.column_count();
  if (sb.extras_col == SB::kNoExtras) return {SE::binding, -1};
  seen.assign(n, 0);
  auto mark = [&](std::size_t c) { if (c >= n || seen[c]) return false; seen[c] = 1; return true; };
  if (!mark(sb.extras_col) || b.column(sb.extras_col).desc.type != HL7C_T_EXTRAS)
    return {SE::binding, static_cast<std::int64_t>(sb.extras_col)};
  bool has_length = false;
  for (const auto& it : sb.items) {
    for (std::size_t c = it.col; c < it.col + it.ncols; ++c)
      if (!mark(c)) return {SE::binding, static_cast<std::int64_t>(c)};
    // frugal: ISS-283  row metadata: int64 for record_offset, else int32
    if (it.kind >= SB::row_ordinal && b.column(it.col).desc.type != (it.kind == SB::record_offset ? HL7C_T_INT64 : HL7C_T_INT32))
      return {SE::binding, static_cast<std::int64_t>(it.col)};
    has_length |= it.kind == SB::record_length;
  }
  for (std::size_t c = 0; c < n; ++c)
    if (!seen[c]) return {SE::binding, static_cast<std::int64_t>(c)};
  if (has_length && len > static_cast<std::size_t>(std::numeric_limits<std::int32_t>::max())) return {SE::length_range, -1};
  return {};
}

// frugal: ISS-229  a plan item (ncols == 1) on a nullable string column is a whole-field text item for this batch
void resolve_text_items(PlanExtractor::StoreBinding& sb, const RecordBatch& b) {
  using SB = PlanExtractor::StoreBinding;
  for (auto& it : sb.items) {
    if (it.kind != SB::plan && it.kind != SB::text) continue;
    const auto& d = b.column(it.col).desc;
    it.kind = it.ncols == 1 && d.type == HL7C_T_STRING && d.nullable ? SB::text : SB::plan;
  }
}
}  // namespace

// frugal: ISS-310
PlanExtractor::StoreStatus PlanExtractor::store_record(std::string_view text, Message& m, RecordBatch& b, StoreBinding& sb, std::uint32_t row_tag,
                                                       BatchReport& rep, StoreCounts& counts, const RowMeta& meta) {
  if (const StoreStatus s = check_binding(sb, b, text.size(), bind_seen_); s.error != StoreError::none) return s;
  resolve_text_items(sb, b);
  const Status ps = hl7core::parse(text, m);
  if (!ps.ok()) return {StoreError::parse, static_cast<std::int64_t>(ps.pos)};
  begin(m);
  RowMeta rm = meta;
  rm.length = static_cast<std::int32_t>(text.size() > static_cast<std::size_t>(std::numeric_limits<std::int32_t>::max()) ? 0 : text.size());   // unbound above INT32_MAX
  const std::int64_t row0 = b.rows();
  StoreResult r;
  if (row_tag != kNoRowTag) {
    r = store_rows(m, b, sb, row_tag, rep, static_cast<std::size_t>(row0), {}, rm);
  } else {
    r = store_message(m, b, sb, rep, static_cast<std::size_t>(row0), rm);
    b.end_row();
  }
  counts.records += 1;
  counts.rows += b.rows() - row0;
  counts.typed += static_cast<std::int64_t>(r.typed);
  counts.extras += static_cast<std::int64_t>(r.extras);
  return {};
}

// frugal: REQ-055
// frugal: ISS-099
// A dictionary or partition-key item takes its field when it can hold it (option on, column shape right, no overflow); false = the caller
// stores the field whole in extras like any other. Row-mode repeats call this with extras = false (counters go to a scratch report).
bool PlanExtractor::store_special(const Message& m, const StoreBinding::Item& it, std::string_view f, RecordBatch& b, const ExtraCtx& x, bool extras,
                                  BatchReport& rep) {
  if (it.kind != StoreBinding::partition_key) {
    if (!dict_on(it.kind) || it.ncols != 1 || it.col >= b.column_count()) return false;
    const ColumnDesc& d = b.column(it.col).desc;
    if (d.type != HL7C_T_UINT16 || !d.nullable) return false;
    const std::uint32_t idx = dictionary(static_cast<StoreBinding::Kind>(it.kind)).intern(f);
    if (idx == TextDictionary::kFull) return ++rep.dict_full, false;   // counted: the field goes whole to extras or stays null
    b.append_u16(it.col, static_cast<std::uint16_t>(idx));
    return true;
  }
  constexpr TargetColumns tc = target_columns("code");
  if (it.ncols != 4 || it.col + 4 > b.column_count() || !group_ok(b, it.col, tc) || !group_ok(b, it.col + 2, tc)) return false;
  const Separators& seps = m.separators();
  if (f.find(seps.rep) != std::string_view::npos) return false;   // MSH-9 does not repeat; a repeated one is kept whole
  std::string_view part[2];
  std::size_t rest = f.size();
  for (std::size_t c = 0, s = 0; c < 2; ++c) {
    std::size_t e = f.find(seps.comp, s);
    if (e == std::string_view::npos) e = f.size();
    part[c] = f.substr(s, e - s);
    rest = e < f.size() ? e + 1 : f.size();
    s = rest;
    if (e == f.size()) {
      rest = f.size();
      for (std::size_t k = c + 1; k < 2; ++k) part[k] = {};
      break;
    }
  }
  const unsigned tables[2] = {76, 3};
  CodeTableView tv[2];
  for (unsigned c = 0; c < 2; ++c) {
    tv[c] = code_table(ver_, tables[c]);
    // an index column too narrow for this table: leave the field to extras (nothing stored typed)
    if (!tv[c].empty() && b.column(it.col + 2 * c).desc.type == HL7C_T_UINT8 && code_width(tv[c]) != 1) return false;
  }
  for (unsigned c = 0; c < 2; ++c) {
    const std::size_t at = it.col + 2 * c;
    if (part[c].empty()) {
      b.append_null(at), b.append_null(at + 1);
    } else {
      const std::size_t ix = tv[c].empty() ? kCodeUnknown : code_engine(tv[c]).index(part[c]);
      b.append_code(at, static_cast<std::uint32_t>(ix), ix == kCodeUnknown ? part[c] : std::string_view{});
    }
  }
  if (extras)   // components 3.. (message structure, ...): text, 0-based position
    for (std::size_t s = rest, c = 2; s < f.size(); ++c) {
      std::size_t e = f.find(seps.comp, s);
      if (e == std::string_view::npos) e = f.size();
      if (e > s) {
        push_extra(b, x.col, x.segment, x.set_id, x.field, 0, static_cast<std::int32_t>(c), -1, f.substr(s, e - s), false);
        ++pushed_, ++rep.undecoded;
      }
      s = e + 1;
    }
  return true;
}

namespace {
// frugal: ISS-271  the rare invalid-UTF-8 cell, out of the hot text path: counted, stored null (empty when not nullable)
[[gnu::cold, gnu::noinline]] void bad_utf8_cell(const Message& m, RecordBatch& b, std::size_t col, std::string_view txt, std::size_t n,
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
[[gnu::always_inline]] inline void PlanExtractor::text_cell(const Message& m, RecordBatch& b, std::size_t col, std::string_view txt, std::size_t n,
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
[[gnu::cold, gnu::noinline]] void bad_utf8_run(const Message& m, std::string_view txt, BatchReport& rep, std::size_t record) {
  ++rep.bad_utf8;
  rep.first_bad_utf8.note(record, static_cast<std::uint32_t>(txt.data() - m.body().data()));
}
}  // namespace

// frugal: ISS-304
[[gnu::always_inline]] inline void PlanExtractor::run_text(const Message& m, RunCol& rc, std::size_t at, std::string_view txt, std::size_t n,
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
[[gnu::always_inline]] inline void PlanExtractor::text_cell_run(const Message& m, RecordBatch& b, std::uint32_t k, std::size_t col,
                                                                std::string_view txt, std::size_t n, bool null, BatchReport& rep) {
  if (const std::uint32_t r = irun_[k]) {
    if (!null) run_text(m, rc_[r - 1], scope_k_[esc_[k]], txt, n, rep);   // frugal: ISS-304
    return;
  }
  text_cell(m, b, col, txt, n, null, rep);
}

// frugal: ISS-229
// Text item (cost 1): the field text goes straight into its nullable string column, no plan lookup. false = the column has another shape
// and the caller stores the field whole in extras. Text the item does not store (other repetitions, other components) goes to extras.
bool PlanExtractor::store_text(const Message& m, const StoreBinding::Item& it, std::string_view f, RecordBatch& b, const ExtraCtx& x, bool extras,
                               BatchReport& rep, std::size_t n) {
  if (it.ncols != 1 || it.col >= b.column_count()) return false;
  const ColumnDesc& d = b.column(it.col).desc;
  if (d.type != HL7C_T_STRING || (!d.nullable && !no_extras_)) return false;   // frugal: ISS-234  non-nullable: kNoExtras only
  const Separators& seps = m.separators();
  std::string_view txt = f;
  std::size_t rest = std::string_view::npos;   // start of the second repetition
  if (it.first_rep || it.comp) {
    const std::size_t r = f.find(seps.rep);
    txt = f.substr(0, r);
    if (r != std::string_view::npos) rest = r + 1;
  }
  if (it.comp) {
    const std::string_view first = txt;
    txt = {};
    std::size_t s = 0;
    for (std::size_t j = 0; s <= first.size(); ++j) {
      std::size_t e = first.find(seps.comp, s);
      if (e == std::string_view::npos) e = first.size();
      if (j + 1 == it.comp) txt = first.substr(s, e - s);
      else if (extras && e > s) {
        push_extra(b, x.col, x.segment, x.set_id, x.field, 0, static_cast<std::int32_t>(j), -1, first.substr(s, e - s), false);
        ++pushed_, ++rep.undecoded;
      }
      s = e + 1;
    }
  }
  const bool null = d.nullable && (txt.empty() || hl7_null(txt));   // "" is the HL7 null (ISS-211)
  text_cell(m, b, it.col, txt, n, null, rep);   // frugal: ISS-236  n != 1: a message / parent cell, every row of its scope at once
  if (extras)
    for (std::size_t s = rest, k = 1; s != std::string_view::npos && s < f.size(); ++k) {
      std::size_t e = f.find(seps.rep, s);
      if (e == std::string_view::npos) e = f.size();
      if (e > s) {
        push_extra(b, x.col, x.segment, x.set_id, x.field, static_cast<std::int32_t>(k), -1, -1, f.substr(s, e - s), false);
        ++pushed_, ++rep.undecoded;
      }
      s = e + 1;
    }
  return true;
}

const Code16& PlanExtractor::code_engine(const CodeTableView& v) {
  for (const auto& c : codes_)
    if (c->strings == v.strings && c->refs == v.refs && c->count == v.count && c->table == v.table) return c->eng;
  codes_.push_back(std::make_unique<CodeSlot>(CodeSlot{v.strings, v.refs, v.count, v.table, Code16(v)}));
  return codes_.back()->eng;
}

void PlanExtractor::set_ids(const Message& m) {
  seen_.clear();
  sets_.assign(m.segment_count(), 0);
  for (std::size_t i = 0; i < m.segment_count(); ++i) {
    const std::uint32_t tag = m.tag(i);
    std::int32_t set_id = 0;
    for (auto& s : seen_)
      if (s.first == tag) set_id = ++s.second;
    if (set_id == 0) {
      seen_.emplace_back(tag, 1);
      set_id = 1;
    }
    sets_[i] = set_id;
  }
}

// frugal: ISS-231
// Only items whose effective scope bit is set in `mask` may take a field (ISS-230; esc_ holds each item's scope). With !extras a field
// that no eligible binding takes is skipped (its text is stored elsewhere) and put() runs without ExtraCtx.
std::size_t PlanExtractor::store_segment(const Message& m, std::size_t i, RecordBatch& b, const StoreBinding& sb, BatchReport& rep,
                                         std::size_t record, unsigned mask, bool extras, const TagIdx* ti) {
  std::size_t typed = 0;
  const std::uint32_t tag = m.tag(i);
  const std::int32_t set_id = extras ? sets_[i] : 0;   // frugal: ISS-234  set_ids() runs only for a binding with extras
  const char* const base = m.body().data();
  std::string_view name = m.segment_name(i);
  // The extras `segment` child is a UTF-8-validated string column: each invalid byte of the name becomes `\xNN` (uppercase hex).
  // A literal backslash is not escaped (names are 3 ASCII chars in practice), so a valid name that spells `\xFF` is indistinguishable.
  std::string esc;
  if (extras && !trusted_text_ && !valid_utf8(name)) {   // trusted: the whole message passed valid_utf8 (set_trusted_text)
    static const char hex[] = "0123456789ABCDEF";
    std::size_t k = 0;
    while (k < name.size()) {   // copy valid sequences, escape bytes that start no valid sequence
      std::size_t len = 1;
      while (len < 4 && k + len <= name.size() && !valid_utf8(name.substr(k, len))) ++len;
      if (len < 4 && k + len <= name.size()) {
        esc.append(name.substr(k, len));
        k += len;
      } else {
        const auto c = static_cast<unsigned char>(name[k++]);
        esc += "\\x";
        esc += hex[c >> 4];
        esc += hex[c & 15];
      }
    }
    name = esc;
    if (xbuffer_) name = xnames_.emplace_back(std::move(esc));   // frugal: ISS-234  a buffered extras entry outlives this call
    ++rep.escaped_names;
  }
  const bool all = extras && sb.store_unbound;   // frugal: ISS-229  unbound fields go whole to extras
  if (!ti && !all) return 0;   // frugal: ISS-231  nothing bound in this segment and nothing to keep
  const Message::FieldCursor fc = m.fields(i);   // frugal: ISS-234  the segment's facts once, for every field lookup below
  const auto whole = [&](std::size_t n, std::string_view f) {   // the field whole in extras
    push_extra(b, sb.extras_col, name, set_id, static_cast<std::int32_t>(n), -1, -1, -1, f, true);   // frugal: ISS-236  name checked above
    ++pushed_;
    ++rep.undecoded;
  };
  constexpr std::size_t kNone = static_cast<std::size_t>(-1);
  // One bound field: kind and text items take it whole (binding order); plan items and raw text siblings decide after the scan.
  // Fields come in ascending order and the tag's items are sorted by field: `cur` only moves forward.
  std::uint32_t cur = ti ? ti->first : 0;
  const auto one = [&](std::size_t n, std::string_view f) {
    const ExtraCtx x{sb.extras_col, name, set_id, static_cast<std::int32_t>(n), extras};   // frugal: ISS-236  with extras the name is valid UTF-8
    sib_.clear();
    std::size_t raw = kNone;
    unsigned sc = 255;   // the scope of the first plan / raw candidate: siblings share it
    bool took = false;   // frugal: ISS-234  a text item stored the field: every other text item of it stores its own part too
    const std::uint32_t je = ti->first + ti->count;
    while (cur < je && titems_[cur].field < n) ++cur;
    for (std::uint32_t j = cur; j < je && titems_[j].field == n; ++j) {
      const std::size_t k = titems_[j].k;
      if (done_[k] || !((mask >> esc_[k]) & 1)) continue;
      const StoreBinding::Item& it = sb.items[k];
      if (it.kind == StoreBinding::plan || (it.kind == StoreBinding::text && it.when == StoreBinding::inexact)) {
        if (sc == 255) sc = esc_[k];
        if (esc_[k] != sc) continue;
        if (it.kind == StoreBinding::plan) sib_.push_back(k);
        else if (raw == kNone) raw = k;
        continue;
      }
      // ISS-229 text items (stored without a plan); ISS-099 dictionary and partition-key items (their field is fixed by the kind)
      const std::size_t tn = it.kind == StoreBinding::text ? scope_n_[esc_[k]] : 1;   // frugal: ISS-236
      if (it.kind == StoreBinding::text ? store_text(m, it, f, b, x, extras && !took, rep, tn) : store_special(m, it, f, b, x, extras, rep)) {
        done_[k] = tn == 1 ? 1 : 2;
        ++typed;
        if (it.kind != StoreBinding::text) return;
        took = true;   // frugal: ISS-234  e.g. OBR-4 whole and OBR-4.1 (the first one's extras only: no part is pushed twice)
      }
    }
    if (took) return;   // plan and raw items of a field a text item took stay null, as before
    if (sib_.empty() && raw == kNone) {   // unbound, or every binding is used
      if (all) whole(n, f);
      return;
    }
    const PlanRef p = plan_at(m, i, tag, fc, static_cast<unsigned>(n));   // frugal: ISS-258
    const auto decode = [&](const StoreBinding::Item& it, std::string_view t, const ExtraCtx* xp) {
      ++decodes_;
      CodeTableView tv;
      for (unsigned e = 0; e < p.n && tv.empty(); ++e)
        if (p.e[e].target == t_code || p.e[e].target == t_tri) tv = code_table_for_field(ver_, tag, static_cast<unsigned>(n));
      return put(p, t, m, b, it.col, it.ncols, record, static_cast<std::uint32_t>(t.data() - base), rep, xp, tv.empty() ? nullptr : &tv);
    };
    // frugal: ISS-234  a narrowed plan item decodes its part only; an empty or `""` part is no value (left for none_item)
    const auto text_of = [&](const StoreBinding::Item& it, std::string_view& t) {
      t = f;
      if (!it.first_rep && !it.comp) return true;
      t = part(f, m.separators(), it.comp);
      return !t.empty() && !hl7_null(t);
    };
    if (sib_.size() == 1 && raw == kNone) {   // one plan item: as before ISS-231
      if (!p.n) {   // frugal: ISS-231  a bound field with no plan is kept whole; store_unbound governs unbound fields only
        if (extras) whole(n, f);
        return;
      }
      std::string_view t;
      if (!text_of(sb.items[sib_[0]], t)) return;
      done_[sib_[0]] = 1;
      typed += decode(sb.items[sib_[0]], t, extras ? &x : nullptr);
      return;
    }
    // frugal: ISS-231  a sibling group: the plan's target picks the item whose columns fit; the rest are null
    for (const std::size_t k : sib_) done_[k] = 1;
    if (raw != kNone) done_[raw] = 1;
    std::size_t pick = kNone;
    int best = 0;
    if (p.n)
      for (const std::size_t k : sib_) {
        const int s = fit(p, b, sb.items[k].col, sb.items[k].ncols, ctx_.time != nullptr);
        if (s > best) best = s, pick = k;
      }
    if (pick == kNone && p.n && raw == kNone) pick = sib_[0];   // nothing fits, no raw sibling: the first sibling, as a single item
    bool exact = false;
    std::string_view pt;
    if (pick != kNone && !text_of(sb.items[pick], pt)) {   // frugal: ISS-234  no value: settled by none_item
      done_[pick] = 0;
    } else if (pick != kNone) {
      typed += decode(sb.items[pick], pt, extras && raw == kNone ? &x : nullptr);   // with a raw sibling the raw text keeps what is undecoded
      exact = last_exact_;
    } else if (raw == kNone && extras) {   // no plan: a bound field is kept whole
      whole(n, f);
    }
    for (const std::size_t k : sib_)
      if (k != pick) null_item(b, sb.items[k], 1);
    if (raw != kNone) {
      if (exact) null_item(b, sb.items[raw], 1);
      else if (store_text(m, sb.items[raw], f, b, x, false, rep)) ++typed;
      else done_[raw] = 0;   // not a nullable string column: null at the end, as an unfilled item
    }
  };
  if (!extras && ti->op_count != kNoProg) {   // frugal: ISS-234  a kNoExtras binding: the tag's field program (all is false)
    // the program up to each op_general field, that field through the scan below, then on: the fields stay in ascending order
    for (std::uint32_t q = 0; (q = store_program(m, i, fc, b, sb, rep, record, mask, *ti, q, typed)) < ti->op_count; ++q) {
      const FieldOp& op = fops_[ti->op_first + q];
      const std::string_view f = fc.field(op.field);
      if (!f.empty()) one(op.field, f);
    }
  } else if (all || ti->wide) {
    m.for_each_field(i, [&](std::size_t n, std::string_view f) {
      if (f.empty()) return;
      if (ti && (ti->wide || (n < 64 && ((ti->bits >> n) & 1)))) one(n, f);
      else if (all) whole(n, f);   // an unbound field
    });
  } else {   // only the bound fields, in field order (an unbound one would be skipped anyway)
    for (std::uint64_t bits = ti->bits; bits; bits &= bits - 1) {
      const auto n = static_cast<std::size_t>(std::countr_zero(bits));
      const std::string_view f = fc.field(n);
      if (!f.empty()) one(n, f);
    }
  }
  return typed;
}

// frugal: ISS-304
// One op_sib field (its plan item kp and raw sibling kr, done_ already set by the caller): the scan's sibling-group rule with the fit of
// the plan cached in the op. kRow: the row program (both are run items; no done_ write).
template <bool kRow>
[[gnu::always_inline]] inline std::size_t PlanExtractor::sib_cell(const Message& m, std::size_t i, const Message::FieldCursor& fc, RecordBatch& b,
                                                                  const StoreBinding& sb, BatchReport& rep, std::size_t record, FieldOp& op,
                                                                  std::string_view f, std::uint32_t tag) {
  const Separators& seps = m.separators();
  const TItem& ip = titems_[op.first + op.sib_plan];   // frugal: ISS-281
  const TItem& ir = titems_[op.first + 1u - op.sib_plan];
  const std::uint32_t kp = ip.k, kr = ir.k;
  std::size_t typed = 0;
  if (const std::uint32_t r = irun_[kp]) prc_ = &rc_[r - 1], prc_col_ = ip.col, prc_k_ = scope_k_[ip.esc];   // frugal: ISS-274
  const PlanRef& p = plan_at(m, i, tag, fc, op.field);   // frugal: ISS-258
  bool exact = false;
  if (p.n && (rules_ || op.plan.e != p.e || op.plan.n != p.n || op.gen != gen_ || op.fkey != shape_key_)) {
    op.plan = p;
    op.gen = gen_, op.fkey = shape_key_;
    op.fit = static_cast<std::int8_t>(fit(p, b, ip.col, ip.ncols, ctx_.time != nullptr));
    op.ff = op.fit == 2 ? fast_fit(p, b, ip.col, ip.ncols) : FastFit{};
    op.codes = {};
    for (unsigned e = 0; e < p.n && op.codes.empty(); ++e)
      if (p.e[e].target == t_code || p.e[e].target == t_tri) op.codes = code_table_for_field(ver_, tag, op.field);
  }
  if (p.n && op.fit > 0) {   // the plan's target fits the plan item: decoded (with a raw sibling nothing goes to extras)
    ++decodes_;
    const auto at = static_cast<std::uint32_t>(f.data() - m.body().data());
    bool fast = op.ff.kind && !m.has_escape();
    if (fast && op.ff.comp1)
      for (const char ch : f)
        if (ch == seps.rep || ch == seps.comp) {
          fast = false;
          break;
        }
    typed += fast ? put_fit(op.ff, p.e[0], f, op.ff.comp1, seps, b, ip.col, ip.ncols, record, at, rep)
                  : put(p, f, m, b, ip.col, ip.ncols, record, at, rep, nullptr, op.codes.empty() ? nullptr : &op.codes);
    exact = last_exact_;
  } else if (!kRow && !irun_[kp]) {
    null_item(b, sb.items[kp], 1);
  }
  prc_ = nullptr;   // frugal: ISS-274
  // frugal: ISS-273  a run raw sibling: its cell covers every row of its scope (written with the count, settle skips it)
  if (exact) {   // the raw text only when the typed value is not exact
    if (!kRow && !irun_[kr]) null_item(b, sb.items[kr], 1);
  } else if (ir.shape) {
    const std::string_view txt = ir.part ? part(f, seps, ir.comp) : f;
    text_cell_run(m, b, kr, ir.col, txt, irun_[kr] ? scope_n_[ir.esc] : 1, ir.shape == 2 && (txt.empty() || hl7_null(txt)),
                  rep);   // "" is the HL7 null (ISS-211); ISS-271
    ++typed;
  } else {
    assert(!kRow);   // a row program's raw sibling is a run item: a string column
    if constexpr (!kRow) done_[kr] = 0;   // not a string column: null when the row is settled, as an unfilled item
  }
  return typed;
}

// frugal: ISS-304
// One op_plan field (its one plan item; the caller checked done_ and the scope): decoded as the scan's single-item path does, with the
// plan cached per op. kRow: the row program (a run item; no done_ write).
template <bool kRow>
[[gnu::always_inline]] inline std::size_t PlanExtractor::plan_cell(const Message& m, std::size_t i, const Message::FieldCursor& fc, RecordBatch& b,
                                                                   BatchReport& rep, std::size_t record, FieldOp& op, std::string_view f,
                                                                   std::uint32_t tag) {
  const Separators& seps = m.separators();
  const TItem& it = titems_[op.first];   // frugal: ISS-281
  const PlanRef* p;
  const CodeTableView* codes = nullptr;
  const FastFit* ff = nullptr;
  CodeTableView tv;
  if (rules_ || (tag == kObxTag && op.field == 5)) {   // depends on the message (rules) or on OBX-2: looked up per field
    p = &plan_at(m, i, tag, fc, op.field);   // frugal: ISS-258
    for (unsigned e = 0; e < p->n && tv.empty(); ++e)
      if (p->e[e].target == t_code || p->e[e].target == t_tri) tv = code_table_for_field(ver_, tag, op.field);
    if (!tv.empty()) codes = &tv;
  } else {   // (tag, field, router version) only: cached in the op, with put_fast's shape in the item's columns
    if (op.gen != gen_ || op.fkey != shape_key_) {
      op.plan = other(tag, op.field);
      op.codes = {};
      for (unsigned e = 0; e < op.plan.n && op.codes.empty(); ++e)
        if (op.plan.e[e].target == t_code || op.plan.e[e].target == t_tri) op.codes = code_table_for_field(ver_, tag, op.field);
      op.ff = fast_fit(op.plan, b, it.col, it.ncols);
      op.gen = gen_, op.fkey = shape_key_;
    }
    p = &op.plan;
    if (!op.codes.empty()) codes = &op.codes;
    ff = &op.ff;
  }
  if (!p->n) return 0;   // a bound field with no plan: nothing typed (no extras)
  std::string_view t = f;
  if (it.part) {   // a narrowed plan item decodes its part only; an empty or `""` part is no value
    t = part(f, seps, it.comp);
    if (t.empty() || hl7_null(t)) return 0;
  }
  if constexpr (!kRow) done_[it.k] = 1;
  ++decodes_;
  if (const std::uint32_t r = irun_[it.k]) prc_ = &rc_[r - 1], prc_col_ = it.col, prc_k_ = scope_k_[it.esc];   // frugal: ISS-274
  const auto at = static_cast<std::uint32_t>(t.data() - m.body().data());
  std::size_t typed;
  // frugal: ISS-234  put()'s fast path with the cached shape: a component part has no repetition or component separator (one token)
  bool clean = it.comp != 0;
  if (ff && ff->kind && !m.has_escape()) {
    if (ff->comp1 && !clean) {
      clean = true;
      for (const char ch : t)
        if (ch == seps.rep || ch == seps.comp) {
          clean = false;
          break;
        }
    }
    if (clean || !ff->comp1) {
      typed = put_fit(*ff, p->e[0], t, clean, seps, b, it.col, it.ncols, record, at, rep);
      prc_ = nullptr;
      return typed;
    }
  }
  typed = put(*p, t, m, b, it.col, it.ncols, record, at, rep, nullptr, codes);
  prc_ = nullptr;
  return typed;
}

// frugal: ISS-304
// The row program of a row segment (row_program_used): each step's field read once per run of steps of that field, an empty field
// skipped, the same cells, counts and fold-stream order as store_program over the row-scope items.
std::size_t PlanExtractor::row_program(const Message& m, std::size_t i, RecordBatch& b, const StoreBinding& sb, BatchReport& rep,
                                       std::size_t record) {
  const Message::FieldCursor fc = m.fields(i);
  const Separators& seps = m.separators();
  const std::size_t at = scope_k_[StoreBinding::row];
  std::size_t typed = 0;
  unsigned cur = 0;   // fields are 1-based: 0 = none read yet
  std::string_view f;
  for (const RowStep& s : rp_) {
    if (s.field != cur) cur = s.field, f = fc.field(cur);
    if (f.empty()) continue;
    if (s.op == rs_text) {
      const std::string_view txt = s.part ? part(f, seps, s.comp) : f;
      if (!(s.nullable && (txt.empty() || hl7_null(txt)))) run_text(m, rc_[s.arg], at, txt, 1, rep);   // "" is the HL7 null (ISS-211)
      ++typed;
    } else if (s.op == rs_plan) {
      typed += plan_cell<true>(m, i, fc, b, rep, record, fops_[s.arg], f, rp_tag_);
    } else {
      typed += sib_cell<true>(m, i, fc, b, sb, rep, record, fops_[s.arg], f, rp_tag_);
    }
  }
  return typed;
}

// frugal: ISS-234
// Ops [q, op_count) of the tag's program until an op_general one: its index (op_count = all done). Text ops store each text item's part
// (store_text without extras); an op_plan decodes its one plan item as the scan's single-item path does, with the plan cached per op.
std::uint32_t PlanExtractor::store_program(const Message& m, std::size_t i, const Message::FieldCursor& fc, RecordBatch& b,
                                           const StoreBinding& sb, BatchReport& rep, std::size_t record, unsigned mask, const TagIdx& ti, std::uint32_t q, std::size_t& typed) {
  const Separators& seps = m.separators();
  const std::uint32_t tag = ti.tag;
  for (; q < ti.op_count; ++q) {
    FieldOp* const op = &fops_[ti.op_first + q];
    if (op->kind == op_general) return q;
    const std::string_view f = fc.field(op->field);
    if (f.empty()) continue;
    if (op->kind == op_text) {
      for (const TItem *t = &titems_[op->first], *te = t + op->count; t < te; ++t) {   // frugal: ISS-281
        if (done_[t->k] || !((mask >> t->esc) & 1) || !t->shape) continue;
        const std::string_view txt = t->part ? part(f, seps, t->comp) : f;
        const bool null = t->shape == 2 && (txt.empty() || hl7_null(txt));   // "" is the HL7 null (ISS-211)
        const std::size_t n = scope_n_[t->esc];
        text_cell_run(m, b, t->k, t->col, txt, n, null, rep);   // frugal: ISS-271, ISS-273
        done_[t->k] = n == 1 ? 1 : 2;   // n > 1: a message / parent cell, every row of its scope at once (settle repeats nothing)
        ++typed;
      }
      continue;
    }
    if (op->kind == op_sib) {   // frugal: ISS-234  the scan's sibling-group rule for one plan item and its raw sibling
      const TItem& ip = titems_[op->first + op->sib_plan];   // frugal: ISS-281
      const std::uint32_t kp = ip.k, kr = titems_[op->first + 1u - op->sib_plan].k;
      assert(!irun_[kr] || done_[kp] == done_[kr]);   // frugal: ISS-273  a run item never reaches the item scan's appenders
      if (done_[kp] || done_[kr] || !((mask >> ip.esc) & 1)) return q;   // a partly settled group: the item scan
      done_[kp] = done_[kr] = 1;
      typed += sib_cell<false>(m, i, fc, b, sb, rep, record, *op, f, tag);   // frugal: ISS-304
      continue;
    }
    // op_plan
    const TItem& it = titems_[op->first];   // frugal: ISS-281
    if (done_[it.k] || !((mask >> it.esc) & 1)) continue;
    typed += plan_cell<false>(m, i, fc, b, rep, record, *op, f, tag);   // frugal: ISS-304
  }
  return q;
}

// frugal: ISS-234
void PlanExtractor::push_extra(RecordBatch& b, std::size_t col, std::string_view seg, std::int32_t set_id, std::int32_t field, std::int32_t rep0,
                               std::int32_t comp0, std::int32_t sub0, std::string_view raw, bool trusted) {
  if (xbuffer_) {
    xbuf_.push_back({seg, raw, col, set_id, field, rep0, comp0, sub0, trusted});
  } else if (trusted) {
    b.list_push_extra_trusted(col, seg, set_id, field, rep0, comp0, sub0, raw);
  } else {
    b.list_push_extra(col, seg, set_id, field, rep0, comp0, sub0, raw);
  }
}

// frugal: ISS-231
void PlanExtractor::index_items(const StoreBinding& sb) {
  const std::size_t ni = sb.items.size();
  tidx_.clear();
  ifield_.resize(ni);
  titems_.clear();
  std::vector<std::uint32_t>& tag_of = scratch_tags_;
  tag_of.resize(ni);
  for (std::size_t k = 0; k < ni; ++k) {
    const StoreBinding::Item& it = sb.items[k];
    if (it.kind == StoreBinding::plan) {   // frugal: ISS-234
      if ((it.first_rep || it.comp) && sb.extras_col != StoreBinding::kNoExtras)
        throw std::invalid_argument("store: a first_rep / comp plan item needs a binding without extras");
      if (it.empty_from) {
        const std::size_t s = it.empty_from - 1u;
        if (s >= k || sb.items[s].ncols != it.ncols || sb.items[s].scope != it.scope)
          throw std::invalid_argument("store: empty_from names an earlier item of the same scope and column count");
      }
    }
    std::uint32_t tag = it.tag;
    unsigned field = it.field;
    switch (it.kind) {   // kind items: the kind fixes the tag and field (REQ-067)
      case StoreBinding::plan: case StoreBinding::text: break;
      case StoreBinding::dict_obx3: tag = kObxTag, field = 3; break;
      case StoreBinding::dict_obx6: tag = kObxTag, field = 6; break;
      case StoreBinding::dict_msh3: tag = segment_tag("MSH"), field = 3; break;
      case StoreBinding::dict_msh4: tag = segment_tag("MSH"), field = 4; break;
      case StoreBinding::partition_key: tag = segment_tag("MSH"), field = 9; break;
      default: tag = 0, field = 0; break;   // fill: no field
    }
    tag_of[k] = tag;
    ifield_[k] = field;
    if (tag == 0 || field == 0) continue;
    TagIdx* t = nullptr;
    for (TagIdx& e : tidx_)
      if (e.tag == tag) t = &e;
    if (!t) t = &tidx_.emplace_back(TagIdx{tag});
    if (field < 64) t->bits |= std::uint64_t{1} << field;
    else t->wide = true;
    ++t->count;
    if (esc_[k] < 8) t->scopes = static_cast<std::uint8_t>(t->scopes | (1u << esc_[k]));   // frugal: ISS-234
  }
  // frugal: ISS-234  the tag map (find_tag)
  std::fill(std::begin(tmap_), std::end(tmap_), std::uint8_t{0});
  tmap_on_ = tidx_.size() <= kTagSlots / 2;
  for (std::size_t x = 0; tmap_on_ && x < tidx_.size(); ++x) {
    unsigned s = tag_slot(tidx_[x].tag);
    while (tmap_[s]) s = (s + 1) & (kTagSlots - 1);
    tmap_[s] = static_cast<std::uint8_t>(x + 1);
  }
  std::uint32_t at = 0;
  for (TagIdx& e : tidx_) e.first = at, at += e.count, e.count = 0;
  titems_.resize(at);
  for (std::size_t k = 0; k < ni; ++k) {   // within each tag: by field, binding order within a field (insertion keeps it stable)
    if (tag_of[k] == 0 || ifield_[k] == 0) continue;
    const StoreBinding::Item& it = sb.items[k];
    if (it.col > UINT32_MAX || it.ncols > UINT32_MAX) throw std::invalid_argument("store: an item column index exceeds 2^32");
    const TItem r{static_cast<std::uint32_t>(k), ifield_[k], static_cast<std::uint32_t>(it.col), static_cast<std::uint32_t>(it.ncols),
                  it.comp, it.first_rep || it.comp, esc_[k], 0};   // frugal: ISS-281
    for (TagIdx& e : tidx_)
      if (e.tag == tag_of[k]) {
        std::uint32_t j = e.first + e.count++;
        for (; j > e.first && titems_[j - 1].field > r.field; --j) titems_[j] = titems_[j - 1];
        titems_[j] = r;
        break;
      }
  }
  fops_.clear();
  if (sb.extras_col == StoreBinding::kNoExtras) build_program(sb);   // frugal: ISS-234  the extras path keeps the item scan
}

// frugal: ISS-234
// The fields of each tag in ascending order (titems_ is sorted by field), one op per field. A tag with a field >= 64 keeps the scan.
void PlanExtractor::build_program(const StoreBinding& sb) {
  for (TagIdx& t : tidx_) {
    if (t.wide) continue;
    t.op_first = static_cast<std::uint32_t>(fops_.size());
    for (std::uint32_t j = t.first, je = t.first + t.count; j < je;) {
      const unsigned n = titems_[j].field;
      std::uint32_t e = j;
      bool text = true;
      while (e < je && titems_[e].field == n) {
        const StoreBinding::Item& it = sb.items[titems_[e].k];
        text = text && it.kind == StoreBinding::text && it.when == StoreBinding::always;
        ++e;
      }
      FieldOp op;
      op.first = j;
      op.field = static_cast<std::uint16_t>(n);
      op.count = static_cast<std::uint16_t>(e - j);
      if (e - j > 0xffffu) op.kind = op_general;
      else if (text) op.kind = op_text;
      else if (e - j == 1 && sb.items[titems_[j].k].kind == StoreBinding::plan) op.kind = op_plan;
      else op.kind = op_general;
      if (e - j == 2) {   // frugal: ISS-234  op_sib: a whole-field plan item (no empty_from) and a raw text sibling of its scope
        const auto whole_plan = [&](std::uint32_t k) {
          const StoreBinding::Item& it = sb.items[k];
          return it.kind == StoreBinding::plan && !it.first_rep && !it.comp && !it.empty_from;
        };
        const auto raw = [&](std::uint32_t k) { return sb.items[k].kind == StoreBinding::text && sb.items[k].when == StoreBinding::inexact; };
        const std::uint32_t a = titems_[j].k, c = titems_[j + 1].k;
        if (esc_[a] == esc_[c] && ((whole_plan(a) && raw(c)) || (raw(a) && whole_plan(c)))) {
          op.kind = op_sib;
          op.sib_plan = whole_plan(a) ? 0 : 1;
        }
      }
      fops_.push_back(op);
      j = e;
    }
    t.op_count = static_cast<std::uint32_t>(fops_.size()) - t.op_first;
  }
}

// frugal: ISS-234  store_text's column check, once per store call for every text item of a kNoExtras binding
void PlanExtractor::text_shapes(const RecordBatch& b, const StoreBinding& sb) {
  // frugal: ISS-234  a generated record kind has a fixed column table: its shapes hold until the next prepare
  if (b.kind() >= 0 && b.kind() == tshape_kind_ && tshape_prep_ == prepares_) return;
  tshape_kind_ = b.kind(), tshape_prep_ = prepares_;
  ++shape_key_;   // the program's cached fits (FieldOp::ff) are of the previous column table
  for (TItem& r : titems_) {   // frugal: ISS-281
    if (sb.items[r.k].kind != StoreBinding::text) continue;
    r.shape = 0;
    if (r.ncols == 1 && r.col < b.column_count()) {
      const ColumnDesc& d = b.column(r.col).desc;
      if (d.type == HL7C_T_STRING) r.shape = d.nullable ? 2 : 1;
    }
  }
}

// frugal: REQ-055
// frugal: REQ-066
// frugal: ISS-230
// n nulls in every column of the item (an empty list per row for a list column)
void PlanExtractor::null_item(RecordBatch& b, const StoreBinding::Item& it, std::size_t n) {
  for (std::size_t c = it.col; c < it.col + it.ncols; ++c) {
    if (b.column(c).desc.type == HL7C_T_LIST) {
      for (std::size_t k = 0; k < n; ++k) b.end_list(c);
    } else if (!b.column(c).desc.nullable && b.column(c).desc.type == HL7C_T_STRING) {   // frugal: ISS-234  a kNoExtras text item: ""
      b.append_bytes_repeat_trusted(c, {}, n);
    } else if (n == 1) {
      b.append_null(c);
    } else {
      b.append_null_repeat(c, n);
    }
  }
}

// frugal: ISS-234
// an item with no value of its own: n nulls, or n copies of its empty_from item's cells
void PlanExtractor::none_item(RecordBatch& b, const StoreBinding& sb, const StoreBinding::Item& it, std::size_t n) {
  if (const std::size_t k = static_cast<std::size_t>(&it - sb.items.data()); irun_[k]) return run_none(sb, k, n);   // frugal: ISS-274
  if (it.kind != StoreBinding::plan || !it.empty_from) return null_item(b, it, n);
  const StoreBinding::Item& src = sb.items[it.empty_from - 1u];
  for (std::size_t j = 0; j < it.ncols; ++j) b.append_copy_last(it.col + j, src.col + j, n);
}

// frugal: ISS-230
// n more copies of the one value just stored in every column of the item
void PlanExtractor::repeat_item(RecordBatch& b, const StoreBinding::Item& it, std::size_t n) {
  if (n == 0) return;
  for (std::size_t c = it.col; c < it.col + it.ncols; ++c) b.append_last_repeat(c, n);
}

// frugal: REQ-055
// frugal: REQ-066
PlanExtractor::StoreResult PlanExtractor::store_rows(const Message& m, RecordBatch& b, const StoreBinding& sb, std::uint32_t row_tag,
                                                     BatchReport& rep, std::size_t record, const ScopeFill& sfill, const RowMeta& meta) {
  rowlist_.clear();
  for (std::size_t i = 0; i < m.segment_count(); ++i)
    if (m.tag(i) == row_tag) rowlist_.push_back({i, kNoSegment});
  return store_rows_impl(m, b, sb, row_tag, rowlist_, rep, record, sfill, meta);
}

// frugal: ISS-230
PlanExtractor::StoreResult PlanExtractor::store_rows(const Message& m, RecordBatch& b, const StoreBinding& sb, std::span<const RowRef> rows,
                                                     BatchReport& rep, std::size_t record, const ScopeFill& sfill, const RowMeta& meta) {
  const std::uint32_t row_tag = rows.empty() || rows.front().seg >= m.segment_count() ? 0 : m.tag(rows.front().seg);
  return store_rows_impl(m, b, sb, row_tag, rows, rep, record, sfill, meta);
}

// frugal: ISS-231
// true = esc_, by_scope_, the field index and the field program are those of this binding (every member of every item: index_items and
// build_program also read first_rep, comp, when, empty_from, col and ncols; frugal: ISS-234), mode and row tag; otherwise remembers them
// as the new key and returns false (the caller rebuilds). A binding changed in place misses the key.
// frugal: ISS-234  a versioned binding (StoreBinding::version) seen last at this address and version is not compared (debug: asserted).
bool PlanExtractor::prepared(const StoreBinding& sb, std::uint8_t mode, std::uint32_t row_tag) {
  if (prep_mode_ == mode && prep_row_tag_ == row_tag) {
    if (sb.version != 0 && &sb == prep_sb_ && sb.version == prep_ver_) {
      assert(prep_x_ == sb.extras_col && prep_ == sb.items);
      return true;
    }
    if (prep_x_ == sb.extras_col && prep_ == sb.items) {
      prep_sb_ = &sb, prep_ver_ = sb.version;
      return true;
    }
  }
  ++prepares_;
  prep_.assign(sb.items.begin(), sb.items.end());
  prep_x_ = sb.extras_col;
  prep_sb_ = &sb, prep_ver_ = sb.version;
  prep_mode_ = mode, prep_row_tag_ = row_tag;
  return false;
}

// frugal: ISS-230
// frugal: ISS-231
void PlanExtractor::prepare_rows(const StoreBinding& sb, std::uint32_t row_tag, bool msg) {
  const std::size_t ni = sb.items.size();
  esc_.resize(ni);
  meta_.clear();
  for (std::size_t k = 0; k < ni; ++k) {
    const StoreBinding::Item& it = sb.items[k];
    if (it.kind >= StoreBinding::row_ordinal) {   // frugal: ISS-275  row metadata: written by write_meta, in no scope list
      if (it.ncols != 1) throw std::invalid_argument("store_rows: a row-metadata item has one column");
      esc_[k] = 3;
      meta_.push_back(static_cast<std::uint32_t>(k));
      continue;
    }
    if (msg) {   // frugal: ISS-277  store_message: every item is message scope
      esc_[k] = StoreBinding::message;
      continue;
    }
    if (it.scope != StoreBinding::row && it.kind != StoreBinding::dict_obx3 && it.kind != StoreBinding::dict_obx6 &&
        it.kind != StoreBinding::dict_msh3 && it.kind != StoreBinding::dict_msh4 && it.kind != StoreBinding::partition_key) {
      esc_[k] = it.scope;
      continue;
    }
    // kind items: the kind fixes the tag (REQ-067); a plan/text/fill item of default scope is a row item when it is bound to the row tag
    const bool msh = it.kind == StoreBinding::dict_msh3 || it.kind == StoreBinding::dict_msh4 || it.kind == StoreBinding::partition_key;
    const std::uint32_t tag = it.kind == StoreBinding::plan || it.kind == StoreBinding::text ? it.tag
                              : it.kind == StoreBinding::fill ? row_tag : segment_tag(msh ? "MSH" : "OBX");
    esc_[k] = tag == row_tag ? StoreBinding::row : StoreBinding::message;
  }
  index_items(sb);
  for (auto& v : by_scope_) v.clear();   // the items of each scope, so the per-row and per-parent loops skip the others
  for (std::size_t k = 0; k < ni; ++k)
    if (esc_[k] < 3) by_scope_[esc_[k]].push_back(static_cast<std::uint32_t>(k));
  irun_.assign(ni, 0);   // frugal: ISS-273  the run items follow from the column table (prepare_runs, kNoExtras)
  for (auto& v : rscope_) v.clear();
  rc_.clear();
  run_shape_ = 0;
  runs_view_ = true;
  rp_.clear();   // frugal: ISS-304  built by prepare_runs (kNoExtras store_rows only)
}

// frugal: ISS-273
// The run items of a kNoExtras binding in this column table (TItem::shape): a text item of an op_text field, or the raw sibling of an
// op_sib field, whose (string) column no other item binds. by_scope_ keeps the other items, rscope_ the run items.
void PlanExtractor::prepare_runs(const RecordBatch& b, const StoreBinding& sb) {
  const std::size_t ni = sb.items.size(), nc = b.column_count();
  runs_view_ = true;   // rebuilt below: both views
  irun_.assign(ni, 0);
  alt_irun_.assign(ni, 0);
  rc_.clear();
  std::vector<unsigned char> uses(nc, 0);
  for (const StoreBinding::Item& it : sb.items)
    for (std::size_t c = it.col; c < it.col + it.ncols && c < nc; ++c) uses[c] = static_cast<unsigned char>(uses[c] < 2 ? uses[c] + 1 : 2);
  const auto take = [&](const TItem& ti) {
    const std::uint32_t k = ti.k;
    const StoreBinding::Item& it = sb.items[k];
    if (it.kind != StoreBinding::text || it.ncols != 1 || !ti.shape || esc_[k] >= 3 || uses[it.col] != 1) return;
    RunCol r;
    r.index = it.col;
    rc_.push_back(r);
    irun_[k] = static_cast<std::uint32_t>(rc_.size());
  };
  for (const TagIdx& t : tidx_) {
    if (t.op_count == kNoProg) continue;
    for (std::uint32_t q = 0; q < t.op_count; ++q) {
      const FieldOp& op = fops_[t.op_first + q];
      if (op.kind == op_text)
        for (std::uint32_t j = op.first; j < op.first + op.count; ++j) take(titems_[j]);
      else if (op.kind == op_sib)
        take(titems_[op.first + 1u - op.sib_plan]);
    }
  }
  // frugal: ISS-274  plan run items: the plan item of an op_plan / op_sib field with fixed-width columns (see prc_), then in item order
  // (an empty_from source comes first): one whose empty_from source is no run item stays append
  std::vector<unsigned char> pc(ni, 0);
  const auto plan_cand = [&](std::uint32_t k) {
    const StoreBinding::Item& it = sb.items[k];
    if (it.kind != StoreBinding::plan || it.ncols == 0 || it.ncols > 3 || esc_[k] >= 3 || it.col + it.ncols > nc) return;
    for (std::size_t c = it.col; c < it.col + it.ncols; ++c)
      if (uses[c] != 1 || !b.column(c).desc.nullable) return;
    const hl7c_type t0 = b.column(it.col).desc.type;
    if (it.ncols == 1 ? t0 != HL7C_T_FLOAT32 && t0 != HL7C_T_TIMESTAMP_NS : t0 != HL7C_T_TIMESTAMP_NS) return;
    if (it.ncols == 2 && b.column(it.col + 1).desc.type != HL7C_T_UINT8 && b.column(it.col + 1).desc.type != HL7C_T_INT16) return;
    if (it.ncols == 3 && (b.column(it.col + 1).desc.type != HL7C_T_UINT8 || b.column(it.col + 2).desc.type != HL7C_T_INT16)) return;
    pc[k] = 1;
  };
  for (const TagIdx& t : tidx_) {
    if (t.op_count == kNoProg) continue;
    for (std::uint32_t q = 0; q < t.op_count; ++q) {
      const FieldOp& op = fops_[t.op_first + q];
      if (op.kind == op_plan) plan_cand(titems_[op.first].k);
      else if (op.kind == op_sib) plan_cand(titems_[op.first + op.sib_plan].k);
    }
  }
  for (std::uint32_t k = 0; k < ni; ++k) {
    if (!pc[k]) continue;
    const StoreBinding::Item& it = sb.items[k];
    if (it.empty_from && !irun_[it.empty_from - 1u]) continue;
    irun_[k] = static_cast<std::uint32_t>(rc_.size()) + 1;
    for (std::size_t j = 0; j < it.ncols; ++j) {
      RunCol r;
      r.index = it.col + j;
      rc_.push_back(r);
    }
  }
  // frugal: ISS-275  row-metadata run items: an integer column of the kind's width that no other item binds (write_meta)
  for (const std::uint32_t k : meta_) {
    const StoreBinding::Item& it = sb.items[k];
    if (it.col >= nc || uses[it.col] != 1) continue;
    if (b.column(it.col).desc.type != (it.kind == StoreBinding::record_offset ? HL7C_T_INT64 : HL7C_T_INT32)) continue;
    RunCol r;
    r.index = it.col;
    rc_.push_back(r);
    irun_[k] = static_cast<std::uint32_t>(rc_.size());
  }
  for (std::size_t s = 0; s < 3; ++s) {
    by_scope_[s].clear();
    rscope_[s].clear();
    alt_scope_[s].clear();
    alt_rscope_[s].clear();
  }
  for (std::size_t k = 0; k < ni; ++k)
    if (esc_[k] < 3) {
      // frugal: ISS-274  a plan run item stays in by_scope_ (it settles: repeat, empty_from copy)
      (irun_[k] && sb.items[k].kind == StoreBinding::text ? rscope_ : by_scope_)[esc_[k]].push_back(static_cast<std::uint32_t>(k));
      alt_scope_[esc_[k]].push_back(static_cast<std::uint32_t>(k));
    }
  build_row_program(sb);   // frugal: ISS-304
  run_shape_ = shape_key_;
  run_b_ = nullptr;   // reopen on the next call
}

// frugal: ISS-304
// The row program of the row tag (DES-050) when it covers every row-scope plan / text item (see rp_), else none. The covered items leave
// the runs view's by_scope_ / rscope_ (row scope keeps its fill items); the append view (alt_*) keeps every item.
void PlanExtractor::build_row_program(const StoreBinding& sb) {
  rp_.clear();
  const TagIdx* t = find_tag(prep_row_tag_);
  if (!t || t->wide || t->op_count == kNoProg) return;
  std::size_t want = 0, got = 0;
  for (std::size_t k = 0; k < sb.items.size(); ++k) {
    if (esc_[k] != StoreBinding::row || sb.items[k].kind == StoreBinding::fill) continue;
    if (sb.items[k].kind != StoreBinding::plan && sb.items[k].kind != StoreBinding::text) return;   // a kind item
    ++want;
  }
  std::vector<RowStep> steps;
  for (std::uint32_t q = 0; q < t->op_count; ++q) {
    const std::uint32_t fq = t->op_first + q;
    const FieldOp& op = fops_[fq];
    if (op.kind == op_text) {
      for (std::uint32_t j = op.first; j < op.first + op.count; ++j) {
        const TItem& ti = titems_[j];
        if (ti.esc != StoreBinding::row) continue;
        if (!irun_[ti.k]) return;
        steps.push_back({op.field, rs_text, ti.comp, ti.part, ti.shape == 2, irun_[ti.k] - 1});
        ++got;
      }
    } else if (op.kind == op_sib || op.kind == op_plan) {
      const std::uint32_t kp = titems_[op.first + (op.kind == op_sib ? op.sib_plan : 0u)].k;
      if (esc_[kp] != StoreBinding::row) continue;   // op_sib: both items of one scope
      if (!irun_[kp] || sb.items[kp].empty_from) return;
      if (op.kind == op_sib && !irun_[titems_[op.first + 1u - op.sib_plan].k]) return;
      steps.push_back({op.field, op.kind == op_sib ? rs_sib : rs_plan, 0, false, false, fq});
      got += op.kind == op_sib ? 2 : 1;
    } else {
      for (std::uint32_t j = op.first; j < op.first + op.count; ++j)
        if (titems_[j].esc == StoreBinding::row) return;   // op_general
    }
  }
  if (steps.empty() || got != want) return;
  rp_ = std::move(steps);
  rp_tag_ = t->tag;
  std::vector<std::uint32_t>& rs = by_scope_[StoreBinding::row];
  rs.erase(std::remove_if(rs.begin(), rs.end(), [&](std::uint32_t k) { return sb.items[k].kind != StoreBinding::fill; }), rs.end());
  rscope_[StoreBinding::row].clear();
}

// frugal: ISS-273  every run column opened on b (a trim first when runs are open on it: ours or another writer's)
void PlanExtractor::open_runs(RecordBatch& b) {
  b.trim_runs();
  run_base_ = b.rows();
  run_cap_ = static_cast<std::size_t>(-1);
  for (RunCol& r : rc_) {
    r = b.open_run(r.index);
    run_cap_ = std::min(run_cap_, r.rows);
  }
  b.set_run_token(run_token());
  run_b_ = &b;
  rows_seen_ = static_cast<std::size_t>(b.rows());
}

// frugal: ISS-273  room for `rows` rows from run_base_ in every run column (at least doubling: amortized as push_back growth)
void PlanExtractor::grow_runs(RecordBatch& b, std::size_t rows) {
  rows = std::max(rows, 2 * run_cap_);
  run_cap_ = static_cast<std::size_t>(-1);
  for (RunCol& r : rc_) {
    b.grow_run(r, rows);
    run_cap_ = std::min(run_cap_, r.rows);
  }
}

// frugal: ISS-275
// The row-metadata items for the nrows rows of this call: a run item at the run rows from run_k0_, else appended. Rows of one column
// are written in order, once each.
void PlanExtractor::write_meta(RecordBatch& b, const StoreBinding& sb, std::span<const RowRef> rows, std::size_t nrows, const RowMeta& meta) {
  for (const std::uint32_t k : meta_) {
    const StoreBinding::Item& it = sb.items[k];
    RunCol* r = irun_[k] ? &rc_[irun_[k] - 1] : nullptr;
    const auto put32 = [&](std::size_t j, std::int32_t v) {
      if (r) r->put(run_k0_ + j, v);
      else b.append_i32(it.col, v);
    };
    switch (it.kind) {
      case StoreBinding::row_ordinal:
        for (std::size_t j = 0; j < nrows; ++j) put32(j, meta.ordinal + static_cast<std::int32_t>(j));
        break;
      case StoreBinding::row_segment:
        for (std::size_t j = 0; j < nrows; ++j) put32(j, rows.empty() ? -1 : static_cast<std::int32_t>(rows[j].seg));
        break;
      case StoreBinding::record_length:
        if (r) for (std::size_t j = 0; j < nrows; ++j) put32(j, meta.length);
        else b.append_int_repeat(it.col, meta.length, nrows);
        break;
      default:   // record_offset
        if (r) for (std::size_t j = 0; j < nrows; ++j) r->put(run_k0_ + j, meta.offset);
        else b.append_int_repeat(it.col, meta.offset, nrows);
        break;
    }
  }
}

// frugal: ISS-230
// Three scopes, each decoded once. One pass over the segments in order (frugal: ISS-234: rows included, so the fold stream is in message
// order; the extras of every non-row segment still land in row 0, as before), the message cells repeated after it. Parent items: reset at
// each parent segment, settled (repeated for the group's rows, or null) right after it. Row items: per row. All columns are written
// column-wise; the rows are closed once at the end, so no column is touched out of its own row order.
PlanExtractor::StoreResult PlanExtractor::store_rows_impl(const Message& m, RecordBatch& b, const StoreBinding& sb, std::uint32_t row_tag,
                                                          std::span<const RowRef> rows, BatchReport& rep, std::size_t record,
                                                          const ScopeFill& sfill, const RowMeta& meta, bool msg) {
  record_ = record;   // frugal: ISS-271
  const std::size_t nseg = m.segment_count();
  const std::size_t nrows = rows.empty() ? 1 : rows.size();
  // validate the row list before anything is written (an empty list: nothing to check)
  role_.assign(nseg, 0);
  groups_.clear();
  for (std::size_t j = 0; j < rows.size(); ++j) {
    const RowRef& w = rows[j];
    const bool has_parent = w.parent != kNoSegment;
    if (w.seg >= nseg || role_[w.seg] != 0 || (j && w.seg <= rows[j - 1].seg)) throw std::invalid_argument("store_rows: rows must be ascending segment indexes");
    if (has_parent && (w.parent >= w.seg || role_[w.parent] == 1)) throw std::invalid_argument("store_rows: a parent precedes its row and is not a row");
    if (groups_.empty() || groups_.back().seg != w.parent) {
      if (!has_parent && !groups_.empty()) throw std::invalid_argument("store_rows: rows without a parent come first");
      if (has_parent && !groups_.empty() && groups_.back().seg != kNoSegment && w.parent < groups_.back().seg)
        throw std::invalid_argument("store_rows: parents must ascend");
      groups_.push_back({w.parent, j, 0});
    }
    ++groups_.back().count;
    role_[w.seg] = 1;
    if (has_parent) role_[w.parent] = 2;
  }
  if (rows.empty()) groups_.push_back({kNoSegment, 0, 1});

  // frugal: ISS-267  own stream: begin(m) begins the message; a throw from here on (prepare, a fill callback, a column check) rolls
  // the anchor and the sender entry back to the mark (a message the caller had begun already stays begun: begin is idempotent)
  FoldGuard fguard{own_tres_ && tres_ == &*own_tres_ ? tres_ : nullptr, tres_ ? tres_->mark() : TimeResolver::Mark{}};
  begin(m);
  const std::size_t ni = sb.items.size();
  done_.assign(ni, 0);
  // frugal: ISS-231  effective scopes, the per-scope item lists and the field index depend only on the binding and the row tag
  if (!prepared(sb, msg ? 1 : 2, row_tag)) {   // frugal: ISS-277  mode 1: store_message
    try {
      prepare_rows(sb, row_tag, msg);
    } catch (...) {   // frugal: ISS-266  a failed prepare leaves nothing prepared
      prep_mode_ = 0;
      throw;
    }
  }
  StoreResult r;
  const std::size_t before = pushed_;
  OpenRowsGuard guard{b};   // frugal: ISS-270  a throw before end_rows cuts every column back to rows()
  const bool ex = sb.extras_col != StoreBinding::kNoExtras;   // frugal: ISS-234
  no_extras_ = !ex;
  if (ex) {
    set_ids(m);
  } else {
    text_shapes(b, sb);   // frugal: ISS-234
    // frugal: ISS-273  the runs: (re)opened when the batch, its rows or its token changed since our last call; this call's rows fit.
    // A call into a batch with no rows yet stores in append mode (set_view): nothing to open, grow or trim for a one-call batch.
    // frugal: ISS-277  store_message has no run items (prepare_rows leaves rc_ empty and run_shape_ 0)
    if (!msg) {
      if (run_shape_ != shape_key_) prepare_runs(b, sb);
      if (!rc_.empty()) set_view(b.rows() != 0);
      if (runs_view_ && !rc_.empty()) {
        if (b.run_token() != run_token() || &b != run_b_ || static_cast<std::size_t>(b.rows()) != rows_seen_) open_runs(b);
        run_k0_ = static_cast<std::size_t>(b.rows()) - run_base_;
        if (run_k0_ + nrows > run_cap_) grow_runs(b, run_k0_ + nrows);
        scope_k_[StoreBinding::message] = run_k0_;
      }
    }
  }
  // frugal: ISS-234  every segment is visited when its unbound fields go to extras or its name may be escaped (counted); otherwise
  // only the segments whose tag has items of the scopes in hand (store_segment does nothing for the others)
  const bool visit_all = ex && (sb.store_unbound || !trusted_text_);
  const bool rp = !ex && !msg && runs_view_ && !rp_.empty();   // frugal: ISS-304  the row program (runs view only)
  rp_used_ = rp;

  // frugal: ISS-234  C per-call state, reset however the call ends
  struct Reset {
    PlanExtractor& e;
    ~Reset() {
      e.xbuffer_ = false;
      e.xbuf_.clear();
      e.xrow_.clear();
      e.xnames_.clear();
      e.scope_n_[0] = e.scope_n_[1] = e.scope_n_[2] = e.fill_rows_ = 1;
      e.prc_ = nullptr;   // frugal: ISS-274
    }
  } reset{*this};
  scope_n_[StoreBinding::message] = nrows;   // frugal: ISS-234  a message cell covers every row (written once, with the count)
  if (!meta_.empty()) write_meta(b, sb, rows, nrows, meta);   // frugal: ISS-275

  auto settle = [&](std::uint8_t scope, std::size_t seg, std::size_t count) {   // scope cells after their segment(s) were stored
    for (const std::uint32_t k : by_scope_[scope]) {
      const StoreBinding::Item& it = sb.items[k];
      if (it.kind == StoreBinding::fill) {
        if (!sfill) {
          null_item(b, it, count);
          continue;
        }
        if (ex) {
          sfill(k, seg);
          repeat_item(b, it, count - 1);
          continue;
        }
        // frugal: ISS-234  kNoExtras: the fill may write its value for every row of the scope at once (fill_rows)
        const std::int64_t before = it.ncols ? b.column(it.col).length : 0;
        fill_rows_ = count;
        sfill(k, seg);
        fill_rows_ = 1;
        if (count > 1 && it.ncols && b.column(it.col).length - before == 1) repeat_item(b, it, count - 1);
      } else if (done_[k] == 1) {
        if (irun_[k]) run_repeat(it, k, count - 1);   // frugal: ISS-274
        else repeat_item(b, it, count - 1);
      } else if (done_[k]) {   // frugal: ISS-234  2: written with the count already
      } else {
        none_item(b, sb, it, count);   // frugal: ISS-234  null, or the empty_from item's cells
      }
    }
  };
  // frugal: ISS-234  rows are stored in segment order with the rest (right after their parent), so the dt values advance the fold stream
  // in message order (C). With extras, every non-row extra lands in row 0: a row stored before the last non-row segment buffers its
  // extras (xbuf_), replayed in row order (row 0 after the non-row extras) once that segment is stored.
  // frugal: ISS-236  one instance per extras mode: without an extras column no buffering state or extras test is in the row path
  const auto run = [&](auto kx) {
    constexpr bool EX = decltype(kx)::value;
    std::size_t last_nr = 0;
    std::size_t nbuf = 0;   // rows buffered so far (a prefix: rows ascend)
    if constexpr (EX)
      for (std::size_t i = 0; i < nseg; ++i)
        if (role_[i] != 1) last_nr = i;
    const auto replay = [&] {
      xrow_.push_back(xbuf_.size());
      for (std::size_t q = 0; q < nbuf; ++q) {
        for (std::size_t e = xrow_[q]; e < xrow_[q + 1]; ++e) {
          const XEntry& x = xbuf_[e];
          if (x.trusted) b.list_push_extra_trusted(x.col, x.seg, x.set_id, x.field, x.rep0, x.comp0, x.sub0, x.raw);
          else b.list_push_extra(x.col, x.seg, x.set_id, x.field, x.rep0, x.comp0, x.sub0, x.raw);
        }
        b.end_list(sb.extras_col);
      }
      nbuf = 0;
      xbuf_.clear();
      xrow_.clear();
    };
    const auto row = [&](std::size_t j, std::size_t seg) {
      [[maybe_unused]] bool buf = false;
      if constexpr (EX) {
        buf = seg != kNoSegment && seg < last_nr;
        if (!buf && nbuf) replay();
        if (buf) {
          xrow_.push_back(xbuf_.size());
          ++nbuf;
        }
        xbuffer_ = buf;
      }
      if constexpr (!EX) {   // frugal: ISS-304  the row program: no done_ resets, by_scope_ holds the row fills only
        if (rp) {
          scope_k_[StoreBinding::row] = run_k0_ + j;
          // a row segment of another tag has no row-scope plan / text item (they all bind the row tag): nothing to store
          if (seg != kNoSegment && m.tag(seg) == rp_tag_) r.typed += row_program(m, seg, b, sb, rep, record);
          for (const std::uint32_t k : by_scope_[StoreBinding::row]) {
            assert(sb.items[k].kind == StoreBinding::fill);
            if (sfill) sfill(k, seg);
            else null_item(b, sb.items[k], 1);
          }
          return;
        }
      }
      for (const std::uint32_t k : by_scope_[StoreBinding::row]) done_[k] = 0;
      if constexpr (!EX) {   // frugal: ISS-273
        for (const std::uint32_t k : rscope_[StoreBinding::row]) done_[k] = 0;
        scope_k_[StoreBinding::row] = run_k0_ + j;
      }
      if (seg != kNoSegment) {
        const TagIdx* ti = find_tag(m.tag(seg));
        if (visit_all || (ti && (ti->scopes & 1u))) r.typed += store_segment(m, seg, b, sb, rep, record, 1u, EX, ti);
      }
      if constexpr (EX) xbuffer_ = false;
      for (const std::uint32_t k : by_scope_[StoreBinding::row]) {
        const StoreBinding::Item& it = sb.items[k];
        if (it.kind == StoreBinding::fill) {
          if (sfill) sfill(k, seg);
          else null_item(b, it, 1);
        } else if (!done_[k]) {
          none_item(b, sb, it, 1);
        }
      }
      if constexpr (EX)
        if (!buf) b.end_list(sb.extras_col);
    };

    std::size_t gi = 0, j = 0;
    if (groups_[0].seg == kNoSegment) {   // rows before any parent
      if constexpr (!EX) scope_k_[StoreBinding::parent] = run_k0_ + groups_[0].first;   // frugal: ISS-274  run_none's row
      settle(StoreBinding::parent, kNoSegment, groups_[gi++].count);
    }
    for (std::size_t i = 0; i < nseg; ++i) {
      if (role_[i] == 1) {   // row j is segment i (rows ascend)
        row(j++, i);
        continue;
      }
      const bool par = role_[i] == 2;
      if (par) {
        for (const std::uint32_t k : by_scope_[StoreBinding::parent]) done_[k] = 0;
        scope_n_[StoreBinding::parent] = groups_[gi].count;   // frugal: ISS-234  this parent's rows
        if constexpr (!EX) {   // frugal: ISS-273
          for (const std::uint32_t k : rscope_[StoreBinding::parent]) done_[k] = 0;
          scope_k_[StoreBinding::parent] = run_k0_ + groups_[gi].first;
        }
      }
      // frugal: ISS-234  only a segment with items of this mask's scopes (B1: a row-tag segment outside the row list with only row
      // items, a segment of a tag with no item, ... is not visited), unless unbound fields or escaped names are kept (visit_all)
      const unsigned mask = par ? 6u : 2u;
      const TagIdx* ti = find_tag(m.tag(i));
      if (visit_all || (ti && (ti->scopes & mask))) r.typed += store_segment(m, i, b, sb, rep, record, mask, EX, ti);
      if (par) settle(StoreBinding::parent, i, groups_[gi++].count);
    }
    if constexpr (EX)
      if (nbuf) replay();   // the last non-row segment came after every row
    settle(StoreBinding::message, kNoSegment, nrows);
    for (; j < nrows; ++j) row(j, rows.empty() ? kNoSegment : rows[j].seg);
  };
  if (ex) run(std::true_type{});
  else run(std::false_type{});
  if (!msg) {   // frugal: ISS-277  store_message leaves its row open: the caller's end_row() closes it
    if (runs_view_)
      for (RunCol& c : rc_) RecordBatch::close_rows(c, nrows);   // frugal: ISS-273  empty with extras
    b.end_rows(nrows);
    rows_seen_ = static_cast<std::size_t>(b.rows());
  }
  guard.done = true;
  fguard.done = true;
  if (fguard.r) {   // frugal: ISS-269  own stream: the message's successful end (a throw above rolled back: nothing counted)
    tres_->take_counts(rep.time, record);
    counted_ = true, counted_epoch_ = tres_->mark().epoch;
  }
  r.extras = pushed_ - before;
  return r;
}

}  // namespace hl7core
