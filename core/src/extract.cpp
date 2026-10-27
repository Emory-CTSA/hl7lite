#include "hl7core/extract.hpp"

#include <cstring>
#include <optional>
#include <stdexcept>

#include "hl7core/generated/routing_tables.hpp"

namespace hl7core {
namespace {

// Indexes into generated::kRoutingTargets (checked below).
enum Tgt : std::uint8_t { t_none, t_i16, t_i32, t_i64, t_u16, t_float, t_double, t_dt, t_tod, t_code, t_tri, t_cmp, t_flist };
static_assert(std::string_view(generated::kRoutingTargets[t_flist]) == "float_list" && std::string_view(generated::kRoutingTargets[t_cmp]) == "cmp" &&
              std::string_view(generated::kRoutingTargets[t_u16]) == "uint16" && std::string_view(generated::kRoutingTargets[t_dt]) == "dt");

struct Slot {
  bool have = false;
  float f = 0;
  double d = 0;
  std::int32_t i = 0;
  std::uint8_t op = 0, prec = 0;
  std::int16_t zone = 0;
  std::int64_t ns = 0;
};

// The target this extract layer can decode with the given engine, else t_none (code, tristate, date32, b64, dec, int64, mismatches).
Tgt supported(const PlanEntry& e) {
  switch (e.target) {
    case t_float: return e.engine == static_cast<std::uint8_t>(EngineId::f32) ? t_float : t_none;
    case t_flist: return e.engine == static_cast<std::uint8_t>(EngineId::f32) && e.comp == 0 ? t_flist : t_none;
    case t_double: return e.engine == static_cast<std::uint8_t>(EngineId::f64) ? t_double : t_none;
    case t_i16: return e.engine == static_cast<std::uint8_t>(EngineId::i16) ? t_i16 : t_none;
    case t_i32: return e.engine == static_cast<std::uint8_t>(EngineId::i32) ? t_i32 : t_none;
    case t_u16: return e.engine == static_cast<std::uint8_t>(EngineId::u16) ? t_u16 : t_none;
    case t_dt: return e.engine == static_cast<std::uint8_t>(EngineId::dt) ? t_dt : t_none;
    case t_tod: return e.engine == static_cast<std::uint8_t>(EngineId::tod) ? t_tod : t_none;
    case t_cmp: return e.engine == static_cast<std::uint8_t>(EngineId::cmp) ? t_cmp : t_none;
    default: return t_none;
  }
}

bool group_ok(const RecordBatch& b, std::size_t pos, const TargetColumns& tc) {
  if (tc.n == 0 || pos + tc.n > b.column_count()) return false;
  for (unsigned j = 0; j < tc.n; ++j) {
    const ColumnDesc& d = b.column(pos + j).desc;
    if (d.type != tc.type[j]) return false;
    if (d.type == HL7C_T_LIST) {
      if (d.elem != tc.elem) return false;
    } else if (!d.nullable) {
      return false;
    }
  }
  return true;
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

std::uint8_t digits_given(std::string_view t) {
  unsigned n = 0;
  for (const char c : t) {
    if (c >= '0' && c <= '9') ++n;
    else if (c != '.') break;
  }
  return static_cast<std::uint8_t>(n > 255 ? 255 : n);
}

}  // namespace

// frugal: REQ-055
// frugal: REQ-064
// frugal: REQ-066
// frugal: ISS-084
std::size_t PlanExtractor::put(PlanRef plan, std::string_view field, const Message& m, RecordBatch& b, std::size_t col, std::size_t ncols,
                               std::size_t record, std::uint32_t pos, BatchReport& rep, const ExtraCtx* x) {
  constexpr unsigned kMax = 8;
  const unsigned n = plan.n < kMax ? plan.n : kMax;
  struct Asg {
    std::size_t at = 0;
    Tgt tgt = t_none;
    bool used = false, absorbed = false;
    unsigned num[2] = {kMax, kMax};   // cmp: entries holding the two numbers
    TargetColumns tc{};
  } a[kMax];
  std::size_t undec = plan.n > kMax && !x ? plan.n - kMax : 0, at = col;
  const std::size_t end = col + ncols;
  unsigned list_k = kMax;
  bool any = false;
  for (unsigned k = 0; k < n; ++k) {
    Asg& g = a[k];
    if (g.absorbed) continue;
    const PlanEntry& e = plan.e[k];
    g.tgt = supported(e);
    if (g.tgt == t_dt && !ctx_.time) g.tgt = t_none;
    if (g.tgt == t_flist && list_k != kMax) g.tgt = t_none;   // one list per binding
    if (g.tgt == t_none) {   // with `x` the slices of this entry go to extras (counted there)
      undec += !x;
      continue;
    }
    g.tc = target_columns(generated::kRoutingTargets[e.target]);
    if (at + g.tc.n > end || !group_ok(b, at, g.tc)) {
      undec += !x;
      g.tgt = t_none;
      continue;
    }
    g.at = at;
    at += g.tc.n;
    g.used = any = true;
    if (g.tgt == t_flist) list_k = k;
    if (g.tgt == t_cmp) {
      for (unsigned j = k + 1, s = 0; j < n && s < 2 && plan.e[j].target == t_float && supported(plan.e[j]) == t_float; ++j, ++s) {
        a[j].absorbed = true;
        a[j].tgt = t_float;
        g.num[s] = j;
      }
    }
  }
  Slot slot[kMax];
  std::size_t rounded = 0, too_wide = 0, bad = 0;
  const Separators& seps = m.separators();
  list_.clear();
  const auto push = [&](std::uint32_t rp1, unsigned comp, unsigned sub, std::string_view t, bool is_bad) {
    b.list_push_extra(x->col, x->segment, x->set_id, x->field, static_cast<std::int32_t>(rp1), static_cast<std::int32_t>(comp),
                      static_cast<std::int32_t>(sub), t);
    ++pushed_;
    if (!is_bad) ++undec;   // a rejected token is counted `bad` by the engine, not `undecoded`
  };
  if (x && plan.n == 0 && !field.empty()) push(0, 0, 0, field, false);   // no plan: the whole field as text
  if ((any || x) && !field.empty()) {
    const auto count = [&](const ValueCount& c) {
      rounded += c.rounded, too_wide += c.too_wide, bad += c.bad;
    };
    // P6c: one token of entry k decoded on its own into `o`; false = rejected (the caller keeps the text).
    const auto tok_decode = [&](unsigned k, std::string_view tok, Slot& o) {
      const Tgt tgt = a[k].tgt;
      const EngineId id = static_cast<EngineId>(plan.e[k].engine);
      ValueCount c;
      bool ok = false;
      if (tgt == t_dt) {
        const TimeValue v = ctx_.time->parse(tok);
        if (!v.ok() || v.offset_minutes < -1440 || v.offset_minutes > 1440) {
          ++c.bad;
        } else {
          ok = true;
          o.ns = v.utc_ns, o.zone = static_cast<std::int16_t>(v.offset_minutes), o.prec = digits_given(tok);
        }
      } else if (tgt == t_tod) {
        std::int64_t ns = 0;
        std::uint8_t dg = 0;
        std::int16_t off = kNoZone;
        TodCount tc;
        ok = set_.get<Tod>().decode_full(tok, seps, TodOut{&ns, &dg, &off}, 1, tc) != 0;
        c.bad = tc.bad;
        if (ok) o.ns = ns, o.prec = dg, o.zone = off == kNoZone ? 0 : off;
      } else {
        if (buf_.empty()) buf_.resize(1);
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
            case t_cmp: std::memcpy(&o.op, out, 1); break;
            default: break;
          }
        }
      }
      count(c);
      o.have = ok;
      return ok;
    };
    // Position of `tok` (a piece of `text`, the slice of entry k in repetition rp) in the extras: the entry's own component when it has
    // one; for a stream entry (comp 0) the whole field is 0/0, a piece of it counts repetitions and components inside the text.
    const auto push_tok = [&](unsigned k, std::uint32_t rp, std::string_view text, std::string_view tok, bool is_bad) {
      const PlanEntry& e = plan.e[k];
      if (e.comp != 0) return push(rp + 1, e.comp, e.sub, tok, is_bad);
      if (tok.size() == text.size()) return push(0, 0, 0, tok, is_bad);
      std::uint32_t reps = 0, comps = 0;
      for (std::size_t i = 0, off = static_cast<std::size_t>(tok.data() - text.data()); i < off; ++i) {
        if (text[i] == seps.rep) ++reps, comps = 0;
        else if (text[i] == seps.comp) ++comps;
      }
      push(reps + 1, comps + 1, 0, tok, is_bad);
    };
    const auto decode_store = [&](unsigned k, std::uint32_t rp, std::string_view text) {
      Slot& s = slot[k];
      if (a[k].tgt == t_flist) {
        const std::size_t cap = (text.size() + 1) / 2 + 1;
        if (buf_.size() < (cap + 1) / 2 + 1) buf_.resize((cap + 1) / 2 + 1);
        const ValueCount c = engine_ops(EngineId::f32)->decode(set_.erased(EngineId::f32), text, seps, buf_.data(), cap);
        const float* p = reinterpret_cast<const float*>(buf_.data());
        list_.assign(p, p + (c.parsed < cap ? c.parsed : cap));
        s.have = true;
        count(c);
        if (c.bad)   // find the rejected tokens again, one by one (the bulk decode does not say where they were)
          each_token(text, seps, [&](std::string_view tok) {
            std::uint64_t one[2];
            if (engine_ops(EngineId::f32)->decode(set_.erased(EngineId::f32), tok, seps, one, 1).parsed == 0) push_tok(k, rp, text, tok, true);
          });
        return;
      }
      each_token(text, seps, [&](std::string_view tok) {
        Slot t;
        if (!tok_decode(k, tok, t)) push_tok(k, rp, text, tok, true);
        else if (s.have) push_tok(k, rp, text, tok, false);   // a further repetition of a scalar target
        else s = t;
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
        const std::size_t cap = (text.size() + 1) / 2 + 1;
        if (buf_.size() < (cap + 1) / 2 + 1) buf_.resize((cap + 1) / 2 + 1);
        const ValueCount c = engine_ops(EngineId::f32)->decode(set_.erased(EngineId::f32), text, seps, buf_.data(), cap);
        const float* p = reinterpret_cast<const float*>(buf_.data());
        list_.assign(p, p + (c.parsed < cap ? c.parsed : cap));
        s.have = true;
        count(c);
        return;
      }
      if (buf_.empty()) buf_.resize(1);
      void* out = buf_.data();
      const EngineId id = static_cast<EngineId>(e.engine);
      ValueCount c;
      if (tgt == t_dt) {
        each_token(text, seps, [&](std::string_view tok) {
          const TimeValue v = ctx_.time->parse(tok);
          if (!v.ok() || v.offset_minutes < -1440 || v.offset_minutes > 1440) {
            ++c.bad;
          } else if (!s.have) {
            s.have = true, s.ns = v.utc_ns, s.zone = static_cast<std::int16_t>(v.offset_minutes), s.prec = digits_given(tok);
            ++c.parsed;
          } else {
            ++c.parsed;
          }
        });
        undec += c.parsed > 1 ? c.parsed - 1 : 0;
        count(c);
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
        count(c);
        return;
      }
      c = engine_ops(id)->decode(set_.erased(id), text, seps, out, 1);
      undec += c.parsed > 1 ? c.parsed - 1 : 0;
      count(c);
      if (c.parsed == 0) return;
      s.have = true;
      switch (tgt) {
        case t_float: std::memcpy(&s.f, out, 4); break;
        case t_double: std::memcpy(&s.d, out, 8); break;
        case t_i16: { std::int16_t v; std::memcpy(&v, out, 2); s.i = v; break; }
        case t_u16: { std::uint16_t v; std::memcpy(&v, out, 2); s.i = v; break; }
        case t_i32: std::memcpy(&s.i, out, 4); break;
        case t_cmp: std::memcpy(&s.op, out, 1); break;
        default: break;
      }
    };
    slice_field(field, plan, seps, m.has_escape(), [&](std::uint32_t rp, std::uint8_t entry, std::string_view text) {
      if (entry < kMax && (a[entry].used || a[entry].absorbed)) {
        if (x) decode_store(entry, rp, text);
        else decode_one(entry, text);
      } else if (x) {   // an entry with no decoder or no column: its slice is stored as text
        const PlanEntry& e = plan.e[entry];
        push(e.comp ? rp + 1 : 0, e.comp, e.sub, text, false);
      }
      return true;
    });
    if (x) {   // the parts of the field the plan names no entry for (units, the SN separator, TS.2, ...): stored as text too
      bool stream = plan.n == 0;   // no plan: already stored whole above
      for (unsigned k = 0; k < plan.n; ++k) stream = stream || plan.e[k].comp == 0;
      std::uint32_t rp = 0;
      for (std::size_t i = 0, n = field.size(); !stream && i <= n; ++rp) {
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
            push(rp + 1, c, 0, field.substr(cs, ce - cs), false);
          } else if (ce > cs && !whole) {   // some subcomponents are planned: the others are text
            std::uint32_t s = 1;
            for (std::size_t ss = cs; ss <= ce; ++s) {
              std::size_t se = ss;
              while (se < ce && field[se] != seps.sub) ++se;
              bool covered = false;
              for (unsigned k = 0; se > ss && k < plan.n; ++k) covered = covered || (plan.e[k].comp == c && plan.e[k].sub == s);
              if (se > ss && !covered) push(rp + 1, c, s, field.substr(ss, se - ss), false);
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
    switch (g.tgt) {
      case t_float: if (s.have) b.append_f32(g.at, s.f); else b.append_null(g.at); break;
      case t_double: if (s.have) b.append_f64(g.at, s.d); else b.append_null(g.at); break;
      case t_i16: if (s.have) b.append_i16(g.at, static_cast<std::int16_t>(s.i)); else b.append_null(g.at); break;
      case t_u16: if (s.have) b.append_u16(g.at, static_cast<std::uint16_t>(s.i)); else b.append_null(g.at); break;
      case t_i32: if (s.have) b.append_i32(g.at, s.i); else b.append_null(g.at); break;
      case t_dt: if (s.have) b.append_dt(g.at, s.ns, s.prec, s.zone); else for (unsigned j = 0; j < 3; ++j) b.append_null(g.at + j); break;
      case t_tod: if (s.have) b.append_tod(g.at, s.ns, s.prec, s.zone); else for (unsigned j = 0; j < 3; ++j) b.append_null(g.at + j); break;
      case t_cmp: {
        const Slot& n1 = slot[g.num[0] < kMax ? g.num[0] : 0];
        const Slot& n2 = slot[g.num[1] < kMax ? g.num[1] : 0];
        const bool h1 = g.num[0] < kMax && n1.have, h2 = g.num[1] < kMax && n2.have;
        if (!s.have && !h1 && !h2) {
          for (unsigned j = 0; j < 3; ++j) b.append_null(g.at + j);
        } else {
          stored += (h1 || h2) && !s.have;
          b.append_cmp(g.at, s.have ? s.op : 0, h1 ? std::optional<float>(n1.f) : std::nullopt, h2 ? std::optional<float>(n2.f) : std::nullopt);
        }
        break;
      }
      case t_flist:
        for (const float v : list_) b.list_push_f32(g.at, v);
        b.end_list(g.at);
        break;
      default: break;
    }
  }
  for (std::size_t c = at; c < end; ++c) {
    if (b.column(c).desc.type == HL7C_T_LIST) b.end_list(c);
    else b.append_null(c);
  }
  rep.add_values(record, pos, rounded, too_wide, bad);
  rep.undecoded += undec;
  return stored;
}

// frugal: REQ-055
// frugal: REQ-064
// frugal: REQ-066
PlanExtractor::StoreResult PlanExtractor::store_message(const Message& m, RecordBatch& b, const StoreBinding& sb, BatchReport& rep,
                                                        std::size_t record) {
  begin(m);
  StoreResult r;
  const std::size_t before = pushed_;
  done_.assign(sb.items.size(), 0);
  seen_.clear();
  const char* const base = m.body().data();
  for (std::size_t i = 0; i < m.segment_count(); ++i) {
    const std::uint32_t tag = m.tag(i);
    std::int32_t set_id = 0;
    for (auto& s : seen_)
      if (s.first == tag) set_id = ++s.second;
    if (set_id == 0) {
      seen_.emplace_back(tag, 1);
      set_id = 1;
    }
    const std::string_view name = m.segment_name(i);
    m.for_each_field(i, [&](std::size_t n, std::string_view f) {
      if (f.empty()) return;
      const ExtraCtx x{sb.extras_col, name, set_id, static_cast<std::int32_t>(n)};
      const PlanRef p = plan(m, i, static_cast<unsigned>(n));
      if (p.n) {
        for (std::size_t k = 0; k < sb.items.size(); ++k) {
          const StoreBinding::Item& it = sb.items[k];
          if (done_[k] || it.tag != tag || it.field != n) continue;
          done_[k] = 1;
          r.typed += put(p, f, m, b, it.col, it.ncols, record, static_cast<std::uint32_t>(f.data() - base), rep, &x);
          return;
        }
      }
      b.list_push_extra(sb.extras_col, name, set_id, x.field, 0, 0, 0, f);   // unbound, no plan, or the binding is used
      ++pushed_;
      ++rep.undecoded;
    });
  }
  for (std::size_t k = 0; k < sb.items.size(); ++k) {
    if (done_[k]) continue;
    for (std::size_t c = sb.items[k].col; c < sb.items[k].col + sb.items[k].ncols; ++c) {
      if (b.column(c).desc.type == HL7C_T_LIST) b.end_list(c);
      else b.append_null(c);
    }
  }
  b.end_list(sb.extras_col);
  r.extras = pushed_ - before;
  return r;
}

}  // namespace hl7core
