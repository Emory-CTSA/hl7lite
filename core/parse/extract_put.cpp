// ParsePlanExtractor: one field into its cells (put, put_fast, put_fit, put_general), the dt token path they call, the code engine cache and push_extra. Split from extract.cpp (ISS-290); kept in one unit so the compiler inlines the cell writers and dt decode into put_fit / put_general as before.
#include "extract_internal.hpp"

namespace hl7core {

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
std::size_t ParsePlanExtractor::put(ParsePlanRef plan, std::string_view field, const Message& m, RecordBatch& b, std::size_t col, std::size_t ncols,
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
bool ParsePlanExtractor::put_fast(ParsePlanRef plan, std::string_view field, const Message& m, RecordBatch& b, std::size_t col, std::size_t ncols,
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
ParsePlanExtractor::FastFit ParsePlanExtractor::fast_fit(const ParsePlanRef& plan, const RecordBatch& b, std::size_t col, std::size_t ncols) const {
  FastFit ff;
  if (plan.n != 1) return ff;
  const ParsePlanEntry& e = plan.e[0];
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
[[gnu::always_inline]] inline void ParsePlanExtractor::cell_null(RecordBatch& b, std::size_t c) {
  if (!prc_) b.append_null(c);
}

[[gnu::always_inline]] inline void ParsePlanExtractor::cell_f32(RecordBatch& b, std::size_t c, bool have, float v) {
  if (RunCol* r = prc_) {
    if (have) r[c - prc_col_].put(prc_k_, v);
    return;
  }
  if (have) b.append_f32(c, v);
  else b.append_null(c);
}

// a dt value (or null) into its group: all three columns (sub 0), or the members a group_sub binding has (bit j)
[[gnu::always_inline]] inline void ParsePlanExtractor::cell_dt_group(RecordBatch& b, std::size_t at, unsigned sub, bool have, std::int64_t ns,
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

// frugal: ISS-234  put_fast's write: `field` is the entry's whole slice; clean = it has no repetition or component separator (one token)
std::size_t ParsePlanExtractor::put_fit(const FastFit& ff, const ParsePlanEntry& e, std::string_view field, bool clean, const Separators& seps, RecordBatch& b,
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

std::size_t ParsePlanExtractor::put_general(ParsePlanRef plan, std::string_view field, const Message& m, RecordBatch& b, std::size_t col, std::size_t ncols,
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
    const ParsePlanEntry& e = plan.e[k];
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
  const auto push_entry = [&](const ParsePlanEntry& e, std::uint32_t rp, std::string_view t, bool is_bad) {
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
      const ParsePlanEntry& e = plan.e[k];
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
        const ParsePlanEntry& e = plan.e[k];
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
      const ParsePlanEntry& e = plan.e[k];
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
        // frugal: ISS-464  a token outside the table with invalid UTF-8: counted (bad_utf8), the cell null
        if (s.have && s.idx == kCodeUnknown && !trusted_text_ && !valid_utf8(s.raw)) [[unlikely]] {
          bad_utf8_run(m, s.raw, rep, record);
          for (unsigned j = 0; j < 2; ++j) b.append_null(g.at + j);
        } else if (s.have) {
          b.append_code(g.at, s.idx, s.idx == kCodeUnknown ? s.raw : std::string_view{});
        } else {
          for (unsigned j = 0; j < 2; ++j) b.append_null(g.at + j);
        }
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
[[gnu::always_inline]] inline bool ParsePlanExtractor::dt_token(std::string_view tok, bool store, TimeValue& v, BatchReport& rep) {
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
bool ParsePlanExtractor::dt_one(std::string_view text, TimeValue& out, std::uint8_t& digits, ValueCount& c, BatchReport& rep) {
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

bool ParsePlanExtractor::dt_text(std::string_view text, const Separators& s, TimeValue& out, std::uint8_t& digits, ValueCount& c, BatchReport& rep) {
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

const Code16& ParsePlanExtractor::code_engine(const CodeTableView& v) {
  for (const auto& c : codes_)
    if (c->strings == v.strings && c->refs == v.refs && c->count == v.count && c->table == v.table) return c->eng;
  codes_.push_back(std::make_unique<CodeSlot>(CodeSlot{v.strings, v.refs, v.count, v.table, Code16(v)}));
  return codes_.back()->eng;
}

// frugal: ISS-438  through the writer: open it when it is closed (the caller decided: a store call with extras, kXOpenAt entries), then
// the entry (a segment name that fails its UTF-8 check throws as list_push_extra does); another batch or column: the batch's appender
void ParsePlanExtractor::write_extra(RecordBatch& b, std::size_t col, std::string_view seg, std::int32_t set_id, std::int32_t field,
                                     std::int32_t rep0, std::int32_t comp0, std::int32_t sub0, std::string_view raw, bool trusted) {
  if (!xw_.col) xw_ = b.extras_open(col), xw_b_ = &b;
  if (xw_b_ == &b && xw_.index == col) [[likely]] {
    if (!trusted && !valid_utf8(seg)) extras_bad_utf8(col);
    return xw_.push(seg, set_id, field, rep0, comp0, sub0, raw);
  }
  if (trusted) b.list_push_extra_trusted(col, seg, set_id, field, rep0, comp0, sub0, raw);
  else b.list_push_extra(col, seg, set_id, field, rep0, comp0, sub0, raw);
}

// frugal: ISS-234, ISS-438  the row buffer, the batch's appender (outside a store call with extras, or its first kXOpenAt - 1 entries:
// as before), else the writer
void ParsePlanExtractor::push_extra(RecordBatch& b, std::size_t col, std::string_view seg, std::int32_t set_id, std::int32_t field, std::int32_t rep0,
                                    std::int32_t comp0, std::int32_t sub0, std::string_view raw, bool trusted) {
  if (xbuffer_) return xbuf_.push_back({seg, raw, col, set_id, field, rep0, comp0, sub0, trusted});
  if (!xw_.col && (!xw_on_ || ++xw_seen_ < kXOpenAt)) {
    if (trusted) return b.list_push_extra_trusted(col, seg, set_id, field, rep0, comp0, sub0, raw);
    return b.list_push_extra(col, seg, set_id, field, rep0, comp0, sub0, raw);
  }
  write_extra(b, col, seg, set_id, field, rep0, comp0, sub0, raw, trusted);
}

// frugal: ISS-438  buffered entries [lo, hi) into the open row's list (store_rows_impl's replay): the batch's appender while the writer
// stays closed (as before), else write_extra
void ParsePlanExtractor::replay_extras(RecordBatch& b, std::size_t lo, std::size_t hi) {
  if (!xw_.col && !(xw_on_ && xw_seen_ + (hi - lo) >= kXOpenAt)) {
    xw_seen_ += static_cast<std::uint32_t>(hi - lo);
    for (std::size_t e = lo; e < hi; ++e) {
      const XEntry& x = xbuf_[e];
      if (x.trusted) b.list_push_extra_trusted(x.col, x.seg, x.set_id, x.field, x.rep0, x.comp0, x.sub0, x.raw);
      else b.list_push_extra(x.col, x.seg, x.set_id, x.field, x.rep0, x.comp0, x.sub0, x.raw);
    }
    return;
  }
  // frugal: ISS-481  the writer for b (opened as write_extra opens it) written through a local copy, as unbound_segment does: its fields
  // stay in registers across the entries; an entry for another batch or column goes through write_extra
  if (lo == hi) return;
  if (!xw_.col) xw_ = b.extras_open(xbuf_[lo].col), xw_b_ = &b;
  ExtrasRun w = xw_;
  for (std::size_t e = lo; e < hi; ++e) {
    const XEntry& x = xbuf_[e];
    if (xw_b_ != &b || x.col != w.index) [[unlikely]] {
      xw_ = w;
      write_extra(b, x.col, x.seg, x.set_id, x.field, x.rep0, x.comp0, x.sub0, x.raw, x.trusted);
      w = xw_;
      continue;
    }
    if (!x.trusted && !valid_utf8(x.seg)) {
      xw_ = w;
      extras_bad_utf8(x.col);
    }
    w.push(x.seg, x.set_id, x.field, x.rep0, x.comp0, x.sub0, x.raw);
  }
  xw_ = w;
}

}  // namespace hl7core
