// ParsePlanExtractor store program: store_message / store_rows / store_segment / store_program, the lean path, binding preparation and row programs. The rest of the old extract.cpp is in extract_{put,decode,prepare}.cpp (ISS-290).
#include "extract_internal.hpp"

namespace hl7core {

// frugal: ISS-274  run item k's cells after its row `at` (the scope's run row) was written: n more rows of its scope, copies
void ParsePlanExtractor::run_repeat(const StoreBinding::Item& it, std::size_t k, std::size_t n) {
  if (n == 0) return;
  const std::size_t at = scope_k_[esc_[k]];
  RunCol* r = &rc_[irun_[k] - 1];
  for (std::size_t j = 0; j < it.ncols; ++j) r[j].copy_fixed(r[j], at, at + 1, n);
}

// frugal: ISS-274  run item k with no value in n rows of its scope: null (already: nothing to write), or its empty_from item's cells
void ParsePlanExtractor::run_none(const StoreBinding& sb, std::size_t k, std::size_t n) {
  const StoreBinding::Item& it = sb.items[k];
  if (!it.empty_from) return;
  const std::size_t s = it.empty_from - 1u, at = scope_k_[esc_[k]];
  assert(irun_[s]);
  RunCol* d = &rc_[irun_[k] - 1];
  const RunCol* r = &rc_[irun_[s] - 1];
  for (std::size_t j = 0; j < it.ncols; ++j) d[j].copy_fixed(r[j], at, at, n);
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
ParsePlanExtractor::StoreResult ParsePlanExtractor::store_message(const Message& m, RecordBatch& b, const StoreBinding& sb, BatchReport& rep,
                                                        std::size_t record, const RowMeta& meta) {
  b.trim_runs();   // frugal: ISS-273  a batch store_rows left runs open on: exact buffers for the appenders below
  // frugal: ISS-357  (ISS-441: store_unbound counts the unbound fields: the general path)
  if (sb.extras_col == StoreBinding::kNoExtras && !sb.store_unbound && lean(sb)) return store_lean(m, b, sb, rep, record, meta, nullptr);
  // frugal: ISS-277  store_rows with no row list, every item message scope; the row stays open (the caller's end_row() closes it)
  return store_rows_impl(m, b, sb, 0, {}, rep, record, {}, meta, true);
}

// frugal: ISS-357
ParsePlanExtractor::StoreResult ParsePlanExtractor::store_message(const Message& m, RecordBatch& b, const StoreBinding& sb, BatchReport& rep,
                                                        std::size_t record, const RowMeta& meta, std::span<const std::string_view> fields) {
  b.trim_runs();
  if (sb.extras_col != StoreBinding::kNoExtras || !lean(sb) || fields.size() != lean_.size())
    throw std::invalid_argument("store_message: fields need a binding of text items and row metadata, one field per text item");
  return store_lean(m, b, sb, rep, record, meta, fields.data());
}

// frugal: ISS-357
bool ParsePlanExtractor::lean(const StoreBinding& sb) {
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
ParsePlanExtractor::StoreResult ParsePlanExtractor::store_lean(const Message& m, RecordBatch& b, const StoreBinding& sb, BatchReport& rep,
                                                     std::size_t record, const RowMeta& meta, const std::string_view* given) {
  record_ = record;
  StoreResult r;
  OpenRowsGuard guard{b};   // frugal: ISS-414  a throw mid-row (a column write, bad_alloc) cuts every column back to rows()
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
      if (!given[j].empty() && cell(lean_[j], given[j])) {
        ++r.typed;
        continue;
      }
      // frugal: ISS-564  a lean item is one column: null_item's rule for one row inline (a nullable non-list column: one null)
      const StoreBinding::Item& it = sb.items[lean_[j].k];
      if (const ColumnDesc& d = b.column(it.col).desc; d.nullable && d.type != HL7C_T_LIST) b.append_null(it.col);
      else null_item(b, it, 1);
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
  guard.done = true;
  return r;
}

namespace {
// frugal: ISS-310, ISS-283, ISS-405  every column covered by exactly one item or the extras column (if any); row metadata int64 for record_offset, else int32
// seen: scratch, resized to the column count and cleared here
ParsePlanExtractor::StoreStatus check_binding(const ParsePlanExtractor::StoreBinding& sb, const RecordBatch& b, std::size_t len,
                                         std::vector<unsigned char>& seen) {
  using SB = ParsePlanExtractor::StoreBinding;
  using SE = ParsePlanExtractor::StoreError;
  const std::size_t n = b.column_count();
  seen.assign(n, 0);
  auto mark = [&](std::size_t c) { if (c >= n || seen[c]) return false; seen[c] = 1; return true; };
  // kNoExtras: no extras column (every column covered by an item; undecoded parts counted, not stored)
  if (sb.extras_col != SB::kNoExtras && (!mark(sb.extras_col) || b.column(sb.extras_col).desc.type != HL7C_T_EXTRAS))
    return {SE::binding, static_cast<std::int64_t>(sb.extras_col)};
  bool has_length = false;
  for (const auto& it : sb.items) {
    // frugal: ISS-462  an item covers at least one column, all in range (no ncols 0, no col + ncols wrap)
    if (it.ncols == 0 || it.col >= n) return {SE::binding, static_cast<std::int64_t>(it.col)};
    const std::size_t end = it.ncols > n - it.col ? n + 1 : it.col + it.ncols;
    for (std::size_t c = it.col; c < end; ++c)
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
void resolve_text_items(ParsePlanExtractor::StoreBinding& sb, const RecordBatch& b) {
  using SB = ParsePlanExtractor::StoreBinding;
  for (auto& it : sb.items) {
    if (it.kind != SB::plan && it.kind != SB::text) continue;
    const auto& d = b.column(it.col).desc;
    it.kind = it.ncols == 1 && d.type == HL7C_T_STRING && d.nullable ? SB::text : SB::plan;
  }
}
}  // namespace

// frugal: ISS-310
ParsePlanExtractor::StoreStatus ParsePlanExtractor::store_record(std::string_view text, Message& m, RecordBatch& b, StoreBinding& sb, std::uint32_t row_tag,
                                                       BatchReport& rep, StoreCounts& counts, const RowMeta& meta) {
  // frugal: ISS-555  (ISS-416) another batch than the previous call's: the items are re-resolved for it, so a new binding version
  if (sb.version != 0 && sb.batch_id != sb.last_batch_id) ++sb.version, sb.last_batch_id = sb.batch_id;
  // frugal: ISS-416  same binding object, version and batch as the last successful call: nothing to check (a text above INT32_MAX takes the
  // full check: its length range depends on the message)
  const bool keyed = sb.version != 0 && sb.batch_id != 0;
  const bool same = keyed && &sb == chk_sb_ && sb.version == chk_ver_ && sb.batch_id == chk_batch_ &&
                    text.size() <= static_cast<std::size_t>(std::numeric_limits<std::int32_t>::max());
  if (!same) {
    chk_sb_ = nullptr;   // every failure path leaves the cache clear
    if (const StoreStatus s = check_binding(sb, b, text.size(), bind_seen_); s.error != StoreError::none) return s;
    resolve_text_items(sb, b);
    if (keyed) chk_sb_ = &sb, chk_ver_ = sb.version, chk_batch_ = sb.batch_id;
  }
  const Status ps = hl7core::parse(text, m);
  if (!ps.ok()) return chk_sb_ = nullptr, StoreStatus{StoreError::parse, static_cast<std::int64_t>(ps.pos)};
  begin(m);
  RowMeta rm = meta;
  rm.length = static_cast<std::int32_t>(text.size() > static_cast<std::size_t>(std::numeric_limits<std::int32_t>::max()) ? 0 : text.size());   // unbound above INT32_MAX
  const std::int64_t row0 = b.rows();
  StoreResult r;
  // frugal: ISS-465  the record's counts reach rep only when its store returns: a throw restores rep as it was
  const BatchReport saved = rep;
  try {
    if (row_tag != kNoRowTag) {
      r = store_rows(m, b, sb, row_tag, rep, static_cast<std::size_t>(row0), {}, rm);
    } else {
      r = store_message(m, b, sb, rep, static_cast<std::size_t>(row0), rm);
      b.end_row();
    }
  } catch (...) {
    rep = saved;
    throw;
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
bool ParsePlanExtractor::store_special(const Message& m, const StoreBinding::Item& it, std::string_view f, RecordBatch& b, const ExtraCtx& x, bool extras,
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
  CodeTableView tv[2];
  for (unsigned c = 0; c < 2; ++c) {
    tv[c] = code_table_for_component(ver_, segment_tag("MSH"), 9, c + 1);   // frugal: ISS-410  MSH-9.1 -> 0076, MSH-9.2 -> 0003
    // an index column too narrow for this table: leave the field to extras (nothing stored typed)
    if (!tv[c].empty() && b.column(it.col + 2 * c).desc.type == HL7C_T_UINT8 && code_width(tv[c]) != 1) return false;
  }
  for (unsigned c = 0; c < 2; ++c) {
    const std::size_t at = it.col + 2 * c;
    if (part[c].empty()) {
      b.append_null(at), b.append_null(at + 1);
    } else {
      const std::size_t ix = tv[c].empty() ? kCodeUnknown : code_engine(tv[c]).index(part[c]);
      if (ix == kCodeUnknown && !trusted_text_ && !valid_utf8(part[c])) [[unlikely]] {   // frugal: ISS-464  counted, the cell null
        bad_utf8_run(m, part[c], rep, record_);
        b.append_null(at), b.append_null(at + 1);
        continue;
      }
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

// frugal: ISS-229
// Text item (cost 1): the field text goes straight into its nullable string column, no plan lookup. false = the column has another shape
// and the caller stores the field whole in extras. Text the item does not store (other repetitions, other components) goes to extras.
bool ParsePlanExtractor::store_text(const Message& m, const StoreBinding::Item& it, std::string_view f, RecordBatch& b, const ExtraCtx& x, bool extras,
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

void ParsePlanExtractor::set_ids(const Message& m) {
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

// frugal: ISS-438
// Segment i of a tag with no items, in a store with extras whose unbound fields are kept, outside a buffered row: every non-empty field
// whole straight into the extras writer (as store_segment's field loop pushes them), name, set id and column hoisted, counted once. The
// writer opens here as push_extra would open it (kXOpenAt entries of this call). false = nothing done: a name that needs escaping, or
// the writer not open for b (store_segment does it). Out of line, called before store_segment: store_segment's code stays as it was.
[[gnu::noinline]] bool ParsePlanExtractor::unbound_segment(const Message& m, std::size_t i, RecordBatch& b, const StoreBinding& sb,
                                                          BatchReport& rep) {
  const std::string_view name = m.segment_name(i);
  if (!trusted_text_ && !valid_utf8(name)) return false;   // store_segment escapes it
  if (!xw_.col && xw_on_ && xw_seen_ + m.fields(i).t + 1 >= kXOpenAt) xw_ = b.extras_open(sb.extras_col), xw_b_ = &b;
  if (!xw_.col || xw_b_ != &b || xw_.index != sb.extras_col) return false;
  const std::int32_t set_id = sets_[i];
  ExtrasRun w = xw_;   // a local copy: its fields stay in registers across the byte copies
  const std::size_t n0 = w.n;
  m.for_each_field(i, [&](std::size_t n, std::string_view f) {
    if (!f.empty()) w.push(name, set_id, static_cast<std::int32_t>(n), -1, -1, -1, f);
  });
  xw_ = w;
  pushed_ += w.n - n0;
  rep.undecoded += w.n - n0;
  return true;
}

// frugal: ISS-481
// unbound_segment for a child of a buffered row (ISS-442): the same entries straight into the row buffer (xbuf_), as store_segment's
// whole() buffers them, without store_segment's field scan. false = nothing done (a name that needs escaping). A function of its own:
// unbound_segment's and store_segment's code (the inlined ExtrasRun::push) stay as they were.
[[gnu::noinline]] bool ParsePlanExtractor::unbound_buffered(const Message& m, std::size_t i, const StoreBinding& sb, BatchReport& rep) {
  const std::string_view name = m.segment_name(i);
  if (!trusted_text_ && !valid_utf8(name)) return false;   // store_segment escapes it
  const std::int32_t set_id = sets_[i];
  const std::size_t n0 = xbuf_.size();
  m.for_each_field(i, [&](std::size_t n, std::string_view f) {
    if (!f.empty()) xbuf_.push_back({name, f, sb.extras_col, set_id, static_cast<std::int32_t>(n), -1, -1, -1, true});
  });
  pushed_ += xbuf_.size() - n0;
  rep.undecoded += xbuf_.size() - n0;
  return true;
}

// frugal: ISS-231
// Only items whose effective scope bit is set in `mask` may take a field (ISS-230; esc_ holds each item's scope). With !extras a field
// that no eligible binding takes is skipped (its text is stored elsewhere) and put() runs without ExtraCtx.
std::size_t ParsePlanExtractor::store_segment(const Message& m, std::size_t i, RecordBatch& b, const StoreBinding& sb, BatchReport& rep,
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
      std::size_t len = 1;   // frugal: ISS-469  up to 4 bytes: a valid 4-byte sequence is kept
      while (len <= 4 && k + len <= name.size() && !valid_utf8(name.substr(k, len))) ++len;
      if (len <= 4 && k + len <= name.size()) {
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
  if (!ti && !all) {   // frugal: ISS-231  nothing bound in this segment and nothing to keep
    if (count_whole_) count_unbound(m, i, nullptr, rep);   // frugal: ISS-441
    return 0;
  }
  const Message::FieldCursor fc = m.fields(i);   // frugal: ISS-234  the segment's facts once, for every field lookup below
  const auto whole = [&](std::size_t n, std::string_view f) {   // the field whole in extras
    push_extra(b, sb.extras_col, name, set_id, static_cast<std::int32_t>(n), -1, -1, -1, f, true);   // frugal: ISS-236  name checked above
    ++pushed_;
    ++rep.undecoded;
  };
  constexpr std::size_t kNone = static_cast<std::size_t>(-1);
  // One bound field: kind and text items take it whole (binding order); plan items and raw text siblings decide after the scan.
  // frugal: ISS-569  the field's items are titems_[j, je) (its op's range; a wide tag's from the `cur` walk) and `op` its field op
  // (null: a wide tag, no program), whose cached plan the lookup below reads. Fields come in ascending order.
  // frugal: ISS-569  built once per segment, the field number set per call. frugal: ISS-236  with extras the name is valid UTF-8
  ExtraCtx x{sb.extras_col, name, set_id, 0, extras};
  const auto one = [&](std::size_t n, std::string_view f, std::uint32_t j, const std::uint32_t je, FieldOp* const op) {
    x.field = static_cast<std::int32_t>(n);
    sib_.clear();
    std::size_t raw = kNone;
    unsigned sc = 255;   // the scope of the first plan / raw candidate: siblings share it
    bool took = false;   // frugal: ISS-234  a text item stored the field: every other text item of it stores its own part too
    for (; j < je; ++j) {
      const TItem& t = titems_[j];   // frugal: ISS-569  its class and scope fixed at prepare
      const std::size_t k = t.k;
      if (done_[k] || !((mask >> t.esc) & 1)) continue;
      if (t.cls <= tc_raw) {
        if (sc == 255) sc = t.esc;
        if (t.esc != sc) continue;
        if (t.cls == tc_plan) sib_.push_back(k);
        else if (raw == kNone) raw = k;
        continue;
      }
      // ISS-229 text items (stored without a plan); ISS-099 dictionary and partition-key items (their field is fixed by the kind)
      const StoreBinding::Item& it = sb.items[k];
      const bool text = t.cls == tc_text;
      const std::size_t tn = text ? scope_n_[t.esc] : 1;   // frugal: ISS-236
      if (text ? store_text(m, it, f, b, x, extras && !took, rep, tn) : store_special(m, it, f, b, x, extras, rep)) {
        done_[k] = tn == 1 ? 1 : 2;
        ++typed;
        if (!text) return;
        took = true;   // frugal: ISS-234  e.g. OBR-4 whole and OBR-4.1 (the first one's extras only: no part is pushed twice)
      }
    }
    if (took) return;   // plan and raw items of a field a text item took stay null, as before
    if (sib_.empty() && raw == kNone) {   // unbound, or every binding is used
      if (all) whole(n, f);
      else if (count_whole_) ++rep.undecoded;   // frugal: ISS-441  kNoExtras: counted, not stored
      return;
    }
    // frugal: ISS-569  without site rules and outside OBX-5 the plan depends only on (router version, tag, field): the field op's cache
    // (plan_cell's: plan and code table, valid while op.gen == gen_). An op_sib op's plan is sib_cell's (it may be a rule's): not read.
    const FieldOp* po = nullptr;
    if (op && op->kind != op_sib && !rules_ && !(tag == kObxTag && n == 5)) {
      // frugal: ISS-569  the fill out of line and cold (once per op and router version): one() keeps plan_at inlined (inline, GCC
      // left plan_at out of line: hl7-2-large store 2x the L1 I-cache misses of 6f8947a)
      if (op->gen != gen_) [&]() __attribute__((noinline, cold)) {
          op->plan = other(tag, op->field);
          op->codes = {};
          for (unsigned e = 0; e < op->plan.n && op->codes.empty(); ++e)
            if (op->plan.e[e].target == t_code || op->plan.e[e].target == t_tri) op->codes = code_table_for_field(ver_, tag, op->field);
          op->gen = gen_, op->fkey = 0;   // put_fast's shape (ff) not computed here: plan_cell recomputes it
        }();
      po = op;
    }
    const ParsePlanRef p = po ? po->plan : plan_at(m, i, tag, fc, static_cast<unsigned>(n));   // frugal: ISS-258
    const auto decode = [&](const StoreBinding::Item& it, std::string_view t, const ExtraCtx* xp) {
      ++decodes_;
      const CodeTableView* cp = po && !po->codes.empty() ? &po->codes : nullptr;
      CodeTableView tv;
      if (!po) {
        for (unsigned e = 0; e < p.n && tv.empty(); ++e)
          if (p.e[e].target == t_code || p.e[e].target == t_tri) tv = code_table_for_field(ver_, tag, static_cast<unsigned>(n));
        if (!tv.empty()) cp = &tv;
      }
      return put(p, t, m, b, it.col, it.ncols, record, static_cast<std::uint32_t>(t.data() - base), rep, xp, cp);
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
        else if (count_whole_) ++rep.undecoded;   // frugal: ISS-441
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
    } else if (raw == kNone && count_whole_) {   // frugal: ISS-441
      ++rep.undecoded;
    }
    for (const std::size_t k : sib_)
      if (k != pick) null_item(b, sb.items[k], 1);
    if (raw != kNone) {
      if (exact) null_item(b, sb.items[raw], 1);
      else if (store_text(m, sb.items[raw], f, b, x, false, rep)) ++typed;
      else done_[raw] = 0;   // not a nullable string column: null at the end, as an unfilled item
    }
  };
  // frugal: ISS-441  while counting (count_whole_) the item scan below, whose one() counts the fields no eligible item takes
  if (!extras && !count_whole_ && ti->op_count != kNoProg) {   // frugal: ISS-234  a kNoExtras binding: the tag's field program
    // the program up to each op_general field, that field through the scan below, then on: the fields stay in ascending order
    for (std::uint32_t q = 0; (q = store_program(m, i, fc, b, sb, rep, record, mask, *ti, q, typed)) < ti->op_count; ++q) {
      FieldOp& op = fops_[ti->op_first + q];
      const std::string_view f = fc.field(op.field);
      if (!f.empty()) one(op.field, f, op.first, op.first + op.count, &op);
    }
  } else if (ti && ti->wide) {
    // frugal: ISS-569  a wide tag (no ops): every field through the scan, its items by the `cur` walk (fields ascending, the tag's
    // items sorted by field: `cur` only moves forward). Out of line: the walk's loops (vectorized, about 2 KB) stay out of this
    // function's hot code (hl7-2-large store: L1 I-cache misses 5.3k -> 4.6k per message)
    const auto wide = [&]() __attribute__((noinline)) {
      std::uint32_t cur = ti->first;
      const std::uint32_t te = ti->first + ti->count;
      m.for_each_field(i, [&](std::size_t n, std::string_view f) {
        if (f.empty()) return;
        while (cur < te && titems_[cur].field < n) ++cur;
        std::uint32_t e = cur;
        while (e < te && titems_[e].field == n) ++e;
        one(n, f, cur, e, nullptr);
      });
    };
    wide();
  } else if (all) {
    // frugal: ISS-569  a bound field: its op, by the op cursor (ops ascending, one per bound field)
    FieldOp* op = ti ? fops_.data() + ti->op_first : nullptr;
    m.for_each_field(i, [&](std::size_t n, std::string_view f) {
      if (f.empty()) return;
      if (ti && n < 64 && ((ti->bits >> n) & 1)) {
        while (op->field < n) ++op;
        one(n, f, op->first, op->first + op->count, op);
      } else if (xw_.col && !xbuffer_ && xw_b_ == &b && xw_.index == sb.extras_col) {   // frugal: ISS-438  an unbound field: the writer
        xw_.push(name, set_id, static_cast<std::int32_t>(n), -1, -1, -1, f);
        ++pushed_;
        ++rep.undecoded;
      } else {
        whole(n, f);   // an unbound field
      }
    });
  } else {   // only the bound fields, in field order (an unbound one would be skipped anyway): frugal: ISS-569  the tag's ops
    for (FieldOp *op = fops_.data() + ti->op_first, *const oe = op + ti->op_count; op < oe; ++op) {
      const std::string_view f = fc.field(op->field);
      if (!f.empty()) one(op->field, f, op->first, op->first + op->count, op);
    }
  }
  if (count_whole_ && !ti->wide) count_unbound(m, i, ti, rep);   // frugal: ISS-441  the fields no item binds (wide: one() counted them)
  return typed;
}

// frugal: ISS-441
// kNoExtras with store_unbound: each non-empty field of segment i that no item of ti binds (ti null: every one) counts in undecoded, as an
// extras column would have taken it whole.
[[gnu::noinline]] void ParsePlanExtractor::count_unbound(const Message& m, std::size_t i, const TagIdx* ti, BatchReport& rep) {
  if (ti && ti->wide) return;   // every field went through the item scan
  const std::uint64_t bits = ti ? ti->bits : 0;
  m.for_each_field(i, [&](std::size_t n, std::string_view f) {
    if (!f.empty() && !(n < 64 && ((bits >> n) & 1))) ++rep.undecoded;
  });
}

// frugal: ISS-304
// One op_sib field (its plan item kp and raw sibling kr, done_ already set by the caller): the scan's sibling-group rule with the fit of
// the plan cached in the op. kRow: the row program (both are run items; no done_ write).
template <bool kRow>
[[gnu::always_inline]] inline std::size_t ParsePlanExtractor::sib_cell(const Message& m, std::size_t i, const Message::FieldCursor& fc, RecordBatch& b,
                                                                  const StoreBinding& sb, BatchReport& rep, std::size_t record, FieldOp& op,
                                                                  std::string_view f, std::uint32_t tag) {
  const Separators& seps = m.separators();
  const TItem& ip = titems_[op.first + op.sib_plan];   // frugal: ISS-281
  const TItem& ir = titems_[op.first + 1u - op.sib_plan];
  const std::uint32_t kp = ip.k, kr = ir.k;
  std::size_t typed = 0;
  if (const std::uint32_t r = irun_[kp]) prc_ = &rc_[r - 1], prc_col_ = ip.col, prc_k_ = scope_k_[ip.esc];   // frugal: ISS-274
  const ParsePlanRef& p = plan_at(m, i, tag, fc, op.field);   // frugal: ISS-258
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
[[gnu::always_inline]] inline std::size_t ParsePlanExtractor::plan_cell(const Message& m, std::size_t i, const Message::FieldCursor& fc, RecordBatch& b,
                                                                   BatchReport& rep, std::size_t record, FieldOp& op, std::string_view f,
                                                                   std::uint32_t tag) {
  const Separators& seps = m.separators();
  const TItem& it = titems_[op.first];   // frugal: ISS-281
  const ParsePlanRef* p;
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
std::size_t ParsePlanExtractor::row_program(const Message& m, std::size_t i, RecordBatch& b, const StoreBinding& sb, BatchReport& rep,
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
std::uint32_t ParsePlanExtractor::store_program(const Message& m, std::size_t i, const Message::FieldCursor& fc, RecordBatch& b,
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

// frugal: REQ-055
// frugal: REQ-066
// frugal: ISS-230
// n nulls in every column of the item (an empty list per row for a list column)
void ParsePlanExtractor::null_item(RecordBatch& b, const StoreBinding::Item& it, std::size_t n) {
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
void ParsePlanExtractor::none_item(RecordBatch& b, const StoreBinding& sb, const StoreBinding::Item& it, std::size_t n) {
  if (const std::size_t k = static_cast<std::size_t>(&it - sb.items.data()); irun_[k]) return run_none(sb, k, n);   // frugal: ISS-274
  if (it.kind != StoreBinding::plan || !it.empty_from) return null_item(b, it, n);
  const StoreBinding::Item& src = sb.items[it.empty_from - 1u];
  for (std::size_t j = 0; j < it.ncols; ++j) b.append_copy_last(it.col + j, src.col + j, n);
}

// frugal: ISS-230
// n more copies of the one value just stored in every column of the item
void ParsePlanExtractor::repeat_item(RecordBatch& b, const StoreBinding::Item& it, std::size_t n) {
  if (n == 0) return;
  for (std::size_t c = it.col; c < it.col + it.ncols; ++c) b.append_last_repeat(c, n);
}

// frugal: REQ-055
// frugal: REQ-066
ParsePlanExtractor::StoreResult ParsePlanExtractor::store_rows(const Message& m, RecordBatch& b, const StoreBinding& sb, std::uint32_t row_tag,
                                                     BatchReport& rep, std::size_t record, const ScopeFill& sfill, const RowMeta& meta) {
  rowlist_.clear();
  // frugal: ISS-440  each row's parent: the nearest preceding segment of the parent tag (kNoSegment before the first one); only for a
  // binding with a parent item (else no row has a parent: the same rows and cost as before)
  std::uint32_t ptag = parent_segment_tag(row_tag);
  // frugal: ISS-442  each row's children (child_segment_tag): with an extras column (their extras move to the row) or a default-scope
  // item of the child tag (it is row scope); else none (the same rows and cost as before)
  std::uint32_t ctag = child_segment_tag(row_tag);
  if (ptag || ctag) {
    // a versioned binding seen last at this address and version keeps its answer (the StoreBinding::version promise)
    if (sb.version == 0 || &sb != par_sb_ || sb.version != par_ver_ || row_tag != par_tag_) {
      bool any = false, child = false, cpar = false;
      for (const StoreBinding::Item& it : sb.items) {
        const bool tagged = it.kind == StoreBinding::plan || it.kind == StoreBinding::text;
        any |= it.scope == StoreBinding::parent || (ptag && tagged && it.tag == ptag);
        child |= ctag && tagged && it.tag == ctag && it.scope == StoreBinding::row;
        cpar |= ctag && tagged && it.tag == ctag && it.scope == StoreBinding::parent;   // frugal: ISS-459
      }
      par_sb_ = &sb, par_ver_ = sb.version, par_tag_ = row_tag, par_any_ = any, chi_any_ = child, chi_par_ = cpar;
    }
    const bool ex = sb.extras_col != StoreBinding::kNoExtras;
    if (!chi_any_ && !chi_par_ && !ex) ctag = 0;
    if (!par_any_ && !(ctag && ex)) ptag = 0;
  }
  // frugal: ISS-459  with only an extras column wanting them, the rows get parents only in a message with a child segment right
  // after a parent segment (else the same rows and cost as before)
  std::uint32_t xtag = 0;
  if (ptag && !par_any_) xtag = ptag, ptag = 0;
  std::size_t par = kNoSegment;
  bool kids = false;
  for (std::size_t i = 0; i < m.segment_count(); ++i) {
    const std::uint32_t t = m.tag(i);
    if (t == row_tag) rowlist_.push_back({i, par});
    else if (ptag && t == ptag) par = i;
    else if (xtag && t == ctag && i && m.tag(i - 1) == xtag) kids = true;
  }
  if (kids) {
    ptag = xtag;
    par = kNoSegment;
    rowlist_.clear();
    for (std::size_t i = 0; i < m.segment_count(); ++i) {
      const std::uint32_t t = m.tag(i);
      if (t == row_tag) rowlist_.push_back({i, par});
      else if (t == ptag) par = i;
    }
  }
  // frugal: ISS-459  a parent-scope child item alone gives the parents children, not the rows
  return store_rows_impl(m, b, sb, row_tag, rowlist_, rep, record, sfill, meta, false, ptag, ctag,
                         chi_any_ || sb.extras_col != StoreBinding::kNoExtras);
}

// frugal: ISS-230
ParsePlanExtractor::StoreResult ParsePlanExtractor::store_rows(const Message& m, RecordBatch& b, const StoreBinding& sb, std::span<const RowRef> rows,
                                                     BatchReport& rep, std::size_t record, const ScopeFill& sfill, const RowMeta& meta) {
  const std::uint32_t row_tag = rows.empty() || rows.front().seg >= m.segment_count() ? 0 : m.tag(rows.front().seg);
  return store_rows_impl(m, b, sb, row_tag, rows, rep, record, sfill, meta);
}

// frugal: ISS-231
// true = esc_, by_scope_, the field index and the field program are those of this binding (every member of every item: index_items and
// build_program also read first_rep, comp, when, empty_from, col and ncols; frugal: ISS-234), mode and row tag; otherwise remembers them
// as the new key and returns false (the caller rebuilds). A binding changed in place misses the key.
// frugal: ISS-234  a versioned binding (StoreBinding::version) seen last at this address and version is not compared (debug: asserted).
bool ParsePlanExtractor::prepared(const StoreBinding& sb, std::uint8_t mode, std::uint32_t row_tag) {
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

// frugal: ISS-273  every run column opened on b (a trim first when runs are open on it: ours or another writer's)
// frugal: ISS-300  for `rows` rows (this call's): nothing past them is zeroed or walked, however large the reused buffers
void ParsePlanExtractor::open_runs(RecordBatch& b, std::size_t rows) {
  // frugal: ISS-468  the runs left open on the previous batch are parked; b's own parked runs, still as we left them, are kept
  bool keep = false;
  for (ParkedRuns& p : parked_)
    if (p.b == &b) {
      keep = b.run_token() == run_token() && b.epoch() == p.epoch && static_cast<std::size_t>(b.rows()) == p.rows && p.shape == run_shape_;
      p = {};
    }
  // frugal: ISS-468  run_b_ and p.b may point at a freed batch, or at a new one at the same address: they are compared, never
  // dereferenced. (address, epoch) names one opening of runs (stamp_epoch is process-unique; a new, moved or trimmed batch has epoch
  // 0), so a parked entry is kept only when the live b still carries the epoch we stamped; a stale entry is dropped there.
  if (run_b_ && run_b_ != &b && run_epoch_) {
    std::size_t at = 0;
    for (std::size_t k = 0; k < kParked; ++k)
      if (!parked_[k].b) at = k;
    if (parked_[at].b) {   // full: drop the oldest (entry 0), shift the rest
      std::move(parked_.begin() + 1, parked_.end(), parked_.begin());
      at = kParked - 1;
    }
    parked_[at] = {run_b_, run_epoch_, rows_seen_, run_shape_};
  }
  if (!keep) b.trim_runs();
  run_base_ = b.rows();
  run_cap_ = b.open_runs(rc_, rows);   // frugal: ISS-300  in place, sized to this call's rows (a kept run keeps its larger size)
  b.set_run_token(run_token());
  run_b_ = &b;
  run_epoch_ = b.stamp_epoch();   // frugal: ISS-404  after the trim above
  rows_seen_ = static_cast<std::size_t>(b.rows());
}

// frugal: ISS-300  the first run column stands for all: a reused batch's buffers come from one earlier batch (BatchPool, reserve_like),
// whose run columns all held its rows. Only a cost choice: a column without room still opens correctly (open_run allocates).
bool ParsePlanExtractor::runs_fit(const RecordBatch& b, std::size_t nrows) const {
  return b.run_fits(rc_.front().index, nrows);
}

// frugal: ISS-273  room for `rows` rows from run_base_ in every run column (at least doubling: amortized as push_back growth)
void ParsePlanExtractor::grow_runs(RecordBatch& b, std::size_t rows) {
  // frugal: ISS-468  doubling the column, not only the room since the open: runs reopened at the batch's end (e.g. one extractor
  // alternating between two batches) would otherwise reallocate and copy the whole column every few calls
  rows = std::max(rows, run_base_ + 2 * run_cap_);
  run_cap_ = static_cast<std::size_t>(-1);
  for (RunCol& r : rc_) {
    b.grow_run(r, rows);
    run_cap_ = std::min(run_cap_, r.rows);
  }
}

// frugal: ISS-275
// The row-metadata items for the nrows rows of this call: a run item at the run rows from run_k0_, else appended. Rows of one column
// are written in order, once each.
void ParsePlanExtractor::write_meta(RecordBatch& b, const StoreBinding& sb, std::span<const RowRef> rows, std::size_t nrows, const RowMeta& meta) {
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
// order; the extras of every non-row segment still land in row 0, as before; ISS-442: a row's child segments are stored with the row,
// their extras in its own), the message cells repeated after it. Parent items: reset at
// each parent segment, settled (repeated for the group's rows, or null) right after it. Row items: per row. All columns are written
// column-wise; the rows are closed once at the end, so no column is touched out of its own row order.
ParsePlanExtractor::StoreResult ParsePlanExtractor::store_rows_impl(const Message& m, RecordBatch& b, const StoreBinding& sb, std::uint32_t row_tag,
                                                          std::span<const RowRef> rows, BatchReport& rep, std::size_t record,
                                                          const ScopeFill& sfill, const RowMeta& meta, bool msg,
                                                          std::uint32_t parent_tag, std::uint32_t child_tag, bool row_children) {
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
  if (rows.empty()) {
    std::size_t p = kNoSegment;   // frugal: ISS-440  the one row's parent: the first segment of the parent tag
    for (std::size_t i = 0; parent_tag && i < nseg && p == kNoSegment; ++i)
      if (m.tag(i) == parent_tag) p = i;
    groups_.push_back({p, 0, 1});
    if (p != kNoSegment) role_[p] = 2;
  }
  // frugal: ISS-442  a row's children: the child-tag segments right after it (a row is never a child: rows were marked above)
  for (std::size_t j = 0; child_tag && row_children && j < rows.size(); ++j)
    for (std::size_t s = rows[j].seg + 1; s < nseg && role_[s] == 0 && m.tag(s) == child_tag; ++s) role_[s] = 3;
  // frugal: ISS-459  a parent's children: the child-tag segments right after a parent segment (before its first row)
  const bool kids = child_tag && parent_tag;
  for (std::size_t g = 0; kids && g < groups_.size(); ++g)
    if (groups_[g].seg != kNoSegment)
      for (std::size_t s = groups_[g].seg + 1; s < nseg && role_[s] == 0 && m.tag(s) == child_tag; ++s) role_[s] = 4;

  // frugal: ISS-267  own stream: begin(m) begins the message; a throw from here on (prepare, a fill callback, a column check) rolls
  // the anchor and the sender entry back to the mark (a message the caller had begun already stays begun: begin is idempotent)
  FoldGuard fguard{own_tres_ && tres_ == &*own_tres_ ? tres_ : nullptr, tres_ ? tres_->mark() : TimeResolver::Mark{}};
  begin(m);
  const UndecodedScope uscope(*this, rep);   // frugal: ISS-570  this call's report for an ED / RP OBX-5 lookup (obx5_slow)
  const std::size_t ni = sb.items.size();
  done_.assign(ni, 0);
  // frugal: ISS-231  effective scopes, the per-scope item lists and the field index depend only on the binding and the row tag
  // frugal: ISS-277  mode 1: store_message; 2 store_rows, ISS-440 + 1 with a parent tag, ISS-442 + 2 with a child tag
  if (!prepared(sb, msg ? 1 : 2 + (parent_tag ? 1 : 0) + (child_tag ? 2 : 0), row_tag)) {
    try {
      prepare_rows(sb, row_tag, msg, parent_tag, child_tag);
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
  count_whole_ = !ex && sb.store_unbound;   // frugal: ISS-441
  if (ex) {
    set_ids(m);
  } else {
    text_shapes(b, sb);   // frugal: ISS-234
    // frugal: ISS-273  the runs: (re)opened when the batch, its rows or its token changed since our last call; this call's rows fit.
    // A call into a batch with no rows yet stores in append mode (set_view) unless its run columns already have room for this call's
    // rows (frugal: ISS-300: a reused batch; the runs open sized to this call's rows, so a high-water capacity costs nothing).
    // frugal: ISS-277  store_message has no run items (prepare_rows leaves rc_ empty and run_shape_ 0)
    if (!msg) {
      if (run_shape_ != shape_key_) prepare_runs(b, sb);
      // frugal: ISS-441  counting (count_whole_) takes the append view: the item scan, which counts, has no run cells
      if (!rc_.empty()) set_view((b.rows() != 0 || runs_fit(b, nrows)) && !count_whole_);
      if (runs_view_ && !rc_.empty()) {
        if (&b != run_b_ || b.epoch() != run_epoch_ || static_cast<std::size_t>(b.rows()) != rows_seen_) open_runs(b, nrows);   // frugal: ISS-404
        run_k0_ = static_cast<std::size_t>(b.rows()) - run_base_;
        if (run_k0_ + nrows > run_cap_) grow_runs(b, run_k0_ + nrows);
        scope_k_[StoreBinding::message] = run_k0_;
      }
    }
  }
  // frugal: ISS-461  a call that does not write through the runs (extras, the append view, no run item, store_message) appends: a
  // batch's open runs (another writer's, or ours from a call of another shape) are trimmed first, so no appender meets a run column
  if (b.run_token() && !(!ex && !msg && runs_view_ && !rc_.empty())) [[unlikely]] b.trim_runs();
  // frugal: ISS-234  every segment is visited when its unbound fields go to extras or its name may be escaped (counted); otherwise
  // only the segments whose tag has items of the scopes in hand (store_segment does nothing for the others)
  // frugal: ISS-441  kNoExtras with store_unbound: every segment is visited too, its whole fields counted (count_whole_)
  const bool visit_all = ex ? sb.store_unbound || !trusted_text_ : count_whole_;
  const bool rp = !ex && !msg && runs_view_ && !rp_.empty();   // frugal: ISS-304  the row program (runs view only)
  rp_used_ = rp;

  // frugal: ISS-234  C per-call state, reset however the call ends
  struct Reset {
    ParsePlanExtractor& e;
    ~Reset() {
      e.xbuffer_ = false;
      e.xbuf_.clear();
      e.xrow_.clear();
      e.xnames_.clear();
      e.scope_n_[0] = e.scope_n_[1] = e.scope_n_[2] = e.fill_rows_ = 1;
      e.prc_ = nullptr;   // frugal: ISS-274
      if (e.xw_.col) e.xw_.close();   // frugal: ISS-438  before OpenRowsGuard: exact buffers for its cut-back
      e.xw_on_ = false;
      e.xw_b_ = nullptr;
    }
  } reset{*this};
  xw_on_ = ex, xw_seen_ = 0;   // frugal: ISS-438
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
    // frugal: ISS-459  the extras of a parent's children, buffered from xbuf_[pend] until the parent's first row takes them
    constexpr std::size_t kNoPend = static_cast<std::size_t>(-1);
    std::size_t pend = kNoPend;
    std::size_t cur_par = kNoSegment;   // the parent segment of the group in hand
    if constexpr (EX)
      for (std::size_t i = 0; i < nseg; ++i)
        if (role_[i] == 0 || role_[i] == 2) last_nr = i;   // frugal: ISS-442, ISS-459  a child is stored with its row / parent's row
    const auto replay = [&] {
      xrow_.push_back(pend != kNoPend ? pend : xbuf_.size());
      for (std::size_t q = 0; q < nbuf; ++q) {
        replay_extras(b, xrow_[q], xrow_[q + 1]);   // frugal: ISS-438
        end_extras(b, sb.extras_col);
      }
      if (pend != kNoPend) replay_extras(b, pend, xbuf_.size());   // frugal: ISS-459  into the open row: the parent's first
      pend = kNoPend;
      nbuf = 0;
      xbuf_.clear();
      xrow_.clear();
    };
    const auto row = [&](std::size_t j, std::size_t seg) {
      [[maybe_unused]] bool buf = false;
      if constexpr (EX) {
        buf = seg != kNoSegment && seg < last_nr;
        if (!buf && (nbuf || pend != kNoPend)) replay();
        if (buf) {
          xrow_.push_back(pend != kNoPend ? pend : xbuf_.size());   // frugal: ISS-459  the parent's children's extras first
          pend = kNoPend;
          ++nbuf;
        }
        xbuffer_ = buf;
      }
      if constexpr (!EX) {   // frugal: ISS-304  the row program: no done_ resets, by_scope_ holds the row fills only
        if (rp) {
          // frugal: ISS-442  no children here: they need an extras column or a child-tag row item, which leaves no row program
          assert(seg == kNoSegment || seg + 1 >= nseg || role_[seg + 1] != 3);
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
        // frugal: ISS-466  row and message items: a message-scope item of the row tag takes the first row's field
        if (visit_all || (ti && (ti->scopes & 3u))) r.typed += store_segment(m, seg, b, sb, rep, record, 3u, EX, ti);
        // frugal: ISS-442  the row's children, in message order: their row and message items, their extras in this row's
        for (std::size_t s = seg + 1; s < nseg && role_[s] == 3; ++s) {
          const TagIdx* tc = find_tag(m.tag(s));
          // frugal: ISS-438  nothing bound: straight into the extras writer, as in the segment loop (frugal: ISS-481: or, in a
          // buffered row, the row buffer)
          if constexpr (EX)
            if (!tc && sb.store_unbound && (xbuffer_ ? unbound_buffered(m, s, sb, rep) : unbound_segment(m, s, b, sb, rep))) continue;
          if (visit_all || (tc && (tc->scopes & 3u))) r.typed += store_segment(m, s, b, sb, rep, record, 3u, EX, tc);
        }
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
        if (!buf) end_extras(b, sb.extras_col);   // frugal: ISS-438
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
      if (role_[i] == 3) continue;   // frugal: ISS-442  stored with its row
      const bool par = role_[i] == 2;
      const bool pchild = kids && role_[i] == 4;   // frugal: ISS-459  a parent's child: the parent's scopes, extras to its first row
      // the parent's items settle after its last child (a parent-scope child item fills first)
      const bool pend_settle = (par || pchild) && (!kids || i + 1 >= nseg || role_[i + 1] != 4);
      if (par) {
        cur_par = i;
        for (const std::uint32_t k : by_scope_[StoreBinding::parent]) done_[k] = 0;
        scope_n_[StoreBinding::parent] = groups_[gi].count;   // frugal: ISS-234  this parent's rows
        if constexpr (!EX) {   // frugal: ISS-273
          for (const std::uint32_t k : rscope_[StoreBinding::parent]) done_[k] = 0;
          scope_k_[StoreBinding::parent] = run_k0_ + groups_[gi].first;
        }
      }
      // frugal: ISS-234  only a segment with items of this mask's scopes (B1: a row-tag segment outside the row list with only row
      // items, a segment of a tag with no item, ... is not visited), unless unbound fields or escaped names are kept (visit_all)
      const unsigned mask = par || pchild ? 6u : 2u;
      const TagIdx* ti = find_tag(m.tag(i));
      if constexpr (EX)
        if (pchild) {   // frugal: ISS-459  buffered (xbuf_ from pend) for the parent's first row
          if (pend == kNoPend) pend = xbuf_.size();
          xbuffer_ = true;
        }
      if constexpr (EX)   // frugal: ISS-438  a segment with nothing bound: its fields straight into the extras writer
        if (!ti && sb.store_unbound && !xbuffer_ && unbound_segment(m, i, b, sb, rep)) {
          // frugal: ISS-440  e.g. an OBR with no item, rows of OBX
          if (pend_settle) settle(StoreBinding::parent, cur_par, groups_[gi++].count);
          continue;
        }
      if (visit_all || (ti && (ti->scopes & mask))) r.typed += store_segment(m, i, b, sb, rep, record, mask, EX, ti);
      if constexpr (EX)
        if (pchild) xbuffer_ = false;
      if (pend_settle) settle(StoreBinding::parent, cur_par, groups_[gi++].count);
    }
    if constexpr (EX)
      if (nbuf) replay();   // the last non-row segment came after every row
    settle(StoreBinding::message, kNoSegment, nrows);
    for (; j < nrows; ++j) row(j, rows.empty() ? kNoSegment : rows[j].seg);
  };
  if (ex) run(std::true_type{});
  else run(std::false_type{});
  // frugal: ISS-269  own stream: the message's successful end (a throw above rolled back: nothing counted)
  // frugal: ISS-465  before the rows close: a throw here (the debug sink) still cuts this call's rows back
  if (fguard.r) {
    tres_->take_counts(rep.time, record);
    counted_ = true, counted_epoch_ = tres_->mark().epoch;
  }
  if (!msg) {   // frugal: ISS-277  store_message leaves its row open: the caller's end_row() closes it
    if (runs_view_)
      for (RunCol& c : rc_) RecordBatch::close_rows(c, nrows);   // frugal: ISS-273  empty with extras
    b.end_rows(nrows);
    rows_seen_ = static_cast<std::size_t>(b.rows());
  }
  guard.done = true;
  fguard.done = true;
  r.extras = pushed_ - before;
  return r;
}

}  // namespace hl7core
