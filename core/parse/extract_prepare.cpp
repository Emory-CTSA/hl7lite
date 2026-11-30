// ParsePlanExtractor: binding preparation, once per binding or batch and not per message (index_items, build_program, text_shapes, prepare_rows, prepare_runs, build_row_program). Split from extract.cpp (ISS-290).
#include "extract_internal.hpp"

namespace hl7core {

// frugal: ISS-231
void ParsePlanExtractor::index_items(const StoreBinding& sb) {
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
    const std::uint8_t cls = it.kind == StoreBinding::plan ? tc_plan
                             : it.kind != StoreBinding::text ? tc_special
                             : it.when == StoreBinding::inexact ? tc_raw
                                                                 : tc_text;   // frugal: ISS-569
    const TItem r{static_cast<std::uint32_t>(k), ifield_[k], static_cast<std::uint32_t>(it.col), static_cast<std::uint32_t>(it.ncols),
                  it.comp, it.first_rep || it.comp, esc_[k], 0, cls};   // frugal: ISS-281
    for (TagIdx& e : tidx_)
      if (e.tag == tag_of[k]) {
        std::uint32_t j = e.first + e.count++;
        for (; j > e.first && titems_[j - 1].field > r.field; --j) titems_[j] = titems_[j - 1];
        titems_[j] = r;
        break;
      }
  }
  fops_.clear();
  // frugal: ISS-569  the field ops of every binding: an extras binding still stores through the item scan (store_segment's program
  // dispatch, prepare_runs and build_row_program are for kNoExtras bindings only); its scan reads the plan cached in the field's op
  build_program(sb);
}

// frugal: ISS-234
// The fields of each tag in ascending order (titems_ is sorted by field), one op per field. A tag with a field >= 64 keeps the scan.
void ParsePlanExtractor::build_program(const StoreBinding& sb) {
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
      op.count = e - j;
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
void ParsePlanExtractor::text_shapes(const RecordBatch& b, const StoreBinding& sb) {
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

// frugal: ISS-230
// frugal: ISS-231
void ParsePlanExtractor::prepare_rows(const StoreBinding& sb, std::uint32_t row_tag, bool msg, std::uint32_t parent_tag,
                                      std::uint32_t child_tag) {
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
    // frugal: ISS-440  ... and a parent item when bound to the row tag's parent tag (store_rows(row_tag))
    // frugal: ISS-442  ... and a row item when bound to its child tag (the row's first child fills it)
    esc_[k] = tag == row_tag || (child_tag && tag == child_tag) ? StoreBinding::row
              : parent_tag && tag == parent_tag                 ? StoreBinding::parent
                                                                 : StoreBinding::message;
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
void ParsePlanExtractor::prepare_runs(const RecordBatch& b, const StoreBinding& sb) {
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
void ParsePlanExtractor::build_row_program(const StoreBinding& sb) {
  rp_.clear();
  const TagIdx* t = find_tag(prep_row_tag_);
  if (!t || t->wide || t->op_count == kNoProg) return;
  // frugal: ISS-466  a message / parent item of the row tag: the row segment is stored by the field program, which fills it
  for (std::uint32_t j = t->first; j < t->first + t->count; ++j)
    if (titems_[j].esc != StoreBinding::row) return;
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

}  // namespace hl7core
