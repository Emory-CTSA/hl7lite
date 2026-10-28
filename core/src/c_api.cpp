#include "hl7core/hl7core_c.h"

#include <cstring>
#include <deque>
#include <memory>
#include <new>
#include <stdexcept>
#include <string>
#include <vector>

#include "hl7core/batch.hpp"
#include "hl7core/extract.hpp"
#include "hl7core/fixtures.hpp"
#include "hl7core/legacy_rows.hpp"
#include "hl7core/profile.hpp"

// frugal: DES-013
struct hl7c_batch {
  hl7core::RecordBatch b;
  std::deque<std::string> names;   // column names of a custom batch (ColumnDesc holds pointers)
};

// frugal: REQ-067
struct hl7c_extractor {
  std::shared_ptr<const hl7core::Profile> prof;
  std::unique_ptr<hl7core::TimeParser> tp;
  hl7core::EngineContext ctx;
  std::unique_ptr<hl7core::PlanExtractor> ex;
  hl7core::PlanExtractor::StoreBinding sb;
  bool have_extras = false;
  hl7core::Message msg;
  hl7core::BatchReport rep;
  std::int64_t records = 0, rows = 0, typed = 0, extras = 0;
};

// frugal: REQ-068
struct hl7c_rows {
  hl7core::LegacyRowBuilder rb;
};

namespace {

using hl7core::Column;

hl7c_status ok() { return {HL7C_OK, -1}; }
hl7c_status err(int32_t code, std::int64_t pos) { return {code, pos}; }

hl7c_status create(int32_t kind, hl7c_batch** out, bool fixture, std::uint64_t seed) {
  if (!out) return err(HL7C_E_ARG, 1);
  *out = nullptr;
  if (kind < 0 || kind >= HL7C_KIND_COUNT) return err(HL7C_E_RANGE, kind);
  try {
    *out = new hl7c_batch{fixture ? hl7core::fixture_batch(kind, seed) : hl7core::RecordBatch(kind), {}};
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  return ok();
}

// Resolve (col, child) to a column; child == -1 is the column itself.
hl7c_status resolve(const hl7c_batch* b, int32_t col, int32_t child, const Column*& c) {
  if (!b) return err(HL7C_E_ARG, 0);
  if (col < 0 || static_cast<std::size_t>(col) >= b->b.column_count()) return err(HL7C_E_RANGE, col);
  c = &b->b.column(static_cast<std::size_t>(col));
  if (child != -1) {
    if (child < 0 || static_cast<std::size_t>(child) >= c->children.size()) return err(HL7C_E_RANGE, child);
    c = &c->children[static_cast<std::size_t>(child)];
  }
  return ok();
}

// frugal: REQ-067
hl7c_status make_extractor(const char* json, std::int64_t len, hl7c_extractor** out) {
  if (!out) return err(HL7C_E_ARG, 2);
  *out = nullptr;
  static const char kUtc[] = R"({"profile_format":1,"name":"c","tz":{"zone":"UTC"}})";
  try {
    const std::string_view js = json ? (len < 0 ? std::string_view(json) : std::string_view(json, static_cast<std::size_t>(len)))
                                     : std::string_view(kUtc);
    const hl7core::LoadResult lr = hl7core::load_profile(js);
    if (!lr.ok()) return err(HL7C_E_PROFILE, -1);
    auto e = std::make_unique<hl7c_extractor>();
    e->prof = lr.profile;
    e->tp = std::make_unique<hl7core::TimeParser>(*e->prof);
    e->ctx = hl7core::EngineContext(*e->tp);
    e->ex = std::make_unique<hl7core::PlanExtractor>(e->ctx);
    *out = e.release();
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  return ok();
}

bool pack_tag(const char* s, std::uint32_t& tag) {
  if (!s) return false;
  const std::size_t n = std::strlen(s);
  if (n < 1 || n > 4) return false;
  tag = 0;
  for (std::size_t i = 0; i < n; ++i) tag |= static_cast<std::uint32_t>(static_cast<unsigned char>(s[i])) << (8 * i);
  return true;
}

// Every column covered by exactly one binding or the extras column.
hl7c_status check_bindings(const hl7c_extractor* e, const hl7c_batch* b) {
  const std::size_t n = b->b.column_count();
  if (!e->have_extras) return err(HL7C_E_BINDING, -1);
  std::vector<unsigned char> seen(n, 0);
  auto mark = [&](std::size_t c) { if (c >= n || seen[c]) return false; seen[c] = 1; return true; };
  if (!mark(e->sb.extras_col) || b->b.column(e->sb.extras_col).desc.type != HL7C_T_EXTRAS)
    return err(HL7C_E_BINDING, static_cast<std::int64_t>(e->sb.extras_col));
  for (const auto& it : e->sb.items)
    for (std::size_t c = it.col; c < it.col + it.ncols; ++c)
      if (!mark(c)) return err(HL7C_E_BINDING, static_cast<std::int64_t>(c));
  for (std::size_t c = 0; c < n; ++c)
    if (!seen[c]) return err(HL7C_E_BINDING, static_cast<std::int64_t>(c));
  return ok();
}

hl7c_status store(hl7c_extractor* e, hl7c_batch* b, const char* msg, std::int64_t len, const char* row_segment) {
  if (!e) return err(HL7C_E_ARG, 0);
  if (!b) return err(HL7C_E_ARG, 1);
  if (!msg || len < 0) return err(HL7C_E_ARG, 2);
  std::uint32_t row_tag = 0;
  if (row_segment && !pack_tag(row_segment, row_tag)) return err(HL7C_E_ARG, 4);
  if (auto s = check_bindings(e, b); s.code) return s;
  try {
    const hl7core::Status ps = hl7core::parse(std::string_view(msg, static_cast<std::size_t>(len)), e->msg);
    if (!ps.ok()) return err(HL7C_E_PARSE, ps.pos);
    e->ex->begin(e->msg);
    const std::int64_t row0 = b->b.rows();
    hl7core::PlanExtractor::StoreResult r;
    if (row_segment) {
      r = e->ex->store_rows(e->msg, b->b, e->sb, row_tag, e->rep, static_cast<std::size_t>(row0));
    } else {
      r = e->ex->store_message(e->msg, b->b, e->sb, e->rep, static_cast<std::size_t>(row0));
      b->b.end_row();
    }
    e->records += 1;
    e->rows += b->b.rows() - row0;
    e->typed += static_cast<std::int64_t>(r.typed);
    e->extras += static_cast<std::int64_t>(r.extras);
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  return ok();
}

}  // namespace

extern "C" {

// frugal: REQ-027
int32_t hl7c_abi_version(void) { return HL7C_ABI_VERSION; }

const char* hl7c_schema_json(int64_t* len) {
  if (len) *len = static_cast<int64_t>(sizeof hl7core::schema::schema_json - 1);
  return hl7core::schema::schema_json;
}

int32_t hl7c_kind_count(void) { return HL7C_KIND_COUNT; }

const char* hl7c_kind_name(int32_t kind) {
  return kind < 0 || kind >= HL7C_KIND_COUNT ? nullptr : hl7core::schema::kinds[kind].name;
}

hl7c_status hl7c_batch_create(int32_t kind, hl7c_batch** out) { return create(kind, out, false, 0); }
hl7c_status hl7c_fixture_batch(int32_t kind, uint64_t seed, hl7c_batch** out) { return create(kind, out, true, seed); }
void hl7c_batch_free(hl7c_batch* b) { delete b; }

int64_t hl7c_batch_rows(const hl7c_batch* b) { return b ? b->b.rows() : 0; }
int32_t hl7c_batch_column_count(const hl7c_batch* b) { return b ? static_cast<int32_t>(b->b.column_count()) : 0; }

hl7c_status hl7c_column_info(const hl7c_batch* b, int32_t col, int32_t child, hl7c_column_desc* out) {
  if (!out) return err(HL7C_E_ARG, 3);
  const Column* c;
  if (auto s = resolve(b, col, child, c); s.code) return s;
  out->name = c->desc.name;
  out->type = c->desc.type;
  out->elem_type = c->desc.elem;
  out->nullable = c->desc.nullable;
  out->is_list = c->desc.type == HL7C_T_LIST || c->desc.type == HL7C_T_EXTRAS;
  out->child_count = static_cast<int32_t>(c->children.size());
  out->elem_width = static_cast<int32_t>(hl7core::fixed_width(c->desc.type));
  return ok();
}

hl7c_status hl7c_column_validity(const hl7c_batch* b, int32_t col, hl7c_span* out) {
  if (!out) return err(HL7C_E_ARG, 2);
  const Column* c;
  if (auto s = resolve(b, col, -1, c); s.code) return s;
  const bool has = c->desc.nullable;
  *out = {has ? c->validity.data() : nullptr, has ? static_cast<int64_t>(c->validity.size()) : 0, 1};
  return ok();
}

hl7c_status hl7c_column_data(const hl7c_batch* b, int32_t col, int32_t child, hl7c_span* out) {
  if (!out) return err(HL7C_E_ARG, 3);
  const Column* c;
  if (auto s = resolve(b, col, child, c); s.code) return s;
  const hl7c_type t = c->desc.type;
  if (t == HL7C_T_LIST || t == HL7C_T_EXTRAS) *out = {nullptr, 0, 0};
  else if (hl7core::is_varlen(t)) *out = {c->data.data(), static_cast<int64_t>(c->data.size()), 1};
  else *out = {c->data.data(), c->length, static_cast<int32_t>(hl7core::fixed_width(t))};
  return ok();
}

hl7c_status hl7c_column_offsets(const hl7c_batch* b, int32_t col, int32_t child, hl7c_span* out) {
  if (!out) return err(HL7C_E_ARG, 3);
  const Column* c;
  if (auto s = resolve(b, col, child, c); s.code) return s;
  *out = {c->offsets.data(), static_cast<int64_t>(c->offsets.size()), 8};
  return ok();
}

// frugal: REQ-067
hl7c_status hl7c_batch_create_columns(const hl7c_column_spec* cols, int32_t n, hl7c_batch** out) {
  if (!out) return err(HL7C_E_ARG, 2);
  *out = nullptr;
  if (!cols || n <= 0) return err(HL7C_E_ARG, 0);
  try {
    auto b = std::make_unique<hl7c_batch>(hl7c_batch{hl7core::RecordBatch(0), {}});
    std::vector<hl7core::schema::ColumnDesc> d;
    for (int32_t i = 0; i < n; ++i) {
      if (!cols[i].name) return err(HL7C_E_ARG, i);
      if (cols[i].type < 0 || cols[i].type > HL7C_T_UINT16) return err(HL7C_E_RANGE, i);
      b->names.emplace_back(cols[i].name);
      d.push_back({b->names.back().c_str(), static_cast<hl7c_type>(cols[i].type),
                   static_cast<hl7c_type>(cols[i].type == HL7C_T_LIST ? cols[i].elem_type : cols[i].type), cols[i].nullable != 0});
    }
    b->b = hl7core::RecordBatch(std::span<const hl7core::schema::ColumnDesc>(d));
    *out = b.release();
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  return ok();
}

// frugal: REQ-067
hl7c_status hl7c_extractor_create(const char* profile_json, int64_t len, hl7c_extractor** out) {
  return make_extractor(profile_json, len, out);
}
void hl7c_extractor_free(hl7c_extractor* e) { delete e; }

hl7c_status hl7c_extractor_bind(hl7c_extractor* e, const char* segment, int32_t field, int32_t col, int32_t ncols) {
  if (!e) return err(HL7C_E_ARG, 0);
  std::uint32_t tag;
  if (!pack_tag(segment, tag)) return err(HL7C_E_ARG, 1);
  if (field < 1) return err(HL7C_E_RANGE, field);
  if (col < 0 || ncols < 1) return err(HL7C_E_RANGE, col);
  try {
    e->sb.items.push_back({tag, static_cast<unsigned>(field), static_cast<std::size_t>(col), static_cast<std::size_t>(ncols)});
  } catch (...) {
    return err(HL7C_E_NOMEM, -1);
  }
  return ok();
}

// frugal: REQ-067
hl7c_status hl7c_extractor_bind_kind(hl7c_extractor* e, int32_t kind, int32_t col, int32_t ncols) {
  if (!e) return err(HL7C_E_ARG, 0);
  if (kind < HL7C_ITEM_DICT_OBX3 || kind > HL7C_ITEM_PARTITION_KEY) return err(HL7C_E_RANGE, kind);
  if (col < 0) return err(HL7C_E_RANGE, col);
  if (ncols != (kind == HL7C_ITEM_PARTITION_KEY ? 4 : 1)) return err(HL7C_E_RANGE, ncols);
  try {
    e->sb.items.push_back({0, 0, static_cast<std::size_t>(col), static_cast<std::size_t>(ncols), static_cast<std::uint8_t>(kind)});
  } catch (...) {
    return err(HL7C_E_NOMEM, -1);
  }
  return ok();
}

// frugal: REQ-067
hl7c_status hl7c_extractor_set_dictionaries(hl7c_extractor* e, int32_t flags) {
  if (!e) return err(HL7C_E_ARG, 0);
  if (flags < 0 || flags > 15) return err(HL7C_E_RANGE, flags);
  e->ex->set_dictionaries({(flags & 1) != 0, (flags & 2) != 0, (flags & 4) != 0, (flags & 8) != 0});
  return ok();
}

void hl7c_extractor_clear_dictionaries(hl7c_extractor* e) {
  if (e) e->ex->clear_dictionaries();
}

hl7c_status hl7c_extractor_dictionary_text(hl7c_extractor* e, int32_t kind, uint32_t index, const char** text, int64_t* len) {
  if (!e) return err(HL7C_E_ARG, 0);
  if (kind < HL7C_ITEM_DICT_OBX3 || kind > HL7C_ITEM_DICT_MSH4) return err(HL7C_E_RANGE, kind);
  if (!text || !len) return err(HL7C_E_ARG, 3);
  const std::string_view t = e->ex->dictionary(static_cast<hl7core::PlanExtractor::StoreBinding::Kind>(kind)).text(index);
  *text = t.data();
  *len = static_cast<int64_t>(t.size());
  return ok();
}

hl7c_status hl7c_extractor_set_extras(hl7c_extractor* e, int32_t col) {
  if (!e) return err(HL7C_E_ARG, 0);
  if (col < 0) return err(HL7C_E_RANGE, col);
  e->sb.extras_col = static_cast<std::size_t>(col);
  e->have_extras = true;
  return ok();
}

hl7c_status hl7c_extractor_store_message(hl7c_extractor* e, hl7c_batch* b, const char* msg, int64_t len) {
  return store(e, b, msg, len, nullptr);
}
hl7c_status hl7c_extractor_store_rows(hl7c_extractor* e, hl7c_batch* b, const char* msg, int64_t len, const char* row_segment) {
  if (!row_segment) return err(HL7C_E_ARG, 4);
  return store(e, b, msg, len, row_segment);
}

hl7c_status hl7c_extractor_report(const hl7c_extractor* e, hl7c_report* out) {
  if (!e) return err(HL7C_E_ARG, 0);
  if (!out) return err(HL7C_E_ARG, 1);
  const auto& r = e->rep;
  *out = {e->records, e->rows, e->typed, e->extras, static_cast<int64_t>(r.rounded), static_cast<int64_t>(r.too_wide),
          static_cast<int64_t>(r.bad), static_cast<int64_t>(r.undecoded), static_cast<int64_t>(r.escaped_names), r.error ? 1 : 0,
          r.first_too_wide_index == hl7core::BatchReport::kNoIndex ? -1 : static_cast<int64_t>(r.first_too_wide_index),
          r.error ? static_cast<int64_t>(r.first_too_wide_pos) : -1};
  return ok();
}

void hl7c_extractor_reset_report(hl7c_extractor* e) {
  if (!e) return;
  e->rep = hl7core::BatchReport{};
  e->records = e->rows = e->typed = e->extras = 0;
}

// frugal: REQ-068
hl7c_status hl7c_rows_create(const char* profile_json, int64_t len, hl7c_rows** out) {
  if (!out) return err(HL7C_E_ARG, 2);
  *out = nullptr;
  if (!profile_json) return err(HL7C_E_ARG, 0);
  try {
    const std::string_view js = len < 0 ? std::string_view(profile_json) : std::string_view(profile_json, static_cast<std::size_t>(len));
    const hl7core::LoadResult lr = hl7core::load_profile(js);
    if (!lr.ok()) return err(HL7C_E_PROFILE, -1);
    *out = new hl7c_rows{hl7core::LegacyRowBuilder(lr.profile)};
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  return ok();
}
void hl7c_rows_free(hl7c_rows* r) { delete r; }

hl7c_status hl7c_rows_option(hl7c_rows* r, int32_t option, const char* key, const char* value) {
  if (!r) return err(HL7C_E_ARG, 0);
  if (!key) return err(HL7C_E_ARG, 2);
  try {
    hl7core::LegacyOptions& o = r->rb.options();
    switch (option) {
      case HL7C_ROWS_OPT_SIGNAL_TYPE: o.signal_types.emplace_back(key); break;
      case HL7C_ROWS_OPT_CHANNEL_TYPE:
        if (!value) return err(HL7C_E_ARG, 3);
        o.channel_type[key] = value;
        break;
      case HL7C_ROWS_OPT_ORU_DEFAULT_TYPE: o.oru_default_type = key; break;
      case HL7C_ROWS_OPT_WAVEFORM_DEFAULT_TYPE: o.waveform_default_type = key; break;
      case HL7C_ROWS_OPT_SAMPLE_PERIOD_MARKER: o.sample_period_marker = key; break;
      case HL7C_ROWS_OPT_WAVEFORM_VALUE_TYPE: o.waveform_value_type = key; break;
      default: return err(HL7C_E_RANGE, option);
    }
  } catch (...) {
    return err(HL7C_E_NOMEM, -1);
  }
  return ok();
}

const char* hl7c_rows_kind_name(int32_t kind) { return hl7core::legacy_kind_name(kind); }

const char* hl7c_rows_error_name(int32_t error) {
  if (error < 0 || error > static_cast<int32_t>(hl7core::LegacyErr::profile_field)) return nullptr;
  return hl7core::legacy_err_name(static_cast<hl7core::LegacyErr>(error));
}

hl7c_status hl7c_rows_batch_create(int32_t kind, hl7c_batch** out) {
  if (!out) return err(HL7C_E_ARG, 1);
  *out = nullptr;
  if (kind < 0 || kind >= HL7C_ROWS_BATCH_COUNT) return err(HL7C_E_RANGE, kind);
  try {
    *out = new hl7c_batch{hl7core::RecordBatch(hl7core::legacy_columns(kind)), {}};
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  return ok();
}

// frugal: REQ-068
hl7c_status hl7c_extract_message(hl7c_rows* r, hl7c_batch* const* batches, const char* msg, int64_t len, int32_t* kind,
                                 int32_t* error, int64_t* rows) {
  if (!r) return err(HL7C_E_ARG, 0);
  if (!batches) return err(HL7C_E_ARG, 1);
  if (!msg || len < 0) return err(HL7C_E_ARG, 2);
  if (!kind || !error || !rows) return err(HL7C_E_ARG, 4);
  static_assert(HL7C_ROWS_PAT == hl7core::kLegacyPat && HL7C_ROWS_KIND_COUNT == hl7core::kLegacyKinds);
  hl7core::RecordBatch* bs[HL7C_ROWS_BATCH_COUNT];
  for (int32_t k = 0; k < HL7C_ROWS_BATCH_COUNT; ++k) {
    bs[k] = nullptr;
    if (!batches[k]) {
      if (k == HL7C_ROWS_PAT) continue;
      return err(HL7C_E_ARG, 1);
    }
    const auto cols = hl7core::legacy_columns(k);
    const hl7core::RecordBatch& b = batches[k]->b;
    if (b.column_count() != cols.size() || b.column(0).desc.name != cols[0].name) return err(HL7C_E_BINDING, k);
    bs[k] = &batches[k]->b;
  }
  try {
    const auto o = r->rb.add(std::string_view(msg, static_cast<std::size_t>(len)), bs);
    *kind = o.kind;
    *error = static_cast<int32_t>(o.err);
    *rows = static_cast<int64_t>(o.rows);
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  return ok();
}

}  // extern "C"
