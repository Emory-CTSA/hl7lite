#include "hl7core/hl7core_c.h"

#include <algorithm>
#include <cstring>
#include <deque>
#include <iterator>
#include <map>
#include <utility>
#include <memory>
#include <new>
#include <stdexcept>
#include <string>
#include <vector>

#include "hl7core/batch.hpp"
#include "hl7core/bed_rows.hpp"
#include "hl7core/corpus.hpp"
#include "hl7core/extract.hpp"
#include "hl7core/message.hpp"
#include "hl7core/profile.hpp"
#include "hl7core/text.hpp"

// frugal: DES-013
#include "batch_internal.hpp"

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
  // hl7c_extractor_counter: "group.key" = value, rebuilt after a store or reset_report. frugal: ISS-224
  mutable std::vector<std::pair<std::string, std::int64_t>> counters;
  mutable bool counters_stale = true;
};

// Immutable once loaded; sessions hold their own reference. frugal: ISS-132, REQ-033
struct hl7c_profile {
  std::shared_ptr<const hl7core::Profile> p;
};

// One builder per session (one thread at a time). frugal: ISS-132, REQ-068
struct hl7c_session {
  explicit hl7c_session(std::shared_ptr<const hl7core::Profile> p, hl7core::BedOptions o) : rb(std::move(p), std::move(o)) {}
  hl7core::BedRowBuilder rb;
  hl7core::BedRowBuilder::Outcome last;            // backs hl7c_outcome's pointers until the next add
  std::vector<hl7core::BedRowBuilder::Outcome> many;  // the same for hl7c_session_add_many
  // hl7c_session_counter: "group.key" = value, rebuilt after a change (add, take, reset_report). frugal: ISS-208
  mutable std::vector<std::pair<std::string, std::int64_t>> counters;
  mutable bool counters_stale = true;
};

namespace {

using hl7core::Column;

hl7c_status ok() { return {HL7C_OK, -1}; }
hl7c_status err(int32_t code, std::int64_t pos) { return {code, pos}; }

hl7c_status create(int32_t kind, hl7c_batch** out) {
  if (!out) return err(HL7C_E_ARG, 1);
  *out = nullptr;
  if (kind < 0 || kind >= HL7C_RECORD_COUNT) return err(HL7C_E_RANGE, kind);
  try {
    *out = new hl7c_batch{hl7core::RecordBatch(kind), {}};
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
    e->ex->set_value_rules(e->prof);   // value_rules route plans (REQ-055); no rules: unchanged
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
  for (const auto& it : e->sb.items) {
    for (std::size_t c = it.col; c < it.col + it.ncols; ++c)
      if (!mark(c)) return err(HL7C_E_BINDING, static_cast<std::int64_t>(c));
    // frugal: ISS-283  row metadata: int64 for record_offset, else int32
    using SB = hl7core::PlanExtractor::StoreBinding;
    if (it.kind >= SB::row_ordinal &&
        b->b.column(it.col).desc.type != (it.kind == SB::record_offset ? HL7C_T_INT64 : HL7C_T_INT32))
      return err(HL7C_E_BINDING, static_cast<std::int64_t>(it.col));
  }
  for (std::size_t c = 0; c < n; ++c)
    if (!seen[c]) return err(HL7C_E_BINDING, static_cast<std::int64_t>(c));
  return ok();
}

// frugal: ISS-283  source_offset and len are the RowMeta of the row-metadata kinds (row_ordinal from 0 per call)
hl7c_status store(hl7c_extractor* e, hl7c_batch* b, const char* msg, std::int64_t len, const char* row_segment,
                  std::int64_t source_offset) {
  if (!e) return err(HL7C_E_ARG, 0);
  if (!b) return err(HL7C_E_ARG, 1);
  if (!msg || len < 0) return err(HL7C_E_ARG, 2);
  std::uint32_t row_tag = 0;
  if (row_segment && !pack_tag(row_segment, row_tag)) return err(HL7C_E_ARG, 4);
  if (auto s = check_bindings(e, b); s.code) return s;
  if (len > INT32_MAX)
    for (const auto& it : e->sb.items)
      if (it.kind == hl7core::PlanExtractor::StoreBinding::record_length) return err(HL7C_E_RANGE, 3);
  hl7core::RowMeta meta;
  meta.length = static_cast<std::int32_t>(len > INT32_MAX ? 0 : len);   // unbound when above INT32_MAX (checked above)
  meta.offset = source_offset;
  e->counters_stale = true;
  // frugal: ISS-229  a plan binding (ncols == 1) on a nullable string column is a whole-field text item for this batch
  for (auto& it : e->sb.items) {
    using SB = hl7core::PlanExtractor::StoreBinding;
    if (it.kind != SB::plan && it.kind != SB::text) continue;
    const auto& d = b->b.column(it.col).desc;
    it.kind = it.ncols == 1 && d.type == HL7C_T_STRING && d.nullable ? SB::text : SB::plan;
  }
  try {
    const hl7core::Status ps = hl7core::parse(std::string_view(msg, static_cast<std::size_t>(len)), e->msg);
    if (!ps.ok()) return err(HL7C_E_PARSE, ps.pos);
    e->ex->begin(e->msg);
    const std::int64_t row0 = b->b.rows();
    hl7core::PlanExtractor::StoreResult r;
    if (row_segment) {
      r = e->ex->store_rows(e->msg, b->b, e->sb, row_tag, e->rep, static_cast<std::size_t>(row0), {}, meta);
    } else {
      r = e->ex->store_message(e->msg, b->b, e->sb, e->rep, static_cast<std::size_t>(row0), meta);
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

// Message spans (offset, length) of a whole-file buffer (hl7c_split_buffer). false: unknown mode.
// frugal: ISS-132
bool split_spans(std::string_view buf, int32_t mode, std::vector<std::pair<std::int64_t, std::int64_t>>& out) {
  // leading whitespace and trailing blank lines trimmed (spaces before the last terminator stay); blank pieces dropped
  auto push = [&](std::size_t b, std::size_t e) {
    while (b < e && (buf[b] == '\r' || buf[b] == '\n' || buf[b] == ' ' || buf[b] == '\t')) ++b;
    for (std::size_t k = e; k > b; --k) {
      const char c = buf[k - 1];
      if (c == '\r' || c == '\n') e = k - 1;
      else if (c != ' ' && c != '\t') break;
    }
    std::size_t k = b;
    while (k < e && (buf[k] == ' ' || buf[k] == '\t')) ++k;
    if (k < e) out.emplace_back(static_cast<std::int64_t>(b), static_cast<std::int64_t>(e - b));
  };
  if (mode == HL7C_SPLIT_AUTO) mode = buf.find('\x0b') != std::string_view::npos ? HL7C_SPLIT_MLLP : HL7C_SPLIT_MSH;
  switch (mode) {
    case HL7C_SPLIT_BLANK: {
      hl7core::RecordSplitter sp(buf);
      std::string_view r;
      while (sp.next(r)) out.emplace_back(r.data() - buf.data(), static_cast<std::int64_t>(r.size()));
      return true;
    }
    case HL7C_SPLIT_MLLP: {
      std::size_t p = 0;
      while ((p = buf.find('\x0b', p)) != std::string_view::npos) {
        const std::size_t b = p + 1;
        std::size_t e = buf.find('\x1c', b);
        if (e == std::string_view::npos) e = buf.size();
        push(b, e);
        p = e;
      }
      return true;
    }
    case HL7C_SPLIT_MSH: {
      std::size_t start = 0;
      for (std::size_t i = 0; i + 3 <= buf.size(); ++i) {
        if ((i == 0 || buf[i - 1] == '\r' || buf[i - 1] == '\n') && buf.compare(i, 3, "MSH") == 0) {
          push(start, i);
          start = i;
        }
      }
      push(start, buf.size());
      return true;
    }
    default: return false;
  }
}

// frugal: ISS-225  names of HL7C_ENUM_ITEM_KIND (0 none, then HL7C_ITEM_*) and HL7C_ENUM_SPLIT (HL7C_SPLIT_*), by value
// frugal: ISS-283  6 text and 7 fill are named, not bindable; 8..11 the row-metadata kinds
constexpr const char* kItemKindNames[] = {"none",      "dict_obx3",   "dict_obx6",   "dict_msh3",     "dict_msh4",    "partition_key",
                                          "text",      "fill",        "row_ordinal", "row_segment",   "record_offset", "record_length"};
using ItemKind = hl7core::PlanExtractor::StoreBinding;
static_assert(HL7C_ITEM_DICT_OBX3 == ItemKind::dict_obx3 && HL7C_ITEM_DICT_OBX6 == ItemKind::dict_obx6 &&
              HL7C_ITEM_DICT_MSH3 == ItemKind::dict_msh3 && HL7C_ITEM_DICT_MSH4 == ItemKind::dict_msh4 &&
              HL7C_ITEM_PARTITION_KEY == ItemKind::partition_key && ItemKind::text == 6 && ItemKind::fill == 7 &&
              HL7C_ITEM_ROW_ORDINAL == ItemKind::row_ordinal && HL7C_ITEM_ROW_SEGMENT == ItemKind::row_segment &&
              HL7C_ITEM_RECORD_OFFSET == ItemKind::record_offset && HL7C_ITEM_RECORD_LENGTH == ItemKind::record_length &&
              std::size(kItemKindNames) == HL7C_ITEM_RECORD_LENGTH + 1);
constexpr const char* kSplitNames[] = {"auto", "blank", "mllp", "msh"};
static_assert(HL7C_SPLIT_AUTO == 0 && HL7C_SPLIT_BLANK == 1 && HL7C_SPLIT_MLLP == 2 && HL7C_SPLIT_MSH == 3 &&
              std::size(kSplitNames) == HL7C_SPLIT_MSH + 1);
// frugal: ISS-242  HL7C_ENUM_FAMILY: hl7c_kind_info.family
constexpr const char* kFamilyNames[] = {"bed", "adt", "patient"};
static_assert(HL7C_FAMILY_BED == 0 && HL7C_FAMILY_ADT == 1 && HL7C_FAMILY_PATIENT == 2 && std::size(kFamilyNames) == HL7C_FAMILY_PATIENT + 1);
// the take() fixed outputs: HL7C_ENUM_TAKE is BedOutputs::fixed()
static_assert(hl7core::kBedFixedOutputs == HL7C_SESSION_TAKE_FIXED);

// frugal: ISS-225  the HL7C_BED_* defines are BedErr values
static_assert(HL7C_BED_OK == static_cast<int>(hl7core::BedErr::ok));
static_assert(HL7C_BED_UTF8 == static_cast<int>(hl7core::BedErr::utf8));
static_assert(HL7C_BED_PARSE == static_cast<int>(hl7core::BedErr::parse));
static_assert(HL7C_BED_MULTIPLE_MSH == static_cast<int>(hl7core::BedErr::multiple_msh));
static_assert(HL7C_BED_UNKNOWN_KIND == static_cast<int>(hl7core::BedErr::unknown_kind));
static_assert(HL7C_BED_MISSING_PID == static_cast<int>(hl7core::BedErr::missing_pid));

// The one counter enumeration (ABI 6, R9): messages, numbers.*, rows.*, errors.*, time.*, patient_to_bed.*; keys sorted
// within a group. frugal: ISS-208, ISS-145
void build_counters(const hl7c_session* s) {
  auto& c = s->counters;
  c.clear();
  hl7core::for_each_counter(s->rb.report(), s->rb.profile(), [&c](const char* g, std::string_view k, std::int64_t v) {
    c.emplace_back(*g ? std::string(g) + "." + std::string(k) : std::string(k), v);
  });
  s->counters_stale = false;
}

// frugal: ISS-242  copies the counts the core Outcome holds
void fill_outcome(const hl7core::BedRowBuilder::Outcome& o, hl7c_outcome* out) {
  out->kind = o.kind.data();
  out->kind_len = static_cast<int64_t>(o.kind.size());
  out->control_id = o.control_id.data();
  out->control_id_len = static_cast<int64_t>(o.control_id.size());
  out->error = static_cast<int32_t>(o.err);
  out->rows = static_cast<int64_t>(o.rows);
  out->patient_to_bed = o.patient_to_bed;
  static_assert(HL7C_WARN_COUNT == hl7core::kWarnCount);
  for (int i = 0; i < HL7C_WARN_COUNT; ++i) out->warn[i] = o.warn[static_cast<std::size_t>(i)];
}

}  // namespace

extern "C" {

// frugal: REQ-027
int32_t hl7c_abi_version(void) { return HL7C_ABI_VERSION; }

const char* hl7c_schema_json(int64_t* len) {
  if (len) *len = static_cast<int64_t>(sizeof hl7core::schema::schema_json - 1);
  return hl7core::schema::schema_json;
}

// frugal: ISS-208, ISS-225
const char* hl7c_enum_name(hl7c_enum_group group, uint32_t index) {
  switch (group) {
    case HL7C_ENUM_RECORD:
      return index < static_cast<uint32_t>(HL7C_RECORD_COUNT) ? hl7core::schema::kinds[index].name : nullptr;
    case HL7C_ENUM_BED_ERROR:
      return index < static_cast<uint32_t>(hl7core::kBedErrCount)
                 ? hl7core::bed_err_name(static_cast<hl7core::BedErr>(index))
                 : nullptr;
    case HL7C_ENUM_PROFILE_ERROR:
      return index < static_cast<uint32_t>(hl7core::kProfileErrCount)
                 ? hl7core::profile_err_name(static_cast<hl7core::ProfileErr>(index))
                 : nullptr;
    case HL7C_ENUM_TYPE:
      return index < static_cast<uint32_t>(hl7core::schema::type_count) ? hl7core::schema::type_names[index] : nullptr;
    case HL7C_ENUM_ITEM_KIND:
      return index < std::size(kItemKindNames) ? kItemKindNames[index] : nullptr;
    case HL7C_ENUM_SPLIT:
      return index < std::size(kSplitNames) ? kSplitNames[index] : nullptr;
    case HL7C_ENUM_TAKE:
      return index < hl7core::kBedFixedOutputs ? hl7core::BedOutputs::fixed()[index].name : nullptr;
    case HL7C_ENUM_TIME: {  // retired slots 7 and 8 -> NULL
      if (index >= static_cast<uint32_t>(hl7core::kTimeErrSlots)) return nullptr;
      const char* n = hl7core::time_err_name(static_cast<hl7core::TimeErr>(index));
      return n[0] == '?' ? nullptr : n;
    }
    // frugal: ISS-232  SN code tables (engine_ids.yaml code_tables): the text by code, 0 = ""
    case HL7C_ENUM_SN_COMPARATOR:
      return index < hl7core::kCmpOpCount ? hl7core::kCmpOpText[index] : nullptr;
    case HL7C_ENUM_SN_SEPARATOR:
      return index < hl7core::kSnSepCount ? hl7core::kSnSepText[index] : nullptr;
    // frugal: ISS-242
    case HL7C_ENUM_WARN:
      return index < static_cast<uint32_t>(hl7core::kWarnCount) ? hl7core::kWarnNames[index] : nullptr;
    case HL7C_ENUM_FAMILY:
      return index < std::size(kFamilyNames) ? kFamilyNames[index] : nullptr;
    default: return nullptr;
  }
}

hl7c_status hl7c_batch_create(int32_t kind, hl7c_batch** out) { return create(kind, out); }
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
  // frugal: ISS-273  logical lengths: a column with an open run keeps buffers sized to their capacity
  *out = {has ? c->validity.data() : nullptr, has ? (c->length + 7) / 8 : 0, 1};
  return ok();
}

hl7c_status hl7c_column_data(const hl7c_batch* b, int32_t col, int32_t child, hl7c_span* out) {
  if (!out) return err(HL7C_E_ARG, 3);
  const Column* c;
  if (auto s = resolve(b, col, child, c); s.code) return s;
  const hl7c_type t = c->desc.type;
  if (t == HL7C_T_LIST || t == HL7C_T_EXTRAS) *out = {nullptr, 0, 0};
  else if (hl7core::is_varlen(t)) *out = {c->data.data(), c->offsets[static_cast<std::size_t>(c->length)], 1};   // frugal: ISS-273
  else *out = {c->data.data(), c->length, static_cast<int32_t>(hl7core::fixed_width(t))};
  return ok();
}

hl7c_status hl7c_column_offsets(const hl7c_batch* b, int32_t col, int32_t child, hl7c_span* out) {
  if (!out) return err(HL7C_E_ARG, 3);
  const Column* c;
  if (auto s = resolve(b, col, child, c); s.code) return s;
  // frugal: ISS-273  length + 1 offsets (none for a fixed-width column)
  *out = {c->offsets.data(), c->offsets.empty() ? 0 : c->length + 1, 8};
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
      if (cols[i].type < 0 || cols[i].type > HL7C_T_UINT32) return err(HL7C_E_RANGE, i);   // frugal: ISS-212  the last hl7c_type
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
// frugal: ISS-283  8..11 row metadata (ncols 1); 6 text and 7 fill are not bindable
hl7c_status hl7c_extractor_bind_kind(hl7c_extractor* e, int32_t kind, int32_t col, int32_t ncols) {
  if (!e) return err(HL7C_E_ARG, 0);
  if (kind < HL7C_ITEM_DICT_OBX3 || kind > HL7C_ITEM_RECORD_LENGTH ||
      (kind > HL7C_ITEM_PARTITION_KEY && kind < HL7C_ITEM_ROW_ORDINAL))
    return err(HL7C_E_RANGE, kind);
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
  return store(e, b, msg, len, nullptr, 0);
}
hl7c_status hl7c_extractor_store_rows(hl7c_extractor* e, hl7c_batch* b, const char* msg, int64_t len, const char* row_segment) {
  if (!row_segment) return err(HL7C_E_ARG, 4);
  return store(e, b, msg, len, row_segment, 0);
}
// frugal: ISS-283
hl7c_status hl7c_extractor_store(hl7c_extractor* e, hl7c_batch* b, const char* msg, int64_t len, const char* row_segment,
                                 int64_t source_offset) {
  return store(e, b, msg, len, row_segment, source_offset);
}

hl7c_status hl7c_extractor_report(const hl7c_extractor* e, hl7c_report* out) {
  if (!e) return err(HL7C_E_ARG, 0);
  if (!out) return err(HL7C_E_ARG, 1);
  const auto& r = e->rep;
  *out = {e->records, e->rows, e->typed, e->extras, static_cast<int64_t>(r.values.rounded), static_cast<int64_t>(r.values.too_wide),
          static_cast<int64_t>(r.values.bad), static_cast<int64_t>(r.undecoded), static_cast<int64_t>(r.escaped_names), r.error ? 1 : 0,
          r.first_too_wide.index_or_none(), r.first_too_wide.pos_or_none()};
  return ok();
}

void hl7c_extractor_reset_report(hl7c_extractor* e) {
  if (!e) return;
  e->rep = hl7core::BatchReport{};
  e->records = e->rows = e->typed = e->extras = 0;
  e->counters_stale = true;
}

// frugal: ISS-269  the extractor's own fold stream debug sink (PlanExtractor::set_debug_log); NULL fn: off
hl7c_status hl7c_extractor_set_debug_log(hl7c_extractor* e, void (*fn)(void* user, const char* line), void* user) {
  if (!e) return err(HL7C_E_ARG, 0);
  e->ex->set_debug_log(fn, user);
  return ok();
}

// frugal: ISS-224  the extractor counters by name, the shape of hl7c_session_counter: records, rows, typed, extras, then the
// BatchReport visitor (undecoded, escaped_names, dict_full, numbers.*, bad_utf8, time.*: ISS-269)
hl7c_status hl7c_extractor_counter(const hl7c_extractor* e, int32_t i, const char** name, int64_t* value) {
  if (!e) return err(HL7C_E_ARG, 0);
  if (!name) return err(HL7C_E_ARG, 2);
  if (!value) return err(HL7C_E_ARG, 3);
  try {
    if (e->counters_stale) {
      auto& c = e->counters;
      c.clear();
      c.emplace_back("records", e->records);
      c.emplace_back("rows", e->rows);
      c.emplace_back("typed", e->typed);
      c.emplace_back("extras", e->extras);
      hl7core::for_each_counter(e->rep, [&c](const char* g, std::string_view k, std::int64_t v) {
        c.emplace_back(*g ? std::string(g) + "." + std::string(k) : std::string(k), v);
      });
      e->counters_stale = false;
    }
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  }
  if (i < 0 || static_cast<std::size_t>(i) >= e->counters.size()) return err(HL7C_E_RANGE, i);
  const auto& c = e->counters[static_cast<std::size_t>(i)];
  *name = c.first.c_str();
  *value = c.second;
  return ok();
}

// ---- ABI 5: bed-centric sessions ----

// frugal: ISS-132
hl7c_status hl7c_profile_load(const char* json, int64_t len, hl7c_profile** out, hl7c_profile_error* error) {
  if (error) {
    error->code = 0;
    error->name = hl7core::profile_err_name(hl7core::ProfileErr::ok);
    error->offset = 0;
    error->path[0] = '\0';
  }
  if (!out) return err(HL7C_E_ARG, 2);
  *out = nullptr;
  if (!json) return err(HL7C_E_ARG, 0);
  try {
    const std::string_view js = len < 0 ? std::string_view(json) : std::string_view(json, static_cast<std::size_t>(len));
    const hl7core::LoadResult lr = hl7core::load_profile(js);
    hl7core::ProfileError pe = lr.ok() ? hl7core::BedRowBuilder::check(*lr.profile) : lr.error;
    if (!pe.ok()) {
      if (error) {
        error->code = static_cast<int32_t>(pe.code);
        error->name = hl7core::profile_err_name(pe.code);
        error->offset = static_cast<int64_t>(pe.offset);
        const std::size_t n = std::min(pe.path.size(), sizeof(error->path) - 1);
        std::memcpy(error->path, pe.path.data(), n);
        error->path[n] = '\0';
      }
      return err(HL7C_E_PROFILE, -1);
    }
    *out = new hl7c_profile{lr.profile};
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  return ok();
}
void hl7c_profile_free(hl7c_profile* p) { delete p; }
const char* hl7c_profile_name(const hl7c_profile* p) { return p ? p->p->name.c_str() : ""; }
const char* hl7c_profile_zone(const hl7c_profile* p) { return p && !p->p->tz.fixed ? p->p->tz.zone.c_str() : ""; }
// frugal: ISS-245
int32_t hl7c_profile_fixed_offset(const hl7c_profile* p, int32_t* minutes) {
  if (!minutes) return 0;
  const bool fx = p && p->p->tz.fixed;
  *minutes = fx ? static_cast<int32_t>(p->p->tz.fixed_offset_minutes) : 0;
  return fx ? 1 : 0;
}
int32_t hl7c_profile_kind_count(const hl7c_profile* p) { return p ? static_cast<int32_t>(p->p->kinds.size()) : 0; }

hl7c_status hl7c_profile_kind(const hl7c_profile* p, int32_t i, hl7c_kind_info* out) {
  if (!p) return err(HL7C_E_ARG, 0);
  if (!out) return err(HL7C_E_ARG, 2);
  if (i < 0 || static_cast<std::size_t>(i) >= p->p->kinds.size()) return err(HL7C_E_RANGE, i);
  const hl7core::KindSpec& k = p->p->kinds[static_cast<std::size_t>(i)];
  out->name = k.name.c_str();
  out->record = k.output.c_str();
  out->family = k.family == hl7core::KindSpec::Family::bed   ? HL7C_FAMILY_BED
                : k.family == hl7core::KindSpec::Family::adt ? HL7C_FAMILY_ADT
                                                             : HL7C_FAMILY_PATIENT;
  out->record_id = k.family == hl7core::KindSpec::Family::patient ? -1 : hl7core::bed_schema_kind(k.output);
  return ok();
}

// frugal: ISS-132
hl7c_status hl7c_session_create(const hl7c_profile* p, const char* const* kinds, int32_t nkinds, int32_t flags,
                                hl7c_session** out) {
  if (!out) return err(HL7C_E_ARG, 4);
  *out = nullptr;
  if (!p) return err(HL7C_E_ARG, 0);
  if (nkinds < 0 || (nkinds > 0 && !kinds)) return err(HL7C_E_ARG, 1);
  try {
    hl7core::BedOptions o;
    for (int32_t i = 0; i < nkinds; ++i) {
      if (!kinds[i]) return err(HL7C_E_ARG, 1);
      const hl7core::KindSpec* k = p->p->kind(kinds[i]);
      if (!k || k->family != hl7core::KindSpec::Family::bed) return err(HL7C_E_RANGE, i);
      o.kinds.emplace_back(kinds[i]);
    }
    o.patient_to_bed = (flags & HL7C_SESSION_NO_PATIENT_TO_BED) == 0;
    o.adt = (flags & HL7C_SESSION_NO_ADT) == 0;
    *out = new hl7c_session(p->p, std::move(o));
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  return ok();
}
void hl7c_session_free(hl7c_session* s) { delete s; }
int32_t hl7c_session_bed_count(const hl7c_session* s) {
  return s ? static_cast<int32_t>(s->rb.outputs().bed_kinds.size()) : 0;
}
hl7c_status hl7c_session_bed_kind(const hl7c_session* s, int32_t i, const char** name) {
  if (!s) return err(HL7C_E_ARG, 0);
  if (!name) return err(HL7C_E_ARG, 2);
  *name = nullptr;
  if (i < 0 || i >= hl7c_session_bed_count(s)) return err(HL7C_E_RANGE, i);
  *name = s->rb.outputs().bed_kinds[static_cast<std::size_t>(i)].c_str();
  return ok();
}

// frugal: ISS-132
hl7c_status hl7c_session_add(hl7c_session* s, const char* msg, int64_t len, int64_t source_offset, hl7c_outcome* out) {
  if (!s) return err(HL7C_E_ARG, 0);
  if (!msg || len < 0) return err(HL7C_E_ARG, 1);
  s->counters_stale = true;
  try {
    s->last = s->rb.add(std::string_view(msg, static_cast<std::size_t>(len)), source_offset);
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  if (out) fill_outcome(s->last, out);
  return ok();
}

// Batch add (the glue bench: one call for n messages from cffi). frugal: ISS-208
hl7c_status hl7c_session_add_many(hl7c_session* s, const char* const* msgs, const size_t* lens, const int64_t* offsets,
                                  size_t n, hl7c_outcome* out) {
  if (!s) return err(HL7C_E_ARG, 0);
  if (n > 0 && (!msgs || !lens)) return err(HL7C_E_ARG, 1);
  for (size_t i = 0; i < n; ++i)
    if (!msgs[i] && lens[i] != 0) return err(HL7C_E_ARG, 1);
  s->counters_stale = true;
  size_t i = 0;
  try {
    if (out) s->many.resize(n);
    for (; i < n; ++i) {
      auto o = s->rb.add(std::string_view(msgs[i] ? msgs[i] : "", lens[i]),
                         offsets ? offsets[i] : static_cast<std::int64_t>(i));
      if (out) {
        s->many[i] = std::move(o);
        fill_outcome(s->many[i], out + i);
      }
    }
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, static_cast<std::int64_t>(i));
  } catch (...) {
    return err(HL7C_E_INTERNAL, static_cast<std::int64_t>(i));
  }
  return ok();
}

// frugal: ISS-132
hl7c_status hl7c_split_buffer(const char* buf, int64_t len, int32_t split, int64_t* offsets, int64_t* lengths, int64_t cap,
                              int64_t* n) {
  if (!buf && len != 0) return err(HL7C_E_ARG, 0);
  if (len < 0) return err(HL7C_E_ARG, 1);
  if (cap < 0 || (cap > 0 && (!offsets || !lengths))) return err(HL7C_E_ARG, 3);
  if (!n) return err(HL7C_E_ARG, 6);
  try {
    std::vector<std::pair<std::int64_t, std::int64_t>> sp;
    if (!split_spans(std::string_view(buf ? buf : "", static_cast<std::size_t>(len)), split, sp)) return err(HL7C_E_RANGE, split);
    for (std::size_t i = 0; i < sp.size() && static_cast<std::int64_t>(i) < cap; ++i) {
      offsets[i] = sp[i].first;
      lengths[i] = sp[i].second;
    }
    *n = static_cast<int64_t>(sp.size());
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  }
  return ok();
}

void hl7c_session_reset_stream(hl7c_session* s) {
  if (s) s->rb.reset_stream();
}

// frugal: ISS-132
hl7c_status hl7c_session_take(hl7c_session* s, hl7c_batch** out, int32_t n) {
  if (!s) return err(HL7C_E_ARG, 0);
  if (!out) return err(HL7C_E_ARG, 1);
  const int32_t nb = hl7c_session_bed_count(s);
  if (n != nb + HL7C_SESSION_TAKE_FIXED) return err(HL7C_E_RANGE, n);  // frugal: ISS-208  one form (ABI 6)
  std::vector<std::unique_ptr<hl7c_batch>> hold;
  s->counters_stale = true;
  try {
    hold.reserve(static_cast<std::size_t>(n));
    hl7core::BedOutputs o = s->rb.take();
    for (int32_t i = 0; i < nb; ++i)
      hold.push_back(std::unique_ptr<hl7c_batch>(new hl7c_batch{std::move(o.bed[static_cast<std::size_t>(i)]), {}}));
    for (const hl7core::BedFixedOutput& f : hl7core::BedOutputs::fixed())  // frugal: ISS-225
      hold.push_back(std::unique_ptr<hl7c_batch>(new hl7c_batch{std::move(o.*(f.batch)), {}}));
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  for (int32_t i = 0; i < n; ++i) out[i] = hold[static_cast<std::size_t>(i)].release();
  return ok();
}

// frugal: ISS-208
hl7c_status hl7c_session_counter(const hl7c_session* s, int32_t i, const char** name, int64_t* value) {
  if (!s) return err(HL7C_E_ARG, 0);
  if (!name) return err(HL7C_E_ARG, 2);
  if (!value) return err(HL7C_E_ARG, 3);
  try {
    if (s->counters_stale) build_counters(s);
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  }
  if (i < 0 || static_cast<std::size_t>(i) >= s->counters.size()) return err(HL7C_E_RANGE, i);
  const auto& c = s->counters[static_cast<std::size_t>(i)];
  *name = c.first.c_str();
  *value = c.second;
  return ok();
}

void hl7c_session_reset_report(hl7c_session* s) {
  if (!s) return;
  s->rb.reset_report();
  s->counters_stale = true;
}

// frugal: ISS-269  the session's fold stream debug sink (BedRowBuilder::set_debug_log); NULL fn: off
hl7c_status hl7c_session_set_debug_log(hl7c_session* s, void (*fn)(void* user, const char* line), void* user) {
  if (!s) return err(HL7C_E_ARG, 0);
  s->rb.set_debug_log(fn, user);
  return ok();
}

}  // extern "C"
