#include "hl7core/cabi/hl7core_c.h"

#include <algorithm>
#include <cstring>
#include <deque>
#include <iterator>
#include <map>
#include <utility>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <vector>

#include "hl7core/parse/records/batch.hpp"
#include "hl7core/parse/extract.hpp"
#include "hl7core/parse/parsers/kernels/isa_check.hpp"
#include "hl7core/parse/parsers/message.hpp"
#include "hl7core/parse/parsers/time_format.hpp"
#include "hl7core/parse/plan_extractor_holder.hpp"
#include "hl7core/parse/sites/site.hpp"
#include "hl7core/parse/session.hpp"
#include "hl7core/parse/parsers/text.hpp"
#include "hl7core/parse/validate.hpp"

#include <cstddef>

// frugal: DES-013
#include "batch_internal.hpp"

// frugal: REQ-084  the ADT store adapter (CAdtStore, StoreFailure and the entries' work), beside batch_internal.hpp
#include "adt_store_adapter.hpp"

using hl7c_detail::adt_attach;
using hl7c_detail::adt_load;
using hl7c_detail::adt_position;
using hl7c_detail::CAdtStore;
using hl7c_detail::StoreFailure;

// frugal: REQ-067, ISS-368 (hl7c_parse_plan_extractor since ABI 7)
struct hl7c_parse_plan_extractor {
  std::unique_ptr<CAdtStore> adt_store;   // frugal: REQ-084  the attached store's adapter (declared before own: outlives the extractor)
  mutable std::string adt_control_id;     // backs hl7c_adt_position.control_id
  std::unique_ptr<hl7core::PlanExtractorHolder> own;   // frugal: ISS-554  the extractor and the objects it borrows (core builds them)
  hl7core::ParsePlanExtractor* ex = nullptr;           // &own->extractor()
  hl7core::ParsePlanExtractor::StoreBinding sb;   // extras_col kNoExtras until hl7c_parse_plan_extractor_set_extras
  bool extras_set = false;                         // frugal: ISS-405  set_extras called (a column or HL7C_NO_EXTRAS); store needs it
  hl7core::Message msg;
  hl7core::BatchReport rep;
  hl7core::ParsePlanExtractor::StoreCounts counts;
  // hl7c_parse_plan_extractor_counter: "group.key" = value, rebuilt after a store or reset_report. frugal: ISS-224
  mutable std::vector<std::pair<std::string, std::int64_t>> counters;
  mutable bool counters_stale = true;
  // frugal: ISS-358  site mode (hl7c_parse_plan_extractor_open): ex is a site extractor (ParsePlanExtractor::open_site), the plan members
  // above are unused
  bool site = false;
  std::vector<hl7core::RecordBatch*> ptrs;                     // store_outputs: the caller's batches (member: no allocation per call)
  hl7core::Session::Outcome last;                              // backs hl7c_outcome's pointers until the next store_outputs
};

// Immutable once loaded; sessions hold their own reference. frugal: ISS-132, REQ-033, ISS-368 (hl7c_site since ABI 7)
struct hl7c_site {
  std::shared_ptr<const hl7core::Site> p;
  // frugal: ISS-556  the site zone's formatter (hl7c_format_time), built once on first use (a named zone walks the tzdb once)
  mutable std::once_flag fmt_once;
  mutable std::unique_ptr<hl7core::TimeFormatter> fmt;
};

// One Session per session handle (one thread at a time). frugal: ISS-132, REQ-068
// frugal: ISS-234  the Session on ParsePlanExtractor (session.hpp) since step 5 A
struct hl7c_session {
  explicit hl7c_session(std::shared_ptr<const hl7core::Site> p, hl7core::SessionOptions o) : rb(std::move(p), std::move(o)) {}
  std::unique_ptr<CAdtStore> adt_store;   // frugal: REQ-084  the attached store's adapter (declared before rb: outlives it)
  mutable std::string adt_control_id;     // backs hl7c_adt_position.control_id
  hl7core::Session rb;
  hl7core::Session::Outcome last;            // backs hl7c_outcome's pointers until the next add
  std::vector<hl7core::Session::Outcome> many;  // the same for hl7c_session_add_many
  // hl7c_session_counter: "group.key" = value, rebuilt after a change (add, take, reset_report). frugal: ISS-208
  mutable std::vector<std::pair<std::string, std::int64_t>> counters;
  mutable bool counters_stale = true;
};

// A parsed message over the caller's buffer and the code of its last parse. frugal: REQ-077, ISS-432
struct hl7c_message {
  hl7core::Message m;
  hl7core::Err last = hl7core::Err::ok;
};

// The validator over the built-in field-rule table; immutable. frugal: REQ-076, DES-058
struct hl7c_validator {
  hl7core::Validator v;
};
// The caller's issue array is the core's ValidationIssue array (same layout): validate writes into it with no copy.
static_assert(sizeof(hl7c_validate_issue) == sizeof(hl7core::ValidationIssue) &&
              alignof(hl7c_validate_issue) == alignof(hl7core::ValidationIssue) &&
              offsetof(hl7c_validate_issue, segment) == offsetof(hl7core::ValidationIssue, segment) &&
              offsetof(hl7c_validate_issue, offset) == offsetof(hl7core::ValidationIssue, offset) &&
              offsetof(hl7c_validate_issue, field) == offsetof(hl7core::ValidationIssue, field) &&
              offsetof(hl7c_validate_issue, code) == offsetof(hl7core::ValidationIssue, code) &&
              offsetof(hl7c_validate_issue, reserved) == offsetof(hl7core::ValidationIssue, reserved) &&
              std::is_trivially_copyable_v<hl7core::ValidationIssue> && std::is_standard_layout_v<hl7core::ValidationIssue> &&
              std::is_standard_layout_v<hl7c_validate_issue>);
static_assert(HL7C_VALIDATE_ERROR == static_cast<int>(hl7core::ValidationSeverity::error) &&
              HL7C_VALIDATE_WARNING == static_cast<int>(hl7core::ValidationSeverity::warning));

namespace {

using hl7core::Column;

hl7c_status ok() { return {HL7C_OK, -1}; }
hl7c_status err(int32_t code, std::int64_t pos) { return {code, pos}; }

// frugal: ISS-406  HL7C_OK, or HL7C_E_INTERNAL when this CPU lacks the ISA the build needs; the text goes to *error when given
hl7c_status isa_status(hl7c_site_error* error) {
  const char* m = hl7core::isa_error();
  if (!m) return ok();
  if (error) {
    error->code = 0;
    error->name = "isa";
    error->offset = 0;
    std::strncpy(error->path, m, sizeof error->path - 1);
    error->path[sizeof error->path - 1] = '\0';
  }
  return err(HL7C_E_INTERNAL, -1);
}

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
// frugal: ISS-554  core builds the extractor's object graph (PlanExtractorHolder::plan); here the handle and the status
hl7c_status make_extractor(const char* json, std::int64_t len, hl7c_parse_plan_extractor** out) {
  if (!out) return err(HL7C_E_ARG, 2);
  *out = nullptr;
  if (auto s = isa_status(nullptr); s.code) return s;   // frugal: ISS-406
  try {
    std::optional<std::string_view> js;
    if (json) js = len < 0 ? std::string_view(json) : std::string_view(json, static_cast<std::size_t>(len));
    auto e = std::make_unique<hl7c_parse_plan_extractor>();
    e->own = hl7core::PlanExtractorHolder::plan(js);
    if (!e->own) return err(HL7C_E_SITE, -1);
    e->ex = &e->own->extractor();
    e->sb.extras_col = hl7core::ParsePlanExtractor::StoreBinding::kNoExtras;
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
  tag = hl7core::pack_segment_tag(std::string_view(s, n));   // frugal: ISS-417
  return true;
}

// frugal: ISS-283  source_offset and len are the RowMeta of the row-metadata kinds (row_ordinal from 0 per call)
// frugal: ISS-310  the store sequence is ParsePlanExtractor::store_record; this maps its error kind to HL7C_E_*
hl7c_status store(hl7c_parse_plan_extractor* e, hl7c_batch* b, const char* msg, std::int64_t len, const char* row_segment,
                  std::int64_t source_offset) {
  if (!e || e->site) return err(HL7C_E_ARG, 0);
  if (!b) return err(HL7C_E_ARG, 1);
  if (!msg || len < 0) return err(HL7C_E_ARG, 2);
  std::uint32_t row_tag = hl7core::ParsePlanExtractor::kNoRowTag;
  if (row_segment && !pack_tag(row_segment, row_tag)) return err(HL7C_E_ARG, 4);
  if (!e->extras_set) return err(HL7C_E_BINDING, -1);   // frugal: ISS-405  set_extras never called
  e->sb.batch_id = b->id;   // frugal: ISS-555  the batch's identity; core's store_record applies the version rule (ISS-416)
  hl7core::RowMeta meta;
  meta.offset = source_offset;
  e->counters_stale = true;
  try {
    using SE = hl7core::ParsePlanExtractor::StoreError;
    const auto s = e->ex->store_record(std::string_view(msg, static_cast<std::size_t>(len)), e->msg, b->b, e->sb, row_tag, e->rep,
                                       e->counts, meta);
    switch (s.error) {
      case SE::none: return ok();
      case SE::binding: return err(HL7C_E_BINDING, s.pos);
      case SE::length_range: return err(HL7C_E_RANGE, 3);
      case SE::parse: return err(HL7C_E_PARSE, s.pos);
    }
    return err(HL7C_E_INTERNAL, -1);
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
}


// frugal: ISS-225  names of HL7C_ENUM_ITEM_KIND (0 none, then HL7C_ITEM_*), by value
// frugal: ISS-283  6 text and 7 fill are named, not bindable; 8..11 the row-metadata kinds
constexpr const char* kItemKindNames[] = {"none",      "dict_obx3",   "dict_obx6",   "dict_msh3",     "dict_msh4",    "partition_key",
                                          "text",      "fill",        "row_ordinal", "row_segment",   "record_offset", "record_length"};
using ItemKind = hl7core::ParsePlanExtractor::StoreBinding;
static_assert(HL7C_ITEM_DICT_OBX3 == ItemKind::dict_obx3 && HL7C_ITEM_DICT_OBX6 == ItemKind::dict_obx6 &&
              HL7C_ITEM_DICT_MSH3 == ItemKind::dict_msh3 && HL7C_ITEM_DICT_MSH4 == ItemKind::dict_msh4 &&
              HL7C_ITEM_PARTITION_KEY == ItemKind::partition_key && ItemKind::text == 6 && ItemKind::fill == 7 &&
              HL7C_ITEM_ROW_ORDINAL == ItemKind::row_ordinal && HL7C_ITEM_ROW_SEGMENT == ItemKind::row_segment &&
              HL7C_ITEM_RECORD_OFFSET == ItemKind::record_offset && HL7C_ITEM_RECORD_LENGTH == ItemKind::record_length &&
              std::size(kItemKindNames) == HL7C_ITEM_RECORD_LENGTH + 1);
// frugal: ISS-242  HL7C_ENUM_FAMILY: hl7c_kind_info.family
constexpr const char* kFamilyNames[] = {"bed", "adt", "patient"};
static_assert(HL7C_FAMILY_BED == 0 && HL7C_FAMILY_ADT == 1 && HL7C_FAMILY_PATIENT == 2 && std::size(kFamilyNames) == HL7C_FAMILY_PATIENT + 1);
// the take() fixed outputs: HL7C_ENUM_TAKE is SessionOutputs::fixed()
static_assert(hl7core::kSessionFixedOutputs == HL7C_SESSION_TAKE_FIXED);

// frugal: ISS-225  the HL7C_SESSION_* defines are SessionErr values
static_assert(HL7C_SESSION_OK == static_cast<int>(hl7core::SessionErr::ok));
static_assert(HL7C_SESSION_UTF8 == static_cast<int>(hl7core::SessionErr::utf8));
static_assert(HL7C_SESSION_PARSE == static_cast<int>(hl7core::SessionErr::parse));
static_assert(HL7C_SESSION_MULTIPLE_MSH == static_cast<int>(hl7core::SessionErr::multiple_msh));
static_assert(HL7C_SESSION_UNKNOWN_KIND == static_cast<int>(hl7core::SessionErr::unknown_kind));
static_assert(HL7C_SESSION_MISSING_PID == static_cast<int>(hl7core::SessionErr::missing_pid));
static_assert(HL7C_SESSION_ADT_CHAIN_LIMIT == static_cast<int>(hl7core::SessionErr::adt_chain_limit));   // frugal: ISS-523
static_assert(HL7C_SESSION_ED_VALUE == static_cast<int>(hl7core::SessionErr::ed_value) &&                // frugal: ISS-570
              HL7C_SESSION_RP_VALUE == static_cast<int>(hl7core::SessionErr::rp_value));

// The one counter enumeration (ABI 6, R9): messages, numbers.*, rows.*, errors.*, time.*, visit_to_bed.*; keys sorted
// within a group. frugal: ISS-208, ISS-145
void build_counters(const hl7c_session* s) {
  auto& c = s->counters;
  c.clear();
  hl7core::for_each_counter(s->rb.report(), s->rb.site(), [&c](const char* g, std::string_view k, std::int64_t v) {
    c.emplace_back(*g ? std::string(g) + "." + std::string(k) : std::string(k), v);
  });
  s->counters_stale = false;
}

// frugal: ISS-242  copies the counts the core Outcome holds
void fill_outcome(const hl7core::Session::Outcome& o, hl7c_outcome* out) {
  out->kind = o.kind.data();
  out->kind_len = static_cast<int64_t>(o.kind.size());
  out->control_id = o.control_id.data();
  out->control_id_len = static_cast<int64_t>(o.control_id.size());
  out->error = static_cast<int32_t>(o.err);
  out->rows = static_cast<int64_t>(o.rows);
  out->visit_to_bed = o.visit_to_bed;
  static_assert(HL7C_WARN_COUNT == hl7core::kWarnCount);
  for (int i = 0; i < HL7C_WARN_COUNT; ++i) out->warn[i] = o.warn[static_cast<std::size_t>(i)];
}

// frugal: ISS-398  no C++ exception crosses the C ABI: std::bad_alloc -> HL7C_E_NOMEM, anything else -> HL7C_E_INTERNAL; a void or
// value entry swallows it (state stays valid, the value is zero / NULL). Every hl7c_* entry runs its body through guard().
// frugal: REQ-084  an attached ADT store's failure (StoreFailure) -> HL7C_E_STORE, position = the callback's code
template <class R>
R guard_fail(int32_t code, std::int64_t pos = -1) {
  if constexpr (std::is_same_v<R, hl7c_status>) return err(code, pos);
  else return R();
}
template <class F>
auto guard(F&& f) noexcept -> std::invoke_result_t<F> {
  using R = std::invoke_result_t<F>;
  try {
    return f();
  } catch (const StoreFailure& x) {
    return guard_fail<R>(HL7C_E_STORE, x.code);
  } catch (const std::bad_alloc&) {
    return guard_fail<R>(HL7C_E_NOMEM);
  } catch (...) {
    return guard_fail<R>(HL7C_E_INTERNAL);
  }
}


}  // namespace

extern "C" {

// frugal: REQ-027
int32_t hl7c_abi_version(void) { return guard([&]() -> int32_t { return HL7C_ABI_VERSION; }); }

const char* hl7c_schema_json(int64_t* len) {
  return guard([&]() -> const char* {
  if (len) *len = static_cast<int64_t>(sizeof hl7core::schema::schema_json - 1);
  return hl7core::schema::schema_json;
  });
}

// frugal: ISS-208, ISS-225
const char* hl7c_enum_name(hl7c_enum_group group_in, uint32_t index) {
  // A C caller may pass any int: read it as an integer, never as the enum type (UBSan: load of an invalid enum value).
  int group;
  std::memcpy(&group, &group_in, sizeof group);
  return guard([&]() -> const char* {
  switch (group) {
    case HL7C_ENUM_RECORD:
      return index < static_cast<uint32_t>(HL7C_RECORD_COUNT) ? hl7core::schema::kinds[index].name : nullptr;
    case HL7C_ENUM_SESSION_ERROR:
      return index < static_cast<uint32_t>(hl7core::kSessionErrCount)
                 ? hl7core::session_err_name(static_cast<hl7core::SessionErr>(index))
                 : nullptr;
    case HL7C_ENUM_SITE_ERROR:
      return index < static_cast<uint32_t>(hl7core::kSiteErrCount)
                 ? hl7core::site_err_name(static_cast<hl7core::SiteErr>(index))
                 : nullptr;
    case HL7C_ENUM_TYPE:
      return index < static_cast<uint32_t>(hl7core::schema::type_count) ? hl7core::schema::type_names[index] : nullptr;
    case HL7C_ENUM_ITEM_KIND:
      return index < std::size(kItemKindNames) ? kItemKindNames[index] : nullptr;
    case HL7C_ENUM_TAKE:
      return index < hl7core::kSessionFixedOutputs ? hl7core::SessionOutputs::fixed()[index].name : nullptr;
    case HL7C_ENUM_TIME:  // retired slots 7 and 8 -> NULL
      return index < static_cast<uint32_t>(hl7core::kTimeErrSlots) ? hl7core::time_err_slot_name(static_cast<int>(index)) : nullptr;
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
    // frugal: REQ-077, ISS-432  the parse Err codes (group 5 is retired: default, NULL)
    case HL7C_ENUM_PARSE_ERROR:
      return index <= static_cast<uint32_t>(hl7core::Err::too_large) ? hl7core::status_name(static_cast<hl7core::Err>(index)) : nullptr;
    // frugal: REQ-076  the validation codes
    case HL7C_ENUM_VALIDATE:
      return index < hl7core::kValidationCodeCount ? hl7core::validation_code_name(static_cast<std::uint8_t>(index)) : nullptr;
    default: return nullptr;
  }
  });
}

hl7c_status hl7c_batch_create(int32_t kind, hl7c_batch** out) { return guard([&]() -> hl7c_status { return create(kind, out); }); }
void hl7c_batch_free(hl7c_batch* b) { guard([&]() -> void { delete b; }); }

int64_t hl7c_batch_row_count(const hl7c_batch* b) { return guard([&]() -> int64_t { return b ? b->b.rows() : 0; }); }
int32_t hl7c_batch_column_count(const hl7c_batch* b) { return guard([&]() -> int32_t { return b ? static_cast<int32_t>(b->b.column_count()) : 0; }); }

hl7c_status hl7c_column_info(const hl7c_batch* b, int32_t col, int32_t child, hl7c_column_desc* out) {
  return guard([&]() -> hl7c_status {
  if (!out) return err(HL7C_E_ARG, 3);
  const Column* c = nullptr;
  if (auto s = resolve(b, col, child, c); s.code) return s;
  out->name = c->desc.name;
  out->type = c->desc.type;
  out->elem_type = c->desc.elem;
  out->nullable = c->desc.nullable;
  out->is_list = c->desc.type == HL7C_T_LIST || c->desc.type == HL7C_T_EXTRAS;
  out->child_count = static_cast<int32_t>(c->children.size());
  out->elem_width = static_cast<int32_t>(hl7core::fixed_width(c->desc.type));
  return ok();
  });
}

hl7c_status hl7c_column_validity(const hl7c_batch* b, int32_t col, hl7c_span* out) {
  return guard([&]() -> hl7c_status {
  if (!out) return err(HL7C_E_ARG, 2);
  const Column* c = nullptr;
  if (auto s = resolve(b, col, -1, c); s.code) return s;
  const bool has = c->desc.nullable;
  // frugal: ISS-273  logical lengths: a column with an open run keeps buffers sized to their capacity
  *out = {has ? c->validity.data() : nullptr, has ? (c->length + 7) / 8 : 0, 1};
  return ok();
  });
}

hl7c_status hl7c_column_data(const hl7c_batch* b, int32_t col, int32_t child, hl7c_span* out) {
  return guard([&]() -> hl7c_status {
  if (!out) return err(HL7C_E_ARG, 3);
  const Column* c = nullptr;
  if (auto s = resolve(b, col, child, c); s.code) return s;
  const hl7c_type t = c->desc.type;
  if (t == HL7C_T_LIST || t == HL7C_T_EXTRAS) *out = {nullptr, 0, 0};
  else if (hl7core::is_varlen(t)) *out = {c->data.data(), c->offsets[static_cast<std::size_t>(c->length)], 1};   // frugal: ISS-273
  else *out = {c->data.data(), c->length, static_cast<int32_t>(hl7core::fixed_width(t))};
  return ok();
  });
}

hl7c_status hl7c_column_offsets(const hl7c_batch* b, int32_t col, int32_t child, hl7c_span* out) {
  return guard([&]() -> hl7c_status {
  if (!out) return err(HL7C_E_ARG, 3);
  const Column* c = nullptr;
  if (auto s = resolve(b, col, child, c); s.code) return s;
  // frugal: ISS-273  length + 1 offsets (none for a fixed-width column)
  *out = {c->offsets.data(), c->offsets.empty() ? 0 : c->length + 1, 8};
  return ok();
  });
}

// frugal: REQ-067
hl7c_status hl7c_batch_create_columns(const hl7c_column_spec* cols, int32_t n, hl7c_batch** out) {
  return guard([&]() -> hl7c_status {
  if (!out) return err(HL7C_E_ARG, 2);
  *out = nullptr;
  if (!cols || n <= 0) return err(HL7C_E_ARG, 0);
  try {
    auto b = std::make_unique<hl7c_batch>(hl7c_batch{hl7core::RecordBatch(0), {}});
    std::vector<hl7core::schema::ColumnDesc> d;
    for (int32_t i = 0; i < n; ++i) {
      if (!cols[i].name) return err(HL7C_E_ARG, i);
      if (cols[i].type < 0 || cols[i].type > HL7C_T_UINT32) return err(HL7C_E_RANGE, i);   // frugal: ISS-212  the last hl7c_type
      if (cols[i].type == HL7C_T_LIST) {   // frugal: ISS-394  same element rule as make_column
        const int32_t el = cols[i].elem_type;
        if (el < 0 || el > HL7C_T_UINT32 || el == HL7C_T_LIST || el == HL7C_T_EXTRAS) return err(HL7C_E_RANGE, i);
      }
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
  });
}

// frugal: REQ-067
hl7c_status hl7c_parse_plan_extractor_create(const char* site_json, int64_t len, hl7c_parse_plan_extractor** out) {
  return guard([&]() -> hl7c_status {
  return make_extractor(site_json, len, out);
  });
}
void hl7c_parse_plan_extractor_free(hl7c_parse_plan_extractor* e) { guard([&]() -> void { delete e; }); }

hl7c_status hl7c_parse_plan_extractor_bind(hl7c_parse_plan_extractor* e, const char* segment, int32_t field, int32_t col, int32_t ncols) {
  return guard([&]() -> hl7c_status {
  if (!e || e->site) return err(HL7C_E_ARG, 0);   // frugal: ISS-358  a plan call on a site extractor
  std::uint32_t tag;
  if (!pack_tag(segment, tag)) return err(HL7C_E_ARG, 1);
  if (field < 1) return err(HL7C_E_RANGE, field);
  if (col < 0 || ncols < 1) return err(HL7C_E_RANGE, col);
  try {
    e->sb.items.push_back({tag, static_cast<unsigned>(field), static_cast<std::size_t>(col), static_cast<std::size_t>(ncols)});
    ++e->sb.version;   // frugal: ISS-416
  } catch (...) {
    return err(HL7C_E_NOMEM, -1);
  }
  return ok();
  });
}

// frugal: REQ-067
// frugal: ISS-283  8..11 row metadata (ncols 1); 6 text and 7 fill are not bindable
hl7c_status hl7c_parse_plan_extractor_bind_kind(hl7c_parse_plan_extractor* e, int32_t kind, int32_t col, int32_t ncols) {
  return guard([&]() -> hl7c_status {
  if (!e || e->site) return err(HL7C_E_ARG, 0);
  if (kind < HL7C_ITEM_DICT_OBX3 || kind > HL7C_ITEM_RECORD_LENGTH ||
      (kind > HL7C_ITEM_PARTITION_KEY && kind < HL7C_ITEM_ROW_ORDINAL))
    return err(HL7C_E_RANGE, kind);
  if (col < 0) return err(HL7C_E_RANGE, col);
  if (ncols != (kind == HL7C_ITEM_PARTITION_KEY ? 4 : 1)) return err(HL7C_E_RANGE, ncols);
  try {
    e->sb.items.push_back({0, 0, static_cast<std::size_t>(col), static_cast<std::size_t>(ncols), static_cast<std::uint8_t>(kind)});
    ++e->sb.version;   // frugal: ISS-416
  } catch (...) {
    return err(HL7C_E_NOMEM, -1);
  }
  return ok();
  });
}

// frugal: REQ-067
hl7c_status hl7c_parse_plan_extractor_set_dictionaries(hl7c_parse_plan_extractor* e, int32_t flags) {
  return guard([&]() -> hl7c_status {
  if (!e || e->site) return err(HL7C_E_ARG, 0);
  if (flags < 0 || flags > 15) return err(HL7C_E_RANGE, flags);
  e->ex->set_dictionaries({(flags & 1) != 0, (flags & 2) != 0, (flags & 4) != 0, (flags & 8) != 0});
  return ok();
  });
}

void hl7c_parse_plan_extractor_clear_dictionaries(hl7c_parse_plan_extractor* e) {
  guard([&]() -> void {
  if (e && !e->site) e->ex->clear_dictionaries();
  });
}

hl7c_status hl7c_parse_plan_extractor_dictionary_text(hl7c_parse_plan_extractor* e, int32_t kind, uint32_t index, const char** text, int64_t* len) {
  return guard([&]() -> hl7c_status {
  if (!e || e->site) return err(HL7C_E_ARG, 0);
  if (kind < HL7C_ITEM_DICT_OBX3 || kind > HL7C_ITEM_DICT_MSH4) return err(HL7C_E_RANGE, kind);
  if (!text || !len) return err(HL7C_E_ARG, 3);
  const std::string_view t = e->ex->dictionary(static_cast<hl7core::ParsePlanExtractor::StoreBinding::Kind>(kind)).text(index);
  *text = t.data();
  *len = static_cast<int64_t>(t.size());
  return ok();
  });
}

// frugal: ISS-405
hl7c_status hl7c_parse_plan_extractor_set_extras(hl7c_parse_plan_extractor* e, int32_t col) {
  return guard([&]() -> hl7c_status {
  if (!e || e->site) return err(HL7C_E_ARG, 0);
  if (col < 0 && col != HL7C_NO_EXTRAS) return err(HL7C_E_RANGE, col);
  // frugal: ISS-405  HL7C_NO_EXTRAS: the core's kNoExtras (no extras column)
  e->sb.extras_col = col == HL7C_NO_EXTRAS ? hl7core::ParsePlanExtractor::StoreBinding::kNoExtras : static_cast<std::size_t>(col);
  e->extras_set = true;
  ++e->sb.version;   // frugal: ISS-416
  return ok();
  });
}

// frugal: ISS-283
hl7c_status hl7c_parse_plan_extractor_store(hl7c_parse_plan_extractor* e, hl7c_batch* b, const char* msg, int64_t len, const char* row_segment,
                                 int64_t source_offset) {
  return guard([&]() -> hl7c_status {
  return store(e, b, msg, len, row_segment, source_offset);
  });
}

void hl7c_parse_plan_extractor_reset_report(hl7c_parse_plan_extractor* e) {
  guard([&]() -> void {
  if (!e) return;
  if (e->site) e->ex->reset_site_report();   // frugal: ISS-358
  e->rep = hl7core::BatchReport{};
  e->counts = {};
  e->counters_stale = true;
  });
}

// frugal: ISS-269  the extractor's own fold stream debug sink (ParsePlanExtractor::set_debug_log); NULL fn: off
hl7c_status hl7c_parse_plan_extractor_set_debug_log(hl7c_parse_plan_extractor* e, void (*fn)(void* user, const char* line), void* user) {
  return guard([&]() -> hl7c_status {
  if (!e) return err(HL7C_E_ARG, 0);
  if (e->site) e->ex->site_debug_log(fn, user);   // frugal: ISS-358
  else e->ex->set_debug_log(fn, user);
  return ok();
  });
}

// frugal: ISS-224  the extractor counters by name, the shape of hl7c_session_counter: records, rows, typed, extras, then the
// BatchReport visitor (undecoded, escaped_names, dict_full, numbers.*, bad_utf8, time.*: ISS-269)
hl7c_status hl7c_parse_plan_extractor_counter(const hl7c_parse_plan_extractor* e, int32_t i, const char** name, int64_t* value) {
  return guard([&]() -> hl7c_status {
  if (!e) return err(HL7C_E_ARG, 0);
  if (!name) return err(HL7C_E_ARG, 2);
  if (!value) return err(HL7C_E_ARG, 3);
  try {
    if (e->counters_stale) {
      auto& c = e->counters;
      c.clear();
      if (e->site) {   // frugal: ISS-358  the site's counters, as hl7c_session_counter
        hl7core::for_each_counter(e->ex->site_report(), e->ex->site(), [&c](const char* g, std::string_view k, std::int64_t v) {
          c.emplace_back(*g ? std::string(g) + "." + std::string(k) : std::string(k), v);
        });
      } else {
        c.emplace_back("records", e->counts.records);
        c.emplace_back("rows", e->counts.rows);
        c.emplace_back("typed", e->counts.typed);
        c.emplace_back("extras", e->counts.extras);
        hl7core::for_each_counter(e->rep, [&c](const char* g, std::string_view k, std::int64_t v) {
          c.emplace_back(*g ? std::string(g) + "." + std::string(k) : std::string(k), v);
        });
      }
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
  });
}

// ---- ABI 5: bed-centric sessions ----

// frugal: ISS-132
hl7c_status hl7c_site_load(const char* json, int64_t len, hl7c_site** out, hl7c_site_error* error) {
  return guard([&]() -> hl7c_status {
  if (error) {
    error->code = 0;
    error->name = hl7core::site_err_name(hl7core::SiteErr::ok);
    error->offset = 0;
    error->path[0] = '\0';
  }
  if (!out) return err(HL7C_E_ARG, 2);
  *out = nullptr;
  if (!json) return err(HL7C_E_ARG, 0);
  if (auto s = isa_status(error); s.code) return s;   // frugal: ISS-406
  try {
    const std::string_view js = len < 0 ? std::string_view(json) : std::string_view(json, static_cast<std::size_t>(len));
    const hl7core::LoadResult lr = hl7core::load_site(js);
    hl7core::SiteError pe = lr.ok() ? hl7core::check_site(*lr.site) : lr.error;
    if (!pe.ok()) {
      if (error) {
        error->code = static_cast<int32_t>(pe.code);
        error->name = hl7core::site_err_name(pe.code);
        error->offset = static_cast<int64_t>(pe.offset);
        const std::size_t n = std::min(pe.path.size(), sizeof(error->path) - 1);
        std::memcpy(error->path, pe.path.data(), n);
        error->path[n] = '\0';
      }
      return err(HL7C_E_SITE, -1);
    }
    *out = new hl7c_site{lr.site, {}, {}};
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  return ok();
  });
}
void hl7c_site_free(hl7c_site* p) { guard([&]() -> void { delete p; }); }
const char* hl7c_site_name(const hl7c_site* p) { return guard([&]() -> const char* { return p ? p->p->name.c_str() : ""; }); }
const char* hl7c_site_zone(const hl7c_site* p) { return guard([&]() -> const char* { return p && !p->p->tz.fixed ? p->p->tz.zone.c_str() : ""; }); }
// frugal: ISS-245
int32_t hl7c_site_fixed_offset(const hl7c_site* p, int32_t* minutes) {
  return guard([&]() -> int32_t {
  if (!minutes) return 0;
  const bool fx = p && p->p->tz.fixed;
  *minutes = fx ? static_cast<int32_t>(p->p->tz.fixed_offset_minutes) : 0;
  return fx ? 1 : 0;
  });
}
int32_t hl7c_site_kind_count(const hl7c_site* p) { return guard([&]() -> int32_t { return p ? static_cast<int32_t>(p->p->kinds.size()) : 0; }); }

hl7c_status hl7c_site_kind(const hl7c_site* p, int32_t i, hl7c_kind_info* out) {
  return guard([&]() -> hl7c_status {
  if (!p) return err(HL7C_E_ARG, 0);
  if (!out) return err(HL7C_E_ARG, 2);
  if (i < 0 || static_cast<std::size_t>(i) >= p->p->kinds.size()) return err(HL7C_E_RANGE, i);
  const hl7core::KindSpec& k = p->p->kinds[static_cast<std::size_t>(i)];
  out->name = k.name.c_str();
  out->record = k.record.c_str();
  out->family = k.family == hl7core::KindSpec::Family::bed   ? HL7C_FAMILY_BED
                : k.family == hl7core::KindSpec::Family::adt ? HL7C_FAMILY_ADT
                                                             : HL7C_FAMILY_PATIENT;
  out->record_id = k.family == hl7core::KindSpec::Family::patient ? -1 : hl7core::record_id_for_name(k.record);
  return ok();
  });
}

// frugal: ISS-132
hl7c_status hl7c_session_create(const hl7c_site* p, const char* const* kinds, int32_t nkinds, int32_t flags,
                                hl7c_session** out) {
  return guard([&]() -> hl7c_status {
  if (!out) return err(HL7C_E_ARG, 4);
  return hl7c_session_create_limited(p, kinds, nkinds, flags, 0, out);
  });
}
// frugal: ISS-450  max_message_bytes 0: the site's options.max_message_bytes (SiteLayer)
hl7c_status hl7c_session_create_limited(const hl7c_site* p, const char* const* kinds, int32_t nkinds, int32_t flags,
                                        uint64_t max_message_bytes, hl7c_session** out) {
  return guard([&]() -> hl7c_status {
  if (!out) return err(HL7C_E_ARG, 5);
  *out = nullptr;
  if (!p) return err(HL7C_E_ARG, 0);
  if (auto s = isa_status(nullptr); s.code) return s;   // frugal: ISS-406
  if (nkinds < 0 || (nkinds > 0 && !kinds)) return err(HL7C_E_ARG, 1);
  try {
    hl7core::SessionOptions o;
    for (int32_t i = 0; i < nkinds; ++i) {
      if (!kinds[i]) return err(HL7C_E_ARG, 1);
      const hl7core::KindSpec* k = p->p->kind(kinds[i]);
      if (!k || k->family != hl7core::KindSpec::Family::bed) return err(HL7C_E_RANGE, i);
      o.kinds.emplace_back(kinds[i]);
    }
    o.visit_to_bed = (flags & HL7C_SESSION_NO_VISIT_TO_BED) == 0;
    o.adt = (flags & HL7C_SESSION_NO_ADT) == 0;
    o.max_message_bytes = max_message_bytes;
    *out = new hl7c_session(p->p, std::move(o));
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  return ok();
  });
}
void hl7c_session_free(hl7c_session* s) { guard([&]() -> void { delete s; }); }
int32_t hl7c_session_bed_count(const hl7c_session* s) {
  return guard([&]() -> int32_t {
  return s ? static_cast<int32_t>(s->rb.bed_kinds().size()) : 0;   // frugal: ISS-407  outputs() would close the open runs
  });
}
hl7c_status hl7c_session_bed_kind(const hl7c_session* s, int32_t i, const char** name) {
  return guard([&]() -> hl7c_status {
  if (!s) return err(HL7C_E_ARG, 0);
  if (!name) return err(HL7C_E_ARG, 2);
  *name = nullptr;
  if (i < 0 || i >= hl7c_session_bed_count(s)) return err(HL7C_E_RANGE, i);
  *name = s->rb.bed_kinds()[static_cast<std::size_t>(i)].c_str();   // frugal: ISS-407
  return ok();
  });
}

// frugal: ISS-132
hl7c_status hl7c_session_add(hl7c_session* s, const char* msg, int64_t len, int64_t source_offset, hl7c_outcome* out) {
  return guard([&]() -> hl7c_status {
  if (!s) return err(HL7C_E_ARG, 0);
  if (!msg || len < 0) return err(HL7C_E_ARG, 1);
  s->counters_stale = true;
  s->last = s->rb.add(std::string_view(msg, static_cast<std::size_t>(len)), source_offset);   // frugal: ISS-398  guard() maps a throw
  if (out) fill_outcome(s->last, out);
  return ok();
  });
}

// Batch add (the glue bench: one call for n messages from cffi). frugal: ISS-208
hl7c_status hl7c_session_add_many(hl7c_session* s, const char* const* msgs, const size_t* lens, const int64_t* offsets,
                                  size_t n, hl7c_outcome* out) {
  return guard([&]() -> hl7c_status {
  if (!s) return err(HL7C_E_ARG, 0);
  if (n > 0 && (!msgs || !lens)) return err(HL7C_E_ARG, 1);
  for (size_t i = 0; i < n; ++i)
    if (!msgs[i] && lens[i] != 0) return err(HL7C_E_ARG, 1);
  s->counters_stale = true;
  size_t i = 0;
  try {
    if (out) s->many.resize(n);
    for (; i < n; ++i) {
      const auto& o = s->rb.add(std::string_view(msgs[i] ? msgs[i] : "", lens[i]),   // frugal: ISS-415  valid until the next add: copied below
                                offsets ? offsets[i] : static_cast<std::int64_t>(i));
      if (out) {
        s->many[i] = o;
        fill_outcome(s->many[i], out + i);
      }
    }
  } catch (const StoreFailure&) {   // frugal: REQ-084  the message index, as the other failures here
    return err(HL7C_E_STORE, static_cast<std::int64_t>(i));
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, static_cast<std::int64_t>(i));
  } catch (...) {
    return err(HL7C_E_INTERNAL, static_cast<std::int64_t>(i));
  }
  return ok();
  });
}

void hl7c_session_reset_stream(hl7c_session* s) {
  guard([&]() -> void {
  if (s) s->rb.reset_stream();
  });
}

// frugal: ISS-479
void hl7c_session_reset_adt_state(hl7c_session* s) {
  guard([&]() -> void {
  if (!s) return;
  s->rb.reset_adt_state();
  s->counters_stale = true;   // the adt_state gauges change
  });
}

// frugal: ISS-132
hl7c_status hl7c_session_take(hl7c_session* s, hl7c_batch** out, int32_t n) {
  return guard([&]() -> hl7c_status {
  if (!s) return err(HL7C_E_ARG, 0);
  if (!out) return err(HL7C_E_ARG, 1);
  const int32_t nb = hl7c_session_bed_count(s);
  if (n != nb + HL7C_SESSION_TAKE_FIXED) return err(HL7C_E_RANGE, n);  // frugal: ISS-208  one form (ABI 6)
  std::vector<std::unique_ptr<hl7c_batch>> hold;
  s->counters_stale = true;
  try {
    // frugal: ISS-419  every handle is allocated before the session gives its batches up, so an allocation failure loses no rows;
    // after take() only noexcept moves remain
    hold.reserve(static_cast<std::size_t>(n));
    for (int32_t i = 0; i < n; ++i) hold.push_back(std::unique_ptr<hl7c_batch>(new hl7c_batch{hl7core::RecordBatch(std::span<const hl7core::ColumnDesc>{}), {}}));
    hl7core::SessionOutputs o = s->rb.take();
    std::size_t k = 0;
    for (int32_t i = 0; i < nb; ++i) hold[k++]->b = std::move(o.bed[static_cast<std::size_t>(i)]);
    for (const hl7core::SessionFixedOutput& f : hl7core::SessionOutputs::fixed()) hold[k++]->b = std::move(o.*(f.batch));  // frugal: ISS-225
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  for (int32_t i = 0; i < n; ++i) out[i] = hold[static_cast<std::size_t>(i)].release();
  return ok();
  });
}

// frugal: ISS-208
hl7c_status hl7c_session_counter(const hl7c_session* s, int32_t i, const char** name, int64_t* value) {
  return guard([&]() -> hl7c_status {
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
  });
}

void hl7c_session_reset_report(hl7c_session* s) {
  guard([&]() -> void {
  if (!s) return;
  s->rb.reset_report();
  s->counters_stale = true;
  });
}

// frugal: ISS-269  the session's fold stream debug sink (Session::set_debug_log); NULL fn: off
hl7c_status hl7c_session_set_debug_log(hl7c_session* s, void (*fn)(void* user, const char* line), void* user) {
  return guard([&]() -> hl7c_status {
  if (!s) return err(HL7C_E_ARG, 0);
  s->rb.set_debug_log(fn, user);
  return ok();
  });
}

// ---- ABI 10: the ADT store (REQ-084, DES-059) ----

// frugal: REQ-084
hl7c_status hl7c_session_attach_adt_store(hl7c_session* s, const hl7c_adt_store* store, const char* feed, int64_t feed_len, int32_t role,
                                          uint64_t checkpoint_every) {
  return guard([&]() -> hl7c_status {
  if (!s) return err(HL7C_E_ARG, 0);
  return adt_attach(s->rb, s->adt_store, store, feed, feed_len, role, checkpoint_every);
  });
}

// frugal: REQ-084
hl7c_status hl7c_session_set_adt_closed_window(hl7c_session* s, int64_t window_ns) {
  return guard([&]() -> hl7c_status {
  if (!s) return err(HL7C_E_ARG, 0);
  if (window_ns < 0) return err(HL7C_E_ARG, 1);
  s->rb.set_adt_closed_window(window_ns);
  return ok();
  });
}

// frugal: ISS-552
hl7c_status hl7c_session_set_adt_max_groups(hl7c_session* s, int64_t max_groups) {
  return guard([&]() -> hl7c_status {
  if (!s) return err(HL7C_E_ARG, 0);
  if (max_groups < 0) return err(HL7C_E_ARG, 1);
  s->rb.set_adt_max_groups(max_groups);
  return ok();
  });
}

// frugal: REQ-084
hl7c_status hl7c_session_adt_save(hl7c_session* s) {
  return guard([&]() -> hl7c_status {
  if (!s || !s->adt_store) return err(HL7C_E_ARG, 0);
  s->rb.adt_checkpoint();
  return ok();
  });
}

// frugal: REQ-084
hl7c_status hl7c_session_adt_load(hl7c_session* s, int32_t* loaded) {
  return guard([&]() -> hl7c_status {
  if (loaded) *loaded = 0;
  if (!s) return err(HL7C_E_ARG, 0);
  s->counters_stale = true;   // the adt_state gauges change
  return adt_load(s->rb, s->adt_store != nullptr, loaded);
  });
}

// frugal: REQ-084
hl7c_status hl7c_session_adt_position(const hl7c_session* s, hl7c_adt_position* out) {
  return guard([&]() -> hl7c_status {
  if (!s) return err(HL7C_E_ARG, 0);
  return adt_position(s->rb, s->adt_control_id, out);
  });
}

// ---- ABI 7: the site (multi-output) extractor over ParsePlanExtractor::open_site / store_outputs (ISS-358) ----

// frugal: ISS-358
hl7c_status hl7c_parse_plan_extractor_open(const hl7c_site* site, const char* const* outputs, int32_t n, hl7c_parse_plan_extractor** out) {
  return guard([&]() -> hl7c_status {
  if (!out) return err(HL7C_E_ARG, 3);
  *out = nullptr;
  if (!site) return err(HL7C_E_ARG, 0);
  if (auto s = isa_status(nullptr); s.code) return s;   // frugal: ISS-406
  if (n < 0 || (n > 0 && !outputs)) return err(HL7C_E_ARG, 1);
  try {
    std::vector<std::string> names;
    for (int32_t i = 0; i < n; ++i) {
      if (!outputs[i]) return err(HL7C_E_ARG, 1);
      names.emplace_back(outputs[i]);
    }
    auto e = std::make_unique<hl7c_parse_plan_extractor>();
    e->site = true;
    e->own = hl7core::PlanExtractorHolder::site(site->p, names);   // frugal: ISS-554
    e->ex = &e->own->extractor();
    *out = e.release();
  } catch (const hl7core::ParsePlanExtractor::SiteOutputError& x) {   // an unknown or repeated name
    return err(HL7C_E_RANGE, static_cast<std::int64_t>(x.index));
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  return ok();
  });
}

int32_t hl7c_parse_plan_extractor_output_count(const hl7c_parse_plan_extractor* e) {
  return guard([&]() -> int32_t {
  return e && e->site ? static_cast<int32_t>(e->ex->site_outputs().size()) : 0;
  });
}

hl7c_status hl7c_parse_plan_extractor_output_name(const hl7c_parse_plan_extractor* e, int32_t i, const char** name) {
  return guard([&]() -> hl7c_status {
  if (!e || !e->site) return err(HL7C_E_ARG, 0);
  if (!name) return err(HL7C_E_ARG, 2);
  *name = nullptr;
  if (i < 0 || static_cast<std::size_t>(i) >= e->ex->site_outputs().size()) return err(HL7C_E_RANGE, i);
  *name = e->ex->site_outputs()[static_cast<std::size_t>(i)].name.c_str();
  return ok();
  });
}

// frugal: ISS-358  one message into the caller's batches (O5): batches[i] is output i; a reject is in *out, not the status
hl7c_status hl7c_parse_plan_extractor_store_outputs(hl7c_parse_plan_extractor* e, const char* msg, int64_t len, int64_t source_offset,
                                                    hl7c_batch* const* batches, hl7c_outcome* out) {
  return guard([&]() -> hl7c_status {
  if (!e || !e->site) return err(HL7C_E_ARG, 0);
  if (!msg || len < 0) return err(HL7C_E_ARG, 1);
  const std::size_t n = e->ex->site_outputs().size();
  if (!batches) return err(HL7C_E_ARG, 4);
  e->ptrs.clear();
  for (std::size_t i = 0; i < n; ++i) {   // none missing, none twice
    if (!batches[i]) return err(HL7C_E_ARG, 4);
    for (std::size_t j = 0; j < i; ++j)
      if (batches[j] == batches[i]) return err(HL7C_E_ARG, 4);
    e->ptrs.push_back(&batches[i]->b);
  }
  e->counters_stale = true;
  try {
    e->last = e->ex->store_named_outputs(std::string_view(msg, static_cast<std::size_t>(len)), source_offset, e->ptrs);
  } catch (const StoreFailure& x) {   // frugal: REQ-084  as hl7c_session_add
    return err(HL7C_E_STORE, x.code);
  } catch (const std::invalid_argument&) {   // a batch of another record
    return err(HL7C_E_ARG, 4);
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  if (out) fill_outcome(e->last, out);
  return ok();
  });
}

hl7c_status hl7c_parse_plan_extractor_reset_stream(hl7c_parse_plan_extractor* e) {
  return guard([&]() -> hl7c_status {
  if (!e || !e->site) return err(HL7C_E_ARG, 0);
  e->ex->reset_stream();
  return ok();
  });
}

// frugal: ISS-532
hl7c_status hl7c_parse_plan_extractor_reset_adt_state(hl7c_parse_plan_extractor* e) {
  return guard([&]() -> hl7c_status {
  if (!e || !e->site) return err(HL7C_E_ARG, 0);
  e->ex->reset_adt_state();
  return ok();
  });
}

// frugal: REQ-084  the ADT store on a site extractor (as the hl7c_session_* forms)
hl7c_status hl7c_parse_plan_extractor_attach_adt_store(hl7c_parse_plan_extractor* e, const hl7c_adt_store* store, const char* feed,
                                                       int64_t feed_len, int32_t role, uint64_t checkpoint_every) {
  return guard([&]() -> hl7c_status {
  if (!e || !e->site) return err(HL7C_E_ARG, 0);
  return adt_attach(*e->ex, e->adt_store, store, feed, feed_len, role, checkpoint_every);
  });
}

// frugal: REQ-084
hl7c_status hl7c_parse_plan_extractor_set_adt_closed_window(hl7c_parse_plan_extractor* e, int64_t window_ns) {
  return guard([&]() -> hl7c_status {
  if (!e || !e->site) return err(HL7C_E_ARG, 0);
  if (window_ns < 0) return err(HL7C_E_ARG, 1);
  e->ex->set_adt_closed_window(window_ns);
  return ok();
  });
}

// frugal: ISS-552
hl7c_status hl7c_parse_plan_extractor_set_adt_max_groups(hl7c_parse_plan_extractor* e, int64_t max_groups) {
  return guard([&]() -> hl7c_status {
  if (!e || !e->site) return err(HL7C_E_ARG, 0);
  if (max_groups < 0) return err(HL7C_E_ARG, 1);
  e->ex->set_adt_max_groups(max_groups);
  return ok();
  });
}

// frugal: REQ-084
hl7c_status hl7c_parse_plan_extractor_adt_save(hl7c_parse_plan_extractor* e) {
  return guard([&]() -> hl7c_status {
  if (!e || !e->site || !e->adt_store) return err(HL7C_E_ARG, 0);
  e->ex->adt_checkpoint();
  return ok();
  });
}

// frugal: REQ-084
hl7c_status hl7c_parse_plan_extractor_adt_load(hl7c_parse_plan_extractor* e, int32_t* loaded) {
  return guard([&]() -> hl7c_status {
  if (loaded) *loaded = 0;
  if (!e || !e->site) return err(HL7C_E_ARG, 0);
  e->counters_stale = true;
  return adt_load(*e->ex, e->adt_store != nullptr, loaded);
  });
}

// frugal: REQ-084
hl7c_status hl7c_parse_plan_extractor_adt_position(const hl7c_parse_plan_extractor* e, hl7c_adt_position* out) {
  return guard([&]() -> hl7c_status {
  if (!e || !e->site) return err(HL7C_E_ARG, 0);
  return adt_position(*e->ex, e->adt_control_id, out);
  });
}

// ---- Message (ABI 8): the core Message and field_part over the caller's buffer ----

// frugal: REQ-077, ISS-432
hl7c_status hl7c_message_create(hl7c_message** out) {
  return guard([&]() -> hl7c_status {
  if (!out) return err(HL7C_E_ARG, 0);
  *out = nullptr;
  if (auto s = isa_status(nullptr); s.code) return s;   // frugal: ISS-406
  *out = new hl7c_message();
  return ok();
  });
}

void hl7c_message_free(hl7c_message* m) { guard([&]() -> void { delete m; }); }

// frugal: REQ-077, ISS-432
hl7c_status hl7c_message_parse(hl7c_message* m, const char* buf, int64_t len, int32_t flags) {
  return guard([&]() -> hl7c_status {
  if (!m) return err(HL7C_E_ARG, 0);
  if (!buf) return err(HL7C_E_ARG, 1);
  if (len < 0) return err(HL7C_E_ARG, 2);
  if (flags & ~HL7C_MESSAGE_NO_ESCAPE_SCAN) return err(HL7C_E_ARG, 3);
  const hl7core::Status s = hl7core::parse(std::string_view(buf, static_cast<std::size_t>(len)), m->m,
                                           hl7core::ParseOptions{(flags & HL7C_MESSAGE_NO_ESCAPE_SCAN) == 0});
  m->last = s.code;
  return s.ok() ? ok() : err(HL7C_E_PARSE, static_cast<int64_t>(s.pos));
  });
}

int32_t hl7c_message_error(const hl7c_message* m) {
  return guard([&]() -> int32_t { return m ? static_cast<int32_t>(m->last) : 0; });
}

int64_t hl7c_message_segment_count(const hl7c_message* m) {
  return guard([&]() -> int64_t { return m ? static_cast<int64_t>(m->m.segment_count()) : 0; });
}

hl7c_status hl7c_message_body(const hl7c_message* m, hl7c_span* out) {
  return guard([&]() -> hl7c_status {
  if (!m) return err(HL7C_E_ARG, 0);
  if (!out) return err(HL7C_E_ARG, 1);
  const std::string_view v = m->m.segment_count() ? m->m.body() : std::string_view{};
  *out = hl7c_span{v.data(), static_cast<int64_t>(v.size()), 1};
  return ok();
  });
}

hl7c_status hl7c_message_segment_name(const hl7c_message* m, int64_t seg, hl7c_span* out) {
  return guard([&]() -> hl7c_status {
  if (!m) return err(HL7C_E_ARG, 0);
  if (!out) return err(HL7C_E_ARG, 2);
  const std::string_view v = seg < 0 ? std::string_view{} : m->m.segment_name(static_cast<std::size_t>(seg));
  *out = hl7c_span{v.data(), static_cast<int64_t>(v.size()), 1};
  return ok();
  });
}

// frugal: REQ-077, ISS-432
hl7c_status hl7c_message_find_segment(const hl7c_message* m, const char* name, int64_t from, int64_t* index) {
  return guard([&]() -> hl7c_status {
  if (!m) return err(HL7C_E_ARG, 0);
  std::uint32_t tag = 0;
  if (!pack_tag(name, tag)) return err(HL7C_E_ARG, 1);
  if (from < 0) return err(HL7C_E_RANGE, from);
  if (!index) return err(HL7C_E_ARG, 3);
  const std::size_t i = m->m.find_segment(tag, static_cast<std::size_t>(from));
  *index = i == SIZE_MAX ? -1 : static_cast<int64_t>(i);
  return ok();
  });
}

int32_t hl7c_message_field_count(const hl7c_message* m, int64_t seg) {
  return guard([&]() -> int32_t {
  return m && seg >= 0 ? static_cast<int32_t>(m->m.field_count(static_cast<std::size_t>(seg))) : 0;
  });
}

// frugal: REQ-077, ISS-432
hl7c_status hl7c_message_get(const hl7c_message* m, int64_t seg, int32_t field, int32_t rep, int32_t comp, int32_t sub,
                             hl7c_span* out) {
  return guard([&]() -> hl7c_status {
  if (!m) return err(HL7C_E_ARG, 0);
  if (!out) return err(HL7C_E_ARG, 6);
  for (const int32_t v : {field, rep, comp, sub})
    if (v < 0) return err(HL7C_E_RANGE, v);
  const std::string_view v = seg < 0 ? std::string_view{}
                                     : hl7core::field_part(m->m, static_cast<std::size_t>(seg), static_cast<std::size_t>(field),
                                                           static_cast<std::size_t>(rep), static_cast<std::size_t>(comp),
                                                           static_cast<std::size_t>(sub));
  *out = hl7c_span{v.data(), static_cast<int64_t>(v.size()), 1};
  return ok();
  });
}

// ---- Validation (ABI 8): the core Validator over a parsed hl7c_message ----

// frugal: REQ-076, DES-058
hl7c_status hl7c_validate_create(hl7c_validator** out) {
  return guard([&]() -> hl7c_status {
  if (!out) return err(HL7C_E_ARG, 0);
  *out = nullptr;
  if (auto s = isa_status(nullptr); s.code) return s;   // frugal: ISS-406
  *out = new hl7c_validator();
  return ok();
  });
}

void hl7c_validate_free(hl7c_validator* v) { guard([&]() -> void { delete v; }); }

// frugal: REQ-076, DES-058
int32_t hl7c_validate_severity(int32_t code) {
  return guard([&]() -> int32_t {
  if (code < 0 || static_cast<std::size_t>(code) >= hl7core::kValidationCodeCount) return -1;
  return static_cast<int32_t>(hl7core::validation_severity(static_cast<std::uint8_t>(code)));
  });
}

// frugal: REQ-076, DES-058
hl7c_status hl7c_validate_message(const hl7c_validator* v, const hl7c_message* m, uint64_t* counts, int32_t ncounts,
                                  hl7c_validate_issue* issues, int64_t cap, int64_t* kept) {
  return guard([&]() -> hl7c_status {
  if (!v) return err(HL7C_E_ARG, 0);
  if (!m || m->m.segment_count() == 0) return err(HL7C_E_ARG, 1);
  if (!counts && ncounts > 0) return err(HL7C_E_ARG, 2);
  if (ncounts < 0) return err(HL7C_E_ARG, 3);
  if (cap < 0 || (!issues && cap > 0)) return err(HL7C_E_ARG, 4);
  hl7core::ValidationReport r;
  r.issues = std::span<hl7core::ValidationIssue>(reinterpret_cast<hl7core::ValidationIssue*>(issues), static_cast<std::size_t>(cap));
  v->v.validate(m->m, r);
  for (int32_t i = 0; i < ncounts; ++i)
    counts[i] = static_cast<std::size_t>(i) < hl7core::kValidationCodeCount ? r.counts[static_cast<std::size_t>(i)] : 0;
  if (kept) *kept = static_cast<int64_t>(r.kept);
  return ok();
  });
}

// frugal: ISS-556  core's TimeFormatter (the site's, built once; UTC: one static) over the caller's arrays
static_assert(HL7C_TIME_TEXT_MAX == hl7core::TimeFormatter::kTextMax);
hl7c_status hl7c_format_time(const hl7c_site* site, const int64_t* ns, int64_t n, int32_t style, int32_t zone, char* buf, int64_t cap,
                             int64_t* offsets) {
  return guard([&]() -> hl7c_status {
  if (n < 0) return err(HL7C_E_ARG, 2);
  if (n > 0 && !ns) return err(HL7C_E_ARG, 1);
  if (style != HL7C_TIME_ISO && style != HL7C_TIME_HL7) return err(HL7C_E_ARG, 3);
  if (zone != HL7C_TIME_ZONE_SITE && zone != HL7C_TIME_ZONE_UTC) return err(HL7C_E_ARG, 4);
  if (cap < 0) return err(HL7C_E_ARG, 6);
  if (cap > 0 && !buf) return err(HL7C_E_ARG, 5);
  if (!offsets) return err(HL7C_E_ARG, 7);
  static const hl7core::TimeFormatter utc(nullptr);
  const hl7core::TimeFormatter* f = &utc;
  if (site && zone == HL7C_TIME_ZONE_SITE) {
    std::call_once(site->fmt_once, [site] { site->fmt = std::make_unique<hl7core::TimeFormatter>(&site->p->tz); });
    f = site->fmt.get();
  }
  const auto st = style == HL7C_TIME_HL7 ? hl7core::TimeStyle::hl7 : hl7core::TimeStyle::iso;
  char tmp[hl7core::TimeFormatter::kTextMax];
  offsets[0] = 0;
  int64_t at = 0;
  for (int64_t i = 0; i < n; ++i) {
    const auto len = static_cast<int64_t>(f->format(ns[i], st, tmp));
    if (len > cap - at) return err(HL7C_E_RANGE, i);
    if (len) std::memcpy(buf + at, tmp, static_cast<std::size_t>(len));
    at += len;
    offsets[i + 1] = at;
  }
  return ok();
  });
}

}  // extern "C"
