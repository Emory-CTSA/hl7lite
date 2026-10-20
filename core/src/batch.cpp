#include "hl7core/batch.hpp"

#include <cfloat>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <string>

namespace hl7core {
namespace {

constexpr ColumnDesc kItemTemplate{"item", HL7C_T_BOOL, HL7C_T_BOOL, false};

[[noreturn]] void bad(const char* what, std::size_t c) {
  throw std::logic_error(std::string(what) + " (column " + std::to_string(c) + ")");
}

Column make_column(const ColumnDesc& d, ReserveHint h) {
  Column col;
  col.desc = d;
  const auto rows = static_cast<std::size_t>(h.rows);
  if (d.nullable && rows) col.validity.reserve(rows / 8 + 1);
  if (d.type == HL7C_T_LIST) {
    col.offsets = {0};
    col.offsets.reserve(rows + 1);
    ColumnDesc item = kItemTemplate;
    item.type = item.elem = d.elem;
    col.children.push_back(make_column(item, {h.rows * h.avg_items, h.avg_bytes, 0}));
  } else if (d.type == HL7C_T_EXTRAS) {
    col.offsets = {0};
    col.offsets.reserve(rows + 1);
    for (const auto& e : schema::extra_columns)
      col.children.push_back(make_column(e, {h.rows * h.avg_items, h.avg_bytes, 0}));
  } else if (is_varlen(d.type)) {
    col.offsets = {0};
    col.offsets.reserve(rows + 1);
    col.data.reserve(rows * static_cast<std::size_t>(h.avg_bytes));
  } else {
    col.data.reserve(rows * fixed_width(d.type));
  }
  return col;
}

inline void push_validity(Column& c, bool valid) {
  if (!c.desc.nullable) return;
  if (c.length % 8 == 0) c.validity.push_back(0);
  if (valid) c.validity.back() = static_cast<std::uint8_t>(c.validity.back() | (1u << (c.length % 8)));
}

template <class T>
inline void store(Column& c, T v) {
  const auto* p = reinterpret_cast<const std::uint8_t*>(&v);
  c.data.insert(c.data.end(), p, p + sizeof(T));
}

bool int_fits(hl7c_type t, std::int64_t v) {
  switch (t) {
    case HL7C_T_BOOL: return v == 0 || v == 1;
    case HL7C_T_INT8: return v >= INT8_MIN && v <= INT8_MAX;
    case HL7C_T_INT16: return v >= INT16_MIN && v <= INT16_MAX;
    case HL7C_T_INT32: return v >= INT32_MIN && v <= INT32_MAX;
    case HL7C_T_INT64: case HL7C_T_TIMESTAMP_NS: return true;
    default: return false;
  }
}

float narrow(double v) {  // out-of-range finite doubles become inf (a plain cast would be undefined)
  if (v != v) return static_cast<float>(v);
  if (v > FLT_MAX) return std::numeric_limits<float>::infinity();
  if (v < -FLT_MAX) return -std::numeric_limits<float>::infinity();
  return static_cast<float>(v);
}

void put_null(Column& c, std::size_t idx) {
  if (!c.desc.nullable) bad("null in a non-nullable column", idx);
  push_validity(c, false);
  switch (c.desc.type) {
    case HL7C_T_LIST: case HL7C_T_EXTRAS: c.offsets.push_back(c.children[0].length); break;
    case HL7C_T_STRING: case HL7C_T_BYTES: c.offsets.push_back(static_cast<std::int64_t>(c.data.size())); break;
    default: c.data.insert(c.data.end(), fixed_width(c.desc.type), 0); break;
  }
  ++c.length;
}

void put_int(Column& c, std::size_t idx, std::int64_t v) {
  if (!int_fits(c.desc.type, v)) bad("integer does not fit the column type", idx);
  push_validity(c, true);
  switch (c.desc.type) {
    case HL7C_T_BOOL: store<std::uint8_t>(c, static_cast<std::uint8_t>(v)); break;
    case HL7C_T_INT8: store<std::int8_t>(c, static_cast<std::int8_t>(v)); break;
    case HL7C_T_INT16: store<std::int16_t>(c, static_cast<std::int16_t>(v)); break;
    case HL7C_T_INT32: store<std::int32_t>(c, static_cast<std::int32_t>(v)); break;
    default: store<std::int64_t>(c, v); break;
  }
  ++c.length;
}

void put_f64(Column& c, std::size_t idx, double v) {
  if (c.desc.type != HL7C_T_FLOAT64 && c.desc.type != HL7C_T_FLOAT32) bad("not a float column", idx);
  push_validity(c, true);
  if (c.desc.type == HL7C_T_FLOAT64) store<double>(c, v);
  else store<float>(c, narrow(v));
  ++c.length;
}

void put_bytes(Column& c, std::size_t idx, std::string_view v) {
  if (!is_varlen(c.desc.type)) bad("not a string/bytes column", idx);
  if (c.desc.type == HL7C_T_STRING && !valid_utf8(v)) bad("invalid UTF-8", idx);
  push_validity(c, true);
  c.data.insert(c.data.end(), v.begin(), v.end());
  c.offsets.push_back(static_cast<std::int64_t>(c.data.size()));
  ++c.length;
}

}  // namespace

bool valid_utf8(std::string_view s) {
  const auto* p = reinterpret_cast<const std::uint8_t*>(s.data());
  const auto* end = p + s.size();
  std::uint32_t cp;
  while (p < end) {
    const int n = utf8_decode(p, end, cp);
    if (!n) return false;
    p += n;
  }
  return true;
}

// frugal: DES-013
// frugal: REQ-022
RecordBatch::RecordBatch(std::span<const ColumnDesc> cols, ReserveHint hint) {
  cols_.reserve(cols.size());
  for (const auto& d : cols) cols_.push_back(make_column(d, hint));
}

RecordBatch::RecordBatch(int kind, ReserveHint hint) : kind_(kind) {
  if (kind < 0 || kind >= HL7C_KIND_COUNT) throw std::out_of_range("kind " + std::to_string(kind));
  const auto& k = schema::kinds[kind];
  cols_.reserve(k.column_count);
  for (std::size_t i = 0; i < k.column_count; ++i) cols_.push_back(make_column(k.columns[i], hint));
}

void RecordBatch::append_null(std::size_t c) { put_null(cols_.at(c), c); }
void RecordBatch::append_int(std::size_t c, std::int64_t v) { put_int(cols_.at(c), c, v); }
void RecordBatch::append_f64(std::size_t c, double v) { put_f64(cols_.at(c), c, v); }
void RecordBatch::append_bytes(std::size_t c, std::string_view v) { put_bytes(cols_.at(c), c, v); }

void RecordBatch::list_push_int(std::size_t c, std::int64_t v) {
  Column& col = cols_.at(c);
  if (col.desc.type != HL7C_T_LIST) bad("not a list column", c);
  put_int(col.children[0], c, v);
}
void RecordBatch::list_push_f64(std::size_t c, double v) {
  Column& col = cols_.at(c);
  if (col.desc.type != HL7C_T_LIST) bad("not a list column", c);
  put_f64(col.children[0], c, v);
}
void RecordBatch::list_push_bytes(std::size_t c, std::string_view v) {
  Column& col = cols_.at(c);
  if (col.desc.type != HL7C_T_LIST) bad("not a list column", c);
  put_bytes(col.children[0], c, v);
}
void RecordBatch::list_push_extra(std::size_t c, std::string_view segment, std::int32_t set_id, std::int32_t field,
                                  std::int32_t repetition, std::int32_t component, std::int32_t subcomponent,
                                  std::string_view raw) {
  Column& col = cols_.at(c);
  if (col.desc.type != HL7C_T_EXTRAS) bad("not an extras column", c);
  auto& ch = col.children;
  put_bytes(ch[0], c, segment);
  put_int(ch[1], c, set_id);
  put_int(ch[2], c, field);
  put_int(ch[3], c, repetition);
  put_int(ch[4], c, component);
  put_int(ch[5], c, subcomponent);
  put_bytes(ch[6], c, raw);
}
void RecordBatch::end_list(std::size_t c) {
  Column& col = cols_.at(c);
  if (col.desc.type != HL7C_T_LIST && col.desc.type != HL7C_T_EXTRAS) bad("not a list column", c);
  push_validity(col, true);
  col.offsets.push_back(col.children[0].length);
  ++col.length;
}

void RecordBatch::end_row() {
  for (std::size_t i = 0; i < cols_.size(); ++i)
    if (cols_[i].length != rows_ + 1) bad("column missing a value or given more than one in this row", i);
  ++rows_;
}

}  // namespace hl7core
