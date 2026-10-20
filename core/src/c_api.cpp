#include "hl7core/hl7core_c.h"

#include <cstring>
#include <new>
#include <stdexcept>

#include "hl7core/batch.hpp"
#include "hl7core/fixtures.hpp"

// frugal: DES-013
struct hl7c_batch {
  hl7core::RecordBatch b;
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
    *out = new hl7c_batch{fixture ? hl7core::fixture_batch(kind, seed) : hl7core::RecordBatch(kind)};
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

}  // extern "C"
