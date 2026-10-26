// Engine router, levels 1 and 2 (D11, REQ-055): which value engine decodes a field, from OBX.2 for OBX.5 (level 1) and from the
// HL7 version, segment and field number (level 2, generated tables, tools/gen_field_engines.py). Level 0 (profile value_rules) is
// Resolver::engine_for in recipe.hpp. Opt-in extraction layer: parse(), the tokenizer and the index never call it.
#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>

#include "hl7core/engine.hpp"
#include "hl7core/generated/field_engines.hpp"

namespace hl7core {

// Index into generated::kFieldEngineVersions for an MSH-12 text ("2.5.1", "2.5.1^x" -> v251); an empty or unknown version gives
// the 2.5.1 table (the last one when the build has no 2.5.1).
// frugal: DES-041
inline unsigned router_version_index(std::string_view msh12) {
  char want[8] = {'v'};
  std::size_t n = 1;
  for (const char c : msh12) {
    if (c == '.') continue;
    if (c < '0' || c > '9' || n + 1 >= sizeof want) break;
    want[n++] = c;
  }
  const std::string_view w(want, n);
  unsigned fallback = generated::kFieldEngineVersionCount - 1;
  for (unsigned i = 0; i < generated::kFieldEngineVersionCount; ++i) {
    if (w == generated::kFieldEngineVersions[i]) return i;
    if (std::string_view(generated::kFieldEngineVersions[i]) == "v251") fallback = i;
  }
  return fallback;
}

// OBX.5 is typed by the OBX.2 of its segment, never by content. NM NA SN NR MA CQ -> f32; DT DTM TS -> dt; every other code
// (ST, CWE, CE, TX, FT, ED, MO and CP until a decimal engine exists), empty or unknown -> none.
// frugal: DES-041
inline EngineId obx_engine(std::string_view obx2) {
  if (obx2 == "NM" || obx2 == "NA" || obx2 == "SN" || obx2 == "NR" || obx2 == "MA" || obx2 == "CQ") return EngineId::f32;
  if (obx2 == "DT" || obx2 == "DTM" || obx2 == "TS") return EngineId::dt;
  return EngineId::none;
}

// Level 1 for any other field: the generated (version, segment tag, field) entry; none when the field has no engine. `component`
// (optional) receives the component the engine applies to (0 = the whole field; CQ, MO, TS name component 1).
// frugal: DES-041
inline EngineId field_engine(unsigned version_index, std::uint32_t tag, std::uint32_t field, unsigned* component = nullptr) {
  const auto* b = generated::kFieldEngines;
  const auto* e = b + sizeof generated::kFieldEngines / sizeof *b;
  const std::uint32_t bit = 1u << version_index;
  // sorted by (tag, field, engine, component): binary search the (tag, field) range, then scan it
  const auto* lo = b;
  for (std::size_t len = static_cast<std::size_t>(e - b); len > 0;) {
    const std::size_t h = len / 2;
    const auto& r = lo[h];
    if (r.tag < tag || (r.tag == tag && r.field < field)) {
      lo += h + 1;
      len -= h + 1;
    } else {
      len = h;
    }
  }
  for (; lo != e && lo->tag == tag && lo->field == field; ++lo) {
    if (!(lo->versions & bit)) continue;
    if (component) *component = lo->component;
    const EngineId id = lo->engine < kEngineIdCount ? static_cast<EngineId>(lo->engine) : EngineId::none;
    return engine_instantiated(id) ? id : EngineId::none;   // dec (7) is reserved, not built
  }
  return EngineId::none;
}

}  // namespace hl7core
