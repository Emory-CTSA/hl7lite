// Engine router, levels 1 and 2 (D11, REQ-055): which value engine decodes a field, from OBX.2 for OBX.5 (level 1) and from the
// HL7 version, segment and field number (level 2, generated tables, tools/gen_field_engines.py). Level 0 (profile value_rules) is
// Resolver::engine_for in recipe.hpp. Opt-in extraction layer: parse(), the tokenizer and the index never call it.
#pragma once

#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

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

// ===== D14/D15 plan tables (REQ-064, DES-044): the H7FE2 file, its runtime builder and the built-in view =====================
// A plan is a short list of PlanEntry {comp, sub, engine, target}: comp 0 = the engine streams the whole field; comp c / sub s =
// component c / subcomponent s (sub 0 = the component text with its subcomponents). A field entry of the table is one plan id.
// Plans that use an engine that is not built (dec, i64, tod, code, cmp, date32, b64) resolve to the empty plan. File layout and the
// perfect hash: tools/gen_field_engines.py. Level 2 (and level 1 through OBX.2) of the router; slicing a field is slicer.hpp.

struct PlanEntry {
  std::uint8_t comp = 0, sub = 0, engine = 0, target = 0;   // engine: EngineId value, 255 = not in engine_ids.yaml; target: index into kRoutingTargets
};
static_assert(sizeof(PlanEntry) == 4);
inline constexpr std::uint8_t kUnbuiltEngine = 255;
inline constexpr unsigned kRoutingMaxField = 96;

// A resolved plan: empty (n == 0) for the none plan and for every plan with an unbuilt engine. `id` is the table's plan id (255: a
// plan made from a profile `engine` key, see ValueRule).
struct PlanRef {
  const PlanEntry* e = nullptr;
  std::uint8_t n = 0, id = 0;
  bool none() const { return n == 0; }
  const PlanEntry* begin() const { return e; }
  const PlanEntry* end() const { return e + n; }
  // The engine of a plan with exactly one entry (Resolver::engine_for), else none.
  EngineId single_engine() const { return n == 1 && e[0].engine < kEngineIdCount ? static_cast<EngineId>(e[0].engine) : EngineId::none; }
};

enum class RoutingErr : std::uint8_t { ok, truncated, bad_magic, bad_hash, bad_layout };
const char* routing_err_name(RoutingErr e);   // fixed ASCII

// Build input (and the decoded form of a table, RoutingTable::spec()). Plan ids are positions in `plans`; plan 0 is `none`.
struct RoutingPlanSpec {
  std::string name;   // ASCII, at most 16 bytes
  std::vector<PlanEntry> entries;
  bool unbuilt = false, narrowing = false;
};
struct RoutingSegSpec {
  std::uint32_t tag = 0;                                          // segment_tag packing, non-zero
  std::vector<std::pair<unsigned, std::uint8_t>> fields;         // (field 1..96, plan id); none entries may be left out
};
struct RoutingVersionSpec {
  std::string name;                                               // at most 16 bytes, "v251"
  std::vector<RoutingSegSpec> segs;
  std::vector<std::pair<std::uint32_t, std::uint8_t>> types;     // (packed type name, plan id)
};
struct RoutingSpec {
  std::vector<RoutingPlanSpec> plans;
  std::vector<RoutingVersionSpec> versions;
};

// Packs up to four ASCII characters like segment_tag(); 0 for an empty or longer name.
inline std::uint32_t routing_key(std::string_view s) {
  if (s.empty() || s.size() > 4) return 0;
  std::uint32_t k = 0;
  for (std::size_t i = 0; i < s.size(); ++i) k |= static_cast<std::uint32_t>(static_cast<unsigned char>(s[i])) << (8 * i);
  return k;
}

// Writes the H7FE2 bytes of `spec` (same bytes as tools/gen_field_engines.py for the same content). Errors: bad_layout (a width
// does not fit, a key is zero or repeated, a plan id is out of range, a name is too long).
RoutingErr build_routing(const RoutingSpec& spec, std::vector<std::uint8_t>& out);

// frugal: DES-044
// frugal: REQ-064
// Immutable view of an H7FE2 table. load() checks everything a lookup relies on (magic, SHA-256 trailer, every offset, every plan
// id, every pool run), so a table that loads cannot make a lookup read outside it. Thread-safe once built.
class RoutingTable {
 public:
  RoutingTable() = default;
  RoutingTable(const RoutingTable&) = delete;   // plan refs point into the table
  RoutingTable& operator=(const RoutingTable&) = delete;
  RoutingTable(RoutingTable&&) = default;
  RoutingTable& operator=(RoutingTable&&) = default;
  // `copy` false: the caller keeps `bytes` alive and unchanged for the table's lifetime.
  static RoutingErr load(std::span<const std::uint8_t> bytes, RoutingTable& out, bool copy = true);
  static const RoutingTable& builtin();   // generated/routing_tables.hpp

  bool empty() const { return vers_.empty(); }
  std::span<const std::uint8_t> bytes() const { return {b_, n_}; }
  unsigned version_count() const { return static_cast<unsigned>(vers_.size()); }
  std::string_view version_name(unsigned v) const { return v < vers_.size() ? std::string_view(vers_[v].name) : std::string_view(); }
  // Table for an MSH-12 text ("2.5.1", "2.5.1^x" -> v251); empty or unknown gives v251 (the last one if the table has none).
  unsigned version_index(std::string_view msh12) const;

  unsigned plan_count() const { return static_cast<unsigned>(plans_.size()); }
  std::string_view plan_name(unsigned id) const { return id < plans_.size() ? std::string_view(plans_[id].name) : std::string_view(); }
  int plan_id(std::string_view name) const;   // -1 when unknown
  bool plan_unbuilt(unsigned id) const { return id < plans_.size() && plans_[id].unbuilt; }
  bool plan_narrowing(unsigned id) const { return id < plans_.size() && plans_[id].narrowing; }
  PlanRef plan(unsigned id) const { return id < plans_.size() ? plans_[id].ref : PlanRef{}; }

  // Segment entry of a version (null when the segment has no parsed field), then a field of it: the plan id (0 = none).
  // Fetch the entry once per segment when several fields of it are looked up.
  const std::uint8_t* seg_entry(unsigned v, std::uint32_t tag) const {
    if (v >= vers_.size() || tag == 0) return nullptr;
    const Ver& r = vers_[v];
    return probe(r.seg_off, r.seg_m, r.seg_nb, kSegEnt, tag);
  }
  std::uint8_t entry_plan_id(const std::uint8_t* ent, unsigned field) const {
    if (!ent || field < 1 || field > kRoutingMaxField) return 0;
    std::uint16_t fs;
    std::memcpy(&fs, ent + 4, 2);
    const unsigned bit = field - 1;
    if (bit < 64) {
      std::uint64_t lo;
      std::memcpy(&lo, ent + 8, 8);
      if (!(lo >> bit & 1)) return 0;
      return pool_[fs + std::popcount(lo & ((std::uint64_t{1} << bit) - 1))];
    }
    std::uint32_t hi;
    std::memcpy(&hi, ent + 16, 4);
    const unsigned b = bit - 64;
    if (!(hi >> b & 1)) return 0;
    return pool_[fs + ent[6] + std::popcount(hi & ((std::uint32_t{1} << b) - 1))];
  }
  std::uint8_t field_plan_id(unsigned v, std::uint32_t tag, unsigned field) const { return entry_plan_id(seg_entry(v, tag), field); }
  // frugal: DES-041
  PlanRef engine_plan(unsigned v, std::uint32_t tag, unsigned field) const { return plan(field_plan_id(v, tag, field)); }
  // Type name (OBX.2 or a data type) -> plan id / plan through the version's packed type hash (R11).
  std::uint8_t type_plan_id(unsigned v, std::string_view type) const {
    const std::uint32_t k = routing_key(type);
    if (v >= vers_.size() || k == 0) return 0;
    const Ver& r = vers_[v];
    const std::uint8_t* at = probe(r.typ_off, r.typ_m, r.typ_nb, kTypeEnt, k);
    return at ? at[4] : 0;
  }
  PlanRef type_plan(unsigned v, std::string_view type) const { return plan(type_plan_id(v, type)); }

  RoutingSpec spec() const;   // the decoded content, for a site table that extends this one (build_routing)

 private:
  static constexpr std::size_t kSegEnt = 20, kTypeEnt = 5;
  struct Ver {
    std::string name;
    std::uint32_t seg_off = 0, typ_off = 0;
    std::uint16_t seg_m = 0, seg_nb = 0, typ_m = 0, typ_nb = 0;
  };
  struct Plan {
    std::string name;
    PlanRef ref;
    bool unbuilt = false, narrowing = false;
  };
  static std::uint32_t mix(std::uint32_t x) {
    x *= 0x9E3779B1u;
    x ^= x >> 15;
    x *= 0x85EBCA77u;
    return x ^ (x >> 13);
  }
  const std::uint8_t* probe(std::uint32_t off, std::uint32_t m, std::uint32_t nb, std::size_t esz, std::uint32_t key) const {
    if (m == 0) return nullptr;
    std::uint16_t d;
    std::memcpy(&d, b_ + off + m * esz + 2 * (mix(key ^ 0x5BD1E995u) % nb), 2);
    const std::uint8_t* at = b_ + off + esz * (mix(key + d * 0x9E3779B1u) % m);
    std::uint32_t k;
    std::memcpy(&k, at, 4);
    return k == key ? at : nullptr;
  }

  std::vector<std::uint8_t> own_;
  const std::uint8_t* b_ = nullptr;
  std::size_t n_ = 0;
  const std::uint8_t* pool_ = nullptr;
  std::vector<Ver> vers_;
  std::vector<Plan> plans_;
  std::vector<PlanEntry> entries_;
};

// The built-in tables. An unknown version, tag, field or type gives the empty plan.
inline unsigned routing_version_index(std::string_view msh12) { return RoutingTable::builtin().version_index(msh12); }
// frugal: DES-041
inline PlanRef engine_plan(unsigned version, std::uint32_t tag, unsigned field) { return RoutingTable::builtin().engine_plan(version, tag, field); }
// OBX.5 by the OBX.2 type name (R11); the empty plan for a type with no plan (ST, CWE, ...) and for plans with an unbuilt engine.
// frugal: DES-041
inline PlanRef obx5_plan(unsigned version, std::string_view obx2) { return RoutingTable::builtin().type_plan(version, obx2); }

}  // namespace hl7core
