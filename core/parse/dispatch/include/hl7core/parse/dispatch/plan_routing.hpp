// Engine router, levels 1 and 2 (D11, REQ-055): which value engine decodes a field, from OBX.2 for OBX.5 (level 1) and from the
// HL7 version, segment and field number (level 2, generated tables, tools/codegen/gen_routing_tables.py). Level 0 (profile value_rules) is
// Resolver::plan_for in recipe.hpp. Opt-in extraction layer: parse(), the tokenizer and the index never call it.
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

#include "hl7core/parse/dispatch/engines/registry.hpp"
#include "hl7core/parse/parsers/message.hpp"   // pack_segment_tag

namespace hl7core {

// ===== D14/D15 plan tables (REQ-064, DES-044): the H7FE2 file, its runtime builder and the built-in view =====================
// A plan is a short list of ParsePlanEntry {comp, sub, engine, target}: comp 0 = the engine streams the whole field; comp c / sub s =
// component c / subcomponent s (sub 0 = the component text with its subcomponents). A field entry of the table is one plan id.
// Plans that use an engine that is not built (dec, i64, tod, code, cmp, date32, b64) resolve to the empty plan. File layout and the
// perfect hash: tools/codegen/gen_routing_tables.py. Level 2 (and level 1 through OBX.2) of the router; slicing a field is slicer.hpp.

struct ParsePlanEntry {
  std::uint8_t comp = 0, sub = 0, engine = 0, target = 0;   // engine: EngineId value, 255 = not in engine_ids.yaml; target: index into kPlanRoutingTargets
};
static_assert(sizeof(ParsePlanEntry) == 4);
inline constexpr std::uint8_t kUnbuiltEngine = 255;
inline constexpr unsigned kPlanRoutingMaxField = 96;

// A resolved plan: empty (n == 0) for the none plan and for every plan with an unbuilt engine. `id` is the table's plan id (255: a
// plan made from a profile `engine` key, see ValueRule).
// `shape` is the slicer's dispatch (parse_plan_shape): 0 = not classified (slice_field classifies per call).
enum : std::uint8_t { kShapeUnknown = 0, kShapeC1 = 1, kShapeStream = 2, kShapeMixed = 3, kShapeA = 4 };   // A: no whole-field entry; maxc in ParsePlanRef
inline std::uint8_t parse_plan_shape(const ParsePlanEntry* e, unsigned n) {
  bool c1 = true, stream = true, any0 = false;
  for (unsigned i = 0; i < n; ++i) {
    c1 = c1 && e[i].comp == 1 && e[i].sub == 0;
    stream = stream && e[i].comp == 0;
    any0 = any0 || e[i].comp == 0;
  }
  return n == 0 ? kShapeMixed : c1 ? kShapeC1 : stream ? kShapeStream : any0 ? kShapeMixed : kShapeA;
}
inline std::uint8_t parse_plan_maxc(const ParsePlanEntry* e, unsigned n) {
  unsigned m = 0;
  for (unsigned i = 0; i < n; ++i) m = e[i].comp > m ? e[i].comp : m;
  return static_cast<std::uint8_t>(m);
}
struct ParsePlanRef {
  const ParsePlanEntry* e = nullptr;
  std::uint8_t n = 0, id = 0, shape = kShapeUnknown, maxc = 0;
  bool none() const { return n == 0; }
  const ParsePlanEntry* begin() const { return e; }
  const ParsePlanEntry* end() const { return e + n; }
  // The engine of a plan with exactly one entry else none.
  EngineId single_engine() const { return n == 1 && e[0].engine < kEngineIdCount ? static_cast<EngineId>(e[0].engine) : EngineId::none; }
};

// frugal: ISS-268
// A start/end time role of a segment field (DES-049 rule 5): data of the H7FE2 role block; the engines do not read it.
enum class TimeRoleKind : std::uint8_t { start = 1, end = 2 };
struct TimeRole {
  std::uint32_t tag = 0;   // plan_routing_key packing of the segment name
  std::uint8_t field = 0;  // 1..kPlanRoutingMaxField
  TimeRoleKind role = TimeRoleKind::start;
};

enum class PlanRoutingErr : std::uint8_t { ok, truncated, bad_magic, bad_hash, bad_layout };
const char* plan_routing_err_name(PlanRoutingErr e);   // fixed ASCII

// Build input (and the decoded form of a table, PlanRoutingTable::spec()). Plan ids are positions in `plans`; plan 0 is `none`.
struct ParsePlanSpec {
  std::string name;   // ASCII, at most 16 bytes
  std::vector<ParsePlanEntry> entries;
  bool unbuilt = false, narrowing = false;
};
struct PlanRoutingSegSpec {
  std::uint32_t tag = 0;                                          // segment_tag packing, non-zero
  std::vector<std::pair<unsigned, std::uint8_t>> fields;         // (field 1..96, plan id); none entries may be left out
};
struct PlanRoutingVersionSpec {
  std::string name;                                               // at most 16 bytes, "v251"
  std::vector<PlanRoutingSegSpec> segs;
  std::vector<std::pair<std::uint32_t, std::uint8_t>> types;     // (packed type name, plan id)
};
struct PlanRoutingSpec {
  std::vector<ParsePlanSpec> plans;
  std::vector<PlanRoutingVersionSpec> versions;
  std::vector<TimeRole> roles;   // ISS-268
};

namespace detail {
// frugal: ISS-417  the H7FE2 hash mix and entry sizes: one definition for the builder (plan_routing.cpp) and the lookup below.
constexpr std::size_t kRoutingSegEnt = 20, kRoutingTypeEnt = 5;
inline std::uint32_t routing_mix(std::uint32_t x) {
  x *= 0x9E3779B1u;
  x ^= x >> 15;
  x *= 0x85EBCA77u;
  return x ^ (x >> 13);
}
}  // namespace detail

// Packs up to four ASCII characters like segment_tag(); 0 for an empty or longer name.
// frugal: ISS-417
inline std::uint32_t plan_routing_key(std::string_view s) {
  return s.empty() || s.size() > 4 ? 0 : pack_segment_tag(s);
}

// Writes the H7FE2 bytes of `spec` (same bytes as tools/codegen/gen_routing_tables.py for the same content). Errors: bad_layout (a width
// does not fit, a key is zero or repeated, a plan id is out of range, a name is too long).
PlanRoutingErr build_plan_routing(const PlanRoutingSpec& spec, std::vector<std::uint8_t>& out);

// frugal: DES-044
// frugal: REQ-064
// Immutable view of an H7FE2 table. load() checks everything a lookup relies on (magic, SHA-256 trailer, every offset, every plan
// id, every pool run), so a table that loads cannot make a lookup read outside it. The SHA-256 trailer is an integrity checksum
// (it catches truncation and corruption), not authentication: anyone who can alter a file can recompute it (ISS-408). A table
// holds at most 255 plans (ids 0..254; 255 means "made from a profile engine key", ISS-418). builtin() aborts with a message if the
// compiled-in bytes fail to load. Thread-safe once built.
class PlanRoutingTable {
 public:
  PlanRoutingTable() = default;
  PlanRoutingTable(const PlanRoutingTable&) = delete;   // plan refs point into the table
  PlanRoutingTable& operator=(const PlanRoutingTable&) = delete;
  PlanRoutingTable(PlanRoutingTable&&) = default;
  PlanRoutingTable& operator=(PlanRoutingTable&&) = default;
  // `copy` false: the caller keeps `bytes` alive and unchanged for the table's lifetime.
  static PlanRoutingErr load(std::span<const std::uint8_t> bytes, PlanRoutingTable& out, bool copy = true);
  static const PlanRoutingTable& builtin();   // generated/routing_tables.hpp

  bool empty() const { return vers_.empty(); }
  unsigned version_count() const { return static_cast<unsigned>(vers_.size()); }
  // Table for an MSH-12 text ("2.5.1", "2.5" -> v25, "2.5.1^x" -> v251); -1 when the table set has none of that name.
  int version_find(std::string_view msh12) const;   // frugal: ISS-410
  // The latest generated version (the last table; 0 when empty): the fallback when a profile names none (options.default_version).
  unsigned latest_version() const { return vers_.empty() ? 0 : static_cast<unsigned>(vers_.size() - 1); }   // frugal: ISS-410
  // version_find, else `fallback` (an empty or unknown MSH-12).
  unsigned version_index(std::string_view msh12, unsigned fallback) const;   // frugal: ISS-410
  unsigned version_index(std::string_view msh12) const { return version_index(msh12, latest_version()); }

  unsigned plan_count() const { return static_cast<unsigned>(plans_.size()); }
  std::string_view plan_name(unsigned id) const { return id < plans_.size() ? std::string_view(plans_[id].name) : std::string_view(); }
  int plan_id(std::string_view name) const;   // -1 when unknown
  ParsePlanRef plan(unsigned id) const { return id < plans_.size() ? plans_[id].ref : ParsePlanRef{}; }

  // Segment entry of a version (null when the segment has no parsed field), then a field of it: the plan id (0 = none).
  // Fetch the entry once per segment when several fields of it are looked up.
  const std::uint8_t* seg_entry(unsigned v, std::uint32_t tag) const {
    if (v >= vers_.size() || tag == 0) return nullptr;
    const Ver& r = vers_[v];
    return probe(r.seg_off, r.seg_m, r.seg_nb, kSegEnt, tag);
  }
  std::uint8_t entry_plan_id(const std::uint8_t* ent, unsigned field) const {
    if (!ent || field < 1 || field > kPlanRoutingMaxField) return 0;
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
  // frugal: DES-041
  ParsePlanRef engine_parse_plan(unsigned v, std::uint32_t tag, unsigned field) const { return plan(field_plan_id(v, tag, field)); }
  // Type name (OBX.2 or a data type) -> plan id / plan through the version's packed type hash (R11).
  std::uint8_t type_plan_id(unsigned v, std::string_view type) const {
    const std::uint32_t k = plan_routing_key(type);
    if (v >= vers_.size() || k == 0) return 0;
    const Ver& r = vers_[v];
    const std::uint8_t* at = probe(r.typ_off, r.typ_m, r.typ_nb, kTypeEnt, k);
    return at ? at[4] : 0;
  }
  ParsePlanRef type_plan(unsigned v, std::string_view type) const { return plan(type_plan_id(v, type)); }

  // frugal: ISS-268
  std::span<const TimeRole> time_roles() const { return roles_; }   // empty for a file without a role block

  PlanRoutingSpec spec() const;   // the decoded content, for a site table that extends this one (build_plan_routing)

 private:
  static constexpr std::size_t kSegEnt = detail::kRoutingSegEnt, kTypeEnt = detail::kRoutingTypeEnt;
  struct Ver {
    std::string name;
    std::uint32_t seg_off = 0, typ_off = 0;
    std::uint16_t seg_m = 0, seg_nb = 0, typ_m = 0, typ_nb = 0;
  };
  struct Plan {
    std::string name;
    ParsePlanRef ref;
    bool unbuilt = false, narrowing = false;
  };
  static std::uint32_t mix(std::uint32_t x) { return detail::routing_mix(x); }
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
  const std::uint8_t* pool_ = nullptr;
  std::vector<Ver> vers_;
  std::vector<Plan> plans_;
  std::vector<ParsePlanEntry> entries_;
  std::vector<TimeRole> roles_;
};

// The built-in tables. An unknown version, tag, field or type gives the empty plan.
inline unsigned plan_routing_version_index(std::string_view msh12) { return PlanRoutingTable::builtin().version_index(msh12); }
// OBX.5 by the OBX.2 type name (R11); the empty plan for a type with no plan (ST, CWE, ...) and for plans with an unbuilt engine.
// frugal: DES-041
inline ParsePlanRef obx5_parse_plan(unsigned version, std::string_view obx2) { return PlanRoutingTable::builtin().type_plan(version, obx2); }

}  // namespace hl7core
