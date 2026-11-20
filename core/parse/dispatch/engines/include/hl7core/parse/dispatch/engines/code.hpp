// Closed HL7 code tables for the `code` engine (ISS-080): the dictionaries generated per version by tools/codegen/gen_code_tables.py
// (generated/code_tables.hpp) and the view the engine is built from.
//
// A dictionary is an ordered list of codes. The engine stores a code index: 0 = absent (no token), 1 = not in the table, 2 + position = the
// code. Tri-state tables (0136 Y/N, 0532) are the two-code dictionary [N, Y], so the same index reads 2 = false, 3 = true (enum Tri), 1 = any
// other value (unknown), 0 = absent. Index width: u8 when count + 2 <= 256 (code_width() == 1), else u16. The index of a code is stable within
// (version, table) only: a dictionary is the spec's order for that version, so a column of indexes is read with the dictionary of the
// message's version; the raw text of an unknown value belongs in a side column (P6).
#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>

#include "hl7core/generated/hl7/code_tables.hpp"

namespace hl7core {

inline constexpr std::uint8_t kCodeAbsent = 0, kCodeUnknown = 1;
inline constexpr std::size_t kCodeFirst = 2;  // the index of the first code of a dictionary

// The tri-state reading of a code index over a tri-state dictionary.
enum class Tri : std::uint8_t { absent = 0, unknown = 1, no = 2, yes = 3 };

// A non-owning dictionary: `strings` holds the code texts; with `refs` set, code i is strings[refs[i]] (the generated tables), else strings[i]
// (a table built by hand, as in tests). The storage must outlive the view.
struct CodeTableView {
  const std::string_view* strings = nullptr;
  const std::uint16_t* refs = nullptr;
  std::uint16_t count = 0;
  std::uint16_t table = 0;  // HL7 table number (0 when built by hand)
  bool tristate = false;
  bool empty() const { return count == 0; }
  std::string_view code(std::size_t i) const { return strings[refs ? refs[i] : i]; }
};

// u8 holds the indexes 0..255: a dictionary of at most 254 codes.
constexpr unsigned code_width(const CodeTableView& v) { return v.count + kCodeFirst <= 256 ? 1u : 2u; }

// The scalar oracle: empty token = 0 (absent), a code of the dictionary = 2 + its position, anything else = 1. Linear scan, exact (case-sensitive) match.
inline std::size_t code_index_reference(const CodeTableView& v, std::string_view token) {
  if (token.empty()) return kCodeAbsent;
  for (std::size_t i = 0; i < v.count; ++i)
    if (v.code(i) == token) return kCodeFirst + i;
  return kCodeUnknown;
}

// index -> the tri-state reading (any index beyond 3 cannot occur in a tri-state dictionary and reads unknown)
constexpr Tri tri_of(std::size_t index) { return index <= 3 ? static_cast<Tri>(index) : Tri::unknown; }

// ---- lookup in the generated tables ---------------------------------------------------------------------------------------------------
// `version` is the index into generated::kCodeVersions (the same order as the router's kPlanRoutingVersions); an out-of-range version, an absent
// table or field gives an empty view.

// The dictionary of HL7 table `table` (number, e.g. 125 for 0125) in `version`, empty when that version has no closed table with that number.
inline CodeTableView code_table(unsigned version, unsigned table) {
  using namespace generated;
  if (version >= kCodeVersionCount) return {};
  const CodeVersionSlice s = kCodeVersionSlices[version];
  std::size_t lo = s.first, hi = s.first + s.count;
  while (lo < hi) {
    const std::size_t mid = (lo + hi) / 2;
    if (kCodeTableRows[mid].table < table) lo = mid + 1; else hi = mid;
  }
  if (lo >= s.first + s.count || kCodeTableRows[lo].table != table) return {};
  const CodeTableRec& r = kCodeTableRows[lo];
  const CodeListRec& l = kCodeLists[r.list];
  return CodeTableView{kCodeStrings, kCodeRefs + l.first, l.count, r.table, (r.flags & 1u) != 0};
}

// The dictionary of segment field `field` (1-based) of the segment with packed tag `segment_tag` (plan_routing.hpp) in `version`: the table of the
// fields the engine policy routes to a `code` plan. Empty for every other field.
inline CodeTableView code_table_for_field(unsigned version, std::uint32_t segment_tag, unsigned field) {
  using namespace generated;
  if (version >= kCodeVersionCount) return {};
  std::size_t lo = 0, hi = sizeof kCodeFields / sizeof kCodeFields[0];
  while (lo < hi) {  // first row not below (tag, field)
    const std::size_t mid = (lo + hi) / 2;
    if (kCodeFields[mid].tag < segment_tag || (kCodeFields[mid].tag == segment_tag && kCodeFields[mid].field < field)) lo = mid + 1; else hi = mid;
  }
  for (; lo < sizeof kCodeFields / sizeof kCodeFields[0] && kCodeFields[lo].tag == segment_tag && kCodeFields[lo].field == field; ++lo)
    if (kCodeFields[lo].versions >> version & 1u) return code_table(version, kCodeFields[lo].table);
  return {};
}

// frugal: ISS-410
// The dictionary of component `comp` (1-based) of segment field `field`: the generated component map (kCodeComponents, e.g. MSH-9.1 -> 0076, MSH-9.2 -> 0003).
// Empty when the component has no closed table in `version`.
inline CodeTableView code_table_for_component(unsigned version, std::uint32_t segment_tag, unsigned field, unsigned comp) {
  using namespace generated;
  if (version >= kCodeVersionCount) return {};
  for (const CodeComponentRec& r : kCodeComponents)
    if (r.tag == segment_tag && r.field == field && r.comp == comp && (r.versions >> version & 1u)) return code_table(version, r.table);
  return {};
}

// The index of a version label (as in kCodeVersions, e.g. "v251"); kCodeVersionCount when unknown.
inline unsigned code_version_index(std::string_view label) {
  for (unsigned i = 0; i < generated::kCodeVersionCount; ++i)
    if (label == generated::kCodeVersions[i]) return i;
  return static_cast<unsigned>(generated::kCodeVersionCount);
}

}  // namespace hl7core
