// Field-rule table of the opt-in Validator (REQ-076, DES-058): per HL7 version, segment and field number the length limit, repetition limit,
// required flag, data-type shape and value check, from the generated H7FR1 file (tools/codegen/gen_field_rules.py, built from the in-repo
// HAPI structures profiles/hl7/hl7_structures, SHA-pinned by HASHES). parse(), the index and extract never read it.
#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "hl7core/generated/hl7/field_rules.hpp"

namespace hl7core {

using generated::FieldCheck;

enum class FieldRuleErr : std::uint8_t { ok, truncated, bad_magic, bad_hash, bad_layout };
const char* field_rule_err_name(FieldRuleErr e);   // fixed ASCII

// One field of one segment. max_len 0 = no limit, max_reps 0 = unbounded.
struct FieldRule {
  std::uint32_t max_len = 0;
  std::uint16_t max_reps = 0;
  std::uint16_t type = 1;   // index into the table's types; 0 = primitive (one component), 1 = unchecked
  FieldCheck check = FieldCheck::none;
  std::uint8_t flags = 4;
  bool required() const { return flags & 1; }
  bool raw() const { return flags & 2; }        // separator and encoding characters: never checked
  bool unchecked() const { return flags & 4; }  // Varies / CM / NULLDT: no component shape
};

// A data type: ncomp components (0 = unchecked) and the subcomponent limit of each (0 = unchecked).
struct TypeLimits {
  const std::uint8_t* subs = nullptr;
  unsigned ncomp = 0;
};

struct FieldRuleSeg {
  std::uint32_t tag = 0;          // plan_routing_key packing of the segment name
  std::uint32_t pool_first = 0;
  std::uint8_t nfield = 0;        // fields the structure lists; a field beyond it has no rule
  std::uint8_t last_req = 0;      // highest required field, 0 none
};

// frugal: DES-058
// frugal: REQ-076
// Immutable view of an H7FR1 table (move-only). load() decodes the file and checks everything a lookup relies on (magic, SHA-256 trailer, every
// offset, tags sorted and non-zero per version, rule ids, type ids, subcomponent runs, check ids, unique version names), so a table that loads
// cannot make a lookup read outside it. The SHA-256 trailer is an integrity checksum, not authentication. builtin() aborts with a message if
// the compiled-in bytes fail to load. Thread-safe once built.
class FieldRuleTable {
 public:
  FieldRuleTable() = default;
  FieldRuleTable(const FieldRuleTable&) = delete;
  FieldRuleTable& operator=(const FieldRuleTable&) = delete;
  FieldRuleTable(FieldRuleTable&&) = default;
  FieldRuleTable& operator=(FieldRuleTable&&) = default;
  static FieldRuleErr load(std::span<const std::uint8_t> bytes, FieldRuleTable& out);
  static const FieldRuleTable& builtin();   // generated/field_rules.hpp

  bool empty() const { return vers_.empty(); }
  unsigned version_count() const { return static_cast<unsigned>(vers_.size()); }
  std::string_view version_name(unsigned v) const { return v < vers_.size() ? std::string_view(vers_[v].name) : std::string_view(); }

  // The table of an MSH-12 text: digits up to the first character that is neither a digit nor '.', dots dropped ("2.5.1^x" -> 251, "2.7" -> 27).
  // index: the version with that name (exact), else the nearest lower one (exact false: "2.7.1" -> v27, "2.9" -> v281); -1 for no digit or a
  // version below the lowest.
  struct VersionMatch {
    int index = -1;
    bool exact = false;
  };
  VersionMatch version_index(std::string_view msh12) const;

  // The segment of a version (null when the structure does not list it), then a field of it (1..nfield; the default rule beyond).
  const FieldRuleSeg* segment(unsigned v, std::uint32_t tag) const;
  const FieldRule& rule(const FieldRuleSeg& s, unsigned field) const {
    return field >= 1 && field <= s.nfield ? rules_[pool_[s.pool_first + field - 1]] : rules_[0];
  }
  TypeLimits type(unsigned id) const {
    if (id >= types_.size()) return {};
    return {subs_.data() + types_[id].first, types_[id].ncomp};
  }

 private:
  struct Ver {
    std::string name;
    unsigned key = 0;   // three digits of the name ("v27" -> 270)
    std::uint32_t first = 0, count = 0;
  };
  struct Type {
    std::uint32_t first = 0;
    unsigned ncomp = 0;
  };
  std::vector<Ver> vers_;
  std::vector<FieldRuleSeg> segs_;
  std::vector<std::uint16_t> pool_;
  std::vector<FieldRule> rules_;
  std::vector<Type> types_;
  std::vector<std::uint8_t> subs_;
};

}  // namespace hl7core
