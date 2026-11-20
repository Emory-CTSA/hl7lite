// Opt-in message validation (REQ-076, DES-058): field rules from the HAPI structures (FieldRuleTable) checked against a parsed Message. parse(),
// get and extract never call it. The result is counts and positions only (integers: no message text). Not checked: segment order and
// cardinality, coded values (table rows), fields beyond the structure's field count, Z segments.
//
// Rules: one issue per (segment, field, code); `""` is a present null value; a required field that is empty or only separators is
// required_missing; lengths count raw bytes (escape sequences included) and too_long is a warning; OBX-5 is checked by the type in OBX-2
// (NM, SI, DT, DTM, TS, SN, CQ; any other OBX-2 type is unchecked). Issues number FHS and BHS fields as HL7 does; Message::field numbers
// them one lower (only MSH counts its separator as field 1).
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <type_traits>

#include "hl7core/parse/dispatch/field_rules.hpp"
#include "hl7core/parse/parsers/message.hpp"
#include "hl7core/parse/parsers/time.hpp"

namespace hl7core {

// frugal: REQ-076
enum class ValidationCode : std::uint8_t {
  unknown_version,       // error: MSH-12 empty, non-numeric or below v21; nothing else is checked
  version_substituted,   // warning: no structures for the version, the nearest lower one is used
  unknown_segment,       // error: not a Z segment and not in the structures
  required_missing,      // error: a required field is absent, empty or only separators
  too_long,              // warning: a repetition is longer than the field's maximum (bytes)
  too_many_repetitions,  // error
  too_many_components,   // error
  too_many_subcomponents,  // error
  bad_nm,                // error: NM is [+-]digits[.digits]
  bad_si,                // error: SI is unsigned digits
  bad_dt,                // error: DT is YYYY, YYYYMM or YYYYMMDD, a real date
  bad_dtm,               // error: DTM and TS.1; out-of-range instants are valid, off-grid offsets and second 60 are not
  bad_coded_format,      // error: ID/IS is printable ASCII, no edge spaces, no escape
  bad_sn,                // error: SN comparator, numbers or separator
  bad_cq,                // error: CQ quantity
};
inline constexpr std::size_t kValidationCodeCount = 15;
enum class ValidationSeverity : std::uint8_t { error, warning };

const char* validation_code_name(std::uint8_t code);   // fixed ASCII; "?" for an unknown code
ValidationSeverity validation_severity(std::uint8_t code);

// 12 bytes, integers only. segment: index in the message; offset: byte offset in Message::body(); field: HL7 field number (0: the segment).
struct ValidationIssue {
  std::uint32_t segment = 0;
  std::uint32_t offset = 0;
  std::uint16_t field = 0;
  std::uint8_t code = 0;
  std::uint8_t reserved = 0;
};
static_assert(sizeof(ValidationIssue) == 12 && std::is_trivially_copyable_v<ValidationIssue>);

// counts: every issue found, by code. issues: the caller's storage for the first issues in message order (empty: counts only); its size is the
// bound, kept how many were written.
struct ValidationReport {
  std::array<std::uint64_t, kValidationCodeCount> counts{};
  std::span<ValidationIssue> issues;
  std::size_t kept = 0;
  int version = -1;   // index of the FieldRuleTable version used, -1 when unknown_version
  std::uint64_t errors() const;
  std::uint64_t warnings() const;
  std::uint64_t total() const { return errors() + warnings(); }
  bool truncated() const { return kept < total(); }   // some issues are counted but not listed
  void reset() {
    counts = {};
    kept = 0;
    version = -1;
  }
};

// frugal: DES-058
// Immutable after construction: one Validator may be shared by all threads; validate() is const, allocates nothing and does not throw. The
// table must outlive the Validator. Offset-less timestamps are read as UTC (no tzdb).
class Validator {
 public:
  explicit Validator(const FieldRuleTable& table = FieldRuleTable::builtin());
  // Adds the issues of `m` to `r` (call r.reset() first for a fresh report).
  void validate(const Message& m, ValidationReport& r) const noexcept;

 private:
  const FieldRuleTable* t_;
  TimeParser tp_;
};

}  // namespace hl7core
