// Legacy row layout (ISS-107, REQ-068; .frugal/plans/iss107-design.md): the rows the pure-Python hl7lite extractor
// (hl7_ds.HL7*Data.to_row_dicts) produces, built from one message with the profile's recipes (pv1_3, pid_3, pid_5,
// pid_18, obx_3, obx_6), dispatch (kind_for) and time zone. Columns carry the Python names and string values exactly
// as the legacy tokenizer gives them (no OBX-5 decoding); where the legacy code raised, the message is an error and no
// row is stored. Site and vendor content (signal types, channel types, the sample-period marker) comes from the
// caller as LegacyOptions, never from core (REQ-018). This is not a generated schema kind.
#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "hl7core/batch.hpp"
#include "hl7core/message.hpp"
#include "hl7core/profile.hpp"
#include "hl7core/recipe.hpp"
#include "hl7core/time.hpp"

namespace hl7core {

// Kinds, by the profile's dispatch kind names: adt, vitals, alarm, waveform.
enum class LegacyKind : int { adt = 0, vitals = 1, alarm = 2, waveform = 3 };
inline constexpr int kLegacyKinds = 4;
const char* legacy_kind_name(int kind);  // nullptr out of range

// The patient-location entries of get_pid_loc_mapping (pat_infos): one per message, a second one for vitals (from the
// first OBR's OBX patient codes, chosen by the profile's vendor_for; R-21 fixes apply, design doc D2).
inline constexpr int kLegacyPat = 4;

// Column table of a kind: 13 header columns (adt), plus 15 OBR/OBX columns (vitals, alarm, waveform); kLegacyPat: the
// pat_infos layout (legacy_pat).
std::span<const ColumnDesc> legacy_columns(int kind);

namespace legacy_pat {
enum : std::size_t { hospital, bed_unit, bed_id, pid, visit_id, first_name, last_name, middle_initial, start_t, end_t, source };
inline constexpr std::size_t kCount = 11;
inline constexpr std::int64_t kMissing = INT64_MIN;  // missing_values[int]
}  // namespace legacy_pat

// Column indexes (header first, then the OBR/OBX part).
namespace legacy_col {
enum : std::size_t {
  msh_time, profile, hl7_type, control_id, deployment, hospital, bed_unit, bed_id, pid, visit_id, first_name, last_name,
  middle_initial,
  src, msg_type, start_t, end_t, channel, channel_id, channel_type, obx_start_t, values, values_nested, value_type, uom,
  ref_range, pd_samp_ms, nsamp
};
inline constexpr std::size_t kHeader = 13, kOru = 28;
}  // namespace legacy_col

// Why a message gave no rows (each is a legacy exception or a case outside the parity claim; design doc D1..D8).
enum class LegacyErr : int {
  ok = 0,
  parse,            // parse() rejected the message
  utf8,             // not valid UTF-8 (the legacy reader fails to decode the file)
  separators,       // MSH-2 is not the default ^~\& (the legacy tokenizer always splits on the defaults)
  missing_segment,  // no MSH, PID or PV1
  multiple_msh,     // more than one MSH
  obx_before_obr,   // an OBX before the first OBR
  unknown_kind,     // dispatch gave no legacy kind, or MSH-9 / OBR-4 does not have the shape the legacy dispatch indexes
  shape,            // a field with repetitions or subcomponents where the legacy code raised or the recipe cannot follow it
  recipe,           // a recipe rejected the field (legacy ValueError/IndexError)
  time,             // a time the legacy parser rejects, or outside the parity claim (D3)
  signal_type,      // an OBR-4 component 2 that is not a configured signal type
  obx_short,        // an OBX without field 5
  empty_obx5,       // vitals: an absent or empty OBX-5 under the first OBR (legacy KeyError, R-04)
  profile_field,    // MSH-21 present but empty or nested (legacy IndexError / TypeError)
};
const char* legacy_err_name(LegacyErr e);

struct LegacyOptions {
  std::vector<std::string> signal_types;                         // allowed OBR-4 component 2 values
  std::unordered_map<std::string, std::string> channel_type;     // channel name -> channel_type
  std::string oru_default_type = "other";                        // channel_type when the name is not in the map
  std::string waveform_default_type = "other_waveform";
  std::string sample_period_marker;                              // substring of a waveform OBX name; empty = none
  std::string waveform_value_type = "NA";                        // OBX-2 of the waveform sample OBX
};

// frugal: REQ-068
class LegacyRowBuilder {
 public:
  explicit LegacyRowBuilder(std::shared_ptr<const Profile> profile, LegacyOptions opt = {});
  LegacyRowBuilder(const LegacyRowBuilder&) = delete;  // tres_ points at tp_
  LegacyRowBuilder& operator=(const LegacyRowBuilder&) = delete;
  LegacyOptions& options() { return opt_; }
  // Starts a new stream for the fold resolution (a new file); the builder starts with none. frugal: REQ-020
  void reset_stream() { tres_.reset(); }

  struct Outcome {
    int kind = -1;        // LegacyKind, -1 when not dispatched
    LegacyErr err = LegacyErr::ok;
    std::size_t rows = 0;
  };
  // Appends the message's rows to batches[kind] (a batch over legacy_columns(kind)) and, when batches has a non-null
  // element kLegacyPat, its pat_infos entries there; on an error nothing is appended.
  Outcome add(std::string_view msg, std::span<RecordBatch* const> batches);

 private:
  struct Header;
  struct Row;
  struct ObxPat {  // extract_pid_from_obx; raw OBX-5 texts (the caller re-shapes them, legacy_pat::source = 1)
    std::string_view pid, visit, first, last;
    std::optional<std::int64_t> start_t;
  };
  ObxPat pat_;
  LegacyErr header(Header& h);
  LegacyErr rows(int kind, std::vector<Row>& out);
  LegacyErr time(std::string_view raw_shaped, std::optional<std::int64_t>& out);

  std::shared_ptr<const Profile> prof_;
  LegacyOptions opt_;
  TimeParser tp_;
  // One fold-resolution stream per builder (ISS-119): every parsed time of every message, in call order (MSH-7, then per OBR
  // OBR-7, OBR-8 and the OBX-14 of the rows emitted). A rejected message leaves it as it was. frugal: REQ-020
  TimeResolver tres_{tp_};
  Resolver res_;
  Message msg_;
};

}  // namespace hl7core
