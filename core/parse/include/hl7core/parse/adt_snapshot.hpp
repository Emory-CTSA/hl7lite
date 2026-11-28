// The ADT state as plain data (REQ-084, DES-059; plan .frugal/plans/concurrent-humming-giraffe.md, design 1): what a Session's ADT
// state (core/parse/adt_state.hpp) needs to continue a stream after a process restart. Session::adt_export fills it,
// Session::adt_import rebuilds the state from it; a store adapter keeps it between the two. Strings, integers, optionals and
// vectors only: internal ids (slots, bed ids, message ordinals) are rebuilt on import, never stored.
//   Identities hash the ID text only (single assigning authority per deployment): every name is stored as its text.
//   groups: merge groups only (a key with 2+ names); a single entity is re-derived from its text.
//   placements: the open placements; closed: the stays closed in the last 24 h of message time (an A13 can reopen one).
//   tops: the stale rule's two newest message times per source (V2bSource order), so a restored state confirms placements as the
//   uninterrupted one does.
// frugal: REQ-084
// frugal: DES-059
#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace hl7core {

struct AdtSnapshot {
  static constexpr std::uint32_t kFormatVersion = 1;
  static constexpr std::uint64_t kHashRule = 0x686c37636f726531ULL;   // the identity seed ("hl7core1", core/parse/hash128.hpp)

  std::uint32_t format_version = kFormatVersion;   // import rejects another one (std::invalid_argument)
  std::uint64_t hash_rule = kHashRule;             // import rejects another one (std::invalid_argument)
  std::vector<std::uint8_t> visit_id_sources;      // the site's options.visit_id_sources in effect (0 PV1-19, 1 PID-18)

  // the last message the session committed (none: no message since the session started or was restored with none); the caller
  // re-feeds the messages after it
  struct Position {
    std::optional<std::int64_t> source_offset;
    std::string control_id;                 // MSH-10
    std::optional<std::int64_t> msh_time_ns;   // MSH-7
  };
  Position position;

  enum Kind : std::uint8_t { patient = 1, visit = 2, account = 3 };
  struct Group {
    std::uint8_t kind = patient;
    std::string surviving;               // the name the rows carry
    std::vector<std::string> aliases;    // the group's other names
  };
  std::vector<Group> groups;

  struct Bed {
    std::string hospital, unit, id;   // the recipe triple
    std::string raw;                  // PV1-3 as sent (empty: none)
  };
  struct Placement {
    std::string visit;     // the surviving visit ID (empty for a placeholder visit)
    std::string patient;   // the surviving patient ID
    std::string account;   // the surviving account (empty: none)
    Bed bed;
    std::optional<std::int64_t> time_ns;   // the time of the message that opened or last moved the stay
    std::uint8_t source = 0;               // V2bSource of that message
    bool placeholder = false;              // the patient's placeholder visit (no visit ID)
    bool indexed = true;                   // the bed index points to it (false: an A17 left it out of its bed)
  };
  std::vector<Placement> placements;

  struct ClosedStay {
    std::string visit, patient, account;   // as Placement
    Bed bed;
    std::optional<std::int64_t> start_time_ns;   // the stay's time (Placement::time_ns) when it closed
    std::int64_t end_time_ns = 0;                // MSH-7 of the message that closed it
    std::uint8_t source = 0;
    bool placeholder = false;
  };
  std::vector<ClosedStay> closed;

  struct Top {
    std::optional<std::int64_t> t1, t2;   // the newest message time of the source, the newest of another message
  };
  std::vector<Top> tops;   // per source (adt, pid, obx)
};

}  // namespace hl7core
