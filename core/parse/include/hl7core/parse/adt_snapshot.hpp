// The ADT state as plain data (REQ-084, DES-059; plan .frugal/plans/concurrent-humming-giraffe.md, design 1): what a Session's ADT
// state (core/parse/adt_state.hpp) needs to continue a stream after a process restart. Session::adt_export fills it,
// Session::adt_import rebuilds the state from it; a store adapter keeps it between the two. Strings, integers, optionals and
// vectors only: internal ids (slots, bed ids, message ordinals) are rebuilt on import, never stored.
//   Identities hash the ID text only (single assigning authority per deployment): every name is stored as its text.
//   groups: merge groups only (a key with 2+ names); a single entity is re-derived from its text.
//   placements: the open placements. Closed stays are not state (owner 2026-11-29): with a store attached each one goes to the store
//   when it closes (AdtStore::put_closed), and an A13 looks its stay up there (find_closed).
//   tops: the stale rule's two newest message times per source (V2bSource order), so a restored state confirms placements as the
//   uninterrupted one does.
//   time (ISS-551): the session's fold stream (TimeResolver, hl7core/parse/parsers/time_state.hpp): per sender the DST fold
//   history, and the message begun last, so a restored session resolves fold times as the uninterrupted one does.
// frugal: REQ-084
// frugal: DES-059
#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "hl7core/parse/parsers/time_state.hpp"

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
    // frugal: REQ-084  the feed's commit sequence: committed messages counted from the session's start (or from the checkpoint it
    // loaded); the closed stays a message sends carry it, and a load rolls the store back to it (AdtStore::rollback_closed)
    std::uint64_t seq = 0;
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

  struct Top {
    std::optional<std::int64_t> t1, t2;   // the newest message time of the source, the newest of another message
  };
  std::vector<Top> tops;   // per source (adt, pid, obx)

  TimeStreamState time;   // frugal: ISS-551  the fold stream (empty: a fresh stream)
};

// frugal: REQ-084  a stay as it closed (owner 2026-11-29: kept in the store only, per feed, for an A13 within the closed window).
// Rows are versioned by the commit sequence of the message that wrote them: the store keeps one per (feed, placeholder, key(), seq)
// (key: the visit's surviving ID, or for a placeholder stay its patient's), and the current stay of a key is its row with the
// highest seq. A reopen writes a tombstone (no stay: the key's current stay is none) carrying the reopened stay's end time, so the
// prune by end time drops the pair together.
struct AdtClosedStay {
  std::string visit, patient, account;   // as AdtSnapshot::Placement (visit empty for a placeholder stay)
  AdtSnapshot::Bed bed;
  std::optional<std::int64_t> start_time_ns;   // the stay's time (Placement::time_ns) when it closed
  std::int64_t end_time_ns = 0;                // MSH-7 of the message that closed it (a tombstone: the reopened stay's)
  std::uint64_t seq = 0;                       // the commit sequence of the message that wrote the row
  std::uint8_t source = 0;
  bool placeholder = false;
  bool tombstone = false;   // an A13 reopened the key's stay: only placeholder, the key text, end_time_ns and seq are set
  std::string_view key() const { return placeholder ? std::string_view(patient) : std::string_view(visit); }
};

// frugal: REQ-084  the default closed window (SessionOptions::adt_closed_window_ns): 24 h of message time
inline constexpr std::int64_t kAdtClosedWindowNs = 24LL * 3600 * 1000000000;

// frugal: REQ-084
// frugal: DES-059  a shared store behind an adapter (plan design 2): checkpoints per feed, the merge groups all feeds share and each
// feed's closed stays. Core calls it synchronously, on the thread that calls Session::add (or adt_checkpoint / adt_load); the store
// makes itself thread safe when sessions on several threads share it. It must outlive its attachment (Session::attach_adt_store;
// nullptr detaches).
//   save / load: the feed's checkpoint (load: false when the feed has none; `s` is then unspecified). save also drops the feed's
//   closed stays whose end_time_ns is below closed_before_ns (INT64_MIN: none; the session computes the bound, the store needs no
//   clock).
//   find_group (a reader, on a miss): the group of `text` (a name of the kind, surviving or alias) into `g` (kind, surviving,
//   aliases); false when the store knows no group of it.
//   put_merge (the writer, after a committed message that merged): the whole group as it now is (the surviving name, every
//   alias); the store replaces what it holds for these names (names that pointed to an old survivor of any of them follow to the
//   new one). frugal: ISS-552  It carries the writer's feed and the message's commit sequence (AdtSnapshot::Position::seq): the
//   store keeps what each name pointed to before, versioned by (feed, seq), so rollback_groups can undo it; find_group gives the
//   newest version.
//   rollback_groups (Session::adt_load, the writer only; readers never roll groups back): the changes the feed's put_merge calls
//   with seq > after_seq made are undone, newest first, so the shared group table is as the loaded checkpoint left it and the
//   re-fed merges write the rest again (including the re-pointing of a later merge that joined two groups). A save of the feed
//   may drop the history at or below its checkpoint's seq (no load rolls back further).
//   put_closed (every session, after a committed message that closed or reopened a stay): the row (a stay, or a tombstone for a
//   reopen) of the feed's (placeholder, key, seq); a row of the same four is replaced (the message's last word).
//   find_closed (an A13 whose visit has no open placement): the feed's current closed stay of (placeholder, key) into `c`: its row
//   with the highest seq; false when there is none or that row is a tombstone.
//   rollback_closed (Session::adt_load): the feed's rows with seq > after_seq go, so the store holds what it held when the loaded
//   checkpoint was taken (minus what saves pruned) and the re-fed messages write the rest again.
// An exception from any of them goes to the caller (Session::attach_adt_store says when the message is rolled back).
class AdtStore {
 public:
  virtual ~AdtStore() = default;
  virtual void save(std::string_view feed, const AdtSnapshot& s, std::int64_t closed_before_ns) = 0;
  virtual bool load(std::string_view feed, AdtSnapshot& s) = 0;
  virtual bool find_group(AdtSnapshot::Kind kind, std::string_view text, AdtSnapshot::Group& g) = 0;
  virtual void put_merge(std::string_view feed, std::uint64_t seq, AdtSnapshot::Kind kind, std::string_view surviving,
                         const std::vector<std::string>& aliases) = 0;
  virtual void put_closed(std::string_view feed, const AdtClosedStay& c) = 0;
  virtual bool find_closed(std::string_view feed, bool placeholder, std::string_view key, AdtClosedStay& c) = 0;
  virtual void rollback_closed(std::string_view feed, std::uint64_t after_seq) = 0;
  virtual void rollback_groups(std::string_view feed, std::uint64_t after_seq) = 0;   // frugal: ISS-552
};

// frugal: REQ-084  one writer of merge groups per store (it calls put_merge); readers call find_group on a miss. The role is about
// merge groups only: every session writes its feed's closed stays.
enum class AdtStoreRole : std::uint8_t { writer = 0, reader = 1 };

}  // namespace hl7core
