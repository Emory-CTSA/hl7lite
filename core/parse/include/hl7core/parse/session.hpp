// Session: the bed-centric rows on ParsePlanExtractor (ISS-131 / H2, REQ-068, ISS-234, ISS-235; docs/HL7CORE_PY.md sections 2, 3, 7).
// Per message it emits, by the site's `dispatch` (per OBR, Resolver::kind_for(m, seg)) and `kinds` (KindSpec), with no site
// literal in code:
//  - bed rows per bed kind (record numeric_sample, alarm, waveform_segment: the generated records of the same names):
//    bed_common columns, no patient columns; one row per OBX (numeric, alarm) or per sample OBX (waveform, period from
//    the same OBR);
//  - adt_event rows (record adt_event), one per ADT message;
//  - visit_to_bed observations: source 0 (ADT message, MSH-7), 1 (PID of a bed-centric message, MSH-7), 2 (vendor OBX
//    patient codes of the first `obx_codes` OBR, OBR-7). Nothing is merged; a null time is kept and counted.
//    No-pid policy (ISS-145, DV-12/DV-36, O-5): an observation whose OWN source gives no patient id (no PID segment, PID-3
//    empty, `""` or not resolved by recipe pid_3; an OBX code set without a non-empty mrn) is not stored and is counted
//    visit_to_bed.dropped_no_pid; the bed rows and the adt_event row of the message are kept. A PID id and an OBX mrn that
//    are both non-empty and differ count visit_to_bed.pid_conflict (both observations kept, DV-11).
//  - patient-centric kinds (family patient) are counted `delayed_kind`; the patient_to_segment slot has no rows.
//  - message_unrouted (ISS-146, DV-22): one row per message with an OBR (or an OBR-less message) whose dispatch names no
//    kind (`unknown_kind`); the routed OBRs of the message still give their rows. message_error: one row per rejected
//    message (utf8, parse, multiple_msh, missing_pid). Both hold the message text, cut to Site::error_text_max_bytes on
//    a UTF-8 boundary (`truncated`); invalid UTF-8 bytes (a utf8 reject) become U+FFFD. Their MSH-7 is parsed without the
//    fold stream, so neither table moves it.
// The H2 kinds are additions to the generated schema (REQ-024 additive-only): the `common` kinds and ABI 4 stay as they were.
//
// The bed-kind rows are built by ParsePlanExtractor::store_rows (.frugal/plans/session-on-planextractor.md sections 3, 5):
//  - one StoreBinding per bed record, built at construction from the generated column indexes and each column's `source:`
//    (profiles/records/*.yaml, schema::column_source, Q5): a string column with a source is a text item, `SEG-N inexact` the raw-text
//    sibling, a typed column (value, samples) a plan item (OBX-5 routed by OBX-2: R25, Q2/Q3), a timestamp column and every
//    column without a source a `fill` item the site layer writes (time rules, recipes, ordinals, offsets);
//  - scopes: MSH/PV1 columns once per message, OBR columns once per OBR, OBX columns per row (an explicit row list: the routed
//    OBX of the OBR group; waveform: the sample OBX only, the period OBX decoded here through plan() and the f32 engine);
//  - dispatch, OBR grouping, rejects, recipe memos (OBX-3, PV1-3, PID-3/5/18), visit_to_bed, the ADT row and the
//    message_unrouted / message_error rows are site-written.
//
// Field rules (ISS-144): a field not parsed to a native type is stored whole (all repetitions, one string): MSH-3/4/21,
// PV1-3/6 (`bed_raw`, `prior_bed_raw`), OBR-4 (`service`), OBX-3/4/21 (`obx_id`/`obx_subid`/`obx_instance_id`), OBX-6/7/8/11,
// PID-3/5 (`patient_id_raw`, `patient_name`); no positional extras. A field parsed (recipe input, component) uses its first
// repetition and counts `shape` (Q18); a recipe that fails or is absent gives nulls (`recipe` counted only for a failing
// rule); "" and HL7 `""` are null in a nullable column (O-8). MSH-11, PV1-2, PV1-19: component 1. Times: TimeParser + one
// TimeResolver per session (ISS-119); a bad time is null, counted by TimeErr name, `gap_shifted` (an offset-less time moved
// forward through a DST gap) and `fold_second` (the resolver took the second occurrence of a fold time). Numbers (Q17):
// float32 only; OBX-5 is typed by OBX-2 (R25); numeric `value_text` = OBX-5 whole when the value is null, rounded/too wide
// or OBX-5 has more than one token; alarm `value_text` = OBX-5 whole; waveform `samples_text` = OBX-5 whole when a token is
// non-numeric or inexact. An empty OBX-5 is a null value, counted numbers.empty.
//
// Rejected (only a message_error row stored, the time stream unchanged): invalid UTF-8 (`utf8`), no MSH first or a parse
// failure (`parse`), a second MSH (`multiple_msh`), an ADT message without PID (`missing_pid`). Everything else is counted and
// the message kept. Not thread-safe: one Session per thread; the Site is shared.
//
// The types Session shares with the extractor (SessionOptions, SessionReport, SessionOutputs, SessionOutcome, ...) are in
// site_types.hpp (ISS-402): the extractor never includes this header.
#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "hl7core/parse/adt_snapshot.hpp"
#include "hl7core/parse/site_types.hpp"

namespace hl7core {

class Session;
namespace detail {
class AdtState;
const AdtState& adt_state_of(const Session& s);   // frugal: ISS-514  test access (core/parse/adt_state.hpp)
}  // namespace detail

// frugal: ISS-234
// frugal: REQ-068
class Session {
 public:
  using Outcome = SessionOutcome;  // frugal: ISS-402  the type moved to site_types.hpp; the name stays
  // Throws std::invalid_argument when check_site() fails or an option names a kind that is not a bed kind of the
  // site; std::logic_error when a bed record's column has a source or a derived name this layer does not know (a schema
  // change the site layer must follow).
  explicit Session(std::shared_ptr<const Site> profile, SessionOptions opt = {});
  ~Session();
  Session(const Session&) = delete;
  Session& operator=(const Session&) = delete;

  // source_offset: the message's byte offset in its source (stored in source_offset; source_length = msg.size()).
  // The returned Outcome is the session's one: the reference is valid until the next add() (or the Session's destruction); copy it
  // to keep it. frugal: ISS-415
  const Outcome& add(std::string_view msg, std::int64_t source_offset = 0);
  void reset_stream();     // a new fold-resolution stream (a new file); the session starts with none. frugal: REQ-020
  // frugal: ISS-476  a new ADT state (visit_to_bed change detection, merges): the current visit-to-bed map and the alias maps are
  // cleared, so each patient's next observation is a start row. take(), reset_stream() and reset_report() keep the state: it
  // belongs to one ordered stream of messages (one Session per stream; plan adt-mrg 3.4, 3.5)
  void reset_adt_state();
  // frugal: REQ-084  a checkpoint of the ADT state (hl7core/parse/adt_snapshot.hpp): groups, open placements, stale-rule times and
  // the last committed message's position (closed stays live in the store only), and the fold stream (AdtSnapshot::time, ISS-551:
  // the DST fold history per sender, as reset_stream() would clear it). adt_import clears the state and rebuilds it from one; the caller
  // then re-feeds the messages after the position. std::invalid_argument for another format_version, hash_rule or visit_id_sources
  // or an inconsistent snapshot (the state is then left cleared, or as it was when the version checks fail or the time section names
  // a sender twice or an outcome out of range). Between messages.
  void adt_export(AdtSnapshot& out) const;
  void adt_import(const AdtSnapshot& in);
  // frugal: REQ-084
  // frugal: DES-059  a shared ADT store (hl7core/parse/adt_snapshot.hpp: AdtStore) for this session's feed; nullptr detaches. The store
  // must outlive the attachment; it is called synchronously from add / adt_checkpoint / adt_load.
  //   reader: a patient, visit or account ID the state does not know is looked up once (find_group) before it counts as new; a group
  //   found joins the state before the message goes on (its rows carry the surviving ID; no merge row: the writer's session wrote
  //   them). A miss is remembered (no second lookup of that ID) until the state's sweep, a hit, reset_adt_state or a reload.
  //   writer: the groups a message's merges leave are sent with put_merge after the message commits (with the feed and the message's
  //   commit sequence: the store versions its group changes by them); a rolled-back message sends nothing. The writer never calls
  //   find_group, unless a merge-group cap is set (below).
  //   merge-group cap (frugal: ISS-552; SessionOptions::adt_max_groups, set_adt_max_groups; 0: none): between messages the least
  //   recently used merge groups the store holds as they are are evicted down to the cap; a later message naming one of their IDs
  //   reloads the whole group (find_group, either role), so the rows equal those without the cap. Never evicted: a group an open
  //   placement holds, a group whose put_merge failed, a reader's own merge, an imported checkpoint's group (none is known to be the
  //   store's). With no store attached nothing is evicted.
  //   closed stays, every role (owner 2026-11-29; the role is about merge groups only): each stay a message closes is sent with
  //   put_closed after the message commits, carrying the message's commit sequence (AdtSnapshot::Position::seq: committed messages
  //   counted, carried by checkpoints). An A13 whose visit has no open placement asks find_closed once (the visit's surviving ID,
  //   or for a placeholder stay its patient's: the key's highest-seq row); a stay that closed within the closed window
  //   (SessionOptions::adt_closed_window_ns, set_adt_closed_window) for the same surviving patient, in the same bed, is reopened
  //   with its original start time and source (the A13's own row is unchanged), and a tombstone row is put after the commit. A
  //   rolled-back message sends nothing. With no store attached an A13 starts a new stay. Memory keeps no closed stay.
  //   checkpoint_every: a save (feed, the snapshot adt_export gives, the closed window's lower bound: the store drops the feed's
  //   older closed stays) after every that many committed messages since the last save (0: none; adt_checkpoint and adt_load start
  //   the count again).
  // Errors: a find_group or find_closed that throws fails the message (rolled back, the exception to the caller, as any exception
  // inside add). A put_merge, put_closed or save that throws (after the commit) goes to the caller of add with the
  // message committed: its rows are stored and the state has moved on; the merges and closed-stay calls not sent are dropped (the
  // next checkpoint carries the groups) and a checkpoint that was due is tried again at the next commit.
  // adt_checkpoint: a save now. adt_load: load the feed's checkpoint and adt_import it; false (state unchanged) when the store has
  // none. Then the store's closed stays are rolled back to the session's commit sequence (rollback_closed: the checkpoint's seq;
  // with no checkpoint the session's own, 0 for a fresh session) and, for a writer, so are the merge groups (rollback_groups,
  // frugal: ISS-552: the group changes its put_merge calls made after that seq are undone), so the messages re-fed after the
  // position find the store as the uninterrupted session did (a capped writer's lookups included) and write the later rows again.
  // Readers never roll groups back, and a reader's lookup on a miss never rolls anything back. Both throw std::logic_error with
  // no store attached. Between messages.
  void attach_adt_store(AdtStore* store, std::string feed, AdtStoreRole role, std::uint64_t checkpoint_every = 0);
  // frugal: REQ-084  the closed window after construction (SessionOptions::adt_closed_window_ns, ns of message time); negative:
  // std::invalid_argument. Between messages.
  void set_adt_closed_window(std::int64_t ns);
  // frugal: ISS-552  the merge-group cap after construction (SessionOptions::adt_max_groups; 0: no limit); negative:
  // std::invalid_argument. Between messages.
  void set_adt_max_groups(std::int64_t n);
  void adt_checkpoint();
  bool adt_load();
  // frugal: ISS-269  the fold stream's debug sink: one line per counted fold anomaly (TimeResolver::set_debug_log); nullptr: off
  void set_debug_log(void (*fn)(void* user, const char* line), void* user);
  SessionOutputs take();       // the batches so far; the session starts new ones
  const SessionOutputs& outputs() const;
  // The bed kind names (outputs().bed_kinds) without closing the open runs, so a call between adds does not make the next add
  // reopen them (outputs() trims). Fixed for the life of the session. frugal: ISS-407
  const std::vector<std::string>& bed_kinds() const;
  const SessionReport& report() const;
  void reset_report();
  const Site& site() const;

  struct State;  // session.cpp

 private:
  friend const detail::AdtState& detail::adt_state_of(const Session& s);   // frugal: ISS-514  test access
  std::unique_ptr<State> s_;
};

}  // namespace hl7core
