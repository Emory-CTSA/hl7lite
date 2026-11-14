// Session on PlanExtractor (step 5e, ISS-234 / ISS-202, REQ-068; .frugal/plans/session-on-planextractor.md sections 3, 5). The
// site layer of the bed-centric rows: the same outputs, report and per-message outcome as BedRowBuilder (bed_rows.hpp, whose
// header documents the rules), with the bed-kind rows built by PlanExtractor::store_rows instead of hand-written writers:
//  - one StoreBinding per bed record, built at construction from the generated column indexes and each column's `source:`
//    (schema/*.yaml, schema::column_source, Q5): a string column with a source is a text item, `SEG-N inexact` the raw-text
//    sibling, a typed column (value, samples) a plan item (OBX-5 routed by OBX-2: R25, Q2/Q3), a timestamp column and every
//    column without a source a `fill` item the site layer writes (Session time rules, recipes, ordinals, offsets);
//  - scopes: MSH/PV1 columns once per message, OBR columns once per OBR, OBX columns per row (an explicit row list: the routed
//    OBX of the OBR group; waveform: the sample OBX only, the period OBX decoded here through plan() and the f32 engine);
//  - dispatch, OBR grouping, rejects, recipe memos (OBX-3, PV1-3, PID-3/5/18), patient_to_bed, the ADT row and the
//    message_unrouted / message_error rows stay site-written, as in BedRowBuilder.
// Differences from BedRowBuilder are the plan's section 5 changes only (OBX-5 by its OBX-2 type); core/tests/session_diff_test.cpp
// lists each allowed one with its rule. Not thread-safe: one Session per thread; the Profile is shared.
// Phase 1 (5e): beside BedRowBuilder; hl7c_session_* still uses BedRowBuilder. Shared types (BedOptions, BedReport, BedOutputs,
// BedErr) are renamed in 5f (Q7).
#pragma once

#include <cstdint>
#include <memory>
#include <string_view>

#include "hl7core/bed_rows.hpp"

namespace hl7core {

// frugal: ISS-234
// frugal: REQ-068
class Session {
 public:
  using Outcome = BedRowBuilder::Outcome;
  // ok, or missing_key at /kinds (as BedRowBuilder::check).
  static ProfileError check(const Profile& p) { return BedRowBuilder::check(p); }
  // Throws std::invalid_argument as BedRowBuilder does; std::logic_error when a bed record's column has a source or a derived
  // name this layer does not know (a schema change the site layer must follow).
  explicit Session(std::shared_ptr<const Profile> profile, BedOptions opt = {});
  ~Session();
  Session(const Session&) = delete;
  Session& operator=(const Session&) = delete;

  // source_offset: the message's byte offset in its source (stored in source_offset; source_length = msg.size()).
  Outcome add(std::string_view msg, std::int64_t source_offset = 0);
  void reset_stream();     // a new fold-resolution stream (a new file). frugal: REQ-020
  // frugal: ISS-269  the fold stream's debug sink: one line per counted fold anomaly (TimeResolver::set_debug_log); nullptr: off
  void set_debug_log(void (*fn)(void* user, const char* line), void* user);
  BedOutputs take();       // the batches so far; the session starts new ones
  const BedOutputs& outputs() const;
  const BedReport& report() const;
  void reset_report();
  const Profile& profile() const;

  struct State;  // session.cpp

 private:
  std::unique_ptr<State> s_;
};

}  // namespace hl7core
