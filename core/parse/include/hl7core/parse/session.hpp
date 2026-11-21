// Session: the bed-centric rows on ParsePlanExtractor (ISS-131 / H2, REQ-068, ISS-234, ISS-235; docs/HL7CORE_PY.md sections 2, 3, 7).
// Per message it emits, by the profile's `dispatch` (per OBR, Resolver::kind_for(m, seg)) and `kinds` (KindSpec), with no site
// literal in code:
//  - bed rows per bed kind (record numeric_sample, alarm, waveform_segment: the generated records of the same names):
//    bed_common columns, no patient columns; one row per OBX (numeric, alarm) or per sample OBX (waveform, period from
//    the same OBR);
//  - adt_event rows (record adt_event), one per ADT message;
//  - patient_to_bed observations: source 0 (ADT message, MSH-7), 1 (PID of a bed-centric message, MSH-7), 2 (vendor OBX
//    patient codes of the first `obx_codes` OBR, OBR-7). Nothing is merged; a null time is kept and counted.
//    No-pid policy (ISS-145, DV-12/DV-36, O-5): an observation whose OWN source gives no patient id (no PID segment, PID-3
//    empty, `""` or not resolved by recipe pid_3; an OBX code set without a non-empty mrn) is not stored and is counted
//    patient_to_bed.dropped_no_pid; the bed rows and the adt_event row of the message are kept. A PID id and an OBX mrn that
//    are both non-empty and differ count patient_to_bed.pid_conflict (both observations kept, DV-11).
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
//  - dispatch, OBR grouping, rejects, recipe memos (OBX-3, PV1-3, PID-3/5/18), patient_to_bed, the ADT row and the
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
#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "hl7core/parse/records/batch.hpp"
#include "hl7core/parse/parsers/message.hpp"
#include "hl7core/parse/sites/site.hpp"
#include "hl7core/parse/sites/recipe.hpp"
#include "hl7core/parse/parsers/time.hpp"

namespace hl7core {

// Why a message stored nothing (rejects) or what was counted while keeping it (the rest). Names: session_err_name().
// The one list of codes (frugal: ISS-225): enum, count, names and the reject flag (X(name, 1): a reject; ISS-242) derive from it;
// append only (values are ABI).
#define HL7CORE_SESSION_ERRORS(X) \
  X(ok, 0) \
  X(utf8, 1) /* reject: not valid UTF-8 */ \
  X(parse, 1) /* reject: parse() failed or the first segment is not MSH */ \
  X(multiple_msh, 1) /* reject: more than one MSH */ \
  X(missing_segment, 0) /* counted: no PV1 (null bed) in a bed or ADT message */ \
  X(unknown_kind, 0) /* counted: an OBR (or an OBR-less message) whose kind has no `kinds` entry (+ a message_unrouted row) */ \
  X(delayed_kind, 0) /* counted: a patient-centric kind (no rows yet) */ \
  X(recipe, 0) /* counted: a recipe rule failed (outputs null) */ \
  X(shape, 0) /* counted: a field with repetitions (the first one is used) */ \
  X(obx_before_obr, 0) /* counted: OBX segments before the first OBR (skipped) */ \
  X(empty_channel, 0) /* counted: an empty OBX-3 (null channel, row kept) */ \
  X(missing_pid, 1) /* reject: an ADT message without PID (Q36, ISS-137); a bed message without PID only drops its PID observation (dropped_no_pid) */ \
  X(no_period, 0) /* counted (ABI 5 additive, ISS-143): a waveform sample OBX after the last period OBX of its OBR (null sample_period_ms) */ \
  X(period_unit, 0) /* counted (ISS-143): a period OBX whose OBX-6 unit is unknown or whose value is not a positive period (null) */ \
  X(skipped_obx, 0) /* counted (ISS-143): a waveform-OBR OBX that is neither a sample (OBX-2 NA) nor the period (skipped), per OBX */ \
  X(too_large, 1) /* reject (ISS-397): a message over SessionOptions::max_message_bytes (opt-in), before any parse */
// frugal: ISS-225
enum class SessionErr : int {
#define HL7CORE_X(n, rej) n,
  HL7CORE_SESSION_ERRORS(HL7CORE_X)
#undef HL7CORE_X
};
inline constexpr int kSessionErrCount = 0
#define HL7CORE_X(n, rej) +1
    HL7CORE_SESSION_ERRORS(HL7CORE_X)
#undef HL7CORE_X
    ;
const char* session_err_name(SessionErr e);  // fixed ASCII, static storage
constexpr bool session_err_is_reject(SessionErr e) {  // frugal: ISS-242
  constexpr bool kRej[] = {
#define HL7CORE_X(n, r) r != 0,
      HL7CORE_SESSION_ERRORS(HL7CORE_X)
#undef HL7CORE_X
  };
  return kRej[static_cast<std::size_t>(e)];
}

// frugal: ISS-242  the per-message warning counts, in ABI order (HL7C_ENUM_WARN names; Outcome::warn).
enum class WarnKind : int { dropped_no_pid, pid_conflict, no_period, unknown, errors };
inline constexpr int kWarnCount = 5;
inline constexpr const char* kWarnNames[kWarnCount] = {"dropped_no_pid", "pid_conflict", "no_period", "unknown", "errors"};

// patient_to_bed `source` values.
enum class P2bSource : std::uint8_t { adt = 0, pid = 1, obx = 2 };

// frugal: REQ-068
struct SessionOptions {
  std::vector<std::string> kinds;  // bed kind names to emit; empty: every bed kind of the profile
  bool patient_to_bed = true;
  bool adt = true;
  bool no_bed = false;             // frugal: ISS-358  emit no bed kind (kinds must be empty): only fixed outputs are named
  std::size_t memo_entries = 0;    // frugal: ISS-410  entries per memo (recipe sets, OBX-3, dispatch); 0: the site's options.memo_entries, else derived from the profile (derived_memo_entries); else at least 2
  std::uint64_t max_message_bytes = 0;  // frugal: ISS-397  a longer message is rejected as errors.too_large (message_error row); 0: no limit
};

// The time counters (TimeCounter, report.hpp): TimeErr values 0..kTimeErrSlots-1 (names: time_err_name; 7, 8 retired, never
// counted), then the two non-error events. frugal: ISS-222
static_assert(static_cast<int>(TimeCounter::gap_shifted) == kTimeErrSlots, "report.hpp TimeCounter follows the TimeErr slots");

// Cumulative counters until reset_report() (docs/HL7CORE_PY.md section 2, Report). No strings: arrays indexed by enum
// (names only in for_each_counter). frugal: REQ-068, ISS-222
struct SessionReport {
  std::uint64_t messages = 0;                          // add() calls
  std::vector<std::uint64_t> rows;                     // rows stored, by profile kind index (bed kinds and the ADT kind); sized by init_kinds
  std::vector<std::uint8_t> rows_touched;              // 1: the kind was stored to, even with 0 rows (the sparse rule of the enumeration)
  std::array<std::uint64_t, kSessionErrCount> errors{};  // by SessionErr (rejects and counted problems)
  std::array<std::uint64_t, kTimeCounterCount> time{};  // by TimeCounter index (TimeErr value or gap_shifted / fold_second)
  NumberCounts numbers;                                // parsed stays 0 (ParsePlanExtractor counts it)
  FirstTooWide first_too_wide;                         // index = message ordinal since reset_report (0 based), pos = field byte offset
  std::uint64_t bad_utf8 = 0;  // frugal: ISS-321  text cells with invalid UTF-8 stored as null
  void init_kinds(std::size_t n) {
    rows.assign(n, 0);
    rows_touched.assign(n, 0);
  }
  void add_rows(std::size_t kind, std::uint64_t n) {
    rows[kind] += n;
    rows_touched[kind] = 1;
  }
  struct P2b {
    // null_pid: 0 since ISS-145 (an observation without a pid is dropped, counted dropped_no_pid); kept for ABI 5
    std::uint64_t obs = 0, null_pid = 0, null_time = 0;
    std::uint64_t dropped_no_pid = 0, pid_conflict = 0;  // frugal: ISS-145
  } patient_to_bed;
};

// frugal: ISS-242  the counters an Outcome reports, read before and after one message: WarnSnap::of(r) before add(), then
// diff(r, o.err, o.warn, o.patient_to_bed) after it.
// frugal: ISS-294  four counters only: a reject raises its own counter by exactly 1 and sets o.err, so `errors` comes from the outcome
struct WarnSnap {
  static constexpr std::size_t kN = 5;  // dropped_no_pid, pid_conflict, no_period, unknown, patient_to_bed.obs
  std::array<std::uint64_t, kN> v{};
  static WarnSnap of(const SessionReport& r) {
    return {{r.patient_to_bed.dropped_no_pid, r.patient_to_bed.pid_conflict, r.errors[static_cast<std::size_t>(SessionErr::no_period)],
             r.errors[static_cast<std::size_t>(SessionErr::unknown_kind)], r.patient_to_bed.obs}};
  }
  // The deltas since *this, into warn[kWarnCount] and p2b; a reject (err) counts 1 in errors.
  void diff(const SessionReport& r, SessionErr err, std::array<std::int64_t, kWarnCount>& warn, std::int64_t& p2b) const {
    const WarnSnap now = of(r);
    for (std::size_t i = 0; i < 4; ++i) warn[i] = static_cast<std::int64_t>(now.v[i] - v[i]);
    warn[static_cast<std::size_t>(WarnKind::errors)] = session_err_is_reject(err) ? 1 : 0;
    p2b = static_cast<std::int64_t>(now.v[4] - v[4]);
  }
};

// frugal: ISS-284  a message length as the int32 source_length column: above INT32_MAX it is clamped to INT32_MAX (never wrapped)
// and counted once in rep.numbers.too_wide (rep.first_too_wide: message ordinal msg_index, position 0)
std::int32_t clamp_source_length(std::size_t n, SessionReport& rep, std::size_t msg_index);

// The one counter enumeration of a Session report (ABI 6, R9; frugal: ISS-222): fn(group, key, int64) for messages (group ""),
// numbers.*, rows.*, errors.*, time.*, patient_to_bed.*; keys sorted within a group. Sparse: rows only for touched kinds,
// errors and time only when counted (so the output equals the string-map report it replaces). Kind names come from `prof`.
template <class F>
void for_each_counter(const SessionReport& r, const Site& prof, F&& fn) {
  const auto v = [](std::uint64_t x) { return static_cast<std::int64_t>(x); };
  std::vector<std::pair<std::string_view, std::int64_t>> t;
  const auto flush = [&](const char* group) {
    std::sort(t.begin(), t.end());
    for (const auto& [k, n] : t) fn(group, k, n);
    t.clear();
  };
  fn("", std::string_view("messages"), v(r.messages));
  for_each_number_counter(r.numbers, r.first_too_wide, true, fn);
  for (std::size_t i = 0; i < r.rows.size() && i < prof.kinds.size(); ++i)
    if (r.rows_touched[i]) t.emplace_back(prof.kinds[i].name, v(r.rows[i]));
  flush("rows");
  for (int i = 0; i < kSessionErrCount; ++i)
    if (r.errors[static_cast<std::size_t>(i)]) t.emplace_back(session_err_name(static_cast<SessionErr>(i)), v(r.errors[static_cast<std::size_t>(i)]));
  flush("errors");
  for (int i = 0; i < kTimeCounterCount; ++i)
    if (r.time[static_cast<std::size_t>(i)]) t.emplace_back(time_counter_name(i), v(r.time[static_cast<std::size_t>(i)]));
  flush("time");
  const auto& p = r.patient_to_bed;
  fn("patient_to_bed", std::string_view("dropped_no_pid"), v(p.dropped_no_pid));
  fn("patient_to_bed", std::string_view("null_pid"), v(p.null_pid));
  fn("patient_to_bed", std::string_view("null_time"), v(p.null_time));
  fn("patient_to_bed", std::string_view("obs"), v(p.obs));
  fn("patient_to_bed", std::string_view("pid_conflict"), v(p.pid_conflict));
  fn("", std::string_view("bad_utf8"), v(r.bad_utf8));   // frugal: ISS-321  appended last: earlier counter indexes unchanged
}

// The batches of take(): bed kinds in profile `kinds` order, adt_event, patient_to_bed, message_unrouted, message_error.
// frugal: REQ-068
struct SessionOutputs;
// frugal: ISS-225  one fixed (non-bed-kind) output of take(): its name and member
struct SessionFixedOutput {
  const char* name;
  RecordBatch SessionOutputs::*batch;
};
inline constexpr std::size_t kSessionFixedOutputs = 4;
struct SessionOutputs {
  // The fixed outputs in take() order, after the bed kinds: adt_event, patient_to_bed, message_unrouted, message_error
  // (names = HL7C_ENUM_TAKE; count = HL7C_SESSION_TAKE_FIXED).
  static const std::array<SessionFixedOutput, kSessionFixedOutputs>& fixed();
  std::vector<std::string> bed_kinds;  // profile kind names
  std::vector<RecordBatch> bed;        // bed[i]: rows of bed_kinds[i] (its generated record)
  RecordBatch adt_events{static_cast<int>(HL7C_RECORD_ADT_EVENT)};
  RecordBatch patient_to_bed{static_cast<int>(HL7C_RECORD_PATIENT_TO_BED)};
  RecordBatch message_unrouted{static_cast<int>(HL7C_RECORD_MESSAGE_UNROUTED)};  // frugal: ISS-146
  RecordBatch message_error{static_cast<int>(HL7C_RECORD_MESSAGE_ERROR)};
};

// The generated record (hl7c_record) of a `kinds.<k>.record` name, or -1.
int record_id_for_name(std::string_view record);

// frugal: ISS-234
// frugal: REQ-068
class Session {
 public:
  struct Outcome {
    std::string kind;      // the message's kind (the ADT kind, else the first emitted OBR's kind, else the dispatch answer)
    SessionErr err = SessionErr::ok;  // a reject code, else ok
    std::size_t rows = 0;  // bed and adt_event rows stored (patient_to_bed rows not included)
    std::string control_id;
    // frugal: ISS-242  this message's counts (deltas of the report counters around add(); a reject counts 1 in errors)
    std::int64_t patient_to_bed = 0;                    // patient_to_bed rows stored
    std::array<std::int64_t, kWarnCount> warn{};        // by WarnKind
  };
  // Throws std::invalid_argument when check_site() fails or an option names a kind that is not a bed kind of the
  // profile; std::logic_error when a bed record's column has a source or a derived name this layer does not know (a schema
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
  std::unique_ptr<State> s_;
};

}  // namespace hl7core
