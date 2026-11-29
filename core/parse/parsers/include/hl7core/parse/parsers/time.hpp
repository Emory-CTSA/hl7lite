// HL7 timestamp parser (DES-022): YYYYMMDDHHMMSS[.f{1,9}][+/-ZZZZ] to int64 UTC nanoseconds plus the offset in minutes.
//
// A timestamp with an explicit offset is converted with it; one without is local time in the Site's zone
// (std::chrono tzdb, no process-global TZ, no getenv), so several zones coexist in one process. Offset repair is
// site data. Real UTC offsets are multiples of 15 minutes: an explicit offset on that grid is used as is; one off
// the grid within tz.repair[].snap_offset_minutes (1..7, default 0) of the nearest grid point snaps to it (-0359 and
// -0401 give -0400, +0544 gives +0545); any other is `bad_offset`, with or without a repair block. A site may name a fixed offset instead of a zone, and the zone "UTC" never touches
// tzdb. Errors are values (REQ-036): a failed parse returns a code and utc_ns 0, nothing throws and nothing allocates.
//
// Differences from the legacy parse_time_python/fix_time (eval/tests/fixtures/profile/time.json lists each case):
//  - 14 digits is the full form; DT (8 digits) and the short DTM precisions YYYY, YYYYMM, YYYYMMDDHH, YYYYMMDDHHMM are
//    accepted with the missing parts at the start of the period (00:00 of the day, January, the 1st) in the site zone
//    (an explicit offset still applies; no fraction). Any other digit count below 14 (1..3, 5, 7, 9, 11, 13) is `too_short`.
//    TM (time of day) has no epoch and stays unsupported (`too_short`);
//  - repair snaps any offset within tolerance of a 15-minute multiple, legacy repaired only -0359/-0401/-0459/-0501;
//  - an offset off the 15-minute grid beyond the tolerance (-0302, +0010, +2359) is `bad_offset`, legacy accepted it;
//  - seconds 60 and 61 are `bad_time` (legacy rolled them into the next minute).
// A local time in a DST gap is shifted forward by the gap (02:30 on a spring-forward day in New York is 03:30 EDT); one in a
// fold (fall-back hour) is the first occurrence, flagged by fold_seconds > 0 (legacy raised for both). TimeResolver below picks
// the second occurrence for a stream of in-order messages once the clock walks back (ISS-119).
//
// The zone's transitions are read from tzdb once, in the constructor, into a private table (about 1760..2262): parse()
// never calls into tzdb (libstdc++ fills its per-zone cache lazily, which ThreadSanitizer reports as a race), takes no
// lock and allocates nothing. A TimeParser is immutable after construction: one may be shared by all threads. Local
// times before the zone's first standard-time transition (pre-1884 for America/New_York) take libstdc++ 13's offset,
// which is wrong there (see time_test.cpp).
#pragma once

#include <cstdint>
#include <cstring>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "hl7core/parse/parsers/message.hpp"
#include "hl7core/parse/parsers/report.hpp"
#include "hl7core/parse/parsers/time_state.hpp"
#include "hl7core/parse/parsers/time_zone.hpp"

namespace hl7core {

// frugal: ISS-268
// frugal: ISS-269
// A start/end time role of a segment field (DES-049 rule 5): data of the H7FE2 role block (PlanRoutingTable::time_roles()); the
// engines do not read it. The TimeResolver takes the role span from its owner (frugal: ISS-402).
enum class TimeRoleKind : std::uint8_t { start = 1, end = 2 };
struct TimeRole {
  std::uint32_t tag = 0;   // plan_routing_key packing of the segment name
  std::uint8_t field = 0;  // 1..kPlanRoutingMaxField
  TimeRoleKind role = TimeRoleKind::start;
};

// The one list (frugal: ISS-225): X(name, value). 7, 8 retired (ISS-119: gap and fold local times resolve; they were
// nonexistent_local, ambiguous_local). The numbers stay reserved: TimeCount::err and the dt err_class of the C ABI index
// by enumerator. A later enumeration group (HL7C_ENUM_TIME) is one enumerator over kTimeErrSlots / time_err_name.
#define HL7CORE_TIME_ERRORS(X) \
  X(ok, 0) \
  X(too_short, 1)     /* a digit count that is neither 14 nor 4, 6, 8, 10, 12 (the short forms) */ \
  X(bad_char, 2)      /* anything but digits, one '.' plus 1..9 digits, and a trailing +/-HHMM */ \
  X(bad_date, 3)      /* year 0, month, or day out of range (leap years honoured) */ \
  X(bad_time, 4)      /* hour > 23, minute > 59 or second > 59 */ \
  X(bad_offset, 5)    /* offset hour > 23, minute > 59, or off the 15-minute grid beyond the repair tolerance */ \
  X(out_of_range, 6)  /* the instant does not fit int64 nanoseconds */ \
  X(no_zone, 9)       /* the site names a zone this system's tzdb does not know (or has no tzdb) */
enum class TimeErr : std::uint8_t {
#define HL7CORE_X(n, v) n = v,
  HL7CORE_TIME_ERRORS(HL7CORE_X)
#undef HL7CORE_X
};
inline constexpr int kTimeErrSlots = static_cast<int>(TimeErr::no_zone) + 1;  // slots 0..9; 7 and 8 retired (no name)

// Fixed ASCII name (static storage); "?" for a retired or unknown slot.
const char* time_err_name(TimeErr e);
// frugal: ISS-311  the name of slot i, or nullptr for a retired or out-of-range slot (HL7C_ENUM_TIME)
const char* time_err_slot_name(int i);

// frugal: REQ-036
struct TimeValue {
  TimeErr err = TimeErr::ok;
  // > 0: an offset-less local time inside a fold of that many seconds; utc_ns is the first occurrence, the second is
  // utc_ns + fold_seconds * 1e9 at offset_minutes - fold_seconds / 60. 0 otherwise (also on error).
  std::int32_t fold_seconds = 0;
  // frugal: ISS-199  > 0: an offset-less local time inside a spring-forward gap, read with the offset before it: utc_ns is
  // gap_seconds later than the same wall time at offset_minutes (the offset after the gap). 0 otherwise.
  std::int32_t gap_seconds = 0;
  std::int64_t utc_ns = 0;      // nanoseconds since the Unix epoch (UTC); 0 on error
  int offset_minutes = 0;       // the offset that was applied (after repair); 0 on error
  bool ok() const { return err == TimeErr::ok; }
};

// frugal: REQ-020
// frugal: DES-022
class TimeParser {
 public:
  // Never throws. A site without a tz block reads offset-less times as UTC. An unknown zone leaves setup_error()
  // at no_zone: timestamps with an explicit offset still parse, offset-less ones return no_zone.
  // `tz` is Site::tz; a default TzSpec (no zone, not fixed) reads offset-less times as UTC. frugal: ISS-402
  explicit TimeParser(const TzSpec& tz);

  TimeValue parse(std::string_view s) const;  // no allocation, no locks  // frugal: REQ-020
  // The scalar form of parse(): same results, byte-at-a-time digits and a binary search over all spans. The oracle of the differential tests and the
  // baseline of the benchmark.
  TimeValue parse_reference(std::string_view s) const;
  TimeErr setup_error() const { return setup_; }
  int repair_snap_minutes() const { return snap_; }  // the offset repair tolerance (0..7), also used by parse_tod
  int walkback_minutes() const { return walkback_; }  // tz.ambiguous_walkback_minutes (TimeResolver)
  // frugal: ISS-267  fold anchor keys: the site values (-1 = absent), and the effective values for one fold of
  // fold_minutes (L, a window's fold_seconds / 60): K_eff = min(K, L), D_eff = min(D, L - K_eff) (D absent: L - K_eff),
  // W = W if set, else max(D_eff, K_eff). TimeResolver calls fold_keys per fold.
  int max_message_delay_minutes() const { return delay_; }
  int fold_anchor_window_minutes() const { return anchor_window_; }
  bool ambiguous_default_second() const { return ambiguous_second_; }
  int sender_stats_half_life_hours() const { return half_life_h_; }
  struct FoldKeys {
    int walkback = 0, delay = 0, window = 0;  // minutes
  };
  FoldKeys fold_keys(int fold_minutes) const;

  // A fold window: the UTC seconds [transition_s - seconds, transition_s + seconds) whose local times occur twice (the
  // first half before the backward transition, the second after it).
  struct Fold {
    std::int64_t transition_s = 0;
    int seconds = 0;
  };
  // The fold window containing the instant, false when it is outside every one (always false for a fixed offset or UTC).
  bool fold_at(std::int64_t utc_ns, Fold& f) const;
  // frugal: ISS-160  fold_at() on floor UTC seconds u_s, plus the UTC-seconds interval [lo, hi) holding u_s on which the
  // answer (and f) is the same: TimeResolver's O(1) window cache.
  bool fold_span(std::int64_t u_s, Fold& f, std::int64_t& lo, std::int64_t& hi) const;
  // frugal: ISS-556  the zone's UTC offset in seconds at UTC second u_s (the spans parse() reads; a fixed offset; 0 for UTC or an
  // unknown zone)
  int utc_offset_seconds(std::int64_t u_s) const;

 private:
  bool parse_fixed(std::string_view s, TimeValue& out) const;  // frugal: ISS-160  common shapes; false: use parse_impl
  struct Span {  // one tzdb sys_info: UTC seconds [begin, end) at `offset` seconds
    std::int64_t begin, end;
    int offset;
  };
  template <unsigned Mode> TimeValue parse_impl(std::string_view s) const;  // Mode bit 0: SWAR digits, bit 1: per-year span index (parse() uses both)
  std::vector<Span> spans_;  // empty: fixed offset (fixed_min_)
  std::vector<std::uint32_t> year_first_;  // per local year from year_base_: the first span whose local end is after January 1st 00:00
  int year_base_ = 0;
  int fixed_min_ = 0;
  TimeErr setup_ = TimeErr::ok;
  int snap_ = 0;  // offset repair tolerance in minutes (0..7)
  int walkback_ = 5;
  int delay_ = -1, anchor_window_ = -1;  // frugal: ISS-267  -1: absent
  bool ambiguous_second_ = false;
  int half_life_h_ = 24;
  std::vector<Fold> folds_;  // backward transitions, ascending
};

// Fold resolution from the MSH-7 anchor (DES-049 rules 1-4 and 6; ISS-267). TimeParser::parse() is stateless and returns the
// first occurrence F of a local time in a fold of L (fold_seconds); the second is S = F + L. Per fold, K = K_eff, D = D_eff and
// W come from TimeParser::fold_keys(L).
//  - begin_message(), once per accepted message, by the stream owner, before any cell of the message: MSH-7 (component 1 of
//    the first repetition) is parsed once into the anchor A.
//    rule 1: an explicit offset is exact; inside a fold window at/after the transition it makes the sender sticky;
//    rule 2: an anchor more than W from every fold window (W of that window's L) is far: no content time uses it;
//    rule 3: per sender (raw MSH-3 + MSH-4), P = the sender's last anchor. Outside every fold window the sender learns: a step
//    back d = P - A > K is a `delay` (not learned when d >= the zone's fold length), an in-order step A - P > 0 a `gap`; both
//    are decaying maxima (halved per tz.sender_stats_half_life_hours of the sender's MSH-7 time). An offset-less MSH-7 in a
//    fold window, d = P - F, G = max(gap, K), delay = the learned one, else D_eff (cold start): no history -> ambiguous_default;
//    sticky in this window -> S; d <= K -> F; d <= delay: d < L - G -> out of order (F, not sticky, P kept), else ambiguous
//    (rule 6, P kept); S - P <= G -> S (sticky); else out of order (F, P kept).
//  - resolve_inplace(), per content value, reads only the message's anchor (no cell state: any order of the cells gives the
//    same times; a message across the rollback resolves per time):
//    rule 1: an explicit offset or a time outside every fold is returned as is;
//    rule 4: the one candidate in (A - D, A + K]; a value equal to MSH-7's wall time takes MSH-7's occurrence;
//    rule 6: otherwise ambiguous_default (first unless tz.ambiguous_default is second).
//  - resolve_cell(), per content cell (ISS-268), adds rule 5 between 4 and 6: the first fold cell rule 4 cannot settle scans the
//    message begin_message(const Message&) saved (its start/end role fields, the resolver's roles, component 1
//    of the first repetition, segment order) and decides every role cell once (message-local start/end and step-back
//    evidence, else the sender's content flag); each cell finds its pick by its offset in Message::body(). A token outside
//    the body (escaped) or not at a role field's offset (no role, a later repetition) takes rule 6. The sender's content
//    state (P_c, its window, second) is decided from the pre-message snapshot and committed by the scan; mark()/rollback()
//    undo it. The saved Message must outlive the message's cells (rollback and reset forget it): a destroyed Message cannot be
//    detected. A Message re-parsed or cleared after begin_message (Message::generation() changed) without a new begin takes rule 6.
// Errors pass through. The sender map grows with the senders seen (one entry per sender); reset() clears it.
// Ownership: one TimeResolver per stream (file, batch, Session), used by one thread at a time; copyable. The stream's owner
// begins each message (Session, ParsePlanExtractor::begin for its own stream); begin_message is idempotent by MSH-7 +
// MSH-3/4 + MSH-10. mark()/rollback() undo one begin_message (a rejected message, a throwing call) in O(1) without
// allocating. The TimeParser is shared and must outlive it.
// frugal: REQ-020
// frugal: DES-049
// frugal: ISS-267
class TimeResolver {
 public:
  // The rule that decided a value (ISS-268/269 hook).
  enum class Rule : std::uint8_t {
    none,        // an error: passed through
    exact,       // rule 1: an explicit offset, or no fold
    anchor,      // rule 4
    content,     // rule 5 (resolve_cell)  // frugal: ISS-268
    unresolved,  // rule 6
  };
  // What begin_message() did with MSH-7 (ISS-269 hook).
  enum class Anchor : std::uint8_t {
    missing,       // empty or bad MSH-7: no anchor
    far,           // rule 2: far from every fold window (exact; the sender learns)
    outside,       // near a fold window, outside it (exact; the sender learns)
    exact,         // rule 1: an explicit offset inside a fold window
    first_seen,    // rule 3: no history: ambiguous_default
    in_order,      // rule 3: F
    fold_step,     // rule 3: S, the sender becomes sticky
    sticky,        // rule 3: S
    out_of_order,  // rule 3: a late message (F, or S when sticky); the sender's last anchor is kept
    ambiguous,     // rule 3: the sender's delay reaches L - G: ambiguous_default; the sender's last anchor is kept
  };
  struct Mark {
    std::uint64_t epoch = 0;
    bool scanned = false;  // frugal: ISS-268  a rule 5 scan had committed in this epoch
  };
  // A sender's learned statistics decayed to the MSH-7 time at_ns; -1: not learned (ISS-269 debug hook, tests)
  struct SenderStats {
    std::int64_t delay_ns = -1, gap_ns = -1;
  };

  // `roles`: the rule 5 role table (PlanRoutingTable::time_roles()); the span's table must outlive the resolver. frugal: ISS-402
  TimeResolver(const TimeParser& tp, std::span<const TimeRole> roles) : tp_(&tp), roles_(roles) {}
  // tp.parse(s), or the MSH-7 parse begin_message() kept when s is that text (MSH-7 is parsed once per message)
  TimeValue parse_text(std::string_view s) const {
    if (s.size() == msh7_n_ && std::memcmp(s.data(), msh7_text_, s.size()) == 0) return msh7_;
    return tp_->parse(s);
  }
  TimeValue parse(std::string_view s) { return resolve(parse_text(s)); }
  TimeValue resolve(TimeValue v) { resolve_inplace(v); return v; }  // v: a TimeParser::parse() result (or a value built from an explicit offset)
  Rule resolve_inplace(TimeValue& v) const;  // frugal: ISS-259  resolve() on v itself (rules 1, 4, 6)
  // frugal: ISS-268  rules 1, 4, 5, 6 for one content cell: v parsed from tok, a view into the saved Message's body()
  Rule resolve_cell(TimeValue& v, std::string_view tok);
  // Idempotent per message: beginning the message begun last again (same MSH-7, MSH-3, MSH-4 and MSH-10 texts; an empty MSH-10
  // compares the other three only; no rollback or reset since) changes nothing and returns its outcome. MSH-10 is identity only.
  // Either form drops the rule 5 decisions (a later cell rescans, from the same pre-message state: the same picks).
  Anchor begin_message(const Message& m);  // frugal: ISS-268  also saves &m for rule 5
  // MSH-7 component 1, MSH-3, MSH-4, MSH-10 raw; no Message: rule 5 does not apply
  Anchor begin_message(std::string_view msh7, std::string_view msh3, std::string_view msh4, std::string_view msh10 = {});
  // A mark before a message; rollback() restores the anchor and the sender entry as they were at the mark when at most one
  // begin_message() ran since (true), else changes nothing (false). A rule 5 scan after the mark (before or after that
  // begin_message) is undone too; a scan of the previous message after the mark makes it false.
  Mark mark() const { return {epoch_, scan_committed_}; }  // frugal: ISS-267
  bool rollback(Mark m);
  void reset();  // a new stream: no anchor, no senders
  // frugal: REQ-084
  // frugal: ISS-551  the stream state as plain data (time_state.hpp), between messages: export_state fills `out` (senders sorted);
  // import_state replaces the stream with it (as reset(), then the senders and the message begun last), so the next messages
  // resolve as they would have on the exporting resolver. Cold: a checkpoint's save and load only. import_state throws
  // std::invalid_argument for a sender given twice or an outcome out of range, leaving the resolver as it was.
  void export_state(TimeStreamState& out) const;
  void import_state(const TimeStreamState& in);
  SenderStats sender_stats(std::string_view msh3, std::string_view msh4, std::int64_t at_ns) const;
  const TimeParser& parser() const { return *tp_; }
  // frugal: ISS-269  the stream owner, at the successful end of a message (while its Message is alive): adds the fold anomalies
  // of the message begun last not counted yet to time[] (indexed by TimeCounter, report.hpp), then sends their debug lines.
  // A begin again or a resend with the same MSH-10 and a rescan count nothing twice; a rolled-back message counts nothing.
  void take_counts(std::uint64_t* time, std::size_t message_index);
  // frugal: ISS-269  a debug sink: one line per counted anomaly, naming the message index and the field, never a value;
  // nullptr (the default): off, nothing is formatted or recorded
  void set_debug_log(void (*fn)(void* user, const char* line), void* user);

 private:
  struct Stat {  // a decaying maximum: v_ns set at the MSH-7 time at_ns, halved per half-life after it; v_ns < 0: none
    std::int64_t v_ns = -1, at_ns = 0;
  };
  struct Sender {
    std::int64_t last_ns = 0;   // P
    std::int64_t sticky_s = 0;  // the fold window (transition) the sender is sticky in, when sticky
    bool sticky = false;
    bool anchored = false;  // frugal: ISS-268  the entry has MSH-7 history (last_ns, delay, gap are meaningful)
    Stat delay, gap;
    // frugal: ISS-268  rule 5 content flag: P_c (the latest start of the last scanned message), its fold window (transition;
    // 0 none), and whether that message ended on the second occurrence
    std::int64_t content_ns = 0, content_s = 0;
    bool content_second = false;
  };
  // frugal: ISS-268  DES-049 rule 3 inside a fold window (no sticky): F first, P last, L fold length, K walkback, delay,
  // gap (absent: none learned); G = max(gap, K)
  enum class Step : std::uint8_t { in_order, out_of_order, ambiguous, fold_step };
  static Step fold_step_of(std::int64_t F, std::int64_t P, std::int64_t L, std::int64_t K, std::int64_t delay,
                           std::optional<std::int64_t> gap);
  std::int64_t decayed(const Stat& s, std::int64_t at_ns) const;
  void learn(Stat& s, std::int64_t v_ns, std::int64_t at_ns) const;
  int zone_fold_seconds(std::int64_t u_s) const;  // the fold length nearest u_s (the memo's instant, outside windows), else 3600
  static void make_key(std::string& k, std::string_view msh3, std::string_view msh4);
  struct Msg {                  // the message's anchor
    bool have = false, near = false, fold = false;  // fold: MSH-7 is an offset-less fold time
    std::int32_t fold_seconds = 0;
    std::int64_t a_ns = 0, first_ns = 0;  // A; MSH-7's first occurrence when fold
  };
  bool near_window(std::int64_t a_ns);  // rule 2
  bool rule4(TimeValue& v) const;       // frugal: ISS-268  rule 4 on a fold value: true when it decided v
  void scan();                          // frugal: ISS-268  rule 5: decide the saved message's role cells, commit the content flag
  Anchor begin_texts(std::string_view msh7, std::string_view msh3, std::string_view msh4, std::string_view msh10);
  void forget_message();  // frugal: ISS-268  rollback, reset
  // frugal: ISS-268  rule 5 state: the message begun last (begin_message(const Message&)); the scan's picks ascending by body
  // offset; the sender's content fields before this message (snapshot at the first scan after begin_impl)
  enum class Pick : std::uint8_t { first, second, unresolved };
  struct Memo {
    std::uint32_t off;
    Pick pick;
  };
  // frugal: ISS-269  a role cell of the saved message (collect_roles()); val: the value so far; w: fold window (transition_s), L, K in ns
  struct Cell {
    TimeValue v;
    std::int64_t val = 0, w = 0, L = 0, K = 0;
    std::uint32_t off = 0;
    std::size_t seg = 0;
    std::ptrdiff_t start = -1;  // an end's start cell
    TimeRoleKind role{};  // set by collect_roles()
    std::uint8_t field = 0;  // the role's field number
    bool open = false, win = false;  // open: a fold value rules 1 and 4 leave to rule 5; win: in a fold window
    Pick pick = Pick::first;
  };
  std::vector<Cell> cells_;  // reused buffer, filled by collect_roles()
  void collect_roles();      // frugal: ISS-269  cells_ = the saved message's role cells (segment order, ascending offset per segment)
  const Message* msg_ptr_ = nullptr;
  std::uint64_t msg_gen_ = 0;  // msg_ptr_->generation() at begin_message: a re-parse without a new begin skips rule 5
  std::vector<Memo> memo_;
  bool scanned_ = false, pre_have_ = false;
  std::int64_t pre_ns_ = 0, pre_s_ = 0;
  bool pre_second_ = false;
  // frugal: ISS-268  the scan's undo: the sender entry before the epoch's first scan commit, and whether the scan created it;
  // prev_: the previous epoch committed a scan (a mark before it cannot roll back across)
  bool scan_committed_ = false, prev_scan_committed_ = false, scan_undo_inserted_ = false;
  Sender scan_undo_old_;
  void undo_scan();
  // frugal: ISS-269  what the message begun last decided (per epoch, not counted while deciding), and which parts take_counts()
  // has counted; begin_impl() clears it, keeping the previous epoch's in undo_parts_ for rollback()
  struct Parts {
    Anchor begin = Anchor::missing;
    char rule3 = 0;  // out_of_order: 'b', 'd' or 's' (sticky)
    bool delay_not_learned = false, fold_seen = false, scan_ran = false;
    bool counted_begin = false, counted_scan = false, counted_ends = false;
    std::uint16_t scan_out_of_order = 0, scan_ambiguous = 0;  // rule 5c, per fold window
  };
  Parts parts_, undo_parts_;
  // debug (only with a sink): one event per line; seg 0: MSH-7; npos: "content"
  struct DebugEv {
    int counter;
    std::size_t seg;
    std::uint32_t field;
    const char* rule;
  };
  struct Rule6 {  // a rule-6 content token: its body offset (kNoOff: not in the body)
    std::uint32_t off;
    bool sent;
  };
  static constexpr std::uint32_t kNoOff = 0xffffffffu;
  void (*dbg_fn_)(void*, const char*) = nullptr;
  void* dbg_user_ = nullptr;
  std::vector<DebugEv> scan_ev_, dbg_ev_;
  std::vector<Rule6> rule6_;
  std::uint64_t check_ends();  // frugal: ISS-269  end-before-start pairs of the saved message (final values)
  void send_line(int counter, std::size_t index, std::size_t seg, std::uint32_t field, const char* rule) const;
  const TimeParser* tp_;
  std::span<const TimeRole> roles_;
  Msg msg_;
  TimeValue msh7_;
  std::size_t msh7_n_ = static_cast<std::size_t>(-1);
  char msh7_text_[32] = {};
  std::unordered_map<std::string, Sender> senders_;
  std::string key_;  // the last begin_message's sender key (length-prefixed MSH-3 + MSH-4)
  // frugal: ISS-267  the message begun last (idempotent begin_message): its MSH-7 text, its outcome; next_key_: scratch
  std::string next_key_, begun_msh7_, begun_msh10_;
  bool begun_ = false;
  Anchor begun_out_ = Anchor::missing;
  Anchor begin_impl(std::string_view msh7);
  // undo of the last begin_message
  Msg undo_msg_;
  bool undo_sender_ = false, undo_inserted_ = false;
  Sender undo_old_;
  std::uint64_t epoch_ = 0;
  // frugal: ISS-160  memo of the last fold_span(): pure function of the instant, not stream state (reset() keeps it)
  bool span_in_ = false;
  std::int64_t span_lo_ = 0, span_hi_ = 0;
  TimeParser::Fold span_fold_;
};

// Counts of one multi-token field that every caller needs (decode_times_brief); TimeCount adds the per-class and per-shape tallies.
// frugal: REQ-059
struct TimeBrief {
  std::size_t parsed = 0;           // tokens that parsed (stored up to the capacity)
  std::size_t bad = 0;              // non-empty tokens that did not parse
  std::size_t first_bad_pos = 0;    // byte offset in the field of the first bad token; meaningful when bad > 0
  TimeErr first_err = TimeErr::ok;  // the TimeErr of the first bad token
  friend bool operator==(const TimeBrief&, const TimeBrief&) = default;
};

// Counters of one multi-token field (decode_times), in the style of NumberCounts. The shape counters tally accepted tokens only and are
// bumped here, from the token text, never inside TimeParser::parse (its 14-digit SWAR path carries no counters).
// The per-class and per-shape counters are 32-bit (a field of over 4G tokens cannot occur): the struct stays under 128 bytes, which the
// compiler zeroes with vector stores; a larger one is zeroed by `rep stos`, +37 cycles per call (time_bench).
// frugal: REQ-059
struct TimeCount : TimeBrief {
  std::uint32_t err[10] = {};       // bad tokens per TimeErr (index = enumerator; [0] stays 0)
  std::uint32_t digits[6] = {};     // accepted tokens by date/time digit count 4, 6, 8, 10, 12, 14 (index (d - 4) / 2)
  std::uint32_t with_fraction = 0;  // accepted tokens with a '.' fraction
  std::uint32_t with_offset = 0;    // accepted tokens with a trailing +/-HHMM
  friend bool operator==(const TimeCount&, const TimeCount&) = default;
};

namespace detail {
// Shared loop of decode_times (Full) and decode_times_brief. The counts live in locals and are copied out at the end: counting through
// the reference would reload them after every store to `out` (an int64_t store may alias a size_t). frugal: REQ-059
template <bool Full, class R>
inline std::size_t decode_times_impl(const TimeParser& tp, std::string_view field, const Separators& seps, std::int64_t* out, std::size_t cap,
                                     R& result) {
  TimeBrief b;
  [[maybe_unused]] TimeCount c;  // the tallies (Full only)
  const std::size_t n = field.size();
  std::size_t i = 0;
  while (i < n) {
    if (field[i] == seps.rep || field[i] == seps.comp) {
      ++i;
      continue;
    }
    std::size_t e = i + 1;
    while (e < n && field[e] != seps.rep && field[e] != seps.comp) ++e;
    const std::string_view tok = field.substr(i, e - i);
    const TimeValue v = tp.parse(tok);
    if (v.ok()) {
      if (b.parsed < cap) out[b.parsed] = v.utc_ns;
      ++b.parsed;
      if constexpr (Full) {
        const std::size_t tn = tok.size();
        const bool off = tn >= 5 && (tok[tn - 5] == '+' || tok[tn - 5] == '-');
        const std::size_t blen = off ? tn - 5 : tn;
        ++c.digits[((blen > 14 ? 14 : blen) - 4) / 2];
        c.with_fraction += blen > 14;
        c.with_offset += off;
      }
    } else {
      if (b.bad == 0) {
        b.first_bad_pos = i;
        b.first_err = v.err;
      }
      ++b.bad;
      if constexpr (Full) ++c.err[static_cast<std::size_t>(v.err)];
    }
    i = e;
  }
  if constexpr (Full) {
    static_cast<TimeBrief&>(c) = b;
    result = c;
  } else {
    result = b;
  }
  return b.parsed < cap ? b.parsed : cap;
}
}  // namespace detail

// Whole-field decode: the tokens of `field`, split on seps.rep / seps.comp (empty tokens skipped, a separator is never part of a
// token: a '.', '+', '-' or digit used as a separator cuts the timestamp there), each parsed by tp.parse() to UTC nanoseconds.
// Stores up to `cap` values in order, `result` receives the counts of the whole field (parsed also past the capacity); the result is the
// number stored. Reads only inside the field. decode_times_brief is the same without the tallies (what DtEngine::decode needs).
// frugal: REQ-059
inline std::size_t decode_times(const TimeParser& tp, std::string_view field, const Separators& seps, std::int64_t* out, std::size_t cap,
                                TimeCount& result) {
  return detail::decode_times_impl<true>(tp, field, seps, out, cap, result);
}
inline std::size_t decode_times_brief(const TimeParser& tp, std::string_view field, const Separators& seps, std::int64_t* out, std::size_t cap,
                                      TimeBrief& result) {
  return detail::decode_times_impl<false>(tp, field, seps, out, cap, result);
}

// ---- tod: HL7 TM (time of day) ------------------------------------------------------------------------------------------------------
// HH, HHMM, HHMMSS, HHMMSS.f{1,4}, each with an optional +/-ZZZZ. The value is the wall-clock time as written in nanoseconds since midnight
// (0 .. 86399999900000); there is no date, so nothing is converted to UTC and the site zone is not applied. Companions, in the dt style:
// `digits` = digits given (2, 4, 6, or 6 + fraction digits = 7..10) and `offset_minutes` = the zone as given after the same repair as dt
// (15-minute grid, snap tolerance of the TimeParser), kNoZone when the token has none. Errors reuse TimeErr: bad_char (anything but the
// grammar, a fraction on anything but HHMMSS, more than 4 fraction digits, more than 6 digits), too_short (0, 1, 3 or 5 digits), bad_time
// (hour > 23, minute > 59, second > 59), bad_offset (as dt). Errors are values; no allocation, nothing throws.
// frugal: ISS-079
inline constexpr std::int16_t kNoZone = -32768;
struct TodValue {
  TimeErr err = TimeErr::ok;
  std::int64_t ns = 0;                      // nanoseconds since midnight; 0 on error
  std::uint8_t digits = 0;                  // 2, 4, 6, 7..10; 0 on error
  std::int16_t offset_minutes = kNoZone;  // kNoZone: none given (and on error)
  bool ok() const { return err == TimeErr::ok; }
  friend bool operator==(const TodValue&, const TodValue&) = default;
};

namespace detail {
inline bool tod_digit(char c) { return static_cast<unsigned>(c - '0') <= 9; }
// The tail shared by the scalar oracle and the fast path: validated hh/mm/ss and `nd` digits; parses the fraction (s[6..blen)) and the offset.
// `frac_at` = 6 when the token has bytes 6..blen-1 beyond the HHMMSS digits (checked here).
inline TodValue tod_finish(std::string_view s, std::size_t blen, bool has_off, std::size_t nd, int hh, int mm, int ss, int snap) {
  TodValue v;
  auto fail = [&v](TimeErr e) {
    v.err = e;
    v.ns = 0;
    v.digits = 0;
    v.offset_minutes = kNoZone;
    return v;
  };
  std::int64_t frac_ns = 0;
  std::size_t nf = 0;
  if (blen > nd) {  // a fraction: only after HHMMSS, '.' and 1..4 digits
    if (nd != 6 || s[6] != '.' || blen < 8 || blen > 11) return fail(TimeErr::bad_char);
    std::int64_t scale = 100000000;
    for (std::size_t i = 7; i < blen; ++i) {
      if (!tod_digit(s[i])) return fail(TimeErr::bad_char);
      frac_ns += static_cast<std::int64_t>(s[i] - '0') * scale;
      scale /= 10;
    }
    nf = blen - 7;
  }
  if (hh > 23 || mm > 59 || ss > 59) return fail(TimeErr::bad_time);
  int off = kNoZone;
  if (has_off) {
    const char* o = s.data() + blen;
    for (int i = 1; i <= 4; ++i)
      if (!tod_digit(o[i])) return fail(TimeErr::bad_offset);
    const int oh = (o[1] - '0') * 10 + (o[2] - '0'), om = (o[3] - '0') * 10 + (o[4] - '0');
    if (oh > 23 || om > 59) return fail(TimeErr::bad_offset);
    int mag = oh * 60 + om;  // snap an off-grid offset to the nearest 15-minute point within `snap` minutes (as dt)
    const int r = mag % 15;
    if (r != 0) {
      if ((r <= 7 ? r : 15 - r) > snap) return fail(TimeErr::bad_offset);
      mag += r <= 7 ? -r : 15 - r;
      if (mag >= 24 * 60) return fail(TimeErr::bad_offset);
    }
    off = o[0] == '-' ? -mag : mag;
  }
  v.ns = ((static_cast<std::int64_t>(hh) * 60 + mm) * 60 + ss) * 1000000000 + frac_ns;
  v.digits = static_cast<std::uint8_t>(nd + nf);
  v.offset_minutes = static_cast<std::int16_t>(off);
  return v;
}
}  // namespace detail

// The scalar oracle: byte-at-a-time digits.
inline TodValue parse_tod_reference(std::string_view s, int snap = 0) {
  const std::size_t n = s.size();
  const bool has_off = n >= 5 && (s[n - 5] == '+' || s[n - 5] == '-');
  const std::size_t blen = has_off ? n - 5 : n;
  std::size_t k = 0;
  while (k < blen && detail::tod_digit(s[k])) ++k;
  TodValue bad;
  if (k == blen && (k > 6 || ((k & 1u) != 0) || k == 0)) bad.err = k > 6 ? TimeErr::bad_char : TimeErr::too_short;
  else if (k < blen && k != 2 && k != 4 && k != 6) bad.err = TimeErr::bad_char;
  if (bad.err != TimeErr::ok) return bad;
  const std::size_t nd = k > 6 ? 6 : k;
  auto two = [&s](std::size_t i) { return (s[i] - '0') * 10 + (s[i + 1] - '0'); };
  return detail::tod_finish(s, blen, has_off, nd, two(0), nd >= 4 ? two(2) : 0, nd >= 6 ? two(4) : 0, snap);
}

// Same results as parse_tod_reference. HHMMSS (the common form) takes a SWAR path: a 4-byte and a 2-byte load, validated and reduced to pairs;
// any other token, and any invalid digit, goes to the oracle (so error classes cannot differ).
inline TodValue parse_tod(std::string_view s, int snap = 0) {
  if (s.size() >= 6) {
    std::uint32_t w;
    std::uint16_t w2;
    std::memcpy(&w, s.data(), 4);
    std::memcpy(&w2, s.data() + 4, 2);
    const std::uint32_t x = w ^ 0x30303030u, y = w2 ^ 0x3030u;
    if (!(((((x & 0x7F7F7F7Fu) + 0x76767676u) | x) & 0x80808080u) | ((((y & 0x7F7Fu) + 0x7676u) | y) & 0x8080u))) {
      const std::uint32_t t = x * 10 + (x >> 8);  // byte 0: digits 0,1 as a number; byte 2: digits 2,3
      const int hh = static_cast<int>(t & 0xFF), mm = static_cast<int>((t >> 16) & 0xFF), ss = static_cast<int>((y & 0xFF) * 10 + (y >> 8));
      if (hh <= 23 && mm <= 59 && ss <= 59) {
        if (s.size() == 6) {
          TodValue v;
          v.ns = ((static_cast<std::int64_t>(hh) * 60 + mm) * 60 + ss) * 1000000000;
          v.digits = 6;
          return v;
        }
        // a fraction and/or an offset after six valid digits (a seventh digit is the oracle's error)
        const std::size_t n = s.size();
        if (!detail::tod_digit(s[6])) {
          const bool has_off = n >= 11 && (s[n - 5] == '+' || s[n - 5] == '-');
          return detail::tod_finish(s, has_off ? n - 5 : n, has_off, 6, hh, mm, ss, snap);
        }
      }
    }
  }
  return parse_tod_reference(s, snap);
}

// Counters of one multi-token field (decode_tods), in the style of TimeCount: tallies of accepted tokens, bumped from the token text.
struct TodCount : TimeBrief {
  std::uint32_t err[10] = {};       // bad tokens per TimeErr (index = enumerator; [0] stays 0)
  std::uint32_t digits[3] = {};     // accepted tokens by digit count 2, 4, 6 (a fraction counts under 6)
  std::uint32_t with_fraction = 0;  // accepted tokens with a '.' fraction
  std::uint32_t with_offset = 0;    // accepted tokens with a +/-HHMM
  friend bool operator==(const TodCount&, const TodCount&) = default;
};

// Output columns of decode_tods: `ns` is required; `digits` and `offset` (kNoZone when absent) may be null.
struct TodOut {
  std::int64_t* ns = nullptr;
  std::uint8_t* digits = nullptr;
  std::int16_t* offset = nullptr;
};

namespace detail {
template <bool Full, class R>
inline std::size_t decode_tods_impl(int snap, std::string_view field, const Separators& seps, const TodOut& out, std::size_t cap, R& result) {
  TimeBrief b;
  [[maybe_unused]] TodCount c;
  const std::size_t n = field.size();
  std::size_t i = 0;
  while (i < n) {
    if (field[i] == seps.rep || field[i] == seps.comp) {
      ++i;
      continue;
    }
    std::size_t e = i + 1;
    while (e < n && field[e] != seps.rep && field[e] != seps.comp) ++e;
    const TodValue v = parse_tod(field.substr(i, e - i), snap);
    if (v.ok()) {
      if (b.parsed < cap) {
        out.ns[b.parsed] = v.ns;
        if (out.digits) out.digits[b.parsed] = v.digits;
        if (out.offset) out.offset[b.parsed] = v.offset_minutes;
      }
      ++b.parsed;
      if constexpr (Full) {
        ++c.digits[(v.digits >= 6 ? 6 : v.digits) / 2 - 1];
        c.with_fraction += v.digits > 6;
        c.with_offset += v.offset_minutes != kNoZone;
      }
    } else {
      if (b.bad == 0) {
        b.first_bad_pos = i;
        b.first_err = v.err;
      }
      ++b.bad;
      if constexpr (Full) ++c.err[static_cast<std::size_t>(v.err)];
    }
    i = e;
  }
  if constexpr (Full) {
    static_cast<TimeBrief&>(c) = b;
    result = c;
  } else {
    result = b;
  }
  return b.parsed < cap ? b.parsed : cap;
}
}  // namespace detail

// Whole-field decode (the dt convention): tokens split on seps.rep / seps.comp, empty ones skipped, each parsed by parse_tod; stores up to
// `cap` values in each non-null column, `result` receives the counts of the whole field (parsed also past the capacity); returns the
// number stored. `snap` = TimeParser::repair_snap_minutes() (0 without a site). Reads only inside the field.
inline std::size_t decode_tods(int snap, std::string_view field, const Separators& seps, const TodOut& out, std::size_t cap, TodCount& result) {
  return detail::decode_tods_impl<true>(snap, field, seps, out, cap, result);
}
inline std::size_t decode_tods_brief(int snap, std::string_view field, const Separators& seps, const TodOut& out, std::size_t cap, TimeBrief& result) {
  return detail::decode_tods_impl<false>(snap, field, seps, out, cap, result);
}

}  // namespace hl7core
