// Extract layer (component 4, P6b; REQ-055, REQ-064, REQ-066, ISS-084): turns a field of a parsed Message into batch values through the
// router's plans. Opt-in: parse(), the tokenizer and the index never include or call it; a caller that does not use ParsePlanExtractor gets
// exactly the old behavior. See docs/EXTRACT_WIRING.md.
//
// Flow: begin(msg) selects the message's HL7 version once (MSH-12); plan(msg, seg, field) is the router answer (OBX.5 by OBX.2, else the
// generated table; a Resolver with value_rules can be asked instead: Resolver::plan_for); put() slices the field by the plan, decodes each
// entry with its own engine (engine.hpp) and appends the result with the typed appenders (batch.hpp), counting into the BatchReport.
//
// Column rule: a binding is `ncols` consecutive batch columns starting at `col`. Plan entries take column groups in order
// (target_columns(): float -> 1 column, dt -> 3, cmp -> 3, float_list -> 1 list, ...). An entry whose group does not exist or does not
// match the column types is NOT decoded: it is counted `undecoded` (one per field occurrence) and nothing is stored. The same holds for
// targets with no decoder here: date32, b64, and code/tristate when no dictionary is known for the field (ISS-098/099: dec and int64 decode). A cmp entry takes the
// next two float entries (SN.2, SN.4) as its numbers; without a cmp group those floats fill float groups as ordinary entries. Scalar
// groups must be nullable (a value that is missing, empty or bad is stored as null); a group of a non-nullable column is ineligible.
// Columns of the binding left over after the plan get null (empty list).
// Tokens beyond the first one of a scalar target (repetitions) are counted `undecoded` and dropped, unless an ExtraCtx is passed (P6c):
// then everything not decoded is stored as raw text in the extras column (see put(), store_message()); a token the engine rejects is
// kept as text too (and still counted `bad`, not `undecoded`). Decoded values are never duplicated as text. Escapes are stored raw.
#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <deque>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "hl7core/parse/adt_snapshot.hpp"
#include "hl7core/parse/records/batch.hpp"
#include "hl7core/parse/dispatch/engines/code.hpp"
#include "hl7core/parse/dispatch/engines/registry.hpp"
#include "hl7core/parse/parsers/message.hpp"
#include "hl7core/parse/sites/recipe.hpp"
#include "hl7core/parse/dispatch/plan_routing.hpp"
#include "hl7core/parse/batch_report.hpp"
#include "hl7core/parse/site_types.hpp"
#include "hl7core/parse/dispatch/slicer.hpp"
#include "hl7core/parse/parsers/time.hpp"

namespace hl7core {

class ParsePlanExtractor;
namespace detail {
class AdtState;
const AdtState& adt_state_of(const ParsePlanExtractor& x);   // frugal: ISS-514  test access (core/parse/adt_state.hpp)
}  // namespace detail

// frugal: REQ-055
// frugal: REQ-064
// frugal: REQ-066
// A per-batch text dictionary (ISS-099; OBX.3, OBX.6, MSH.3, MSH.4): the text of a field -> u16 index, 0 absent (never produced here),
// 1 full (the text must be stored elsewhere), 2 + insertion position. The text stays recoverable with text(). The caller owns the lifetime:
// clear() starts a new batch/file.
class TextDictionary {
 public:
  static constexpr std::uint32_t kFull = 1, kFirst = 2, kMaxIndex = 65535;
  std::uint32_t intern(std::string_view t) {
    const auto it = map_.find(t);
    if (it != map_.end()) return it->second;
    if (kFirst + text_.size() > kMaxIndex) return kFull;
    text_.emplace_back(t);
    const auto idx = static_cast<std::uint32_t>(kFirst + text_.size() - 1);
    map_.emplace(std::string_view(text_.back()), idx);
    return idx;
  }
  std::size_t size() const { return text_.size(); }
  std::string_view text(std::uint32_t idx) const { return idx >= kFirst && idx - kFirst < text_.size() ? std::string_view(text_[idx - kFirst]) : std::string_view{}; }
  void clear() { map_.clear(), text_.clear(); }

 private:
  std::deque<std::string> text_;   // stable addresses: map_ keys view into it
  std::unordered_map<std::string_view, std::uint32_t> map_;
};

// frugal: ISS-275  per-call values of the row-metadata kinds (ParsePlanExtractor::StoreBinding::row_ordinal ... record_length)
struct RowMeta {
  std::int32_t ordinal = 0;   // row_ordinal of the call's first row
  std::int32_t length = 0;    // record_length
  std::int64_t offset = 0;    // record_offset
};

class ParsePlanExtractor {
 public:
  // The time parser (site zone) outlives the extractor.
  explicit ParsePlanExtractor(const EngineContext& ctx) : rt_(&PlanRoutingTable::builtin()), ctx_(ctx), set_(ctx_) {}
  ParsePlanExtractor(const ParsePlanExtractor&) = delete;
  ParsePlanExtractor& operator=(const ParsePlanExtractor&) = delete;
  // Starts a new stream for the DST fold resolution of dt values (a new file); an extractor starts with none. frugal: REQ-020
  void reset_time_stream() {
    if (tres_) tres_->reset();
  }
  // frugal: ISS-234  the fold stream of the dt values: `r` (the caller's, e.g. one stream shared by several extractors and the caller's
  // own decode_time() calls; it must outlive the extractor and use the same TimeParser), or nullptr = the extractor's own stream.
  void set_time_stream(TimeResolver* r) { tres_ = r ? r : own_tres_ ? &*own_tres_ : nullptr; }
  // frugal: ISS-234  true: dt values are counted only in BatchReport::time (TimeErr names, gap_shifted, fold_second), not in
  // BatchReport::values (a report whose numbers.* are numbers only: Session). Default false: counted in both.
  void set_time_apart(bool on) { time_apart_ = on; }
  // frugal: ISS-269  the debug sink of the extractor's own fold stream (TimeResolver::set_debug_log); a shared stream's sink is set
  // by its owner. nullptr: off.
  void set_debug_log(void (*fn)(void* user, const char* line), void* user) {
    if (own_tres_) own_tres_->set_debug_log(fn, user);
  }
  // frugal: ISS-234, REQ-055, ISS-199  one time value alone (a site-written cell: Session's MSH-7, EVN-2, the OBR times of an OBR with
  // no row) through the field's router plan and the dt engine, as a dt plan item would store it: `text` = the part to decode (the
  // caller's slice of field `field` of segment `seg`); the first token that parses is the value (it advances the fold stream, counts
  // gap_shifted / fold_second), every bad token is counted by TimeErr name. nullopt: no value (also: empty or `""` text, not
  // counted; no dt entry in the field's plan). Needs begin(m) for this message; fold times resolve against the stream's anchor
  // (ISS-267: the owner of a shared stream calls TimeResolver::begin_message; an own stream is begun by begin(m)).
  std::optional<TimeValue> decode_time(const Message& m, std::size_t seg, unsigned field, std::string_view text, BatchReport& rep);
  // frugal: ISS-353  one number alone (Session's waveform period OBX): `text` through the first numeric engine entry (i16, i32, i64, u16, u32,
  // f32, f64, dec) of the field's router plan, as that engine's decode counts it: `c` = the engine's ValueCount (parsed / bad / too_wide /
  // rounded). nullopt: no numeric entry in the plan (c stays zero) or the token did not parse (c.parsed == 0). dec: mantissa * 10^-scale.
  std::optional<double> decode_number(const Message& m, std::size_t seg, unsigned field, std::string_view text, ValueCount& c);

  // Selects the version table of this message (MSH-12), once per message (a message that repeats the previous one's MSH-12 text costs
  // one comparison). frugal: ISS-267  An extractor that owns its fold stream also begins the message there (the MSH-7 anchor),
  // so put() and decode_time() use this message's anchor; every store call calls begin(m).
  void begin(const Message& m) {
    if (rules_) rules_->begin_message(m);
    if (own_tres_ && tres_ == &*own_tres_) tres_->begin_message(m);
    const std::string_view v = m.segment_count() ? m.field(0, 12) : std::string_view();
    // last_n_ > 8: nothing cached. A text of up to 8 bytes is compared as one packed word (two overlapping loads).
    const std::uint64_t key = v.size() <= 8 ? pack8(v.data(), v.size()) : 0;
    if (v.size() != last_n_ || key != last_key_) {
      const unsigned nv = rt_->version_index(v, default_ver_);
      if (!have_ver_ || nv != ver_) clear_caches();
      ver_ = nv;
      have_ver_ = true;
      if (v.size() <= 8) {
        last_n_ = static_cast<unsigned char>(v.size());
        last_key_ = key;
      } else {
        last_n_ = 255;
      }
    }
  }
  unsigned version() const { return ver_; }
  // frugal: ISS-410  the table for an empty or unknown MSH-12 (Site::default_version_index; default: the latest generated version)
  void set_default_version(unsigned v) {
    default_ver_ = v;
    last_n_ = 255;
    have_ver_ = false;
  }
  // Opt-in per-thread rule router (REQ-055, DES-041): a Resolver is built from `profile` only when it has value_rules, else the
  // extractor behaves exactly as without a call. Not thread-safe: one extractor per thread, as for the rest of this class.
  void set_value_rules(std::shared_ptr<const Site> profile) {
    rules_.reset();
    if (profile) set_default_version(profile->default_version_index());   // frugal: ISS-410
    if (profile && !profile->value_rules.empty()) rules_ = std::make_unique<Resolver>(std::move(profile));
  }
  bool has_rules() const { return rules_ != nullptr; }
  static std::uint64_t pack8(const char* p, std::size_t n) {   // n <= 8; reads only inside [p, p + n)
    if (n >= 4) {
      std::uint32_t a, b;
      std::memcpy(&a, p, 4);
      std::memcpy(&b, p + n - 4, 4);
      return a | (static_cast<std::uint64_t>(b) << 32);
    }
    if (n >= 2) {
      std::uint16_t a, b;
      std::memcpy(&a, p, 2);
      std::memcpy(&b, p + n - 2, 2);
      return a | (static_cast<std::uint32_t>(b) << 16);
    }
    return n ? static_cast<unsigned char>(p[0]) : 0;
  }

  // The router answer for `field` of segment `seg` of the message passed to begin(). Empty plan = leave the field as text.
  // The perfect-hash probes (two modulos each) are cached per version in small direct-mapped tables: the OBX.2 type -> plan, and the
  // segment tag -> segment entry (one probe per segment kind, then a popcount per field).
  // frugal: ISS-084
  // The reference stays valid until the next begin() that changes the version.
  // With site value_rules (set_value_rules) the answer is Resolver::plan_for's (first matching rule, else the same router answer),
  // taken by plan_ruled: the router answer from the caches here, the rule part from Resolver::rule_plan_for; without rules this costs
  // one predictable branch. obx5(ty) has no message and never consults rules: a loop that uses it must test has_rules() and call
  // plan() instead.
  const ParsePlanRef& plan(const Message& m, std::size_t seg, unsigned field) {
    const std::uint32_t tag = m.tag(seg);
    if (rules_) return plan_ruled(m, seg, tag, field, nullptr);
    if (tag == kObxTag && field == 5) return obx5(m.field(seg, 2)).plan;
    return other(tag, field);
  }
  // frugal: ISS-258  plan(m, seg, field) for a caller holding the segment's tag and FieldCursor: the same answer (plan()'s inputs are the
  // rules, the router version and, for OBX.5, the OBX.2 text: obx5() is the direct-mapped memo keyed by that text and flushed by
  // clear_caches on a version change), without re-deriving the tag and the OBX.2 slice from the message.
  const ParsePlanRef& plan_at(const Message& m, std::size_t seg, std::uint32_t tag, const Message::FieldCursor& fc, unsigned field) {
    if (rules_) return plan_ruled(m, seg, tag, field, &fc);
    if (tag == kObxTag && field == 5) return obx5(fc.field(2)).plan;
    return other(tag, field);
  }
  // OBX.5 by the OBX.2 text the caller already has (what the hot loop of an extractor uses): the plan, and whether it is the single
  // float32 stream plan (the NM default) so that a loop tests one byte.
  struct Routed {
    std::uint32_t key = 0;   // cache key of the type text, 0 = empty slot; ISS-570: | kUndecodedMark for ED / RP
    bool f32_stream = false;
    ParsePlanRef plan;
  };
  const Routed& obx5(std::string_view ty) {
    if (ty.size() == 2) {   // the usual case: a two-letter type already in the table (an empty slot has key 0 and no plan)
      std::uint16_t w;
      std::memcpy(&w, ty.data(), 2);
      const Routed& s = types_[(w ^ (w >> 8)) & (kSlots - 1)];
      if (s.key == w) return s;
    }
    return obx5_slow(ty);
  }

  // frugal: ISS-570  the OBX-2 types hl7core does not decode (ED, RP: kUndecodedTypes) keep the plan the router gives (none: the value
  // is stored as before) in a memo slot whose key carries kUndecodedMark, so the fast compare in obx5() never matches it: every
  // lookup of such a type takes obx5_slow, which counts it during a store call (UndecodedScope). Any other type costs nothing more;
  // plan_at and obx5 are as before (their inlining into the field loops is sensitive, ISS-569). With site value_rules the OBX-5 plan
  // also starts from this memo (plan_ruled), so ED / RP are counted there too, also when a rule overrides the plan.
  static constexpr std::uint32_t kUndecodedMark = 0x80000000u;
  // type_key of "ED" / "RP" (kUndecodedTypes order; a two-letter key is the bytes as a little-endian uint16, as type_key reads them)
  static constexpr std::uint32_t kEdKey = 'E' | ('D' << 8), kRpKey = 'R' | ('P' << 8);

 private:
  // frugal: ISS-570  plan()/plan_at with site value_rules: the same answer as Resolver::plan_for. OBX-5: the default plan (and the
  // ED / RP count) from the OBX-2 memo first, a matching rule's plan overrides it (the value is still counted ED / RP); other
  // fields: a matching rule's plan, else the cached router answer (other()). Both use the begun message's version, which is the
  // Resolver's (default_ver_ is the site's default_version_index, set_value_rules). Out of line: plan_at stays small (ISS-569).
  // fc: the segment's cursor when the caller has one (plan_at), else nullptr (OBX-2 read from the message). A field no rule names
  // takes the no-rules answer directly.
  [[gnu::noinline]] const ParsePlanRef& plan_ruled(const Message& m, std::size_t seg, std::uint32_t tag, unsigned field,
                                                   const Message::FieldCursor* fc) {
    const bool obx5f = tag == kObxTag && field == 5;
    if (!rules_->names_field(tag, field)) return obx5f ? obx5(fc ? fc->field(2) : m.field(seg, 2)).plan : other(tag, field);
    if (obx5f) {
      // a matching rule's plan wins; an ED / RP value is still counted (a two-byte compare instead of the OBX-2 memo lookup, whose
      // plan the rule overrides); with no match the OBX-2 memo answers and counts as on the no-rules path
      const std::string_view ty = fc ? fc->field(2) : m.field(seg, 2);
      if (const std::optional<ParsePlanRef> r = rules_->rule_plan_for(m, seg, field)) {
        const std::uint32_t k = ty.size() == 2 ? type_key(ty) : 0;
        if (k == kEdKey || k == kRpKey) note_undecoded_type(k == kRpKey ? 1 : 0, ty.data());
        return ruled_ = *r;
      }
      return obx5(ty).plan;
    }
    if (const std::optional<ParsePlanRef> r = rules_->rule_plan_for(m, seg, field)) return ruled_ = *r;
    return other(tag, field);
  }
  [[gnu::noinline]] const Routed& obx5_slow(std::string_view ty) {
    const std::uint32_t k = type_key(ty);
    Routed& s = types_[(k ^ (k >> 8)) & (kSlots - 1)];
    if ((s.key & ~kUndecodedMark) != k || k == 0) {
      s.key = k;
      s.plan = k ? rt_->plan(rt_->type_plan_id(ver_, ty)) : ParsePlanRef{};
      s.f32_stream = s.plan.n == 1 && s.plan.e[0].comp == 0 && s.plan.e[0].engine == static_cast<std::uint8_t>(EngineId::f32);
      if (k == kEdKey || k == kRpKey) s.key |= kUndecodedMark;   // frugal: ISS-570
    }
    if (k == kEdKey || k == kRpKey) note_undecoded_type(k == kRpKey ? 1 : 0, ty.data());   // frugal: ISS-570
    return s;
  }
  // frugal: ISS-570  counts an ED (0) / RP (1) OBX in BatchReport::undecoded_type of the running store call (none outside one: not
  // counted), once per OBX segment: `at` is its OBX-2 text, the same for every plan item of the segment's OBX-5
  [[gnu::cold, gnu::noinline]] void note_undecoded_type(std::size_t type, const char* at) {
    if (!undecoded_rep_ || at == undecoded_at_) return;
    undecoded_at_ = at;
    ++undecoded_rep_->undecoded_type[type];
  }
  // frugal: ISS-570  a store call's report for note_undecoded_type, from the call's start to its end (any return or throw)
  struct UndecodedScope {
    ParsePlanExtractor& ex;
    UndecodedScope(ParsePlanExtractor& e, BatchReport& rep) : ex(e) { ex.undecoded_rep_ = &rep, ex.undecoded_at_ = nullptr; }
    ~UndecodedScope() { ex.undecoded_rep_ = nullptr; }
    UndecodedScope(const UndecodedScope&) = delete;
    UndecodedScope& operator=(const UndecodedScope&) = delete;
  };

 public:
  // Decodes `field` per `plan` into columns [col, col + ncols) of `b` (exactly one value per column; the caller ends the row).
  // `record` is the batch position of the message, `pos` the byte offset of the field (reported with the first too_wide, REQ-066).
  // Returns the number of plan entries stored.
  // With `x` (P6c, store everything) every value the plan does not decode is also appended to the extras column x->col of `b`: the raw
  // slice text with its position (segment, set_id, field, repetition, component, subcomponent; see ExtraCtx). Without `x` such values
  // are only counted (the P6b behavior). The caller closes the extras list (b.end_list(x->col)) once per row.
  struct ExtraCtx {
    std::size_t col = 0;            // the extras column of the batch
    std::string_view segment;       // segment name
    std::int32_t set_id = 0;        // 1-based occurrence of this segment name in the message
    std::int32_t field = 0;         // 1-based HL7 field number (MSH-aware: MSH-1 is the field separator, as Message::field)
    // Stored positions of an extra: repetition, component and subcomponent are 0-BASED; -1 = the whole (repetition -1: the field spans all
    // repetitions; component -1: the whole field; subcomponent -1: the whole component). A whole field is therefore (-1, -1, -1).
    bool trusted = false;           // frugal: ISS-236  segment is known valid UTF-8: extras skip its check (list_push_extra_trusted)
  };
  std::size_t put(ParsePlanRef plan, std::string_view field, const Message& m, RecordBatch& b, std::size_t col, std::size_t ncols,
                  std::size_t record, std::uint32_t pos, BatchReport& rep, const ExtraCtx* x = nullptr,
                  const CodeTableView* codes = nullptr);

 private:
  // frugal: ISS-234  put's one-entry float / dt fast path (false: not that shape) and its general path
  [[gnu::noinline]] bool put_fast(ParsePlanRef plan, std::string_view field, const Message& m, RecordBatch& b, std::size_t col, std::size_t ncols,
                                  std::size_t record, std::uint32_t pos, BatchReport& rep, std::size_t& stored);
  std::size_t put_general(ParsePlanRef plan, std::string_view field, const Message& m, RecordBatch& b, std::size_t col, std::size_t ncols,
                          std::size_t record, std::uint32_t pos, BatchReport& rep, const ExtraCtx* x, const CodeTableView* codes);
  // frugal: ISS-234  put_fast's shape: fast_f32 / fast_dt (sub: the dt group_sub bits, 0 = all three columns); comp1 = the entry is
  // component 1 (the whole field only when it has no repetition or component separator); fast_none = not that shape
  enum : std::uint8_t { fast_none = 0, fast_f32, fast_dt };
  struct FastFit {
    std::uint8_t kind = fast_none, sub = 0;
    bool comp1 = false;
  };
  FastFit fast_fit(const ParsePlanRef& plan, const RecordBatch& b, std::size_t col, std::size_t ncols) const;
  std::size_t put_fit(const FastFit& ff, const ParsePlanEntry& e, std::string_view field, bool clean, const Separators& seps, RecordBatch& b,
                      std::size_t col, std::size_t ncols, std::size_t record, std::uint32_t pos, BatchReport& rep);

 public:

  // Whole-message store (opt-in, REQ-055): `items` bind (segment tag, field) to `ncols` consecutive columns from `col`; `extras_col` is
  // the batch's extras column. The first non-empty occurrence of a bound field whose plan is non-empty goes through put(); every other
  // non-empty field (unbound, no plan, or a repeat of an already used binding) is stored whole in extras (-1, -1, -1). Bindings with no
  // occurrence get null (empty list). The caller fills its other columns and calls end_row().
  // frugal: ISS-278  Value counts (BatchReport values.parsed / bad / empty) differ by mode, by design (owner 2026-11-12): with an
  // extras column every token of a decoded field is counted (the sibling scan decodes the whole field); without one, only the token a
  // cell stores is counted (put_fit). The cells are the same either way.
  struct StoreBinding {
    struct Item {
      std::uint32_t tag = 0;
      unsigned field = 0;
      std::size_t col = 0, ncols = 0;
      // 0: a plan binding at (tag, field). Otherwise (ISS-099) the kind fixes the field and `tag`/`field` are ignored:
      //  dict_*: ncols == 1, a nullable uint16 column = TextDictionary index of the whole field text; only when the matching DictOptions flag
      //          is on (default off: the field then goes whole to extras, as before).
      //  partition_key: ncols == 4 = two `code` groups (index uint8/uint16 + raw string) for MSH-9.1 (table 0076) and MSH-9.2 (table 0003);
      //          MSH-9.3 and later components go to extras as text.
      //  text (ISS-229): `tag`/`field` bind as for a plan item, ncols == 1, one nullable string column; the field text is stored
      //          directly (no plan lookup). `first_rep`: only the first repetition (else the whole field, all repetitions);
      //          `comp` 0 = the whole text, c = component c (1-based) of the first repetition. "" (HL7 null), an empty or absent
      //          slice -> null. UTF-8 is validated unless set_trusted_text(true). Text this item does not store (later repetitions,
      //          other components) goes to extras like any unbound text. A column of another shape leaves the field to extras.
      //          Several text items may bind one field (ISS-234: OBR-4 whole and OBR-4.1): each stores its part; only the first one's
      //          leftover text goes to extras. A plan item of a field a text item took stays null.
      //  fill (ISS-230): `col`/`ncols` are columns the caller fills (store_rows' ScopeFill), once per scope instance; `tag`/`field` unused.
      std::uint8_t kind = 0;
      // Text items as above. frugal: ISS-234  A plan item with first_rep / comp decodes only that part (its plan entries apply to the
      // part as to a whole field); an empty or `""` part is no value (null, or empty_from; not counted). Only in a kNoExtras binding
      // (the rest of the field is not kept anywhere; std::invalid_argument otherwise).
      bool first_rep = false;
      std::uint8_t comp = 0;
      // ISS-230, store_rows only (store_message has one row, so every scope is the same). row (default): decoded per row; an item whose
      // tag is not the row tag is message level (ISS-440: parent level for the row tag's parent tag in store_rows(row_tag); ISS-442: row level for its child tag). message: the first occurrence in the message is decoded ONCE and its
      // cell repeated down every row. parent: the item's segment is the parent (OBR) of the row; decoded once per parent and repeated
      // for the rows of that parent (rows with no parent get null). Kind items (dict_*, partition_key) keep their kind's scope.
      std::uint8_t scope = 0;
      // frugal: ISS-231  sibling groups. Several plan items may bind one (tag, field, scope): the field is decoded once and the plan's
      // target picks the sibling whose column group fits (exact group first, else a numeric scalar into a nullable float32/float64
      // column: the value converts to the column's type, an inexact conversion counts `rounded`); the other siblings get null. When
      // nothing fits, the first sibling takes it as a single item would (what fits typed, the rest extras), unless a raw sibling exists.
      // A text item with when = inexact bound to the same (tag, field, scope) is the raw sibling: the field whole (`""` -> null) when
      // the typed value is null, rounded, too wide, bad or partly undecoded (ISS-234: or has text in a component / subcomponent no plan
      // entry names, e.g. the CQ unit), else null; with a raw sibling the field's undecoded parts
      // do not also go to extras (the raw text keeps them). A single plan item (no sibling, no raw sibling) behaves as before.
      std::uint8_t when = 0;   // text items only: When
      // frugal: ISS-234  plan items: 0, or 1 + the index of an EARLIER item of the same scope and column count whose cells this item
      // repeats when it has no value of its own (field absent, or an empty / `""` first_rep / comp part), e.g. "an empty OBR-8 is OBR-7".
      // Fixed-width columns only (RecordBatch::append_copy_last). Last member: positional initializers keep their meaning.
      std::uint16_t empty_from = 0;
      friend bool operator==(const Item&, const Item&) = default;   // frugal: ISS-234  every member (the prepare key)
    };
    //  row metadata (ISS-275, store_rows and store_message; `tag`/`field` unused, ncols == 1, one int32 column (int64 for
    //          record_offset), written by the extractor for every row of the call): row_ordinal = RowMeta::ordinal + the row's index in the call; row_segment = the
    //          row's segment index (-1 for a row with no segment); record_offset / record_length = RowMeta::offset / length on every
    //          row. A run (like text items) when no other item binds the column and the binding has no extras column, else appended.
    enum Kind : std::uint8_t { plan = 0, dict_obx3, dict_obx6, dict_msh3, dict_msh4, partition_key, text, fill,
                               row_ordinal, row_segment, record_offset, record_length };
    enum Scope : std::uint8_t { row = 0, message, parent };
    enum When : std::uint8_t { always = 0, inexact };
    std::vector<Item> items;
    // frugal: ISS-234  kNoExtras: the batch has no extras column (Session's bed records): nothing is pushed to extras (undecoded parts
    // are only counted, as without ExtraCtx) and no extras list is closed per row. A text item may then also bind a NON-nullable string
    // column: the text as is ("" and `""` included), an absent field the empty string.
    static constexpr std::size_t kNoExtras = static_cast<std::size_t>(-1);
    std::size_t extras_col = 0;
    // frugal: ISS-229  true (default): every field no item binds goes whole to extras (nothing dropped). false: such fields are skipped (a
    // caller that reads only its bound fields, e.g. Session). Undecoded parts of a BOUND field still go to extras either way.
    // frugal: ISS-441  With kNoExtras and true, every field an extras column would take whole (unbound, a repeat of a used binding, a
    // field outside its item's scope, a bound field with no plan) is counted in BatchReport::undecoded; false skips them uncounted.
    bool store_unbound = true;
    // frugal: ISS-234  0 (default): each store call compares the binding with the one the extractor prepared, item by item. Nonzero:
    // the owner's promise that this binding object, at this version, is the one the extractor last prepared (bump it after any change
    // in place; never give another binding object the same address and version): the call then reuses the prepared index without
    // comparing (debug builds still compare and assert).
    std::uint64_t version = 0;
    // frugal: ISS-416  the owner's identity of the batch passed to store_record (nonzero, never reused for another batch). With a nonzero
    // version, a call with the same binding object, version and batch_id as the last successful one skips the binding check.
    // frugal: ISS-555  store_record resolves text items for the batch in place (ISS-229), so with a nonzero version a call whose
    // batch_id differs from the previous call's is a new binding version: store_record bumps `version` itself (owners need not).
    std::uint64_t batch_id = 0;
    std::uint64_t last_batch_id = 0;   // frugal: ISS-555  the batch_id of the previous store_record call (kept by store_record)
  };
  struct StoreResult {
    std::size_t typed = 0;    // plan entries stored in typed columns
    std::size_t extras = 0;   // extras appended
  };
  // Site option (ISS-099), OFF by default: which fields are dictionary-encoded by items of the dict_* kinds. The dictionaries persist across
  // messages until clear_dictionaries() (one per batch/file); dictionary(k).text(index) recovers the text.
  struct DictOptions {
    bool obx3 = false, obx6 = false, msh3 = false, msh4 = false;
  };
  void set_dictionaries(const DictOptions& o) { dopt_ = o; }
  const DictOptions& dictionary_options() const { return dopt_; }
  TextDictionary& dictionary(StoreBinding::Kind k) { return dicts_[k - StoreBinding::dict_obx3]; }   // k in dict_obx3..dict_msh4
  void clear_dictionaries() {
    for (TextDictionary& d : dicts_) d.clear();
  }

  // The caller guarantees the message passed valid_utf8 with ASCII separators: text items then skip their own UTF-8 check (ISS-151, ISS-229).
  void set_trusted_text(bool on) { trusted_text_ = on; }

  // The row-metadata items of sb get meta's values (row_segment: -1).
  StoreResult store_message(const Message& m, RecordBatch& b, const StoreBinding& sb, BatchReport& rep, std::size_t record = 0,
                            const hl7core::RowMeta& meta = {});
  // frugal: ISS-357  The same store with the caller's field texts: `fields[j]` is the text of the j-th text item of sb (binding order),
  // the first non-empty occurrence of its field the caller already found (empty: none), so the message is not searched again. Cells
  // follow the text-item rules above. Only a binding with no extras column and nothing but text items (when = always, one column) and
  // row metadata, with fields.size() equal to its text-item count; anything else throws std::invalid_argument, nothing written.
  StoreResult store_message(const Message& m, RecordBatch& b, const StoreBinding& sb, BatchReport& rep, std::size_t record,
                            const hl7core::RowMeta& meta, std::span<const std::string_view> fields);

  // Per-segment row mode (REQ-055, REQ-066): one row per occurrence of the segment `row_tag` (e.g. segment_tag("OBX")). Items of `sb` whose
  // tag is row_tag are filled from that row's own segment (its typed value; every undecoded part goes to that row's extras). Items of any
  // other tag are message-level: their typed value is REPEATED in every row; the extras of the non-row segments (and every field with no
  // binding) are stored once, in the FIRST row (not repeated). With no row_tag segment the message gives one row. THIS FUNCTION ENDS EACH
  // ROW (end_row); the caller's other columns are filled by a ScopeFill. The counters in `rep` count each value once (the repeated message-level
  // values are not counted again). Nothing is dropped. store_message() stays the one-row-per-message default (caller ends the row).
  // frugal: ISS-440  Parent scope by HL7 grouping: when row_tag has a parent tag (parent_segment_tag: OBX -> OBR), each row's parent is
  // the nearest preceding segment of that tag, and a default-scope item of the parent tag is PARENT scope (decoded per parent, repeated
  // for that parent's rows; a row before any parent gets null). With no row segment the one row's parent is the first parent segment.
  // Rows get parents only when sb has an item of the parent tag or of parent scope.
  // frugal: ISS-442  Child segments by HL7 grouping: when row_tag has a child tag (child_segment_tag: OBX -> NTE), the child segments
  // right after a row segment belong to that row: their unbound fields and undecoded parts go to that row's extras, and a default-scope
  // item of the child tag is ROW scope (the row's first child fills it; a later child's field goes whole to that row's extras). Rows get
  // children only with an extras column or a default-scope item of the child tag (else nothing changes).
  // frugal: ISS-459  The child segments right after a parent segment (e.g. NTE after OBR, before its first OBX) are the parent's: stored
  // with the parent's scopes (parent and message: a parent-scope item of the child tag fills from the first of them; a default-scope one,
  // row scope, does not), their unbound fields and undecoded parts in the extras of the FIRST row of that parent. Only with an extras
  // column or a parent-scope item of the child tag. A child segment after any other segment (e.g. NTE after PID) is message level: its
  // extras go to the first row's.
  static constexpr std::uint32_t child_segment_tag(std::uint32_t row_tag) {
    return row_tag == segment_tag("OBX") ? segment_tag("NTE") : 0;
  }
  static constexpr std::size_t kNoSegment = static_cast<std::size_t>(-1);
  // frugal: ISS-230  ScopeFill: called once per scope instance and `fill` item (item = index into sb.items; segment = the row segment for
  // row scope, the parent segment for parent scope, kNoSegment for message scope or a row with no parent). It appends exactly ONE value
  // to each column of the item; the extractor repeats it down the rows of the scope. Without a ScopeFill a fill item is null.
  // frugal: ISS-234  With a kNoExtras binding a ScopeFill may instead append fill_rows() values to each column of the item (the rows its
  // one value covers, e.g. append_int_repeat): then nothing is repeated. fill_rows() is 1 for a row-scope item and with an extras column.
  using ScopeFill = std::function<void(std::size_t item, std::size_t segment)>;
  using RowMeta = hl7core::RowMeta;
  std::size_t fill_rows() const { return fill_rows_; }
  StoreResult store_rows(const Message& m, RecordBatch& b, const StoreBinding& sb, std::uint32_t row_tag, BatchReport& rep,
                         std::size_t record = 0, const ScopeFill& sfill = {}, const RowMeta& meta = {});
  // A row: its segment index and the segment index of its parent (OBR) or kNoSegment.
  struct RowRef {
    std::size_t seg = 0;
    std::size_t parent = kNoSegment;
  };
  // Explicit row list (ISS-230): the caller chooses which segments are rows. `rows` ascending by seg; parent < seg and not itself a row;
  // the rows of one parent adjacent, parents ascending, rows without a parent first (else std::invalid_argument, nothing written). Items
  // whose tag is the tag of rows.front().seg are row items. Same row/extras rules as above; an empty list gives one row with no segment (no
  // row tag is known, so default-scope items are message level; parent items are null).
  // Every column gets its values per row, but the rows are closed once at the end (b.rows() grows by the row count when this returns;
  // that).
  StoreResult store_rows(const Message& m, RecordBatch& b, const StoreBinding& sb, std::span<const RowRef> rows, BatchReport& rep,
                         std::size_t record = 0, const ScopeFill& sfill = {}, const RowMeta& meta = {});

  // frugal: ISS-310  The store sequence of one record (the C ABI's hl7c_parse_plan_extractor_store): check the binding against the batch, resolve
  // text items, parse `text` into `m`, begin(), store, count. The binding check: the extras column of type extras, or none (extras_col
  // kNoExtras, ISS-405: undecoded parts counted, not stored), every column of `b` covered by exactly one item or the extras column (no gap, no overlap, none out of range), each
  // row-metadata item on an int32 column (int64 for record_offset), and no record_length item when text is longer than INT32_MAX.
  // Text-item resolution (ISS-229): a plan or text item with ncols == 1 on a nullable string column becomes a text item for this
  // batch, every other one a plan item (sb.items is rewritten in place). row_tag kNoRowTag: one row (store_message, the row ended
  // here); else one row per row_tag segment (store_rows). meta.length is set from text.size() (0 above INT32_MAX). On an error nothing is parsed, stored or counted (a parse error leaves `m`
  // as parse() left it). Exceptions of the store (bad_alloc) propagate.
  enum class StoreError : std::uint8_t { none = 0, binding, length_range, parse };
  struct StoreStatus {
    StoreError error = StoreError::none;
    std::int64_t pos = -1;   // binding: the column index; parse: the byte offset; else -1
  };
  struct StoreCounts {
    std::int64_t records = 0, rows = 0, typed = 0, extras = 0;
  };
  static constexpr std::uint32_t kNoRowTag = 0;
  StoreStatus store_record(std::string_view text, Message& m, RecordBatch& b, StoreBinding& sb, std::uint32_t row_tag, BatchReport& rep,
                           StoreCounts& counts, const RowMeta& meta = {});
  // Diagnostic: put() calls issued by store_message/store_rows since construction (one per decoded bound field). A scoped item of an
  // N-row message counts once per scope, not N times. Not reset.
  std::size_t decodes() const { return decodes_; }
  // frugal: ISS-236  Diagnostic: prepare-cache misses since construction (store_message/store_rows calls whose binding, mode or row tag
  // differs from the last call's, so the per-binding index is rebuilt). One extractor per binding: one miss per binding. Not reset.
  std::size_t prepares() const { return prepares_; }
  // frugal: ISS-304  Diagnostic: the last store_rows call's row segments ran the row program (DES-050), not the field program.
  bool row_program_used() const { return rp_used_; }

 private:
  void set_ids(const Message& m);
  struct TagIdx;
  // mask: bit s set = items of effective scope s (StoreBinding::Scope, esc_) may be filled by this call. ti: find_tag(m.tag(i)).
  std::size_t store_segment(const Message& m, std::size_t i, RecordBatch& b, const StoreBinding& sb, BatchReport& rep, std::size_t record,
                            unsigned mask, bool extras, const TagIdx* ti);
  void count_unbound(const Message& m, std::size_t i, const TagIdx* ti, BatchReport& rep);   // frugal: ISS-441
  // frugal: ISS-277  msg: store_message (no row list, every item message scope, the row left open)
  // frugal: ISS-440  parent_tag (store_rows(row_tag) only): default-scope items of this tag are parent scope; with no row the first
  // segment of the tag is the one row's parent
  // frugal: ISS-442  child_tag (store_rows(row_tag) only): the segments of this tag right after a row segment (and after each other)
  // are that row's children: stored with the row (row and message items), their extras in the row's extras; default-scope items of
  // this tag are row scope. frugal: ISS-459  row_children false: no row gets children (only the parents do, see the public comment)
  StoreResult store_rows_impl(const Message& m, RecordBatch& b, const StoreBinding& sb, std::uint32_t row_tag, std::span<const RowRef> rows,
                              BatchReport& rep, std::size_t record, const ScopeFill& sfill, const RowMeta& meta, bool msg = false,
                              std::uint32_t parent_tag = 0, std::uint32_t child_tag = 0, bool row_children = true);
  void write_meta(RecordBatch& b, const StoreBinding& sb, std::span<const RowRef> rows, std::size_t nrows, const RowMeta& meta);
  // frugal: ISS-357  the lean store_message: a kNoExtras binding of text items (when = always) and row metadata only (Session's
  // adt_event / visit_to_bed / message_* rows). Same cells as the general path (each text item: the first non-empty occurrence of
  // its field, else null / ""), without begin(), plans, scopes or runs. lean() caches the check per binding object and version.
  struct LeanItem {
    std::uint32_t tag = 0;
    unsigned field = 0;
    std::uint32_t k = 0;
  };
  std::vector<LeanItem> lean_;
  std::vector<std::uint32_t> lean_meta_;
  std::vector<StoreBinding::Item> lean_key_;   // the items lean() last checked (a binding with version 0 is compared by them)
  std::array<std::uint32_t, 4> lean_tags_{};   // the bound segment tags (0: unused; a segment that matches it has no item)
  std::vector<std::uint8_t> lean_done_;
  const StoreBinding* lean_sb_ = nullptr;
  std::uint64_t lean_ver_ = 0;
  bool lean_ok_ = false;
  bool lean(const StoreBinding& sb);
  StoreResult store_lean(const Message& m, RecordBatch& b, const StoreBinding& sb, BatchReport& rep, std::size_t record, const RowMeta& meta,
                         const std::string_view* given);
  std::vector<std::uint32_t> meta_;   // frugal: ISS-275  the row-metadata items of the prepared binding (never in by_scope_)
  // frugal: ISS-234  one extras entry: to the open row's list, or to the row buffer while xbuffer_ (store_rows with extras: a row stored
  // before the last non-row segment; its entries are replayed in row order once row 0 holds every non-row extra)
  void push_extra(RecordBatch& b, std::size_t col, std::string_view seg, std::int32_t set_id, std::int32_t field, std::int32_t rep0,
                  std::int32_t comp0, std::int32_t sub0, std::string_view raw, bool trusted);
  // frugal: ISS-438  one entry into the open row's list through the extras writer xw_ (store_rows_impl with extras opens it at its
  // kXOpenAt-th entry, syncs it before each end_list and closes it at the end of the call)
  void write_extra(RecordBatch& b, std::size_t col, std::string_view seg, std::int32_t set_id, std::int32_t field, std::int32_t rep0,
                        std::int32_t comp0, std::int32_t sub0, std::string_view raw, bool trusted);
  void replay_extras(RecordBatch& b, std::size_t lo, std::size_t hi);   // frugal: ISS-438  buffered entries [lo, hi) (xbuf_)
  bool unbound_segment(const Message& m, std::size_t i, RecordBatch& b, const StoreBinding& sb, BatchReport& rep);   // frugal: ISS-438
  bool unbound_buffered(const Message& m, std::size_t i, const StoreBinding& sb, BatchReport& rep);   // frugal: ISS-481
  // frugal: ISS-438  opening and closing the writer (about 300 instructions) pays off over about as many entries again: a call with fewer
  // entries (a bed row's) writes them through the batch's appender
  static constexpr std::uint32_t kXOpenAt = 8;
  // frugal: ISS-438  the extras list of the open row closed (b.end_list(col)), the writer's entries counted in first
  void end_extras(RecordBatch& b, std::size_t col) {
    if (xw_.col) xw_.sync();
    b.end_list(col);
  }
  ExtrasRun xw_;                      // frugal: ISS-438  the open extras writer (col null: none)
  RecordBatch* xw_b_ = nullptr;       // its batch
  bool xw_on_ = false;                // inside a store_rows_impl call with extras: write_extra may open xw_
  std::uint32_t xw_seen_ = 0;         // entries of this call through write_extra_slow while xw_ was closed
  struct XEntry {
    std::string_view seg, raw;
    std::size_t col;
    std::int32_t set_id, field, rep0, comp0, sub0;
    bool trusted;
  };
  bool xbuffer_ = false;
  std::vector<XEntry> xbuf_;
  std::vector<std::size_t> xrow_;          // per buffered row: its first xbuf_ entry
  std::deque<std::string> xnames_;         // escaped segment names of buffered entries (stable storage)
  void null_item(RecordBatch& b, const StoreBinding::Item& it, std::size_t n);
  void none_item(RecordBatch& b, const StoreBinding& sb, const StoreBinding::Item& it, std::size_t n);   // null_item or empty_from
  // frugal: ISS-234  the dt rule of one text (each token; the first good one is the value, resolved on the fold stream): counts into c
  // (parsed, bad, empty) and rep.time; true = a value in v / digits
  bool dt_text(std::string_view text, const Separators& s, TimeValue& v, std::uint8_t& digits, ValueCount& c, BatchReport& rep);
  bool dt_one(std::string_view text, TimeValue& v, std::uint8_t& digits, ValueCount& c, BatchReport& rep);
  bool dt_token(std::string_view tok, bool store, TimeValue& v, BatchReport& rep);
  void repeat_item(RecordBatch& b, const StoreBinding::Item& it, std::size_t n);
  struct Group {
    std::size_t seg, first, count;
  };
  // frugal: ISS-231  per call: the bound fields of each segment tag (bit n = field n < 64; `wide` = a field >= 64 is bound), and
  // the items of that tag in binding order, so a segment visits only its bound fields and a field scans only its tag's items.
  struct TagIdx {
    std::uint32_t tag = 0;
    bool wide = false;
    std::uint64_t bits = 0;
    std::uint32_t first = 0, count = 0;
    std::uint32_t op_first = 0, op_count = kNoProg;   // frugal: ISS-234  its fops_ range; kNoProg = no program (the item scan)
    std::uint8_t scopes = 0;   // frugal: ISS-234  bit s = an item of effective scope s (esc_) binds this tag
  };
  // frugal: ISS-234  tag -> tidx_ index + 1 (0 empty), linear probing; built by index_items (tidx_ of up to kTagSlots / 2 tags, else
  // find_tag scans tidx_)
  static constexpr unsigned kTagSlots = 32;
  std::uint8_t tmap_[kTagSlots] = {};
  bool tmap_on_ = false;
  static unsigned tag_slot(std::uint32_t tag) { return (tag * 0x9E3779B1u) >> 27; }
  const TagIdx* find_tag(std::uint32_t tag) const {
    if (!tmap_on_) {
      for (const TagIdx& t : tidx_)
        if (t.tag == tag) return &t;
      return nullptr;
    }
    for (unsigned s = tag_slot(tag);; s = (s + 1) & (kTagSlots - 1)) {
      const unsigned v = tmap_[s];
      if (v == 0) return nullptr;
      if (tidx_[v - 1].tag == tag) return &tidx_[v - 1];
    }
  }
  static constexpr std::uint32_t kNoProg = static_cast<std::uint32_t>(-1);
  // frugal: ISS-234  a kNoExtras binding (Session): per tag, its bound fields as a flat program built at prepare time, run by
  // store_segment in one loop (no item scan, no per-field closure). op_text: every item of the field is a text item (when = always),
  // each stores its own part; op_plan: one plan item alone (its plan and code table cached per router version); op_general: the
  // item scan of the extras path (sibling groups, raw siblings, kind items). op_sib: a whole-field plan item and its raw text sibling
  // (when = inexact) of the same scope, nothing else (Session's OBX-5): the scan's sibling-group rule with the fit of the plan in hand
  // cached (plan, fit, fast shape, code table: valid while plan.e / plan.n, gen and fkey match).
  enum : std::uint8_t { op_text = 0, op_plan, op_general, op_sib };
  struct FieldOp {
    std::uint32_t first = 0;   // titems_ index of the field's first item (count items, binding order)
    std::uint32_t count = 0;   // frugal: ISS-569  the item scan reads [first, first + count): every item of the field
    std::uint16_t field = 0;
    std::uint8_t kind = op_general;
    std::uint8_t sib_plan = 0;   // op_sib: titems_[first + sib_plan] is the plan item, the other one the raw sibling
    std::int8_t fit = 0;         // op_sib: fit() of `plan` in the plan item's columns
    std::uint32_t gen = 0;     // op_plan: plan / codes / ff valid when gen == gen_ (0 = not cached) and fkey == shape_key_
    std::uint32_t fkey = 0;
    ParsePlanRef plan;
    CodeTableView codes;
    FastFit ff;                // frugal: ISS-234  put_fast's shape of the plan in the item's columns
  };
  std::uint32_t shape_key_ = 0;   // frugal: ISS-234  bumped when text_shapes recomputes (another column table)
  std::vector<FieldOp> fops_;
  std::uint32_t gen_ = 1;                 // bumped by clear_caches (a router version change)
  // frugal: ISS-234  kNoExtras store_rows: the rows one value of each scope covers (row 1, message: the row count, parent: the rows of
  // the parent in hand); a text op writes its cell that many times at once (done_ = 2: nothing left to repeat). 1 everywhere otherwise.
  std::size_t scope_n_[3] = {1, 1, 1};
  std::size_t fill_rows_ = 1;
  void text_shapes(const RecordBatch& b, const StoreBinding& sb);
  [[gnu::noinline]] std::uint32_t store_program(const Message& m, std::size_t i, const Message::FieldCursor& fc, RecordBatch& b,
                                                const StoreBinding& sb, BatchReport& rep, std::size_t record, unsigned mask, const TagIdx& ti, std::uint32_t q, std::size_t& typed);
  void build_program(const StoreBinding& sb);
  // frugal: ISS-304  the cells of one op_plan / op_sib field (store_program's bodies, shared with the row program; kRow: no done_
  // bookkeeping, every item a run item); the typed count
  template <bool kRow>
  std::size_t plan_cell(const Message& m, std::size_t i, const Message::FieldCursor& fc, RecordBatch& b, BatchReport& rep, std::size_t record,
                        FieldOp& op, std::string_view f, std::uint32_t tag);
  template <bool kRow>
  std::size_t sib_cell(const Message& m, std::size_t i, const Message::FieldCursor& fc, RecordBatch& b, const StoreBinding& sb, BatchReport& rep,
                       std::size_t record, FieldOp& op, std::string_view f, std::uint32_t tag);
  // frugal: ISS-304  the row program (DES-050): a kNoExtras binding in the runs view whose row-scope plan / text items are all run
  // items of op_text / op_plan / op_sib fields (no op_general, no field >= 64, no empty_from, no kind item) stores a row segment by
  // one flat step list, built by prepare_runs: no done_ resets, no store_segment / store_program, no settle of the covered items
  // (they leave by_scope_ / rscope_; a null run cell is the unwritten row). Anything else: rp_ empty, the field program as before.
  enum : std::uint8_t { rs_text = 0, rs_plan, rs_sib };
  struct RowStep {
    std::uint16_t field = 0;
    std::uint8_t op = rs_text;
    std::uint8_t comp = 0;                  // rs_text: the component of its part
    bool part = false, nullable = false;    // rs_text: reads part(f, comp); "" and an empty text are null
    std::uint32_t arg = 0;                  // rs_text: its rc_ index; rs_plan / rs_sib: its fops_ index
  };
  std::vector<RowStep> rp_;
  std::uint32_t rp_tag_ = 0;   // the row tag the steps are of
  bool rp_used_ = false;
  void build_row_program(const StoreBinding& sb);
  [[gnu::noinline]] std::size_t row_program(const Message& m, std::size_t i, RecordBatch& b, const StoreBinding& sb, BatchReport& rep,
                                            std::size_t record);
  void index_items(const StoreBinding& sb);
  bool prepared(const StoreBinding& sb, std::uint8_t mode, std::uint32_t row_tag);
  void prepare_rows(const StoreBinding& sb, std::uint32_t row_tag, bool msg, std::uint32_t parent_tag, std::uint32_t child_tag);
  std::vector<StoreBinding::Item> prep_;   // the key of the prepared binding (every item, whole, and the extras column)
  std::size_t prep_x_ = 0;
  const StoreBinding* prep_sb_ = nullptr;  // frugal: ISS-234  the binding object last seen and its version (StoreBinding::version)
  std::uint64_t prep_ver_ = 0;
  // 0 none, 1 store_message, 2 store_rows; store_rows(row_tag): + 1 with a parent tag (ISS-440), + 2 with a child tag (ISS-442)
  std::uint8_t prep_mode_ = 0;
  std::uint32_t prep_row_tag_ = 0;
  int tshape_kind_ = -1;                   // frugal: ISS-234  TItem::shape holds the shapes of this generated record kind (-1: none)
  std::size_t tshape_prep_ = 0;            // ... for the prepare of this prepares_ count
  std::vector<TagIdx> tidx_;
  // frugal: ISS-281  one record per bound item, in tidx_ order (by tag, then field, binding order), so a field op walks its items
  // in sequence; fixed at prepare except shape (text_shapes, per column table)
  struct TItem {
    std::uint32_t k = 0;            // sb.items index
    std::uint32_t field = 0;        // effective field number
    std::uint32_t col = 0, ncols = 0;
    std::uint8_t comp = 0;
    bool part = false;              // first_rep || comp: the item reads part(f, comp), else the whole field
    std::uint8_t esc = 0;           // effective scope (esc_[k])
    std::uint8_t shape = 0;         // text item: 0 not a string column, 1 non-nullable, 2 nullable
    std::uint8_t cls = 0;           // frugal: ISS-569  the item scan's class (tc_*), fixed at prepare
  };
  // frugal: ISS-569  TItem::cls: a plan item, a raw text sibling (text, when = inexact), a text item (when = always), a kind item
  // (dict_*, partition_key)
  enum : std::uint8_t { tc_plan = 0, tc_raw, tc_text, tc_special };
  std::vector<TItem> titems_;
  std::vector<unsigned> ifield_;   // index_items: per item, its effective field number (0 = none)
  std::vector<std::uint32_t> scratch_tags_;   // index_items: per item, its effective tag
  std::vector<std::size_t> sib_;
  std::vector<std::uint32_t> by_scope_[3];   // store_rows: item indexes per effective scope (row, message, parent)
  bool last_exact_ = false; // put(): the last call stored a value with no bad, rounded, too wide or undecoded part
  std::vector<RowRef> rowlist_;          // store_rows(row_tag): the row list built per message (member: no per-message allocation)
  // frugal: ISS-440  store_rows(row_tag): the binding (address, version) whose parent-item answer par_any_ is for row tag par_tag_
  const StoreBinding* par_sb_ = nullptr;
  std::uint64_t par_ver_ = 0;
  std::uint32_t par_tag_ = 0;
  bool par_any_ = false;
  bool chi_any_ = false;   // frugal: ISS-442  ... and whether it has a default-scope plan / text item of the row tag's child tag
  bool chi_par_ = false;   // frugal: ISS-459  ... and a parent-scope plan / text item of the child tag
  std::vector<unsigned char> role_;      // per segment: 0 other, 1 row, 2 parent, 3 a row's child (ISS-442)
  std::vector<unsigned char> esc_;       // per item: effective scope
  const StoreBinding* chk_sb_ = nullptr;   // frugal: ISS-416  store_record: the binding object, version and batch last checked OK
  std::uint64_t chk_ver_ = 0, chk_batch_ = 0;
  std::vector<unsigned char> bind_seen_; // frugal: ISS-310  store_record's binding check: columns covered (member: no per-call allocation)
  std::vector<Group> groups_;
  std::size_t decodes_ = 0;
  std::size_t prepares_ = 0;   // prepared() misses (prepares())
  const ParsePlanRef& other(std::uint32_t tag, unsigned field) {
    SegSlot& s = segs_[(tag ^ (tag >> 8) ^ (tag >> 16)) & (kSlots - 1)];
    if (s.tag != tag || tag == 0) {
      s.tag = tag;
      s.ent = rt_->seg_entry(ver_, tag);
    }
    scratch_ = rt_->plan(rt_->entry_plan_id(s.ent, field));
    return scratch_;
  }
  static constexpr std::uint32_t kObxTag = segment_tag("OBX");
  static constexpr unsigned kSlots = 16;
  struct SegSlot {
    std::uint32_t tag = 0;
    const std::uint8_t* ent = nullptr;
  };
  // plan_routing_key() without the byte loop for the usual 2 to 4 character names; 0 for an empty or longer one. Reads only inside `s`.
  static std::uint32_t type_key(std::string_view s) {
    std::uint32_t k = 0;
    switch (s.size()) {
      case 2: { std::uint16_t w; std::memcpy(&w, s.data(), 2); return w; }
      case 3: { std::uint16_t w; std::memcpy(&w, s.data(), 2); return w | (static_cast<std::uint32_t>(static_cast<unsigned char>(s[2])) << 16); }
      case 4: std::memcpy(&k, s.data(), 4); return k;
      case 1: return static_cast<unsigned char>(s[0]);
      default: return 0;
    }
  }
  void clear_caches() {
    ++gen_;   // frugal: ISS-234  the program's cached plans
    for (Routed& s : types_) s = Routed{};
    for (SegSlot& s : segs_) s = SegSlot{};
  }
  const PlanRoutingTable* rt_;
  unsigned default_ver_ = PlanRoutingTable::builtin().latest_version();   // frugal: ISS-410
  Routed types_[kSlots];
  SegSlot segs_[kSlots];
  ParsePlanRef scratch_;
  std::unique_ptr<Resolver> rules_;   // set only when the site has value_rules
  ParsePlanRef ruled_;                     // plan() result of the rule path
  // frugal: ISS-570  the running store call's report (UndecodedScope) and the OBX-2 text note_undecoded_type counted last
  BatchReport* undecoded_rep_ = nullptr;
  const char* undecoded_at_ = nullptr;
  EngineContext ctx_;
  // The extractor's fold-resolution stream (ISS-119): every stored dt value, in message order. Unset without a time parser.
  // frugal: REQ-020
  std::optional<TimeResolver> own_tres_ = ctx_.time ? std::optional<TimeResolver>(std::in_place, *ctx_.time, rt_->time_roles()) : std::nullopt;
  TimeResolver* tres_ = own_tres_ ? &*own_tres_ : nullptr;   // frugal: ISS-234  own_tres_ or the caller's (set_time_stream)
  bool time_apart_ = false;
  // frugal: ISS-269  own stream: the fold anomalies are counted at the end of a successful store call (the message's end); a
  // decode_time() counts only for the message a store call has already counted (epoch counted_epoch_), never before it, so the
  // end check runs only after the store resolved its cells
  bool counted_ = false;
  std::uint64_t counted_epoch_ = 0;
  Engines::Set set_;
  DictOptions dopt_;
  TextDictionary dicts_[4];
  bool dict_on(std::uint8_t kind) const {
    return kind == StoreBinding::dict_obx3 ? dopt_.obx3 : kind == StoreBinding::dict_obx6 ? dopt_.obx6 : kind == StoreBinding::dict_msh3 ? dopt_.msh3 : dopt_.msh4;
  }
  bool store_special(const Message& m, const StoreBinding::Item& it, std::string_view f, RecordBatch& b, const ExtraCtx& x, bool extras, BatchReport& rep);
  // frugal: ISS-236  n > 1: the cell covers n rows (written once with the count)
  bool store_text(const Message& m, const StoreBinding::Item& it, std::string_view f, RecordBatch& b, const ExtraCtx& x, bool extras, BatchReport& rep,
                  std::size_t n = 1);
  // frugal: ISS-271  one text cell (n rows) into a string column: null cells as null; untrusted text is validated once, and an invalid
  // cell is counted (rep.bad_utf8, first_bad_utf8) and stored as null (the column's empty value when not nullable) instead of throwing
  void text_cell(const Message& m, RecordBatch& b, std::size_t col, std::string_view txt, std::size_t n, bool null, BatchReport& rep);
  bool trusted_text_ = false;
  std::size_t record_ = 0;   // frugal: ISS-271  the caller's record ordinal of the store call in hand (first_bad_utf8)
  bool no_extras_ = false;   // frugal: ISS-234  the store call in hand has a kNoExtras binding
  // frugal: ISS-441  ... and keeps unbound fields (store_unbound): every field an extras column would take whole is counted in undecoded
  bool count_whole_ = false;
  unsigned ver_ = 0;
  bool have_ver_ = false;
  unsigned char last_n_ = 255;
  std::uint64_t last_key_ = 0;
  std::vector<std::uint64_t> buf_;
  std::vector<std::size_t> bad_at_;   // frugal: ISS-236  list decode: start offsets of the bad tokens
  std::vector<std::uint64_t> gaps_;   // frugal: ISS-236  list decode: positions with no stored value (list_gaps)
  struct CodeSlot {   // one engine per generated dictionary (the hash is built once)
    const std::string_view* strings;
    const std::uint16_t* refs;
    std::uint16_t count, table;
    Code16 eng;
  };
  std::vector<std::unique_ptr<CodeSlot>> codes_;
  const Code16& code_engine(const CodeTableView& v);
  std::size_t pushed_ = 0;   // extras appended so far (store_message reads the delta)
  std::vector<unsigned char> done_;
  std::vector<std::int32_t> sets_;   // set_id (1-based occurrence of the segment name) per segment of the message in hand
  std::vector<std::pair<std::uint32_t, std::int32_t>> seen_;

  // frugal: ISS-273  open text runs (kNoExtras store_rows). A text item of an op_text field (or the raw sibling of an op_sib field)
  // whose string column no other item binds is a run item (irun_ = 1 + its rc_ index, decided once per prepare and column table by
  // prepare_runs): its cells are written at the run's row k (scope_k_) by text_cell_run, a null or "" writes nothing, and the
  // per-row / settle loops (by_scope_) skip it (rscope_ holds the run items for the done_ resets). The runs stay open across calls on
  // one batch (RecordBatch::run_token marks them open) and reopen when the batch, its epoch (RecordBatch::epoch) or its rows changed.
  std::vector<std::uint32_t> irun_;           // per item
  std::vector<RunCol> rc_;                    // per run column; RunCol::index = the column
  std::vector<std::uint32_t> rscope_[3];      // run items per effective scope
  std::size_t scope_k_[3] = {0, 0, 0};        // the run row of the scope instance in hand (row, message, parent)
  std::size_t run_k0_ = 0;                    // the run row of this call's first row
  std::uint32_t run_shape_ = 0;               // shape_key_ that irun_ / rc_ were computed for (0: none)
  const RecordBatch* run_b_ = nullptr;        // the batch the runs are open on
  std::uint64_t run_epoch_ = 0;               // frugal: ISS-404  its RecordBatch::epoch() when they were opened (0: never; epochs start at 1)
  std::size_t run_base_ = 0, run_cap_ = 0, rows_seen_ = 0;   // rows() at open; rows every run column holds from it; rows() after the last call
  // frugal: ISS-468  batches whose runs this extractor left open when it moved to another batch (e.g. two bed kinds of one record):
  // back on one of them with the same epoch, rows and run layout, its runs are reopened as they are (no trim, no zeroing of the spare
  // capacity). A few entries; the oldest is dropped (that batch is then trimmed as before).
  struct ParkedRuns {
    const RecordBatch* b = nullptr;
    std::uint64_t epoch = 0;
    std::size_t rows = 0;
    std::uint32_t shape = 0;
  };
  static constexpr std::size_t kParked = 4;
  std::array<ParkedRuns, kParked> parked_{};
  // The append view of the same binding (no run item: irun_ all 0, by_scope_ every item, rscope_ empty), swapped in for a call into a
  // batch with no rows yet whose run columns lack room for the call's rows: one call cannot amortize growing runs (frugal: ISS-300: a
  // batch with room, e.g. a pool-reused one, opens runs sized to this call's rows from its first call).
  std::vector<std::uint32_t> alt_irun_;
  std::vector<std::uint32_t> alt_scope_[3], alt_rscope_[3];
  bool runs_view_ = true;
  void set_view(bool runs) {
    if (runs == runs_view_) return;
    irun_.swap(alt_irun_);
    for (std::size_t s = 0; s < 3; ++s) by_scope_[s].swap(alt_scope_[s]), rscope_[s].swap(alt_rscope_[s]);
    runs_view_ = runs;
  }
  std::uint64_t run_token() const { return static_cast<std::uint64_t>(reinterpret_cast<std::uintptr_t>(this)); }
  void prepare_runs(const RecordBatch& b, const StoreBinding& sb);
  void open_runs(RecordBatch& b, std::size_t rows);
  bool runs_fit(const RecordBatch& b, std::size_t nrows) const;   // frugal: ISS-300  b's run columns have room for nrows more rows (the first stands for all)
  void grow_runs(RecordBatch& b, std::size_t rows);
  // frugal: ISS-274  fixed-width run items: a plan item (op_plan, or the plan item of an op_sib) whose columns are all nullable float32
  // or a timestamp group (timestamp_ns, optional u8 precision, optional i16 zone), no other item binds them, and whose empty_from
  // source (if any) is a run item too. irun_[k] = 1 + the rc_ index of its first column, its columns consecutive in rc_. store_program
  // points prc_ at them (row prc_k_, the item's first column prc_col_) around put_fit / put: the cell helpers write there instead of
  // appending (a null writes nothing). none_item / the settle repeat copy run to run. Null elsewhere.
  RunCol* prc_ = nullptr;
  std::size_t prc_col_ = 0, prc_k_ = 0;
  void cell_null(RecordBatch& b, std::size_t c);
  void cell_f32(RecordBatch& b, std::size_t c, bool have, float v);
  void cell_dt_group(RecordBatch& b, std::size_t at, unsigned sub, bool have, std::int64_t ns, std::uint8_t prec, std::int16_t zone);
  void run_none(const StoreBinding& sb, std::size_t k, std::size_t n);
  void run_repeat(const StoreBinding::Item& it, std::size_t k, std::size_t n);
  void text_cell_run(const Message& m, RecordBatch& b, std::uint32_t k, std::size_t col, std::string_view txt, std::size_t n, bool null,
                     BatchReport& rep);
  // frugal: ISS-304  a non-null text cell at run row `at` (n rows): the leaf of text_cell_run and the row program
  void run_text(const Message& m, RunCol& rc, std::size_t at, std::string_view txt, std::size_t n, BatchReport& rep);

  // frugal: ISS-356  the site layer (core/parse/extract_site.cpp): set only on a site extractor (Session's); last member, so the
  // layout of the members above is unchanged. The deleter is out of line (SiteLayer is complete only there), so the inline constructor
  // needs no complete SiteLayer.
  struct SiteLayer;
  struct SiteLayerDelete {
    void operator()(SiteLayer* s) const noexcept;
  };
  std::unique_ptr<SiteLayer, SiteLayerDelete> site_;
  // frugal: ISS-358  the named-outputs form's state (core/parse/extract_named.cpp: its own translation unit, so the site layer's
  // code is the one the Session always ran); null unless open_site(profile, names) made this extractor
  struct SiteNamed;
  struct SiteNamedDelete {
    void operator()(SiteNamed* s) const noexcept;
  };
  std::unique_ptr<SiteNamed, SiteNamedDelete> named_;
  friend class Session;
  friend const detail::AdtState& detail::adt_state_of(const ParsePlanExtractor& x);

 public:
  // frugal: ISS-356, ISS-358  the site facade (extract_site.cpp): Session's calls and the C hl7c_parse_plan_extractor_open /
  // _store_outputs / _reset_stream; open_site makes this a site extractor; the others need one
  void open_site(std::shared_ptr<const Site> profile, SessionOptions opt);
  // A site extractor for the named outputs (ISS-358): a bed kind of the site or one of SessionOutputs::fixed() (adt_event,
  // visit_to_bed, message_unrouted, message_error); empty = every output in take() order. site_outputs() lists them in the
  // caller's order. SiteOutputError (the index of the name) for an unknown or repeated name. What no output names is not made: a bed
  // kind, adt_event and visit_to_bed are not derived (so no row of them and none that needs them), message_unrouted / message_error
  // rows are counted as ever but not kept.
  struct SiteOutput {
    std::string name;
    int record;   // the hl7c_record of its batch
  };
  struct SiteOutputError : std::invalid_argument {
    std::size_t index;   // of the offending name
    explicit SiteOutputError(std::size_t i) : std::invalid_argument("site: unknown or repeated output name"), index(i) {}
  };
  void open_site(std::shared_ptr<const Site> profile, std::span<const std::string> outputs);
  const std::vector<SiteOutput>& site_outputs() const;   // of the named-outputs form
  // The named-outputs form's store: one batch per site_outputs(), in that order, each of its record; the site writes only into
  // these. std::invalid_argument on a wrong count or record.
  // The returned Outcome is the site's own: valid until the next store_named_outputs/store_outputs on this extractor. frugal: ISS-415
  const SessionOutcome& store_named_outputs(std::string_view msg, std::int64_t source_offset, std::span<RecordBatch* const> outputs);
  // The Session form (open_site with options): one message into the caller's batches (O5): site_bed_specs() order, then
  // SessionOutputs::fixed() order, all of them. std::invalid_argument on a wrong count.
  const SessionOutcome& store_outputs(std::string_view msg, std::int64_t source_offset, std::span<RecordBatch* const> outputs);
  // site extractors only (precondition): site_bed_names, site_bed_specs, site_report assert a site
  const std::vector<std::string>& site_bed_names() const;
  const std::vector<const KindSpec*>& site_bed_specs() const;
  const SessionReport& site_report() const;
  void reset_site_report();
  const Site& site() const;   // site extractors only (precondition)
  void reset_stream();
  void reset_adt_state();       // frugal: ISS-476  clear the ADT state (visit-to-bed map, aliases)
  // frugal: REQ-084  the ADT state and the last committed message's position as plain data (no site: an empty snapshot), and a state
  // rebuilt from one (Session::adt_import says what it checks); between messages
  void adt_export(AdtSnapshot& out) const;
  void adt_import(const AdtSnapshot& in);
  // frugal: REQ-084
  // frugal: DES-059  the ADT store hooks (Session::attach_adt_store says what they do); attach with no site: std::logic_error (nullptr:
  // nothing); adt_checkpoint / adt_load with no store attached: std::logic_error
  void attach_adt_store(AdtStore* store, std::string feed, AdtStoreRole role, std::uint64_t checkpoint_every = 0);
  // frugal: REQ-084  SessionOptions::adt_closed_window_ns after construction; std::invalid_argument when negative, std::logic_error
  // with no site
  void set_adt_closed_window(std::int64_t ns);
  // frugal: ISS-552  SessionOptions::adt_max_groups after construction; std::invalid_argument when negative, std::logic_error with
  // no site
  void set_adt_max_groups(std::int64_t n);
  void adt_checkpoint();
  bool adt_load();
  void release_parse_index();   // frugal: ISS-397  free the parse index buffers (Session, after an outlier message)
  void site_debug_log(void (*fn)(void* user, const char* line), void* user);
};

}  // namespace hl7core
