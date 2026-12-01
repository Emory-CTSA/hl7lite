// Recipe engine: runs a Site's rule lists over one field's text (DES-021).
//
// A recipe set is an ordered list of rules {id, when, take, then}; the first rule whose `when` holds fires, its `take`
// templates produce the named outputs, `then` and the set's `post` list rewrite them, and the result carries the rule
// id that fired. No match is Code::no_match, never an exception. Input is the field's text plus the message
// Separators; components are split on Separators::comp into string_views (nothing is copied, escapes are not decoded).
//
// A Resolver belongs to one thread (the Site it reads is immutable and shared). resolve() memoizes by input text in
// a bounded per-set table: a hit does one hash lookup and returns a reference to the stored Result, allocating nothing.
// The reference stays valid until the next resolve() on the same Resolver; with memo_entries > 0 it stays valid while its recipe
// set takes fewer than memo_entries - 1 later misses (least recently used evicted first; a hit counts as a use) and the
// separators do not change. Memoized and unmemoized results are identical. Results hold codes, output text derived from the rules
// and rule ids only, never a copy of the input.
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "hl7core/parse/dispatch/engines/registry.hpp"
#include "hl7core/parse/parsers/message.hpp"
#include "hl7core/parse/sites/site.hpp"
#include "hl7core/parse/dispatch/plan_routing.hpp"

namespace hl7core {

namespace detail {
template <class V>
class TextMemo;
}
namespace rx {
struct Scratch;
}

enum class Code : std::uint8_t {
  ok,
  no_match,        // no rule's `when` held
  rule_failed,     // an explicit `fail` rule fired, or a strict recipe() call inside a template found no rule
  input_too_wide,  // more than kMaxComponents components
  unknown_recipe,  // resolve() with an id the site does not have
};
const char* code_name(Code c);  // fixed ASCII, static storage

struct Result {
  Code code = Code::no_match;
  std::string_view rule_id;  // the rule that fired (view into the Site); empty when none did
  const RecipeSet* set = nullptr;
  std::vector<std::string> outputs;  // by the set's declared output order
  bool ok() const { return code == Code::ok; }
  std::string_view get(std::size_t i) const { return i < outputs.size() ? std::string_view(outputs[i]) : std::string_view(); }
  std::string_view get(std::string_view name) const {  // empty for an unknown name
    if (!set) return {};
    const auto i = set->output_index(name);
    return i == kNone ? std::string_view() : get(i);
  }
};

// frugal: ISS-410  Memo capacity is entries per recipe set (also the OBX-3 and dispatch memos of a Session); it is workload-sized
// (distinct input strings), not a hardware constant. Derived from the site: the keys it can resolve are the rows of its lookup
// tables plus its vendor, dispatch and value rules (at least kMinMemoEntries: the eviction contract above needs 2). A site sets
// `options.memo_entries`, a Session `SessionOptions::memo_entries`, to override it (Session, then site, then derived).
inline constexpr std::size_t kMinMemoEntries = 2;
inline constexpr std::size_t kMemoDerived = ~std::size_t{0};   // Resolver's memo_entries argument: derive from the site
std::size_t derived_memo_entries(const Site& profile);

// frugal: DES-021
// frugal: REQ-033
class Resolver {
 public:
  explicit Resolver(std::shared_ptr<const Site> profile, std::size_t memo_entries = kMemoDerived);   // frugal: ISS-410  0: no memo
  Resolver(const Resolver&) = delete;
  Resolver& operator=(const Resolver&) = delete;
  ~Resolver();

  const Site& site() const { return *prof_; }
  // frugal: ISS-392  regex rewrite memory: budget in bytes (0: policy default; Session passes max_message_bytes) and release after an outlier
  void set_rewrite_budget(std::size_t bytes);
  void release_rewrite_memory();
  std::uint32_t find(std::string_view recipe_name) const { return prof_->recipe_index(recipe_name); }

  // See the file comment for the lifetime of the returned reference.
  // frugal: DES-021
  // frugal: REQ-018
  const Result& resolve(std::uint32_t recipe, std::string_view text, const Separators& seps = {});
  const Result& resolve(std::string_view recipe_name, std::string_view text, const Separators& seps = {}) {
    return resolve(find(recipe_name), text, seps);
  }

  // The kind name of the first dispatch rule whose condition holds on its field of this message; empty if none.
  // frugal: DES-020
  std::string_view kind_for(const Message& m);
  // Per segment (Q19: per OBR): rules on a field of segment `seg`'s tag (and `requires` on that tag) are evaluated on that
  // segment, the others on the first segment with their tag. kind_for(m) equals kind_for(m, first segment of each rule's tag).
  // frugal: REQ-068
  std::string_view kind_for(const Message& m, std::size_t seg);
  // The plan (D15) for `field` of segment `seg`: the first value_rule that names the field and whose tests hold (its `plan`, or its
  // `engine` as a single-stream plan), else the type plan of OBX.2 for OBX.5, else the built-in table of the message's version
  // (MSH-12). Empty plan = leave the field as text. The reference stays valid for the Resolver's and the table's lifetime.
  // A test on a field of `seg`'s own tag reads `seg`; frugal: ISS-443 one on its parent tag (parent_segment_tag: OBR for an OBX) reads
  // the nearest preceding segment of that tag (none: the test fails); any other the first segment of its tag.
  // frugal: DES-041
  // frugal: REQ-055
  ParsePlanRef plan_for(const Message& m, std::size_t seg, std::uint32_t field);
  // frugal: ISS-570  the rule part of plan_for alone: the plan of the first value_rule that names the field and whose tests hold,
  // nullopt when none does (the caller keeps its own level-1 answer: ParsePlanExtractor takes it from its OBX-2 memo first)
  std::optional<ParsePlanRef> rule_plan_for(const Message& m, std::size_t seg, std::uint32_t field);
  // frugal: ISS-570  opt-in memo of rule_plan_for (ParsePlanExtractor turns it on): the answer keyed by the decoded segment tag and
  // field, the component separator and the text of every field any value_rule tests (each resolved as rule_for reads it: the
  // segment itself, its parent, else the first segment of its tag; a missing segment is its own key part), compared whole on a hit.
  // Off (false) when a test's condition reads more than its field's text (an output or an expression subject). Used only for the
  // message passed to begin_message; any other message goes to rule_plan_for.
  bool enable_rule_memo();
  std::optional<ParsePlanRef> rule_plan_memo(const Message& m, std::size_t seg, std::uint32_t field);
  void clear_rule_memo();
  // Opt-in per-message cache: after begin_message(m), value_rule tests on a segment other than the queried one are evaluated once
  // for `m` (ParsePlanExtractor::begin calls it). Call again for every new message (or an edited one); without a call nothing is cached.
  // frugal: REQ-055
  void begin_message(const Message& m);
  // The vendor layer selected by message content (its `match`), else the default vendor, else nullptr.
  const Vendor* vendor_for(const Message& m);

  std::uint64_t memo_hits() const { return hits_; }
  std::uint64_t memo_misses() const { return misses_; }

 private:
  struct Frame {
    std::array<std::string_view, kMaxComponents> comp;
    std::uint32_t ncomp = 0;
    std::size_t depth = 0;  // index in frames_
    std::string_view text;
    Result res;
    std::string val, subj, tmp;          // scratch, capacity reused
    std::string cap_subj;                // copy of the text the last successful regex predicate matched
    std::vector<std::pair<int, int>> cap;  // (offset, length) per group in cap_subj; offset -1 = unmatched
    bool has_cap = false;
  };

  Code exec(std::uint32_t set, std::string_view text, std::size_t depth);
  void split(Frame& f, std::string_view text, char sep);
  bool eval(const Cond& c, Frame& f, bool store);
  bool match(const Matcher& m, std::string_view s, Frame& f, bool store);
  void emit(const std::vector<Part>& parts, Frame& f, std::string& dst);
  bool render(const Template& t, Frame& f, std::size_t depth, std::string& dst);
  bool apply(const std::vector<Assign>& as, Frame& f, std::size_t depth);
  bool run_then(const std::vector<ThenStep>& steps, Frame& f, std::size_t depth);

  const ValueRule* rule_for(const Message& m, std::size_t seg, std::uint32_t field, std::size_t* index);

  std::shared_ptr<const Site> prof_;
  std::vector<std::uint32_t> test_base_;      // [value rule]: first slot of its tests in test_cache_
  std::vector<std::uint8_t> test_cache_;      // per message: 0 unknown, 1 holds, 2 fails
  std::size_t ntests_ = 0;
  const Message* cache_msg_ = nullptr;
  std::uint64_t cache_gen_ = 0;   // Message::generation() at begin_message: a re-parse of the same object drops the cache
  // frugal: ISS-443  tests on the queried segment's parent (parent_segment_tag): their memo per parent, and the parent scan's state
  static constexpr std::size_t kNoParent = static_cast<std::size_t>(-1);
  std::size_t parent_of(const Message& m, std::size_t seg, std::uint32_t ptag);
  std::vector<std::uint8_t> ptest_cache_;     // like test_cache_, for the parent ptest_par_
  std::size_t ptest_par_ = kNoParent;
  std::size_t par_q_ = 0, par_at_ = kNoParent;   // segments [0, par_q_) scanned; the last ptag segment among them
  std::uint32_t par_tag_ = 0;
  // frugal: ISS-451  kind_for: the first segment of each dispatch rule's field ([2 * rule]) and `requires` field ([2 * rule + 1]),
  // found once per message (kind_msg_, kind_gen_); kNoParent: not looked up yet
  std::vector<std::size_t> kind_first_;
  const Message* kind_msg_ = nullptr;
  std::uint64_t kind_gen_ = 0;
  std::vector<ParsePlanEntry> rule_single_;     // [value rule]: the single-stream plan of an `engine` rule
  // frugal: ISS-570  rule_plan_memo: the distinct tested fields, the first segment of each one's tag in the begun message (kNoParent:
  // not looked up), the direct-mapped slots (empty: memo off) and the key scratch
  struct RuleSlot {
    std::uint64_t h = 0;
    bool used = false, hit = false;
    ParsePlanRef plan;
    std::string key;
  };
  static constexpr std::size_t kRuleSlots = 64;
  std::vector<FieldRef> rkey_refs_;
  std::vector<std::size_t> rkey_first_;
  std::vector<RuleSlot> rslots_;
  std::string rkey_;
  std::deque<Frame> frames_;                 // [call depth]
  std::vector<detail::TextMemo<Result>> memos_;  // [set]: frugal: ISS-264  one table per set, probed once per call
  std::unique_ptr<rx::Scratch> rx_;              // regex matcher state for this thread (frugal: ISS-392)
  std::size_t cap_;
  char comp_sep_ = '^';
  std::uint64_t hits_ = 0, misses_ = 0;
  Result unknown_;
};

}  // namespace hl7core
