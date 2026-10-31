// Recipe engine: runs a Profile's rule lists over one field's text (DES-021).
//
// A recipe set is an ordered list of rules {id, when, take, then}; the first rule whose `when` holds fires, its `take`
// templates produce the named outputs, `then` and the set's `post` list rewrite them, and the result carries the rule
// id that fired. No match is Code::no_match, never an exception. Input is the field's text plus the message
// Separators; components are split on Separators::comp into string_views (nothing is copied, escapes are not decoded).
//
// A Resolver belongs to one thread (the Profile it reads is immutable and shared). resolve() memoizes by input text in
// a bounded per-set table: a hit does one hash lookup and returns a reference to the stored Result, allocating nothing.
// The reference stays valid until the next resolve() on the same Resolver. Memoized and unmemoized results are
// identical. Results hold codes, output text derived from the rules and rule ids only, never a copy of the input.
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "hl7core/engine.hpp"
#include "hl7core/message.hpp"
#include "hl7core/profile.hpp"
#include "hl7core/router.hpp"

namespace hl7core {

enum class Code : std::uint8_t {
  ok,
  no_match,        // no rule's `when` held
  rule_failed,     // an explicit `fail` rule fired, or a strict recipe() call inside a template found no rule
  hook_failed,     // a hook returned false
  input_too_wide,  // more than kMaxComponents components
  unknown_recipe,  // resolve() with an id the profile does not have
  not_ready,       // the Resolver could not bind a hook the profile uses
};
const char* code_name(Code c);  // fixed ASCII, static storage

struct Result {
  Code code = Code::no_match;
  std::string_view rule_id;  // the rule that fired (view into the Profile); empty when none did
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

// What a hook sees and may change: the outputs produced so far.
class HookOutputs {
 public:
  explicit HookOutputs(Result& r) : r_(r) {}
  std::size_t size() const { return r_.outputs.size(); }
  std::string_view get(std::size_t i) const { return r_.get(i); }
  void set(std::size_t i, std::string_view v) {
    if (i < r_.outputs.size()) r_.outputs[i].assign(v);
  }
  std::size_t index_of(std::string_view name) const { return r_.set ? r_.set->output_index(name) : kNone; }

 private:
  Result& r_;
};

struct HookArgs {
  std::span<const std::string_view> components;  // the split input
  std::string_view text;                         // the whole input
  HookOutputs& out;
};
// Returns false to fail the rule (Code::hook_failed). Plain function pointer: no state, no allocation by the engine.
using HookFn = bool (*)(HookArgs&);

class HookRegistry {
 public:
  // False when the name is empty or already registered.
  bool add(std::string name, HookFn fn);
  HookFn find(std::string_view name) const;
  // Names to pass as LoadOptions::known_hooks.
  std::vector<std::string> names() const;

 private:
  std::vector<std::pair<std::string, HookFn>> fns_;
};

// Memo capacity is entries per recipe set; it is workload-sized (distinct input strings), not a hardware constant.
inline constexpr std::size_t kDefaultMemoEntries = 4096;

// frugal: DES-021
// frugal: REQ-033
class Resolver {
 public:
  Resolver(std::shared_ptr<const Profile> profile, const HookRegistry& hooks,
           std::size_t memo_entries = kDefaultMemoEntries);
  Resolver(const Resolver&) = delete;
  Resolver& operator=(const Resolver&) = delete;

  // False when a hook named by the profile is not in the registry (resolve() then gives Code::not_ready).
  bool ready() const { return ready_; }
  const std::string& unbound_hook() const { return unbound_hook_; }

  const Profile& profile() const { return *prof_; }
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
  // The value engine for `field` of segment `seg` of this message (router, REQ-055): the first profile value_rule that names the
  // field and whose tests hold, else OBX.2's engine for OBX.5, else the generated table for the message's HL7 version (MSH-12).
  // Never called by parse(); no value_rules means no rule evaluation.
  // frugal: DES-041
  // The legacy single-engine answer: the engine of plan_for() when that plan has exactly one entry, else none.
  EngineId engine_for(const Message& m, std::size_t seg, std::uint32_t field);
  // The plan (D15) for `field` of segment `seg`: the first value_rule that names the field and whose tests hold (its `plan`, or its
  // `engine` as a single-stream plan), else the type plan of OBX.2 for OBX.5, else the built-in table of the message's version
  // (MSH-12). Empty plan = leave the field as text. The reference stays valid for the Resolver's and the table's lifetime.
  // frugal: DES-041
  // frugal: REQ-055
  PlanRef plan_for(const Message& m, std::size_t seg, std::uint32_t field);
  // Opt-in per-message cache: after begin_message(m), value_rule tests on a segment other than the queried one are evaluated once
  // for `m` (PlanExtractor::begin calls it). Call again for every new message (or an edited one); without a call nothing is cached.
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
    std::string val, subj, tmp, arg;     // scratch, capacity reused
    std::string cap_subj;                // copy of the text the last successful regex predicate matched
    std::vector<std::pair<int, int>> cap;  // (offset, length) per group in cap_subj; offset -1 = unmatched
    bool has_cap = false;
    std::cmatch work;
  };
  struct SvHash {
    using is_transparent = void;
    std::size_t operator()(std::string_view s) const { return std::hash<std::string_view>{}(s); }
  };
  struct Memo {
    std::unordered_map<std::string, Result, SvHash, std::equal_to<>> map;
    std::vector<const std::string*> ring;  // insertion order, FIFO eviction
    std::size_t head = 0;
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

  std::shared_ptr<const Profile> prof_;
  std::vector<std::uint32_t> test_base_;      // [value rule]: first slot of its tests in test_cache_
  std::vector<std::uint8_t> test_cache_;      // per message: 0 unknown, 1 holds, 2 fails
  std::size_t ntests_ = 0;
  const Message* cache_msg_ = nullptr;
  std::uint64_t cache_gen_ = 0;   // Message::generation() at begin_message: a re-parse of the same object drops the cache
  std::vector<PlanEntry> rule_single_;      // [value rule]: the single-stream plan of an `engine` rule
  std::vector<std::vector<HookFn>> hook_fn_;  // [set][rule]
  std::deque<Frame> frames_;                  // [call depth]
  std::vector<Memo> memos_;                   // [set]
  std::size_t cap_;
  char comp_sep_ = '^';
  bool ready_ = true;
  std::string unbound_hook_;
  std::uint64_t hits_ = 0, misses_ = 0;
  Result not_ready_, unknown_;
};

// Runs a profile's `examples` and reports the ones that disagree (an example index and what differed).
struct ExampleFailure {
  enum class What : std::uint8_t { code, rule, output } what;
  std::size_t index;
};
// frugal: DES-021
std::vector<ExampleFailure> check_examples(std::shared_ptr<const Profile> profile, const HookRegistry& hooks);

}  // namespace hl7core
