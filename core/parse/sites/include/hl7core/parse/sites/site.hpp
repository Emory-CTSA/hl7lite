// Compiled profile: the immutable, thread-shareable rule data for one institution (REQ-033).
//
// A profile is authored in YAML in layers, compiled offline into one canonical JSON file (docs/PROFILES.md specifies
// it field by field) and loaded here by load_site() with the strict reader in json.hpp. Loading validates the
// document completely (REQ-019): every failure is a SiteError value, a stable code plus a JSON-pointer-like path.
// Neither ever carries text from the profile: path segments are fixed schema words or indexes, and an author-chosen
// name (a table, recipe set, output or rule id) appears as its member index "[i]" (REQ-036).
//
// The structs below are the compiled form that the recipe engine (recipe.hpp) executes; they are plain data and
// are not meant to be built by hand.
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace hl7core {

namespace rx {  // the profile regex matcher (private: core/parse/sites/matcher.hpp)
struct Prog;
struct Format;
}  // namespace rx

inline constexpr int kProfileFormat = 1;         // the `profile_format` value this build reads
inline constexpr std::size_t kMaxComponents = 64;  // widest field the recipe engine splits (and `components` may name)
inline constexpr std::uint32_t kNone = 0xFFFFFFFFu;

// One code per validation class (REQ-019) plus the structural failures that precede them.
// The one list (frugal: ISS-225): enum, count and names derive from it; append only.
// frugal: ISS-403  the coding-table pin codes (coding_missing, coding_hash_mismatch, coding_version_mismatch) left the list at ABI 8:
// the pin loader load_pinned_coding() (tools/codegen/profile/coding_compile.hpp) reports them in its own PinError.
#define HL7CORE_PROFILE_ERRORS(X) \
  X(ok) \
  X(json_syntax)         /* not valid JSON (offset is set) */ \
  X(wrong_type)          /* a value of the wrong JSON type */ \
  X(missing_key)         /* a required key is absent */ \
  X(unknown_key)         /* a key the format does not define */ \
  X(bad_format)          /* profile_format is not kProfileFormat */ \
  X(bad_value)           /* right type, unacceptable value (range, empty, malformed name) */ \
  X(reserved_name)       /* an output name that collides with a predicate keyword */ \
  X(unknown_table)       /* a table reference with no such table */ \
  X(unknown_recipe)      /* a recipe-set reference with no such set */ \
  X(duplicate_id)        /* two rules, vendors or dispatch rules (or, in the profile tool, examples) with the same id */ \
  X(shadowed_rule)       /* a rule whose `when` is identical to an earlier rule's */ \
  X(bad_regex)           /* not valid ECMAScript, or outside the RE2-compatible subset */ \
  X(unknown_transform)   /* a transform name outside the fixed vocabulary */ \
  X(undefined_output)    /* a reference to an output that is not declared or not yet produced */ \
  X(component_range)     /* $n beyond the rule's declared component count */ \
  X(bad_capture)         /* %n with no regex group n in the rule's `when` */ \
  X(bad_template)        /* template syntax error, or a transform with wrong arguments */ \
  X(bad_predicate)       /* a `when` clause that is not well formed */ \
  X(recipe_cycle)        /* recipe() calls that recurse */
enum class SiteErr : std::uint8_t {
#define HL7CORE_X(n) n,
  HL7CORE_PROFILE_ERRORS(HL7CORE_X)
#undef HL7CORE_X
};
inline constexpr int kSiteErrCount = 0
#define HL7CORE_X(n) +1
    HL7CORE_PROFILE_ERRORS(HL7CORE_X)
#undef HL7CORE_X
    ;

// Fixed ASCII name (static storage, never profile text).
const char* site_err_name(SiteErr e);

// frugal: REQ-036
struct SiteError {
  SiteErr code = SiteErr::ok;
  std::string path;         // e.g. "/recipes/[0]/rules/2/take/[1]"; empty at the document root
  std::size_t offset = 0;   // byte offset, only for json_syntax
  const char* json_error = "";  // json_syntax only: the reader's code name (static text)
  bool ok() const { return code == SiteErr::ok; }
};

// ---- compiled rule data ------------------------------------------------------------------------------------------

// One string test. All matchers in a Term must hold.
struct Matcher {
  enum class Op : std::uint8_t { equals, starts_with, ends_with, contains, regex, one_of, in_table };
  Op op = Op::equals;
  bool icase = false;
  std::string text;                // equals / starts_with / ends_with / contains operand, or regex source
  std::vector<std::string> list;   // one_of operands
  std::uint32_t rx = kNone;        // regex: index in Site::regexes
  std::uint32_t table = kNone;     // in_table
};

// Piece of a template head.
struct Part {
  enum class Kind : std::uint8_t { literal, component, output, capture };
  Kind kind = Kind::literal;
  std::uint32_t n = 0;  // component number ($n, 0 = whole text), output index, or capture group
  std::string text;     // literal
};

// A transform step; the fixed vocabulary (R7) is these four.
struct Step {
  enum class Op : std::uint8_t { take_before, regex_rewrite, table_lookup, recipe };
  Op op = Op::take_before;
  std::string text;                 // take_before: separator | regex_rewrite: replacement
  std::vector<Part> arg;            // table_lookup/recipe default (a template head)
  bool has_default = false;         // table_lookup always; recipe only when a default was given (lenient)
  std::uint32_t n = 0;              // table_lookup column
  std::uint32_t ref = kNone;        // table_lookup: table; recipe: recipe set
  std::uint32_t out = kNone;        // recipe: output index in the called set
  std::uint32_t rx = kNone;         // regex_rewrite: index in Site::regexes
  std::shared_ptr<const rx::Format> fmt;  // regex_rewrite: the replacement, parsed
};

// A template: head parts concatenated, then transforms applied left to right.
struct Template {
  std::vector<Part> head;
  std::vector<Step> steps;
};

struct Term {
  enum class Src : std::uint8_t { component, text, output, expr };
  Src src = Src::text;
  std::uint32_t index = 0;        // component number (1-based) or output index
  Template expr;                  // Src::expr: the subject text
  std::vector<Matcher> tests;
};

// A predicate tree. `and_`: every kid; `or_`: any kid; `not_`: its one kid fails; `count`: component count is one of
// `counts`; `term`: the term holds. An empty and_ is true.
struct Cond {
  enum class Type : std::uint8_t { and_, or_, not_, count, term };
  Type type = Type::and_;
  std::vector<std::uint32_t> counts;
  Term term;
  std::vector<Cond> kids;
};

struct Assign {
  std::uint32_t out = kNone;
  Template value;
};

// `when` -> `set` rewrite, applied in order after a rule's take (and in the set's `post` list).
struct ThenStep {
  Cond when;
  std::vector<Assign> set;
};

struct Rule {
  std::string id;
  Cond when;
  bool fail = false;           // matching ends in Code::rule_failed (an explicit error rule)
  std::vector<Assign> take;
  std::vector<ThenStep> then;
};

struct RecipeSet {
  std::string name;
  std::vector<std::string> outputs;   // declared output names, index = position
  std::uint32_t max_components = 0;   // upper bound for $n where a rule declares no component count
  // `select` (ISS-142): the repetition of a repeating field that the row builder feeds to the set: the first repetition whose
  // component `select_component` (1..64; 0 = no select, the first repetition) equals the earliest of `select_prefer`.
  std::uint32_t select_component = 0;
  std::vector<std::string> select_prefer;
  std::vector<Rule> rules;
  std::vector<ThenStep> post;         // applied after the winning rule's own then
  std::vector<std::uint32_t> calls;   // recipe sets called by recipe() (load-time cycle check, frame depth)
  std::uint32_t call_depth = 0;       // longest recipe() chain below this set (0 = calls nothing)
  std::uint32_t output_index(std::string_view n) const {
    for (std::size_t i = 0; i < outputs.size(); ++i)
      if (outputs[i] == n) return static_cast<std::uint32_t>(i);
    return kNone;
  }
};

// Sorted by key; lookup is a binary search. Values are the arrays of strings from the compiled file.
struct Table {
  std::string name;
  std::vector<std::pair<std::string, std::vector<std::string>>> rows;
  const std::vector<std::string>* find(std::string_view key) const;
};

struct FieldRef {  // "OBR.21": a segment name of up to four characters and a field number
  std::uint32_t tag = 0;  // segment_tag packing (little-endian bytes)
  std::uint32_t field = 0;
};

// Per-vendor code table (the legacy _pid_codes shape: role -> code), selected per message by `match`.
struct Vendor {
  std::string id;
  FieldRef field;
  std::vector<Matcher> match;
  bool is_default = false;  // used when no vendor's match holds
  std::vector<std::pair<std::string, std::string>> codes;  // role -> code
  std::string_view code(std::string_view role) const {  // empty when the role has no code
    for (const auto& c : codes)
      if (c.first == role) return c.second;
    return {};
  }
};

struct DispatchRule {  // kind_for: first rule whose condition (and `requires`, when given) holds on its field wins
  std::string id;
  FieldRef field;
  Cond when;
  std::string kind;
  bool has_requires = false;  // `requires`: a second predicate on another field (the MSH-9 ORU guard of the IHE layer)
  FieldRef req_field;
  Cond req_when;
};

// `kinds` (docs/PROFILES.md, docs/HL7CORE_PY.md section 2): the output layout of a dispatched kind and its options, read by the
// bed-centric row builder (session.hpp). The fixed vocabulary is checked at load; table references must name a profile table.
// frugal: REQ-068
struct KindSpec {
  enum class Family : std::uint8_t { bed, adt, patient };
  enum class Rows : std::uint8_t { per_obx, per_sample_obx, per_message };
  std::string name;               // the dispatch kind name
  std::string record;             // adt_event, numeric_sample, alarm, waveform_segment, lab_result
  Family family = Family::bed;    // default from `record`: adt_event -> adt, lab_result -> patient, else bed
  Rows rows = Rows::per_obx;      // default from `record`: waveform_segment -> per_sample_obx, adt_event -> per_message
  bool map_header = false;        // `map` has `header`: a patient_to_bed observation from PID/PV1 at MSH-7
  bool map_obx_codes = false;     // `map` has `obx_codes`: one from the vendor OBX patient codes at OBR-7
  std::uint32_t channel_type_table = kNone;  // `channel_type.table` (channel name -> [type]); kNone: none
  std::string channel_type_default;          // `channel_type.default`, used when the table has no row
  std::string sample_value_type;             // waveform: OBX-2 of the sample OBX (empty: every OBX but the period one)
  std::string sample_period_contains;        // waveform: OBX-3 name substring of the period OBX (empty: none)
  std::string sample_period_unit = "ms";     // frugal: ISS-410  waveform: the unit of a period OBX whose OBX-6 is empty (a Site::period_units name)
};

// value_rules (D11, REQ-055): the engine that decodes `fields` (default OBX.5) of a message when every test holds; first rule wins.
// A test on a field of the same segment as the decoded field is evaluated on that segment (OBX.2, OBX.3), others on the first
// segment with that tag (MSH.9). `engine` is an EngineId value (engine.hpp), already checked to be instantiated.
struct ValueTest {
  FieldRef field;
  Cond when;
};

// A rule names a whole plan (`plan`, a name from the generated plan list, D11/R7) or, as before, one engine (`engine`: a
// single-stream plan of that engine). Exactly one of the two keys. `plan_id` is the built-in table's plan id (255 for an `engine`
// rule); for a plan rule `engine` is the engine of a single-entry plan, else 0 (none).
struct ValueRule {
  std::string id;
  std::uint8_t engine = 0;
  std::uint8_t plan_id = 255;
  std::vector<FieldRef> fields;
  std::vector<ValueTest> tests;
};

struct RepairRule {
  int snap_offset_minutes = 0;
};

struct TzSpec {
  std::string zone;                 // IANA name (empty when a fixed offset is given)
  bool fixed = false;
  int fixed_offset_minutes = 0;
  std::vector<RepairRule> repair;
  int ambiguous_walkback_minutes = 5;  // 0..60: TimeResolver's walk-back tolerance in a DST fold (ISS-119)
  // frugal: ISS-267  fold anchor keys; -1 = absent (TimeParser derives the default per zone from its fold table)
  int max_message_delay_minutes = -1;     // 0..60
  int fold_anchor_window_minutes = -1;    // 0..1440
  bool ambiguous_second = false;          // ambiguous_default: "second" (true) or "first" (false, default)
  int sender_stats_half_life_hours = 24;  // 1..8760: half-life of a sender's learned delay and gap (DES-049 rule 3)
};

// A pinned coding table (REQ-038): the pin loader load_pinned_coding() (tools/codegen/profile/coding_compile.hpp) opens `file` and
// checks version and hash. Pins are tool-time only (ISS-403): the run time stores them and never opens the file.
struct CodingRef {
  std::string id, version, sha256, file;
};

// `header` (DES-056): where a header recipe slot reads and which recipe outputs it takes. The slots are fixed; the defaults are the
// table that was compiled into the session. The site layer (extract_site.cpp, ISS-356) reads it; a slot's field must stay in its
// default segment (PV1 for pv1_3, PID for the others), else the Session constructor throws std::invalid_argument.
// frugal: DES-056
inline constexpr std::size_t kHeaderSlots = 4;      // pv1_3, pid_3, pid_5, pid_18
inline constexpr std::size_t kHeaderOutputs = 3;    // outputs a slot takes (empty name: none)
struct HeaderSlot {
  std::string_view name;                            // fixed slot name
  FieldRef field;
  std::string recipe;                               // recipe set name
  std::string outputs[kHeaderOutputs];              // output names of that set, in slot order
};

// The built-in table, equal to the one compiled into the session (kHdrSet/kHdrOut in session.cpp).
inline std::array<HeaderSlot, kHeaderSlots> default_header() {
  const auto tag = [](char a, char b, char c) {
    return static_cast<std::uint32_t>(static_cast<unsigned char>(a)) | static_cast<std::uint32_t>(static_cast<unsigned char>(b)) << 8 |
           static_cast<std::uint32_t>(static_cast<unsigned char>(c)) << 16;
  };
  return {{{"pv1_3", {tag('P', 'V', '1'), 3}, "pv1_3", {"hospital", "unit", "bed"}},
           {"pid_3", {tag('P', 'I', 'D'), 3}, "pid_3", {"mrn", "", ""}},
           {"pid_5", {tag('P', 'I', 'D'), 5}, "pid_5", {"last_name", "first_name", "middle_initial"}},
           {"pid_18", {tag('P', 'I', 'D'), 18}, "pid_18", {"visit", "", ""}}}};
}

// `rejects` (DES-056): the reject codes that apply. utf8 and parse are mandatory; multiple_msh and missing_pid may be omitted.
enum class Reject : std::uint8_t { utf8, parse, multiple_msh, missing_pid };
inline constexpr std::uint8_t kRejectsAll = 0x0F;
inline constexpr std::uint8_t kRejectsMandatory = 0x03;  // utf8 | parse

// Immutable once loaded: every method is const, so one Site is shared by all threads.
// frugal: ISS-410  A waveform period unit (OBX-6 text, ASCII-lowercased): the period in ms is v * mul / div (a time unit), or
// mul / v for v > 0 (a frequency unit); anything else is not a period.
struct PeriodUnit {
  double mul = 1;
  double div = 1;
  bool frequency = false;
};
// The UCUM defaults: the second with the prefixes milli and micro (m, u, and the micro sign), the legacy spellings msec and sec,
// the frequency unit Hz and its UCUM form /s. A profile adds or replaces entries (`options.period_units`).
std::map<std::string, PeriodUnit, std::less<>> default_period_units();

// frugal: ISS-410  Policy constant (not derived from hardware or from the HL7 spec): the default `options.error_text_max_bytes`.
// It bounds the memory of one message_error / message_unrouted row, so that a corrupt multi-megabyte input does not copy its whole
// text into every report; 1 MiB holds any HL7 message seen in practice (the typical one is a few KiB) and a site that needs more or
// less sets the option.
inline constexpr std::int64_t kDefaultErrorTextMaxBytes = std::int64_t{1} << 20;

// frugal: DES-020
// frugal: REQ-033
struct Site {
  int format = kProfileFormat;
  std::string name;
  std::vector<std::string> layers;  // informational: the layer names that were merged into this file
  bool has_tz = false;
  TzSpec tz;
  std::vector<Table> tables;
  std::vector<RecipeSet> recipes;
  std::vector<Vendor> vendors;
  std::vector<DispatchRule> dispatch;
  bool has_kinds = false;           // the `kinds` key was present (the bed-centric builder requires it)
  std::vector<KindSpec> kinds;      // in document order (canonical JSON: sorted by name)
  std::vector<ValueRule> value_rules;
  std::vector<CodingRef> coding;
  std::vector<std::shared_ptr<const rx::Prog>> regexes;  // compiled patterns, one per distinct (text, icase); frugal: ISS-392
  // `options` (optional block). error_text_max_bytes: message_error / message_unrouted `text` cap in bytes; a longer
  // message is cut (on a UTF-8 boundary) and flagged `truncated` (ISS-146, O-9). 0: no text.
  std::int64_t error_text_max_bytes = kDefaultErrorTextMaxBytes;  // frugal: ISS-146
  // options.default_version (ISS-410): the HL7 version ("2.5.1") whose tables an empty or unknown MSH-12 uses; empty: the latest
  // generated version. Checked at load against the generated version tables.
  std::string default_version;
  // options.memo_entries (ISS-410): entries per memo (recipe sets, OBX-3, dispatch); 0 (absent): derived_memo_entries (recipe.hpp).
  std::int64_t memo_entries = 0;
  // options.period_units (ISS-410): unit name (ASCII-lowercase) -> conversion of a waveform period OBX value to ms; the UCUM defaults
  // plus the profile's entries.
  std::map<std::string, PeriodUnit, std::less<>> period_units = default_period_units();
  unsigned default_version_index() const;   // the table index of default_version (the latest generated one when empty)
  std::array<HeaderSlot, kHeaderSlots> header = default_header();  // frugal: DES-056  `header` block
  std::uint8_t rejects = kRejectsAll;                              // frugal: DES-056  bit per Reject
  bool rejects_on(Reject r) const { return (rejects >> static_cast<unsigned>(r)) & 1u; }

  // Index of the named table / recipe set, or kNone.
  std::uint32_t table_index(std::string_view n) const;
  std::uint32_t recipe_index(std::string_view n) const;
  const Table* table(std::string_view n) const;
  const RecipeSet* recipe(std::string_view n) const;
  const KindSpec* kind(std::string_view n) const;  // the `kinds` entry of a dispatch kind name, or null
  std::uint32_t max_call_depth() const;  // frames a Resolver needs below the top-level call
};

struct LoadResult {
  std::shared_ptr<const Site> site;  // set on success
  SiteError error;                      // set on failure
  bool ok() const { return site != nullptr; }
};

// Parses and validates compiled profile JSON. Never throws.
// frugal: DES-020
// frugal: REQ-019
LoadResult load_site(std::string_view json);

// The site layer's profile check: ok, or missing_key at /kinds. Used by hl7c_site_load and Session.
// frugal: ISS-288
SiteError check_site(const Site& p);

// Is the pattern in the profile regex subset (docs/PROFILES.md: grammar, rejects, count limit)? The loader's own check: true
// exactly when the matcher compiles it.
bool regex_in_subset(std::string_view pattern);

}  // namespace hl7core
