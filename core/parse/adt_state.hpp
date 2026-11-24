// The ADT state of a site layer (REQ-079, REQ-080; plan .frugal/plans/adt-state-redesign.md, stage 1), kept across messages (one per
// Session: one ordered stream). Owned by ParsePlanExtractor::SiteLayer (extract_site.cpp); Session only forwards reset_adt_state.
// Internal header.
//   Entities (patient, visit, account): an identity (the 128-bit hash of the entity's first ID, hash128.hpp) and a 32-bit internal id:
//   the kind in bits 30-31, a slot below (slot-indexed vectors keys_, a free list per kind). Tables: names_ (name hash -> ID text, the
//   entity id, the next name of that entity), beds_ (compared bed text -> bed), bmemo_ (recipe input + separators -> bed), keys_
//   (entity slot -> its surviving name, its names, a patient's open placements), place_ (visit id -> placement), occ_ (bed id ->
//   visit id). Strings only in names_, beds_ and bmemo_. Interning a new name or bed is a memo: not rolled back.
//   The sweep (ISS-515, between messages) drops what an ID text re-derives: unpinned single entities, raw names, emptied keys.
// frugal: ISS-476
#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "hash128.hpp"
#include "hl7core/parse/site_types.hpp"

namespace hl7core::detail {

template <class V>
using KMap = std::unordered_map<K128, V, K128Hash>;

// frugal: ISS-501  an entity's internal id: the kind in bits 30-31, its slot below; a bed: a sequence number from 1
using AdtId = std::uint32_t;
constexpr AdtId kSeqMask = 0x3fffffffu;
inline AdtId id_xor(AdtId a, AdtId b) { return a ^ b; }
inline bool has_id(AdtId a) { return a != 0; }

// frugal: ISS-505  test hook: a state built while this is false never takes the no-change shortcut (the rows must be the same)
inline bool adt_shortcut_default = true;

// frugal: ISS-515  test hook: the sweep of a state built while this is set (off: never; doubled: when the name table has doubled since
// the last sweep, the default; always: before every message). The rows are the same in every mode.
enum class SweepMode : std::uint8_t { off, doubled, always };
inline SweepMode adt_sweep_default = SweepMode::doubled;

// frugal: ISS-504  the undo copy over a hash map: one record per touched key per message (its value at the start, or absent).
// revert() allocates nothing and cannot throw: an erased node is kept (spare_), room for every node revert takes out is reserved
// before the edit that needs it, and the bucket count always fits the size plus the records, so reinsertion never rehashes.
template <class V, class K = K128, class H = K128Hash>
class UndoTab {
  using Map = std::unordered_map<K, V, H>;

 public:
  const V* get(K k) const {
    const auto it = m_.find(k);
    return it == m_.end() ? nullptr : &it->second;
  }
  void put(K k, const V& v) {
    const auto it = m_.find(k);
    if (it != m_.end()) {
      log(k, &it->second);
      it->second = v;
      return;
    }
    log(k, nullptr);
    reserve_spare(0);
    fit(1);
    if (spare_.empty()) {
      m_.emplace(k, v);
      return;
    }
    auto nh = std::move(spare_.back());
    spare_.pop_back();
    nh.key() = k;
    nh.mapped() = v;
    m_.insert(std::move(nh));
  }
  void del(K k) {
    const auto it = m_.find(k);
    if (it == m_.end()) return;
    log(k, &it->second);
    reserve_spare(1);
    fit(0);
    spare_.push_back(m_.extract(it));
  }
  void commit() noexcept { n_ = 0, nohad_ = 0; }
  void revert() noexcept {
    for (std::size_t i = 0; i < n_; ++i)   // keys absent at the start: out (nodes kept)
      if (!rec_[i].had)
        if (const auto it = m_.find(rec_[i].k); it != m_.end()) spare_.push_back(m_.extract(it));
    for (std::size_t i = 0; i < n_; ++i) {
      const Rec& r = rec_[i];
      if (!r.had) continue;
      if (const auto it = m_.find(r.k); it != m_.end()) {
        it->second = r.old;
        continue;
      }
      auto nh = std::move(spare_.back());   // there is one: r.k's own node was kept when it was erased
      spare_.pop_back();
      nh.key() = r.k;
      nh.mapped() = r.old;
      m_.insert(std::move(nh));
    }
    commit();
  }
  void clear() { m_.clear(), spare_.clear(), rec_.clear(), commit(); }
  template <class F>
  void each(F&& f) const {
    for (const auto& [k, v] : m_) f(k, v);
  }
  std::size_t size() const { return m_.size(); }

 private:
  struct Rec {
    K k{};
    bool had = false;
    V old{};
  };
  Map m_;
  std::vector<Rec> rec_;   // [0, n_): the message's records; the rest kept
  std::size_t n_ = 0, nohad_ = 0;
  std::vector<typename Map::node_type> spare_;
  void log(K k, const V* cur) {
    for (std::size_t i = 0; i < n_; ++i)
      if (rec_[i].k == k) return;
    if (n_ == rec_.size()) rec_.emplace_back();
    Rec& r = rec_[n_];
    r.k = k, r.had = cur != nullptr;
    if (cur) r.old = *cur;
    ++n_;
    if (!cur) ++nohad_;
  }
  void fit(std::size_t extra) {
    const std::size_t n = m_.size() + extra + n_;
    if (static_cast<double>(n) > static_cast<double>(m_.bucket_count()) * m_.max_load_factor()) m_.reserve(n);
  }
  void reserve_spare(std::size_t extra) {
    const std::size_t need = spare_.size() + extra + nohad_;
    if (spare_.capacity() < need) spare_.reserve(need * 2);
  }
};

// frugal: ISS-504  the undo copy over a vector indexed by a slot (id & kSeqMask): a slot is present or not; one record per touched
// slot per message. A slot past the end is added (absent) before its record, so revert only assigns: no allocation, no throw.
template <class V>
class UndoVec {
 public:
  explicit UndoVec(std::uint32_t tag = 0) : tag_(tag) {}
  const V* get(std::uint32_t k) const {
    const std::uint32_t i = k & kSeqMask;
    return i < has_.size() && has_[i] ? &v_[i] : nullptr;
  }
  void put(std::uint32_t k, const V& v) {
    const std::uint32_t i = k & kSeqMask;
    if (i >= has_.size()) {   // has_ is the bound: a failed resize of either leaves it as it was
      if (v_.size() < i + 1) v_.resize(i + 1);
      has_.resize(i + 1, 0);
    }
    log(i);
    if (!has_[i]) ++live_;
    v_[i] = v, has_[i] = 1;
  }
  void del(std::uint32_t k) {
    const std::uint32_t i = k & kSeqMask;
    if (i >= has_.size() || !has_[i]) return;
    log(i);
    has_[i] = 0, --live_;
  }
  std::uint32_t push(const V& v) {   // a memo slot (a new id): not logged
    const std::size_t i = has_.size();
    if (v_.size() < i + 1) v_.resize(i + 1);
    v_[i] = v;
    has_.push_back(1);
    ++live_;
    return static_cast<std::uint32_t>(i);
  }
  // a freed slot taken again for a new id (memo, not logged) / a slot freed outside a message
  void raw_set(std::uint32_t k, const V& v) {
    const std::uint32_t i = k & kSeqMask;
    if (!has_[i]) ++live_;
    v_[i] = v, has_[i] = 1;
  }
  void raw_free(std::uint32_t k) {
    const std::uint32_t i = k & kSeqMask;
    if (has_[i]) --live_;
    v_[i] = V{}, has_[i] = 0;
  }
  void commit() noexcept { n_ = 0; }
  void revert() noexcept {
    for (std::size_t j = 0; j < n_; ++j) {
      const Rec& r = rec_[j];
      if (has_[r.i] && !r.had) --live_;
      if (!has_[r.i] && r.had) ++live_;
      v_[r.i] = r.old, has_[r.i] = r.had;
    }
    n_ = 0;
  }
  void clear() { v_.clear(), has_.clear(), rec_.clear(), n_ = 0, live_ = 0; }
  template <class F>
  void each(F&& f) const {
    for (std::uint32_t i = 0; i < has_.size(); ++i)
      if (has_[i]) f(tag_ | i, v_[i]);
  }
  std::size_t size() const { return live_; }
  std::size_t slots() const { return has_.size(); }   // live and free

 private:
  struct Rec {
    std::uint32_t i;
    std::uint8_t had;
    V old{};
  };
  std::vector<V> v_;
  std::vector<std::uint8_t> has_;
  std::vector<Rec> rec_;
  std::size_t n_ = 0, live_ = 0;
  std::uint32_t tag_;
  void log(std::uint32_t i) {
    for (std::size_t j = 0; j < n_; ++j)
      if (rec_[j].i == i) return;
    if (n_ == rec_.size()) rec_.emplace_back();
    rec_[n_] = {i, has_[i], v_[i]};
    ++n_;
  }
};

struct AdtStateTest;   // test access (session_test.cpp)

// frugal: REQ-079
// frugal: REQ-080
// frugal: ISS-476
// frugal: ISS-501
class AdtState {
 public:
  using Counts = SessionReport::V2b;
  struct Name;
  struct Link {
    AdtId key{};             // the entity id (none for a raw location text)
    Name* next = nullptr;    // the next name of the same entity
  };
  struct Name {
    std::string text;
    Link link;
  };
  struct Bed3 {
    std::string key, hospital, unit, id;   // key: the compared text (its hash finds the bed; compared on every lookup)
    AdtId bid{};                          // the bed id: a sequence number from 1
  };
  struct Key {                 // an entity (patient, visit, account)
    const Name* cur = nullptr;   // its surviving (HL7) name: the text rows carry
    Name* head = nullptr;        // its names (a list through Link::next)
    std::uint32_t n_open = 0;    // a patient: its open placements, and the xor of their visit ids (the one when n_open == 1)
    AdtId xo{};
    K128 ident;   // the identity: the hash of the entity's first ID (none for a placeholder visit)
  };
  struct Entry {   // a placement: one visit, one bed
    AdtId patient{}, account{}, bed{};
    const Bed3* bed3 = nullptr;
    const Name* raw = nullptr;   // the location text as sent
    std::optional<std::int64_t> time;
    std::uint8_t source = 0;
    bool placeholder = false;
  };
  // frugal: ISS-508  end_inferred: an end no message states (displacement, a visit seen under another patient, a merge conflict)
  enum class Change : std::uint8_t { start = 0, move = 1, end = 2, merge = 3, end_inferred = 4 };
  struct BedOut {
    std::string_view hospital, unit, id;
    const std::string* raw = nullptr;
  };
  // One visit_to_bed row to store (views valid until the next call). own_bed: its bed columns come from `bed` (the state), not the
  // message; no_pid: no PID / PV1 text of the message (a displaced occupant). visit_id: the placement's surviving visit ID.
  // start_time (ISS-508): a closing row's placement time (the row that opened or last moved the stay). prior_visit_id (ISS-510): a
  // merge row that renames a visit: the visit ID the stay's earlier rows carried (empty: a placeholder visit).
  struct Row {
    Change change = Change::start;
    std::string_view patient, prior_patient, prior_bed_raw, visit_id, prior_visit_id;
    bool has_prior_patient = false, has_prior_bed = false, own_bed = false, no_pid = false;
    std::optional<std::int64_t> start_time;
    BedOut bed;
  };
  // A location: PV1-3 as sent (raw), the recipe's hospital / unit / bed, and the recipe's input text with the message's separators
  // (field, component, repetition, escape, subcomponent): the bed cache's key (F1, owner 2026-11-23)
  struct BedView {
    std::string_view raw, hospital, unit, id, input;
    std::array<char, 5> seps{'|', '^', '~', '\\', '&'};
    bool none() const { return raw.empty() && hospital.empty() && unit.empty() && id.empty(); }   // no bed: unknown is not a change
  };
  struct Obs {
    std::string_view patient;          // as sent
    BedView bed;
    std::string_view account, visit;   // as sent (PID-18 recipe, PV1-19.1); the visit ID: visit_id() (options.visit_id_sources)
    std::optional<std::int64_t> time;
    std::uint8_t source = 0;
  };

  std::span<const Row> observe(const Obs& o, Counts& c, bool displace = true);
  std::span<const Row> end(const Obs& o, Counts& c);
  void reindex(std::string_view patient);

  // frugal: ISS-503  merges (REQ-080): prior -> survivor
  std::span<const Row> merge_patient(std::string_view prior, std::string_view survivor, Counts& c);
  std::span<const Row> merge_account(std::string_view prior, std::string_view survivor);
  std::span<const Row> merge_visit(std::string_view prior, std::string_view survivor, Counts& c);
  std::span<const Row> move_account(std::string_view prior_patient, std::string_view account, std::string_view survivor,
                                    std::string_view new_account, Counts& c);

  // frugal: ISS-502  the site's options.visit_id_sources (0 PV1-19, 1 PID-18; empty: the default order)
  void set_visit_id_sources(const std::vector<std::uint8_t>& s) {
    if (s.empty()) return;
    nvsrc_ = std::min<std::size_t>(s.size(), vsrc_.size());
    for (std::size_t i = 0; i < nvsrc_; ++i) vsrc_[i] = s[i];
  }

  // the surviving identifier of a patient id (the id itself when unknown)
  std::string_view patient(std::string_view id) const;

  // frugal: ISS-502  the visit ID rule: the first source of the site's `options.visit_id_sources` the message sends (owner
  // 2026-11-23; default PV1-19, then PID-18, the account). frugal: ISS-507  the one selection every record's visit_id uses
  std::string_view visit_id(std::string_view pv119, std::string_view pid18) const {
    for (std::size_t i = 0; i < nvsrc_; ++i)
      if (const std::string_view t = vsrc_[i] == 0 ? pv119 : pid18; !t.empty()) return t;
    return {};
  }

  // frugal: ISS-465  mark() at a message's start; commit() as the last step of a message that succeeds; roll_back() when it throws
  // frugal: ISS-504
  void mark();
  void commit();
  void roll_back() noexcept;
  void clear();   // reset_adt_state
  std::size_t patients() const { return place_.size(); }   // open placements
  std::size_t aliases() const { return st_.aliases; }
  std::size_t bed_cache_size() const { return bmemo_.size(); }

 private:
  friend struct AdtStateTest;
  struct Stats {   // test access (AdtStateTest)
    std::uint64_t placeholders = 0, rekeys = 0, merges = 0, visit_merges = 0, repatient = 0, aliases = 0, shortcut = 0;
    std::uint64_t account_merges = 0, account_moves = 0;
    std::uint64_t sweeps = 0, swept = 0, sweep_ns_max = 0;   // frugal: ISS-515  sweeps, entries dropped, the longest sweep
  };
  struct BedMemo {
    std::string input;
    std::array<char, 5> seps;
    const Bed3* b3;
  };
  KMap<Name> names_;      // name hash -> name (patient, visit, account, raw location kinds)
  KMap<Bed3> beds_;       // compared bed text hash -> bed (memo)
  KMap<BedMemo> bmemo_;   // recipe input + separators hash -> bed (memo, F1)
  std::array<UndoVec<Key>, 4> keys_{UndoVec<Key>(0), UndoVec<Key>(1u << 30), UndoVec<Key>(2u << 30), UndoVec<Key>(3u << 30)};
  UndoTab<Entry, AdtId, std::hash<AdtId>> place_;   // visit id -> placement (open placements only; X9)
  std::array<std::vector<std::uint32_t>, 4> free_;  // freed slots per kind, reused by the next new id
  UndoVec<AdtId> occ_;               // bed id -> visit id
  std::vector<AdtId> ph_;            // patient slot -> its placeholder visit id (memo)
  std::uint32_t nbeds_ = 0;
  bool shortcut_ = adt_shortcut_default;
  struct LinkRec {   // the first old link of a name a merge edits
    Name* n;
    Link l;
  };
  std::vector<LinkRec> lrec_;
  std::size_t nl_ = 0;
  Stats st_, st_mark_;
  std::uint64_t collisions_ = 0;
  std::vector<Row> rows_;
  std::size_t nrows_ = 0;
  std::vector<AdtId> scratch_;
  std::string bkey_;
  // frugal: ISS-515  the sweep: its mode (test hook), the name count that starts the next one, its marks (visit and account slots an
  // open placement holds; the raw names placements point to)
  SweepMode sweep_ = adt_sweep_default;
  std::size_t sweep_at_ = sweep_start();
  std::array<std::vector<std::uint8_t>, 4> pin_;
  std::vector<const Name*> rawpin_;
  std::size_t sweep_start() const {
    return sweep_ == SweepMode::off ? SIZE_MAX : sweep_ == SweepMode::always ? 0 : 1;
  }
  void sweep();
  void sweep_pass();
  void free_slot(AdtId k);

  const Key* kget(AdtId k) const { return keys_[k >> 30].get(k); }
  void kput(AdtId k, const Key& v) { keys_[k >> 30].put(k, v); }
  std::uint32_t new_slot(KeyKind kind, const Key& k);
  Row& next();
  std::span<const Row> rows() const { return {rows_.data(), nrows_}; }
  const Name* find_name(KeyKind kind, std::string_view t, K128* slot = nullptr) const;
  Name& intern(KeyKind kind, std::string_view t);
  Link link(const Name& n) const { return n.link; }
  void set_link(Name& n, const Link& l);
  AdtId key_of_name(const Name& n) const { return n.link.key; }
  const Key& key(AdtId k) const { return *kget(k); }
  std::string_view cur_text(AdtId k) const;
  std::string_view visit_text(AdtId vk, const Entry& e) const { return e.placeholder ? std::string_view() : cur_text(vk); }
  AdtId placeholder_of(AdtId pk);
  const Bed3* bed_lookup(const BedView& v);
  std::string_view vid(AdtId vk, const Entry& e) const { return visit_text(vk, e); }   // emitted visit_id: the visit's surviving id
  std::string_view visit_id(const Obs& o) const { return visit_id(o.visit, o.account); }
  std::array<std::uint8_t, 2> vsrc_{0, 1};
  std::size_t nvsrc_ = 2;
  AdtId repoint(AdtId vk, Entry e, AdtId to);
  Row& merge_row(AdtId vk, const Entry& e, std::string_view patient, std::string_view prior);
  void rename_row(AdtId vk, const Entry& e, std::string_view prior_visit);
  void merge_account_rows(std::string_view prior, std::string_view survivor);
  AdtId visit_less(AdtId pk, AdtId bk);
  void open(AdtId pk, AdtId vk);
  void close(AdtId vk, const Entry& e);
  void unindex(AdtId bk, AdtId vk);
  void displace(AdtId bk, AdtId vk, Counts& c);
  void end_row(AdtId vk, const Entry& e, Change ch, bool no_pid);
  void remap(AdtId from, AdtId to, const Name* survivor);
  void set_cur(AdtId k, const Name* n);
  void visits_of(AdtId pk);
};

}  // namespace hl7core::detail

namespace hl7core {
class ParsePlanExtractor;
class Session;
}  // namespace hl7core

namespace hl7core::detail {
// frugal: ISS-514  test access ([adt_replay]): the ADT state of a site extractor (extract_site.cpp) and of a Session (session.cpp)
const AdtState& adt_state_of(const ParsePlanExtractor& x);
const AdtState& adt_state_of(const Session& s);
}  // namespace hl7core::detail
