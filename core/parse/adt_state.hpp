// The ADT state of a site layer (REQ-079, REQ-080; plan .frugal/plans/adt-state-redesign.md, stage 1), kept across messages (one per
// Session: one ordered stream). Owned by ParsePlanExtractor::SiteLayer (extract_site.cpp); Session only forwards reset_adt_state.
// Internal header.
//   Entities (patient, visit, account): an identity (the 128-bit hash of the entity's first ID, hash128.hpp) and a 32-bit internal id:
//   the kind in bits 30-31, a slot below (slot-indexed vectors keys_, a free list per kind). Tables: names_ (name hash -> ID text, the
//   entity id, the next name of that entity), beds_ (compared bed text -> bed), bmemo_ (recipe input + separators -> bed), keys_
//   (entity slot -> its surviving name, its names, a patient's open placements), place_ (visit id -> placement), occ_ (bed id ->
//   visit id). Strings only in names_, beds_ and bmemo_. Interning a new name or bed is a memo: not rolled back.
//   The sweep (ISS-515, between messages) drops what an ID text re-derives: unpinned single entities, raw names, emptied keys.
//   Merge-group eviction (ISS-552, with a store and a cap; adt_closed.cpp) drops the LRU groups the store holds (reloaded on a miss).
//   Single assigning authority (owner 2026-11-28): the identity hashes the ID text only, never CX.4/CX.6; one ID space per
//   deployment (docs/HL7CORE_PY.md, visit_to_bed join key).
// frugal: ISS-476
#pragma once

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "hash128.hpp"
#include "hl7core/parse/adt_snapshot.hpp"
#include "hl7core/parse/site_types.hpp"

namespace hl7core {
class TimeResolver;   // frugal: ISS-551  SiteStore::save exports the fold stream with the ADT state
}

namespace hl7core::detail {

template <class V>
using KMap = std::unordered_map<K128, V, K128Hash>;

// frugal: ISS-501  an entity's internal id: the kind in bits 30-31, its slot below; a bed: a sequence number from 1
using AdtId = std::uint32_t;
constexpr AdtId kSeqMask = 0x3fffffffu;
inline AdtId id_xor(AdtId a, AdtId b) { return a ^ b; }
inline bool has_id(AdtId a) { return a != 0; }
// frugal: REQ-084  a slot-indexed vector's new length for slot need - 1: doubled when it grows (one resize per doubling, not per new
// slot)
inline std::size_t grown(std::size_t have, std::size_t need) { return need <= have ? have : std::max(need, 2 * have); }

// frugal: REQ-084  a pool of equal-size nodes (the name table's): a freed node goes on a free list and the next new node takes it
// (no malloc per new name; the sweep's freed nodes are reused). Chunks grow by doubling; release() frees them all (no node live).
class NodePool {
 public:
  NodePool() = default;
  NodePool(const NodePool&) = delete;
  NodePool& operator=(const NodePool&) = delete;
  ~NodePool() { release(); }
  void* get(std::size_t size) {   // size: the node's, the same on every call (else operator new)
    if (free_ && size == size_) [[likely]] {
      Free* f = free_;
      free_ = f->next;
      return f;
    }
    return more(size);
  }
  void put(void* p, std::size_t size) noexcept {
    if (size != size_) return ::operator delete(p);
    Free* f = static_cast<Free*>(p);
    f->next = free_;
    free_ = f;
  }
  void release() noexcept;

 private:
  struct Free {
    Free* next;
  };
  Free* free_ = nullptr;
  std::size_t size_ = 0, nchunk_ = 0;
  std::vector<void*> chunks_;
  [[gnu::noinline]] void* more(std::size_t size);
};

// frugal: REQ-084  an allocator over a NodePool for a node-based container: single nodes from the pool; a pointer array (a hash
// table's buckets) and any other count from operator new
template <class T>
struct PoolAlloc {
  using value_type = T;
  NodePool* pool;
  explicit PoolAlloc(NodePool* p) noexcept : pool(p) {}
  template <class U>
  PoolAlloc(const PoolAlloc<U>& o) noexcept : pool(o.pool) {}
  T* allocate(std::size_t n) {
    static_assert(alignof(T) <= __STDCPP_DEFAULT_NEW_ALIGNMENT__);
    if constexpr (!std::is_pointer_v<T> && sizeof(T) >= sizeof(void*))
      if (n == 1) return static_cast<T*>(pool->get(sizeof(T)));
    return std::allocator<T>().allocate(n);
  }
  void deallocate(T* p, std::size_t n) noexcept {
    if constexpr (!std::is_pointer_v<T> && sizeof(T) >= sizeof(void*))
      if (n == 1) return pool->put(p, sizeof(T));
    std::allocator<T>().deallocate(p, n);
  }
  template <class U>
  bool operator==(const PoolAlloc<U>& o) const noexcept { return pool == o.pool; }
};

// frugal: ISS-505  test hook: a state built while this is false never takes the no-change shortcut (the rows must be the same)
inline bool adt_shortcut_default = true;

// frugal: ISS-515  test hook: the sweep of a state built while this is set (off: never; doubled: when the name table has grown
// AdtState::kSweepGrowth times since the last sweep (ISS-564: 4; the name is kept), the default; always: before every message). The
// rows are the same in every mode.
enum class SweepMode : std::uint8_t { off, doubled, always };
inline SweepMode adt_sweep_default = SweepMode::doubled;

// frugal: ISS-522  a message's stamp (epoch): a key whose stamp is the current one has its record already (no scan of the records);
// the stamp moves on when a message's records are dropped. 0 is never current; on wrap every stamp is reset.
// One epoch per AdtState, moved on once per commit / roll_back and handed to every table (no per-table test).
struct Epoch {
  std::uint32_t cur = 1;
  bool next() noexcept {   // true: wrapped (the caller resets every stamp)
    if (++cur != 0) [[likely]] return false;
    cur = 1;
    return true;
  }
};

// frugal: ISS-504  the undo copy over a hash map: one record per touched key per message (its value at the start, or absent).
// revert() allocates nothing and cannot throw: an erased node is kept (spare_), room for every node revert takes out is reserved
// before the edit that needs it, and the bucket count always fits the size plus the records, so reinsertion never rehashes.
// The key is an entity id: its slot (k & kSeqMask) indexes the stamps (ISS-522).
template <class V, class K = AdtId, class H = std::hash<AdtId>>
class UndoTab {
  using Map = std::unordered_map<K, V, H>;

 public:
  explicit UndoTab(const std::uint32_t* ep) : ep_(ep) {}   // ep: the owner's message epoch (ISS-522)

 public:
  [[gnu::always_inline]] const V* get(K k) const {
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
  // frugal: ISS-522  the owner moves its epoch on with every commit / revert: every stamp is then old
  void commit() noexcept { n_ = 0, nohad_ = 0; }
  void reset_stamps() noexcept { std::fill(stamp_.begin(), stamp_.end(), 0u); }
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
  void clear() { m_.clear(), spare_.clear(), rec_.clear(), stamp_.clear(), n_ = 0, nohad_ = 0, fit_at_ = 0; }
  template <class F>
  void each(F&& f) const {
    for (const auto& [k, v] : m_) f(k, v);
  }
  std::size_t size() const { return m_.size(); }
  std::size_t records() const { return n_; }   // test access: the message's records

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
  std::vector<std::uint32_t> stamp_;   // frugal: ISS-522  by key slot: the epoch of its record
  const std::uint32_t* ep_;            // the owner's current epoch (0 is never current)
  void log(K k, const V* cur) {
    const std::uint32_t s = static_cast<std::uint32_t>(k) & kSeqMask;
    if (s < stamp_.size() && stamp_[s] == *ep_) return;
    if (s >= stamp_.size()) stamp_.resize(grown(stamp_.size(), s + 1), 0u);
    if (n_ == rec_.size()) rec_.emplace_back();
    Rec& r = rec_[n_];
    r.k = k, r.had = cur != nullptr;
    if (cur) r.old = *cur;
    ++n_;
    if (!cur) ++nohad_;
    stamp_[s] = *ep_;
  }
  // frugal: ISS-564  fit_at_: the most entries the buckets hold without a rehash (bucket count x load factor), cached: the bucket count
  // changes only by the reserve here (fit keeps insert from rehashing), so an edit compares two integers
  std::size_t fit_at_ = 0;
  void fit(std::size_t extra) {
    const std::size_t n = m_.size() + extra + n_;
    if (n <= fit_at_) [[likely]] return;
    if (static_cast<double>(n) > static_cast<double>(m_.bucket_count()) * m_.max_load_factor()) m_.reserve(n);
    fit_at_ = static_cast<std::size_t>(static_cast<double>(m_.bucket_count()) * m_.max_load_factor());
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
  // ep: the owner's message epoch (ISS-522)
  explicit UndoVec(const std::uint32_t* ep, std::uint32_t tag = 0) : ep_(ep), tag_(tag) {}
  const V* get(std::uint32_t k) const {
    const std::uint32_t i = k & kSeqMask;
    return i < has_.size() && has_[i] ? &v_[i] : nullptr;
  }
  void put(std::uint32_t k, const V& v) {
    const std::uint32_t i = k & kSeqMask;
    if (i >= has_.size()) {   // has_ is the bound: a failed resize of any leaves it as it was
      if (v_.size() < i + 1) v_.resize(grown(v_.size(), i + 1));
      if (stamp_.size() < i + 1) stamp_.resize(grown(stamp_.size(), i + 1), 0u);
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
    if (v_.size() < i + 1) v_.resize(grown(v_.size(), i + 1));
    if (stamp_.size() < i + 1) stamp_.resize(grown(stamp_.size(), i + 1), 0u);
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
  // frugal: ISS-522  the owner moves its epoch on with every commit / revert: every stamp is then old
  void commit() noexcept { n_ = 0; }
  void reset_stamps() noexcept { std::fill(stamp_.begin(), stamp_.end(), 0u); }
  void revert() noexcept {
    for (std::size_t j = 0; j < n_; ++j) {
      const Rec& r = rec_[j];
      if (has_[r.i] && !r.had) --live_;
      if (!has_[r.i] && r.had) ++live_;
      v_[r.i] = r.old, has_[r.i] = r.had;
    }
    commit();
  }
  void clear() { v_.clear(), has_.clear(), rec_.clear(), stamp_.clear(), n_ = 0, live_ = 0; }
  std::size_t records() const { return n_; }   // test access: the message's records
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
  std::vector<std::uint32_t> stamp_;   // frugal: ISS-522  by slot: the epoch of its record (as long as has_)
  const std::uint32_t* ep_;            // the owner's current epoch (0 is never current)
  std::size_t n_ = 0, live_ = 0;
  std::uint32_t tag_;
  void log(std::uint32_t i) {
    if (stamp_[i] == *ep_) return;
    if (n_ == rec_.size()) rec_.emplace_back();
    rec_[n_] = {i, has_[i], v_[i]};
    ++n_;
    stamp_[i] = *ep_;
  }
};

struct AdtStateTest;   // test access (session_test.cpp)

// frugal: REQ-079
// frugal: REQ-080
// frugal: ISS-476
// frugal: ISS-501
class AdtState {
 public:
  AdtState() = default;
  AdtState(const AdtState&) = delete;   // its tables point to its epoch
  AdtState& operator=(const AdtState&) = delete;
  using Counts = SessionReport::V2b;
  struct Name;
  struct Link {
    AdtId key{};             // the entity id (none for a raw location text)
    Name* next = nullptr;    // the next name of the same entity
  };
  struct Name {
    std::string text;
    Link link;
    std::uint32_t ep = 0;   // frugal: ISS-522  the epoch of its link record (set_link)
    mutable std::uint32_t pin = 0;   // frugal: REQ-084  a raw location name: the last sweep that found a placement on it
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
    std::uint32_t names = 0;   // frugal: ISS-522  its name count (a merge moves the smaller list where no placement holds the slot)
  };
  struct Entry {   // a placement: one visit, one bed
    AdtId patient{}, account{}, bed{};
    std::uint32_t msg = 0;   // frugal: ISS-521  the ordinal of the message that set `time` (its own time never confirms it)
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
    bool reopen = false;   // frugal: REQ-084  an A13 (cancel discharge): a new placement may reopen the visit's closed stay
  };

  std::span<const Row> observe(const Obs& o, Counts& c, bool displace = true);
  std::span<const Row> end(const Obs& o, Counts& c);
  void reindex(std::string_view patient);
  // frugal: ISS-529  after an A17's pairs (observed without displacement) and their reindex: a placement still in a bed the swap
  // took, whose patient is not one of `swapped`, ends (change 4, displaced)
  std::span<const Row> swap_end(std::span<const std::string> swapped, Counts& c);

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
  std::size_t placements() const { return place_.size(); }   // frugal: ISS-531  open placements (gauge adt_state.placements)
  // frugal: ISS-531  alias names: names that are not their entity's surviving name (one per merge of two entities; groups are never
  // swept; frugal: ISS-552  an evicted group's leave, a reloaded group's come back)
  std::size_t aliases() const { return st_.aliases; }
  std::size_t beds() const { return beds_.size(); }   // frugal: ISS-524  beds known (the sweep drops the unplaced ones)
  std::size_t bed_cache_size() const { return bmemo_.size(); }

  // frugal: REQ-084
  // frugal: DES-059  the state as plain data (hl7core/parse/adt_snapshot.hpp; position left empty: the extractor fills it) and back.
  // import_snapshot: clear(), then the groups, placements and stale-rule times; std::invalid_argument for another format_version,
  // hash_rule or visit_id_sources, or an inconsistent snapshot; AdtChainLimit as interning does. A failed import leaves the state
  // cleared. Between messages only.
  void export_snapshot(AdtSnapshot& s) const;
  void import_snapshot(const AdtSnapshot& s);
  // frugal: REQ-084  the message's time (MSH-7), set once per parsed message before any state call (mark() resets it): the end
  // time of the stays it closes
  void msg_time(std::optional<std::int64_t> t) { etime_ = t; }
  std::optional<std::int64_t> msg_time() const { return etime_; }
  // frugal: REQ-084  the closed window (owner 2026-11-29: a session option, default kAdtClosedWindowNs of message time): an A13
  // reopens a stay of the store whose end time is at least closed_lo() (the newest message time the stale rule has seen minus the
  // window; INT64_MIN with no message time yet), and a checkpoint drops the feed's closed stays below it. std::invalid_argument for
  // a negative window.
  void set_closed_window(std::int64_t ns);
  std::int64_t closed_window() const { return window_ns_; }
  std::int64_t closed_lo() const { return window_lo(); }

  // frugal: REQ-084
  // frugal: DES-059  the store hooks (plan design 2; the extractor owns the store calls after commit). nullptr: none (the parse path
  // then tests one pointer, only where a name lookup misses). A reader: a patient, visit or account text not in the name tables is
  // looked up with find_group once before it counts as new; a hit installs the group (install_group) and the lookup is retried; a
  // miss goes in the negative memo (cleared by the sweep, a hit, clear() and set_store; frugal: ISS-552  an evicted group's names
  // leave it; with a group cap a writer looks up on a miss too). A writer: the entities a merge touches are
  // noted (mbuf_, logged like nothing else: mark() and roll_back() drop them), drain_merges() gives their groups after commit().
  // Every role (owner 2026-11-29): a stay that closes is noted as a row, an A13 whose visit has no open placement asks the store
  // for its closed stay (find_closed, `feed`: the attachment's, kept alive by the caller) and notes a tombstone when it reopens it;
  // drain_closed() gives the notes in order after commit() (mark() and roll_back() drop them).
  void set_store(AdtStore* s, bool writer, std::string_view feed = {}) {
    writer_ = s != nullptr && writer;
    cstore_ = s;
    cfeed_ = s ? feed : std::string_view();
    miss_.clear(), mbuf_.clear();
    ncb_ = 0;
    store_hooks();
  }
  // frugal: ISS-552
  // frugal: REQ-080  the cap on merge groups held in memory (SessionOptions::adt_max_groups; 0: no limit). With a store attached
  // (either role) and a cap, the LRU groups the store holds are evicted between messages (evict()): their names leave the name tables
  // and a later message naming any of them reloads the whole group (find_group; then every role looks a text it does not know up).
  // With no store nothing is evicted. std::invalid_argument for a negative cap. Between messages.
  void set_group_cap(std::int64_t n);
  std::size_t group_cap() const { return cap_; }
  std::uint64_t evictions() const { return st_.evictions; }   // frugal: ISS-552  gauge adt_state.evictions: groups evicted
  std::uint64_t reloads() const { return st_.reloads; }       // frugal: ISS-552  gauge adt_state.reloads: groups found on a miss
  // frugal: REQ-084  the committed message's closed-stay rows, in order, as f(AdtClosedStay&): a stay that closed, or a tombstone
  // for one an A13 reopened (seq left 0: the caller sets the message's commit sequence); then none
  template <class F>
  void drain_closed(F&& f) {
    const std::size_t n = ncb_;
    ncb_ = 0;
    for (std::size_t i = 0; i < n; ++i) f(cbuf_[i]);
  }
  std::size_t closed_pending() const { return ncb_; }   // test access: the notes not yet drained
  // frugal: REQ-084  the groups the committed message's merges left (each entity once; an entity with one name left out), then none
  template <class F>
  void drain_merges(F&& f) {
    if (mbuf_.empty()) return;
    std::sort(mbuf_.begin(), mbuf_.end());
    mbuf_.erase(std::unique(mbuf_.begin(), mbuf_.end()), mbuf_.end());
    for (const AdtId k : mbuf_) {
      const Key* K = kget(k);
      if (!K || !K->cur || !K->head || !K->head->link.next) continue;
      galias_.clear();
      for (const Name* n = K->head; n; n = n->link.next)
        if (n != K->cur) galias_.push_back(n->text);
      f(static_cast<AdtSnapshot::Kind>(k >> 30), std::string_view(K->cur->text), static_cast<const std::vector<std::string>&>(galias_));
      if (lru_) set_stored(k, true);   // frugal: ISS-552  the store holds this group as it is: it may be evicted
    }
    mbuf_.clear();
  }
  bool merges_pending() const { return !mbuf_.empty(); }
  std::size_t store_misses() const { return miss_.size(); }   // test access: the negative memo's size
  // frugal: REQ-084  the surviving identifier of a patient id as patient(), but a reader looks a text it does not know up first
  std::string_view patient_live(std::string_view id) {
    const Name* n = find_live(KeyKind::patient, id);
    return n ? cur_text(key_of_name(*n)) : id;
  }

 private:
  friend struct AdtStateTest;
  struct Stats {   // test access (AdtStateTest)
    std::uint64_t placeholders = 0, rekeys = 0, merges = 0, visit_merges = 0, repatient = 0, aliases = 0, shortcut = 0;
    std::uint64_t account_merges = 0, account_moves = 0;
    std::uint64_t sweeps = 0, swept = 0, sweep_ns_max = 0;   // frugal: ISS-515  sweeps, entries dropped, the longest sweep
    std::uint64_t relinks = 0, beds_swept = 0;   // frugal: ISS-522  names a merge relinked; frugal: ISS-524  beds the sweep dropped
    std::uint64_t evictions = 0, reloads = 0;    // frugal: ISS-552  groups evicted; groups the store gave on a miss (installed)
  };
  struct BedMemo {
    std::string input;
    std::array<char, 5> seps;
    const Bed3* b3;
  };
  // frugal: REQ-084  the name table's nodes come from npool_ (declared first: it outlives the table)
  using NameMap = std::unordered_map<K128, Name, K128Hash, std::equal_to<K128>, PoolAlloc<std::pair<const K128, Name>>>;
  NodePool npool_;
  NameMap names_{NameMap::allocator_type(&npool_)};   // name hash -> name (patient, visit, account, raw location kinds)
  KMap<Bed3> beds_;       // compared bed text hash -> bed (memo)
  KMap<BedMemo> bmemo_;   // recipe input + separators hash -> bed (memo, F1)
  Epoch lep_;   // frugal: ISS-522  the message epoch: Name::ep and the tables' stamps (the tables point to it: no copy)
  std::array<UndoVec<Key>, 4> keys_{UndoVec<Key>(&lep_.cur, 0), UndoVec<Key>(&lep_.cur, 1u << 30), UndoVec<Key>(&lep_.cur, 2u << 30),
                                    UndoVec<Key>(&lep_.cur, 3u << 30)};
  UndoTab<Entry, AdtId, std::hash<AdtId>> place_{&lep_.cur};   // visit id -> placement (open placements only; X9)
  std::array<std::vector<std::uint32_t>, 4> free_;  // freed slots per kind, reused by the next new id
  UndoVec<AdtId> occ_{&lep_.cur};    // bed id -> visit id
  std::optional<std::int64_t> etime_;   // frugal: REQ-084  msg_time()
  std::vector<AdtId> ph_;            // patient slot -> its placeholder visit id (memo)
  std::uint32_t nbeds_ = 0;
  std::vector<AdtId> bfree_;         // frugal: ISS-524  bed ids the sweep freed, reused by the next new bed
  bool shortcut_ = adt_shortcut_default;
  struct LinkRec {   // the first old link of a name a merge edits
    Name* n;
    Link l;
  };
  std::vector<LinkRec> lrec_;
  std::size_t nl_ = 0;
  std::uint32_t next_epoch() noexcept {
    if (lep_.next()) [[unlikely]] reset_stamps();
    return lep_.cur;
  }
  [[gnu::cold, gnu::noinline]] void reset_stamps() noexcept;
  [[gnu::noinline]] void hold(AdtId bk, AdtId vk);
  // frugal: ISS-511  a late message of the same source: older than the placement.
  // frugal: ISS-521  ... whose start time is confirmed: another message of that source (not the placement's own, not rolled back)
  // has reached it. Per source the two newest message times of two different messages (a message counts its newest observation
  // time): the newest other than the placement's own message is one of them. No constant, no host clock.
  bool older(const Obs& o, const Entry& e) const {
    return e.source == o.source && o.time && e.time && *o.time < *e.time && confirmed(e);
  }
  static constexpr std::size_t kSources = 3;   // V2bSource: adt, pid, obx
  // The ordinal is 32 bits (Entry stays 56 bytes) and skips 0 on wrap: a placement 2^32 messages old whose ordinal equals the
  // newest message's only falls back to the second newest (never a false confirmation of its own time beyond that).
  struct SrcTop {
    std::int64_t t1 = 0, t2 = 0;   // the newest message time, the newest of another message
    std::uint32_t m1 = 0, m2 = 0;  // their message ordinals (0: none)
  };
  // The message's own observations join at once (a message counts its newest one); its first change of a source's pair saves it,
  // roll_back restores it (a rolled-back message confirms nothing).
  std::array<SrcTop, kSources> top_{}, top_save_{};
  std::array<std::uint32_t, kSources> top_ep_{};       // the message whose pair top_save_ holds (0: none)
  std::uint32_t msg_ = 1;                              // the current message's ordinal (mark() moves it on; 0 is none)
  [[gnu::noinline]] bool confirmed(const Entry& e) const;   // out of line: only a late observation reaches it
  [[gnu::noinline]] void note(const Obs& o) noexcept;      // out of line: keeps observe's register use as before
  // frugal: ISS-529  an A17 pair's bed whose occupant was not displaced: (bed, the occupant's visit), checked by swap_end
  std::vector<std::pair<AdtId, AdtId>> held_;
  // frugal: ISS-523  probes past a name's (or bed's) hash slot: an honest chain has length 1 (a 128-bit collision); the bound grows
  // with log2 of the table, so a crafted chain costs O(log n) per lookup. Past it the message fails (AdtChainLimit, rolled back).
  static std::size_t probe_bound(std::size_t n) { return 1 + static_cast<std::size_t>(std::bit_width(n)); }
  [[noreturn]] static void chain_limit();
  Stats st_, st_mark_;
  std::uint64_t collisions_ = 0;
  std::vector<Row> rows_;
  std::size_t nrows_ = 0;
  std::vector<AdtId> scratch_;
  std::string bkey_;
  // frugal: ISS-515  the sweep: its mode (test hook), the name count that starts the next one, its marks (visit and account slots an
  // open placement holds; the raw names placements point to)
  SweepMode sweep_ = adt_sweep_default;
  // frugal: ISS-564  the name table's growth that starts the next sweep (x the count the last sweep left): 4, so a stream of new
  // patients sweeps half as often as at 2 (the names a sweep walks per new name drop from ~4 to ~2.7); the table peaks at 4x the live names
  static constexpr std::size_t kSweepGrowth = 4;
  std::size_t sweep_at_ = sweep_start();
  std::size_t bsweep_at_ = sweep_start();   // frugal: ISS-524  the bed table + bed cache size that starts the next sweep
  std::array<std::vector<std::uint8_t>, 4> pin_;
  std::vector<std::uint8_t> bpin_;   // frugal: ISS-524  by bed id: a placement or the bed index holds it
  std::uint32_t rawpin_ = 0;   // frugal: REQ-084  the sweep's stamp: a raw name whose pin equals it is held (Name::pin)
  std::size_t sweep_start() const {
    return sweep_ == SweepMode::off ? SIZE_MAX : sweep_ == SweepMode::always ? 0 : 1;
  }
  void sweep(bool names = true, bool beds = true);
  void sweep_pass();
  void sweep_beds();
  void free_slot(AdtId k);

  const Key* kget(AdtId k) const { return keys_[k >> 30].get(k); }
  void kput(AdtId k, const Key& v) { keys_[k >> 30].put(k, v); }
  std::uint32_t new_slot(KeyKind kind, const Key& k);
  Row& next();
  std::span<const Row> rows() const { return {rows_.data(), nrows_}; }
  // frugal: ISS-542  the _h forms take the text's hash (h = key_of(kind, t)): an observation hashes each text once
  const Name* find_name(KeyKind kind, std::string_view t, K128* slot = nullptr) const { return find_name_h(key_of(kind, t), t, slot); }
  const Name* find_name_h(K128 h, std::string_view t, K128* slot = nullptr) const;
  Name& intern(KeyKind kind, std::string_view t) { return intern_h(kind, key_of(kind, t), t); }
  Name& intern_h(KeyKind kind, K128 h, std::string_view t);
  Link link(const Name& n) const { return n.link; }
  void set_link(Name& n, const Link& l);
  AdtId key_of_name(const Name& n) const { return n.link.key; }
  const Key& key(AdtId k) const { return *kget(k); }
  std::string_view cur_text(AdtId k) const;
  std::string_view visit_text(AdtId vk, const Entry& e) const { return e.placeholder ? std::string_view() : cur_text(vk); }
  AdtId placeholder_of(AdtId pk);
  AdtId ph_peek(AdtId pk) const {   // frugal: ISS-533  the placeholder memo, none when not made yet (no allocation)
    const std::uint32_t i = pk & kSeqMask;
    return i < ph_.size() ? ph_[i] : AdtId{};
  }
  const Bed3* bed_lookup(const BedView& v);
  static void bed_key(const BedView& v, std::string& out);   // frugal: REQ-084  Bed3::key of a location (bed_lookup's compared text)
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
  AdtId remap(AdtId from, AdtId to, const Name* survivor, bool either = false);
  void set_cur(AdtId k, const Name* n);
  void visits_of(AdtId pk);
  void renamed_rows(AdtId pk, const Name* old);
  // frugal: REQ-084  closed stays (owner 2026-11-29: in the store only): with a store attached, a closing row notes a put; an A13's
  // new placement looks its stay up (cold paths, reached only with a store: the tests are inline)
  void stay_closed(AdtId vk, const Entry& e) {
    if (cstore_) [[unlikely]] note_closed(vk, e);
  }
  [[gnu::cold, gnu::noinline]] void note_closed(AdtId vk, const Entry& e);
  [[gnu::cold, gnu::noinline]] void reopen(AdtId vk, Entry& ne);
  std::optional<std::int64_t> newest() const;   // the newest message time the stale rule has seen (adt and pid sources: MSH-7)
  std::int64_t window_lo() const;               // the oldest end time in the window (INT64_MIN: no message time yet)
  AdtClosedStay& closed_note();                 // the next note (reused)
  // frugal: REQ-084  import_snapshot's steps (AdtStateTest calls import_into on a state it planted names in)
  void import_into(const AdtSnapshot& s);
  AdtId import_stay(const std::string& patient, const std::string& visit, const std::string& account, const AdtSnapshot::Bed& bed,
                    bool placeholder, Entry& e);
  std::uint32_t synth_msg(const Entry& e) const;
  // frugal: REQ-084  the store hooks (set_store). look_: the store a text not in the name tables is looked up in (a reader's; frugal:
  // ISS-552  also a writer's with a group cap: an evicted group comes back on a miss), else nullptr
  AdtStore* look_ = nullptr;
  bool writer_ = false;
  std::vector<AdtId> mbuf_;                                  // a writer: the entities this message's merges kept
  std::vector<std::string> galias_;                          // drain_merges' alias list (reused)
  std::unordered_set<K128, K128Hash> miss_;                  // a reader: texts (their hash) the store has no group of
  static constexpr std::size_t kMissCap = std::size_t{1} << 16;   // the memo is cleared past it (a stream of new IDs between sweeps)
  AdtSnapshot::Group grp_;                                   // find_group's answer (reused)
  // frugal: REQ-084  closed stays: the store (any role) and the feed's name, the window, the message's notes and find_closed's answer
  AdtStore* cstore_ = nullptr;
  std::string_view cfeed_;
  std::int64_t window_ns_ = kAdtClosedWindowNs;
  std::vector<AdtClosedStay> cbuf_;   // the message's closed-stay rows (stays and tombstones)
  std::size_t ncb_ = 0;
  AdtClosedStay cfound_;
  std::string ckey_;   // reopen's bed key (reused)
  // a writer notes an entity a merge kept (frugal: ISS-552  so does any role with a group cap: a group a merge changed is not the
  // store's until a writer's put_merge returns; a store group's install is not a merge)
  void merged(AdtId k) {
    if (writer_ || lru_) [[unlikely]] merged_cold(k);
  }
  [[gnu::cold, gnu::noinline]] void merged_cold(AdtId k);
  // a name of an entity kind, looked up; a reader asks the store on a miss (frugal: ISS-552  with a group cap: any role, and a hit
  // stamps its entity's last use)
  const Name* find_live_h(KeyKind kind, K128 h, std::string_view t) {
    const Name* n = find_name_h(h, t);
    if (lru_) [[unlikely]] return lru_find(kind, h, t, n);
    if (!n && look_) [[unlikely]] n = store_find(kind, h, t);
    return n;
  }
  [[gnu::cold, gnu::noinline]] const Name* lru_find(KeyKind kind, K128 h, std::string_view t, const Name* n);
  // frugal: ISS-552  merge-group eviction (set_group_cap). Per entity slot (by kind, not logged: a rolled-back message's stamps only
  // order the eviction): the message ordinal of its last lookup or merge, and whether the store holds its group as it is (stored).
  // Stored is set after a writer's put_merge returns and when a store group is installed whole (the commit's settle(); a rolled-back
  // message changes none), cleared when a committed message's merge changed the group and no put_merge followed (a reader's own
  // merge, a failed put), when the slot is reused, and for every group on a cap change, a store change, clear() and an import.
  std::size_t cap_ = 0;
  bool lru_ = false;         // a cap and a store attached
  bool installing_ = false;  // install_group's own remaps are not merges
  bool rescan_ = false;      // the next mark() counts the groups (a cap, store, clear or import changed what is known)
  std::array<std::vector<std::uint32_t>, 4> use_;
  std::array<std::vector<std::uint8_t>, 4> stored_;
  std::vector<std::pair<AdtId, bool>> ibuf_;   // the message's installs: the entity kept and whether the group joined it whole
  std::size_t gcount_ = 0, remaps_ = 0, thr_ = 0;   // the groups at the last count, remaps since (an upper bound), the next count's bound
  struct Cand {
    std::uint32_t use;
    AdtId k;
  };
  std::vector<Cand> cand_;   // evict()'s candidates (reused)
  void store_hooks() {
    lru_ = cap_ != 0 && cstore_ != nullptr;
    look_ = cstore_ && (!writer_ || lru_) ? cstore_ : nullptr;
    for (auto& v : use_) v.clear();
    for (auto& v : stored_) v.clear();
    ibuf_.clear();
    rescan_ = lru_;
  }
  void touch(AdtId k) {
    if (!has_id(k)) return;
    std::vector<std::uint32_t>& v = use_[k >> 30];
    const std::uint32_t s = k & kSeqMask;
    if (s >= v.size()) v.resize(grown(v.size(), s + 1), 0u);
    v[s] = msg_;
  }
  void set_stored(AdtId k, bool on) {
    std::vector<std::uint8_t>& v = stored_[k >> 30];
    const std::uint32_t s = k & kSeqMask;
    if (s >= v.size()) {
      if (!on) return;
      v.resize(grown(v.size(), s + 1), 0);
    }
    v[s] = on;
  }
  bool is_stored(AdtId k) const {
    const std::vector<std::uint8_t>& v = stored_[k >> 30];
    const std::uint32_t s = k & kSeqMask;
    return s < v.size() && v[s];
  }
  void settle();
  void evict();
  bool evict_group(AdtId k);
  const Name* find_live(KeyKind kind, std::string_view t) { return find_live_h(kind, key_of(kind, t), t); }
  [[gnu::cold, gnu::noinline]] const Name* store_find(KeyKind kind, K128 h, std::string_view t);
  void install_group(KeyKind kind, const AdtSnapshot::Group& g);
  bool held(KeyKind kind, AdtId k) const;
};

// frugal: ISS-523  a name or bed hash chain past AdtState's probe bound (crafted collisions): the message fails and is rolled back
struct AdtChainLimit : std::length_error {
  using std::length_error::length_error;
};

// frugal: REQ-084
// frugal: DES-059  a site's attached store (ParsePlanExtractor::attach_adt_store): made on attach, so the site layer holds one
// pointer and these members are built, used and destroyed out of line (adt_closed.cpp), off the per-message unit (extract_site.cpp)
struct SiteStore {
  AdtStore* store;
  std::string feed;
  bool writer;
  std::uint64_t every, since = 0;   // checkpoint_every and the commits since the last save
  AdtSnapshot ck;                   // the checkpoint's buffer (reused)
  SiteStore(AdtStore* s, std::string f, bool w, std::uint64_t e);
  ~SiteStore();
  // after a committed message (commit sequence seq): a writer sends the groups its merges left (put_merge, carrying feed and seq),
  // every role its closed-stay rows carrying seq (put_closed); true: this commit reaches checkpoint_every
  bool committed(AdtState& st, std::uint64_t seq);
  // the checkpoint (since: 0 once saved), with the state's closed_lo() as the bound of the feed's closed stays the store drops;
  // frugal: ISS-551  tr: the session's fold stream (AdtSnapshot::time)
  void save(const AdtState& st, const TimeResolver& tr, const AdtSnapshot::Position& p);
  bool load(AdtSnapshot& s);
  // frugal: REQ-084  adt_load: the feed's closed rows with a higher seq go; frugal: ISS-552  a writer's merge-group changes with a
  // higher seq are undone too (rollback_groups)
  void rollback(std::uint64_t after_seq);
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
