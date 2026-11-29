// The ADT state's cold parts (adt_state.hpp): the closed-stay notes and the A13 reopen through the store, the snapshot export / import
// and the store hooks (REQ-084, DES-059; plan .frugal/plans/concurrent-humming-giraffe.md, designs 1 and 2; owner 2026-11-29: closed
// stays live in the store only). A unit of their own: adt_state.cpp keeps the per-message paths, and the compiler's inlining budget
// for them stays theirs.
// frugal: REQ-084
#include <algorithm>
#include <climits>
#include <stdexcept>
#include <string>
#include <utility>

#include "adt_state.hpp"
#include "hl7core/parse/parsers/time.hpp"

namespace hl7core::detail {

static_assert(AdtSnapshot::kHashRule == kKeySeed, "AdtSnapshot::kHashRule names the identity seed of hash128.hpp");

namespace {
void bed_out(const AdtState::Bed3& b3, const std::string* raw, AdtSnapshot::Bed& o) {
  o.hospital = b3.hospital, o.unit = b3.unit, o.id = b3.id;
  o.raw = raw ? *raw : std::string();
}
[[noreturn]] void bad_snapshot(const char* what) { throw std::invalid_argument(std::string("adt snapshot: ") + what); }
}  // namespace

// ---- closed stays (design 1; owner 2026-11-29: in the store only)

// frugal: REQ-084
void AdtState::set_closed_window(std::int64_t ns) {
  if (ns < 0) throw std::invalid_argument("adt_closed_window_ns: a negative window");
  window_ns_ = ns;
}

// ---- merge-group eviction (ISS-552)

// frugal: ISS-552
void AdtState::set_group_cap(std::int64_t n) {
  if (n < 0) throw std::invalid_argument("adt_max_groups: a negative cap");
  cap_ = static_cast<std::size_t>(n);
  store_hooks();
}

// frugal: ISS-552  at the start of the next message (mark()), the committed message's installs and merges: a group installed whole is
// the store's; a group a merge changed is not, unless a writer's put_merge returned for it (drain_merges marked it and emptied mbuf_).
// A rolled-back message left neither buffer.
void AdtState::settle() {
  for (const auto& [k, whole] : ibuf_) set_stored(k, whole);
  for (const AdtId k : mbuf_) set_stored(k, false);
  ibuf_.clear();
}

// frugal: ISS-552
// frugal: REQ-080  between messages, when the groups may exceed the cap: count the groups (keys of 2+ names) and evict the least
// recently used ones the store holds as they are (stored), oldest first, down to the cap. A group stays when an open placement holds
// its entity (as the sweep pins: a patient with an open placement or a placed placeholder visit, a placed or bed-indexed visit, an
// account of an open placement) or when one of its names is not alone in its hash slot (P2: no tombstone). The next count comes when
// the groups may exceed max(cap, what stayed) by more than an eighth of the cap (a cap under 8: by one): the count is a scan of the
// key slots, so a large cap is held within an eighth.
// Every allocation first: a failed one skips the eviction (memory only, never the rows).
void AdtState::evict() {
  rescan_ = false;
  try {
    for (std::size_t kind = 1; kind < 4; ++kind) pin_[kind].assign(keys_[kind].slots(), 0);
    cand_.clear();
    cand_.reserve(keys_[1].size() + keys_[2].size() + keys_[3].size());
    free_[1].reserve(free_[1].size() + keys_[1].size());
    free_[2].reserve(free_[2].size() + keys_[1].size() + keys_[2].size());   // a patient's placeholder visit goes with it
    free_[3].reserve(free_[3].size() + keys_[3].size());
  } catch (const std::bad_alloc&) {
    return;
  }
  place_.each([&](AdtId v, const Entry& e) {
    pin_[2][v & kSeqMask] = 1;
    if (has_id(e.account)) pin_[3][e.account & kSeqMask] = 1;
  });
  occ_.each([&](AdtId, const AdtId& v) { pin_[2][v & kSeqMask] = 1; });
  std::size_t count = 0;
  for (std::uint32_t kind = 1; kind < 4; ++kind) {
    const UndoVec<Key>& kv = keys_[kind];
    const std::vector<std::uint32_t>& use = use_[kind];
    for (std::uint32_t s = 0; s < kv.slots(); ++s) {
      const Key* K = kv.get(s);
      if (!K || !K->head || !K->head->link.next) continue;
      ++count;
      const AdtId k = (kind << 30) | s;
      if (!is_stored(k)) continue;
      const bool pinned = kind == 1 ? K->n_open != 0 || (s < ph_.size() && ph_[s] && pin_[2][ph_[s] & kSeqMask]) : pin_[kind][s] != 0;
      if (!pinned) cand_.push_back({s < use.size() ? use[s] : 0u, k});
    }
  }
  if (count > cap_) {
    std::sort(cand_.begin(), cand_.end(), [](const Cand& a, const Cand& b) { return a.use < b.use || (a.use == b.use && a.k < b.k); });
    for (std::size_t i = 0; i < cand_.size() && count > cap_; ++i)
      if (evict_group(cand_[i].k)) --count;
  }
  gcount_ = count, remaps_ = 0;
  thr_ = std::max(cap_, count) + cap_ / 8;
}

// frugal: ISS-552  one group out: its names leave the name table (and the negative memo: a later lookup must ask the store), its slot
// and a patient's placeholder visit go on the free lists; false (nothing changed) when a name is not alone in its hash slot
bool AdtState::evict_group(AdtId k) {
  const Key K = key(k);
  const KeyKind kind = static_cast<KeyKind>(k >> 30);
  for (const Name* n = K.head; n; n = n->link.next) {
    K128 h = key_of(kind, n->text);
    const auto it = names_.find(h);
    if (it == names_.end() || &it->second != n) return false;
    ++h.lo;
    if (names_.find(h) != names_.end()) return false;
  }
  std::uint64_t names = 0;
  for (Name* n = K.head; n;) {
    Name* const nx = n->link.next;
    const K128 h = key_of(kind, n->text);
    miss_.erase(h);
    names_.erase(h);
    n = nx, ++names;
  }
  st_.aliases -= std::min<std::uint64_t>(st_.aliases, names - 1);   // one alias per merge of two entities, as import counts them
  const std::uint32_t s = k & kSeqMask;
  if (kind == KeyKind::patient && s < ph_.size() && ph_[s]) {
    const AdtId pv = ph_[s];
    free_[2].push_back(pv & kSeqMask);
    keys_[2].raw_free(pv);
    ph_[s] = 0;
  }
  free_[k >> 30].push_back(s);
  keys_[k >> 30].raw_free(k);
  set_stored(k, false);
  if (s < use_[k >> 30].size()) use_[k >> 30][s] = 0;
  ++st_.evictions;
  return true;
}

// frugal: REQ-084  the newest MSH-7 the stale rule has seen (adt, pid sources; the obx source carries the OBR time)
std::optional<std::int64_t> AdtState::newest() const {
  std::optional<std::int64_t> n;
  for (std::size_t s = 0; s < 2; ++s)
    if (top_[s].m1 && (!n || top_[s].t1 > *n)) n = top_[s].t1;
  return n;
}
// frugal: REQ-084  the window's oldest end time (none: no message time yet, every stay is in it; a window reaching past the oldest
// time: INT64_MIN)
std::int64_t AdtState::window_lo() const {
  const std::optional<std::int64_t> n = newest();
  if (!n || *n < INT64_MIN + window_ns_) return INT64_MIN;
  return *n - window_ns_;
}

// frugal: REQ-084  the message's next closed-stay note (the buffer's entries and their strings are reused)
AdtClosedStay& AdtState::closed_note() {
  if (ncb_ == cbuf_.size()) cbuf_.emplace_back();
  AdtClosedStay& c = cbuf_[ncb_++];
  c.seq = 0;
  return c;
}

// frugal: REQ-084  a stay that closed (a closing row), with a store attached: a row with the closing message's time (none: no
// note, no window to judge), its ids as texts (the sweep may drop its names before the store sees it)
void AdtState::note_closed(AdtId vk, const Entry& e) {
  if (!etime_) return;
  AdtClosedStay& c = closed_note();
  c.visit.assign(visit_text(vk, e));
  c.patient.assign(cur_text(e.patient));
  if (has_id(e.account)) c.account.assign(cur_text(e.account));
  else c.account.clear();
  bed_out(*e.bed3, e.raw ? &e.raw->text : nullptr, c.bed);
  c.start_time_ns = e.time, c.end_time_ns = *etime_, c.source = e.source, c.placeholder = e.placeholder;
  c.tombstone = false;
}

// frugal: REQ-084  as bed_lookup builds Bed3::key: the recipe triple (a missing bed component as "0"), else "r" + PV1-3
void AdtState::bed_key(const BedView& v, std::string& out) {
  out.clear();
  if (!v.hospital.empty() || !v.unit.empty() || !v.id.empty()) {
    out.push_back('d');
    out.append(v.hospital).push_back('\x1f');
    out.append(v.unit).push_back('\x1f');
    out.append(v.id.empty() ? std::string_view("0") : v.id);
  } else {
    out.push_back('r');
    out.append(v.raw);
  }
}

// frugal: REQ-084  an A13 places a visit with no open placement (a store attached): the store is asked once for the feed's closed stay
// of the visit (a placeholder stay: of its patient). One that closed within the window (end time >= closed_lo()), for the same
// surviving patient, in the same bed, with the same placeholder flag is reopened (its time and source come back; the message ordinal
// as an import gives it), so its next closing row carries the start it would have had without the discharge, and a tombstone is
// noted (the store's current stay of the key is none after the commit; the row stays for a rollback). The A13's own row is unchanged (a start row: the ISS-517 consumer rule). Another bed:
// a move had there been no discharge, so today's start. A find_closed that throws fails the message.
void AdtState::reopen(AdtId vk, Entry& ne) {
  const std::string_view key = ne.placeholder ? cur_text(ne.patient) : cur_text(vk);
  if (!cstore_->find_closed(cfeed_, ne.placeholder, key, cfound_)) return;
  const AdtClosedStay& c = cfound_;
  if (c.placeholder != ne.placeholder || c.end_time_ns < window_lo()) return;
  const Name* pn = find_name(KeyKind::patient, c.patient);
  if (!pn || key_of_name(*pn) != ne.patient) return;
  bed_key(BedView{c.bed.raw, c.bed.hospital, c.bed.unit, c.bed.id, {}}, ckey_);
  if (ckey_ != ne.bed3->key) return;
  ne.time = c.start_time_ns, ne.source = c.source;
  ne.msg = synth_msg(ne);
  const std::int64_t end = c.end_time_ns;
  AdtClosedStay& r = closed_note();   // may reallocate the notes; c (cfound_) and key (a name's text) are not in them
  r.visit.clear(), r.patient.clear(), r.account.clear();
  r.bed = {};
  (ne.placeholder ? r.patient : r.visit).assign(key);
  r.start_time_ns.reset();
  r.end_time_ns = end, r.source = 0, r.placeholder = ne.placeholder, r.tombstone = true;
}

// ---- the snapshot (design 1)

// frugal: REQ-084
// frugal: DES-059  groups (2+ names), open placements, the stale-rule times; ids become texts
void AdtState::export_snapshot(AdtSnapshot& s) const {
  s = AdtSnapshot{};
  s.visit_id_sources.assign(vsrc_.begin(), vsrc_.begin() + static_cast<std::ptrdiff_t>(nvsrc_));
  for (std::uint8_t kind = 1; kind < 4; ++kind)
    keys_[kind].each([&](AdtId, const Key& K) {
      if (!K.head || !K.head->link.next || !K.cur) return;
      AdtSnapshot::Group& g = s.groups.emplace_back();
      g.kind = kind;
      g.surviving = K.cur->text;
      for (const Name* n = K.head; n; n = n->link.next)
        if (n != K.cur) g.aliases.push_back(n->text);
    });
  place_.each([&](AdtId vk, const Entry& e) {
    AdtSnapshot::Placement& p = s.placements.emplace_back();
    p.visit = std::string(visit_text(vk, e));
    p.patient = std::string(cur_text(e.patient));
    if (has_id(e.account)) p.account = std::string(cur_text(e.account));
    bed_out(*e.bed3, e.raw ? &e.raw->text : nullptr, p.bed);
    p.time_ns = e.time, p.source = e.source, p.placeholder = e.placeholder;
    const AdtId* ov = occ_.get(e.bed);
    p.indexed = ov && *ov == vk;
  });
  for (const SrcTop& t : top_) {
    AdtSnapshot::Top& o = s.tops.emplace_back();
    if (t.m1) o.t1 = t.t1;
    if (t.m2) o.t2 = t.t2;
  }
}

// frugal: REQ-084
// frugal: DES-059
void AdtState::import_snapshot(const AdtSnapshot& s) {
  if (s.format_version != AdtSnapshot::kFormatVersion) bad_snapshot("another format_version");
  if (s.hash_rule != AdtSnapshot::kHashRule) bad_snapshot("another hash_rule (identity seed)");
  if (!s.visit_id_sources.empty() &&
      !std::equal(s.visit_id_sources.begin(), s.visit_id_sources.end(), vsrc_.begin(), vsrc_.begin() + static_cast<std::ptrdiff_t>(nvsrc_)))
    bad_snapshot("another visit_id_sources than the site's");
  if (s.tops.size() > kSources) bad_snapshot("more tops than sources");
  clear();
  AdtStore* const r = look_;   // frugal: REQ-084  the snapshot's names are not looked up in the store, its merges not sent
  look_ = nullptr;
  try {
    import_into(s);
  } catch (...) {
    look_ = r;
    clear();
    throw;
  }
  look_ = r;
  mbuf_.clear(), ncb_ = 0;
  ibuf_.clear();   // frugal: ISS-552  the imported groups are not known to be the store's (clear() reset stored): never evicted
}

// frugal: REQ-084  the message ordinal a restored placement gets. The stale rule asks only whether its time was set by its source's newest
// message (confirmed() then needs the second newest); that message is the only one whose time can exceed the second newest's, so the
// answer is the time test below. The source's newest message becomes ordinal 2, the second newest 1, any other 0; msg_ continues at 3.
std::uint32_t AdtState::synth_msg(const Entry& e) const {
  if (!e.time || e.source >= kSources) return 0;
  const SrcTop& t = top_[e.source];
  return t.m1 && (!t.m2 || *e.time > t.t2) ? 2u : 0u;
}

// frugal: REQ-084  a placement's ids from its texts: names interned (ID text compared on a hash collision, ISS-523 bound
// kept), a placeholder visit made for its patient, the bed looked up by its recipe triple / raw text
AdtId AdtState::import_stay(const std::string& patient, const std::string& visit, const std::string& account,
                            const AdtSnapshot::Bed& bed, bool placeholder, Entry& e) {
  if (patient.empty()) bad_snapshot("a stay with no patient");
  if (placeholder != visit.empty()) bad_snapshot("a visit ID on a placeholder stay, or none on another");
  const BedView v{bed.raw, bed.hospital, bed.unit, bed.id, {}};
  if (v.none()) bad_snapshot("a stay with no bed");
  e.patient = key_of_name(intern(KeyKind::patient, patient));
  const AdtId vk = placeholder ? placeholder_of(e.patient) : key_of_name(intern(KeyKind::visit, visit));
  if (!account.empty()) e.account = key_of_name(intern(KeyKind::account, account));
  e.bed3 = bed_lookup(v);
  e.bed = e.bed3->bid;
  e.raw = bed.raw.empty() ? nullptr : &intern(KeyKind::raw, bed.raw);
  e.placeholder = placeholder;
  return vk;
}

void AdtState::import_into(const AdtSnapshot& s) {
  for (std::size_t i = 0; i < s.tops.size(); ++i) {   // first: the placements' ordinals follow them
    SrcTop& t = top_[i];
    if (s.tops[i].t1) t.t1 = *s.tops[i].t1, t.m1 = 2;
    if (s.tops[i].t2) {
      if (!t.m1) bad_snapshot("a source's second newest time without its newest");
      t.t2 = *s.tops[i].t2, t.m2 = 1;
    }
  }
  msg_ = 2;
  top_ep_ = {};
  for (const AdtSnapshot::Group& g : s.groups) {   // as remap builds them: every alias's entity joins the survivor's
    if (g.kind < 1 || g.kind > 3 || g.surviving.empty()) bad_snapshot("a group of no entity kind, or with no surviving name");
    const KeyKind kind = static_cast<KeyKind>(g.kind);
    Name& sn = intern(kind, g.surviving);
    if (key(key_of_name(sn)).names > 1) bad_snapshot("a name in two groups");
    for (const std::string& a : g.aliases) {
      if (a.empty()) bad_snapshot("an empty alias");
      const AdtId ka = key_of_name(intern(kind, a)), ks = key_of_name(sn);
      if (ka == ks) continue;
      if (key(ka).names > 1) bad_snapshot("a name in two groups");
      remap(ka, ks, &sn);
    }
  }
  for (const AdtSnapshot::Placement& p : s.placements) {
    Entry e;
    const AdtId vk = import_stay(p.patient, p.visit, p.account, p.bed, p.placeholder, e);
    e.time = p.time_ns, e.source = p.source;
    e.msg = synth_msg(e);
    if (place_.get(vk)) bad_snapshot("two placements of one visit");
    place_.put(vk, e);
    open(e.patient, vk);
    if (p.indexed) {
      if (occ_.get(e.bed)) bad_snapshot("two placements indexed in one bed");
      occ_.put(e.bed, vk);
    }
  }
  const std::uint64_t aliases = st_.aliases;   // one per merge of two entities, as the merges made them
  st_ = {};
  st_.aliases = aliases;
  st_mark_ = st_;
  commit();   // the import's records dropped: nothing to roll back to
}

// ---- the store hooks (design 2)

static_assert(static_cast<int>(KeyKind::patient) == AdtSnapshot::patient && static_cast<int>(KeyKind::visit) == AdtSnapshot::visit &&
                  static_cast<int>(KeyKind::account) == AdtSnapshot::account,
              "AdtSnapshot::Kind numbers the entity kinds as KeyKind");

// frugal: REQ-084
// frugal: DES-059  a reader's miss: a text in the negative memo is new; else find_group once. No group: memo (cleared past kMissCap).
// A group: installed (its names are not looked up again while it is), the memo cleared (the store has changed), the text found again.
// Inside a message: the install's edits are logged, so a message that fails takes it back; a find_group that throws fails the message.
// frugal: ISS-552  the same for a writer with a group cap (look_); a group found counts in reloads (rolled back with the message)
const AdtState::Name* AdtState::store_find(KeyKind kind, K128 h, std::string_view t) {
  if (miss_.count(h)) return nullptr;
  grp_.kind = static_cast<std::uint8_t>(kind);
  grp_.surviving.clear(), grp_.aliases.clear();
  if (!look_->find_group(static_cast<AdtSnapshot::Kind>(kind), t, grp_)) {
    if (miss_.size() >= kMissCap) miss_.clear();
    miss_.insert(h);
    return nullptr;
  }
  AdtStore* const r = look_;   // the install's own interns are not looked up, its remaps are not merges
  look_ = nullptr;
  installing_ = true;
  try {
    install_group(kind, grp_);
  } catch (...) {
    look_ = r;
    installing_ = false;
    throw;
  }
  look_ = r;
  installing_ = false;
  ++st_.reloads;
  miss_.clear();
  return find_name_h(h, t);
}

// frugal: ISS-552  merged() past its inline test: a writer's (or a capped session's) note, and the entity's last use
void AdtState::merged_cold(AdtId k) {
  if (!installing_) mbuf_.push_back(k);
  if (lru_) touch(k);
}

// frugal: ISS-552  find_live_h with a group cap: a miss asks the store (any role), a hit stamps its entity's last use
const AdtState::Name* AdtState::lru_find(KeyKind kind, K128 h, std::string_view t, const Name* n) {
  if (!n && look_) n = store_find(kind, h, t);
  if (n) touch(n->link.key);
  return n;
}

// frugal: REQ-084  an entity a placement holds by its id (its slot must stay)
bool AdtState::held(KeyKind kind, AdtId k) const {
  if (kind == KeyKind::patient) return key(k).n_open != 0;
  if (kind == KeyKind::visit) return place_.get(k) != nullptr;
  bool on = false;
  place_.each([&](AdtId, const Entry& e) { on = on || e.account == k; });
  return on;
}

// frugal: REQ-084
// frugal: DES-059  the store's group joins the state as import_snapshot builds one (no row: the writer's session wrote the merge rows).
// The kept entity is the survivor's when a placement holds it, else the first alias entity one holds, else the survivor's; every other
// entity of the group joins it (remap). Two entities that placements hold stay apart (a conflict the writer resolved with rows this
// session never saw): the second keeps its names and placements.
void AdtState::install_group(KeyKind kind, const AdtSnapshot::Group& g) {
  if (g.kind != static_cast<std::uint8_t>(kind) || g.surviving.empty()) bad_snapshot("store group of another kind, or with no surviving name");
  Name& sn = intern(kind, g.surviving);
  AdtId to = key_of_name(sn);
  bool kept = held(kind, to);
  for (const std::string& a : g.aliases) {
    if (a.empty()) bad_snapshot("store group with an empty alias");
    const AdtId ka = key_of_name(intern(kind, a));
    if (!kept && held(kind, ka)) to = ka, kept = true;
  }
  if (const AdtId ks = key_of_name(sn); ks != to) remap(ks, to, &sn);
  bool whole = true;
  for (const std::string& a : g.aliases) {
    const AdtId ka = key_of_name(*find_name(kind, a));
    if (ka == to) continue;
    if (!held(kind, ka)) {
      remap(ka, to, &sn);
    } else {   // frugal: ISS-552  kept apart: neither entity is the store's group (never evicted)
      whole = false;
      if (lru_) ibuf_.emplace_back(ka, false);
    }
  }
  set_cur(to, &sn);
  if (lru_) ibuf_.emplace_back(to, whole);   // frugal: ISS-552  settle() marks it stored at the commit when whole
}

// ---- the site's attached store (SiteStore; extract_site.cpp calls these after commit and from the store hooks)

// frugal: REQ-084
SiteStore::SiteStore(AdtStore* s, std::string f, bool w, std::uint64_t e) : store(s), feed(std::move(f)), writer(w), every(e) {}
SiteStore::~SiteStore() = default;

// frugal: DES-059  `since` moves on first: a due checkpoint whose merges throw is tried again at the next commit. The merges (a
// writer), then the closed-stay notes (every role, owner 2026-11-29), each in the order the message made them; a throw drops the rest
// (the state's next mark() clears them).
bool SiteStore::committed(AdtState& st, std::uint64_t seq) {
  const bool due = every && ++since >= every;
  if (writer)
    st.drain_merges([this, seq](AdtSnapshot::Kind k, std::string_view surviving, const std::vector<std::string>& aliases) {
      store->put_merge(feed, seq, k, surviving, aliases);   // frugal: ISS-552  versioned by (feed, seq) for rollback_groups
    });
  st.drain_closed([this, seq](AdtClosedStay& c) {
    c.seq = seq;
    store->put_closed(feed, c);
  });
  return due;
}
// frugal: REQ-084  the closed stays (every role), then frugal: ISS-552  a writer's merge groups (readers never roll groups back)
void SiteStore::rollback(std::uint64_t after_seq) {
  store->rollback_closed(feed, after_seq);
  if (writer) store->rollback_groups(feed, after_seq);
}
// frugal: REQ-084  the bound of the closed stays the store drops: the state's closed_lo() (the store needs no clock)
void SiteStore::save(const AdtState& st, const TimeResolver& tr, const AdtSnapshot::Position& p) {
  st.export_snapshot(ck);
  ck.position = p;
  tr.export_state(ck.time);   // frugal: ISS-551
  store->save(feed, ck, st.closed_lo());
  since = 0;
}
bool SiteStore::load(AdtSnapshot& s) { return store->load(feed, s); }

}  // namespace hl7core::detail
