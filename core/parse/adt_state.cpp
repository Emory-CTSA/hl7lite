// The ADT state (adt_state.hpp; plan .frugal/plans/adt-state-redesign.md, stage 1). Every edit of keys_, place_, occ_ and of a name's
// link is logged first (one record per touched key: the undo copy), so a message that throws leaves the state as at its start
// (ISS-465 rule); interning a new name or bed is a memo and stays.
// frugal: ISS-476
#include "adt_state.hpp"

#include <chrono>
#include <cstring>
#include <functional>
#include <new>
#include <utility>

namespace hl7core::detail {

namespace {
const std::string kEmpty;
// two texts equal (the no-change shortcut's test; spelled out so the hot path keeps it inline)
inline bool same(std::string_view a, std::string_view b) {
  return a.size() == b.size() && (a.empty() || std::memcmp(a.data(), b.data(), a.size()) == 0);
}
constexpr std::uint64_t kBedMemoSeed = 0x6265646d656d6f31ULL;   // "bedmemo1"
std::uint64_t pack(const std::array<char, 5>& s) {
  std::uint64_t v = 0;
  for (const char ch : s) v = (v << 8) | static_cast<unsigned char>(ch);
  return v;
}
}  // namespace

AdtState::Row& AdtState::next() {
  if (nrows_ == rows_.size()) rows_.emplace_back();
  Row& r = rows_[nrows_++];
  r = Row{};
  return r;
}

// ---- name tables

// frugal: ISS-523
void AdtState::chain_limit() { throw AdtChainLimit("adt state: a hash chain past the probe bound (crafted ID collisions)"); }

// frugal: ISS-501  a name's table slot: its hash, else (a collision: another text there) the next one.
// frugal: ISS-523  at most probe_bound() slots past the hash: else AdtChainLimit
// frugal: ISS-542  h: the text's hash (key_of), computed once by the caller
const AdtState::Name* AdtState::find_name_h(K128 h, std::string_view t, K128* slot) const {
  for (std::size_t n = 0;; ++n) {
    const auto it = names_.find(h);
    if (it == names_.end()) {
      if (slot) *slot = h;
      return nullptr;
    }
    if (it->second.text == t) return &it->second;
    if (n >= probe_bound(names_.size())) chain_limit();
    ++h.lo;   // a collision: the next slot
  }
}

// frugal: ISS-501  a name, interned when new: a new entity (a slot of its kind, its identity the hash of this first ID), its
// surviving and only name. frugal: ISS-542  ident: the text's hash, computed once by the caller (not again for a new name)
AdtState::Name& AdtState::intern_h(KeyKind kind, const K128 ident, std::string_view t) {
  K128 h;
  if (const Name* n = find_name_h(ident, t, &h)) return const_cast<Name&>(*n);
  // frugal: REQ-084  a reader asks the store before the text counts as new (an install may take the slot: looked up again)
  if (reader_ && kind <= KeyKind::account) [[unlikely]] {
    if (const Name* n = store_find(kind, ident, t)) return const_cast<Name&>(*n);
    find_name_h(ident, t, &h);
  }
  if (!(h == ident)) ++collisions_;
  Name& n = names_.emplace(h, Name{std::string(t), Link{}}).first->second;
  if (kind != KeyKind::raw) {
    try {
      n.link.key = (static_cast<AdtId>(kind) << 30) | new_slot(kind, Key{&n, &n, 0, {}, ident, 1});
    } catch (...) {
      names_.erase(h);
      throw;
    }
  }
  return n;
}

// frugal: ISS-501  a slot for a new id of a kind: a freed one when there is one, else the next (memo: not logged)
std::uint32_t AdtState::new_slot(KeyKind kind, const Key& k) {
  UndoVec<Key>& kv = keys_[static_cast<std::size_t>(kind)];
  std::vector<std::uint32_t>& fl = free_[static_cast<std::size_t>(kind)];
  if (fl.empty()) return kv.push(k);
  const std::uint32_t s = fl.back();
  kv.raw_set(s, k);
  fl.pop_back();
  return s;
}

// frugal: ISS-522  the first edit of a name's link in a message is recorded (its stamp, no scan)
void AdtState::set_link(Name& n, const Link& l) {
  if (n.ep != lep_.cur) {
    if (nl_ == lrec_.size()) lrec_.emplace_back();
    lrec_[nl_++] = {&n, n.link};
    n.ep = lep_.cur;
  }
  n.link = l;
}
void AdtState::reset_stamps() noexcept {   // the epoch wrapped (once in 2^32 commits)
  for (auto& [h, n] : names_) n.ep = 0;
  for (UndoVec<Key>& k : keys_) k.reset_stamps();
  place_.reset_stamps(), occ_.reset_stamps(), closed_.reset_stamps();
}
// frugal: ISS-529  an A17 pair's bed whose other occupant stays (checked by swap_end)
void AdtState::hold(AdtId bk, AdtId vk) {
  if (const AdtId* ov = occ_.get(bk); ov && *ov != vk) held_.emplace_back(bk, *ov);
}

std::string_view AdtState::cur_text(AdtId k) const {
  const Key* K = kget(k);
  return K && K->cur ? std::string_view(K->cur->text) : std::string_view();
}

std::string_view AdtState::patient(std::string_view id) const {
  const Name* n = find_name(KeyKind::patient, id);
  return n ? cur_text(key_of_name(*n)) : id;
}

void AdtState::set_cur(AdtId k, const Name* n) {
  Key K = key(k);
  if (K.cur == n) return;
  K.cur = n;
  kput(k, K);
  merged(k);   // frugal: REQ-084  only merges change a surviving name
}

// frugal: ISS-503  every name of `from` maps to `to` (one table lookup per ID afterwards, no chain); `to`'s surviving name is `survivor`.
// frugal: ISS-522  either: the caller lets either slot stay (no placement holds a patient or visit slot of the two; an account merge
// re-points its placements), so the entity with fewer names moves (the surviving name does not depend on the slot): a chain of n
// merges relinks O(n log n) names, not O(n^2). Returns the slot kept.
// frugal: ISS-531  a merge of two entities adds one alias name
AdtId AdtState::remap(AdtId from, AdtId to, const Name* survivor, bool either) {
  if (from == to) {
    set_cur(to, survivor);
    return to;
  }
  if (either && key(from).names > key(to).names) std::swap(from, to);
  Key F = key(from), T = key(to);
  Name* last = nullptr;
  for (Name* n = F.head; n;) {
    Link l = link(*n);
    Name* nx = l.next;
    l.key = to;
    set_link(*n, l);
    last = n, n = nx;
    ++st_.relinks;
  }
  if (last) {
    Link l = link(*last);
    l.next = T.head;
    set_link(*last, l);
    T.head = F.head;
  }
  T.n_open += F.n_open, T.xo = id_xor(T.xo, F.xo), T.cur = survivor, T.names += F.names;
  ++st_.aliases;
  F = Key{};
  kput(from, F);
  kput(to, T);
  merged(to);   // frugal: REQ-084
  return to;
}

// frugal: ISS-501  F1 (owner 2026-11-23): the bed of a location. A recipe result is cached under its input text and the message's
// separators (the same text under other separators, or another recipe input field, is another entry); the bed itself is found by its
// compared text (the recipe triple, a missing bed component as "0": a unit-only location is one bed; else "r" + PV1-3).
const AdtState::Bed3* AdtState::bed_lookup(const BedView& v) {
  const bool comps = !v.hospital.empty() || !v.unit.empty() || !v.id.empty();
  K128 ch{};
  if (comps && !v.input.empty()) {
    const K128 c0 = murmur3_128(v.input.data(), v.input.size(), kBedMemoSeed ^ pack(v.seps));
    ch = c0;
    for (std::size_t n = 0;; ++n) {   // frugal: ISS-523  bounded like find_name
      const auto it = bmemo_.find(ch);
      if (it == bmemo_.end()) break;
      if (it->second.input == v.input && it->second.seps == v.seps) return it->second.b3;
      if (n >= probe_bound(bmemo_.size())) chain_limit();
      ++ch.lo;
    }
    if (!(ch == c0)) ++collisions_;
  }
  bkey_.clear();
  if (comps) {
    bkey_.push_back('d');
    bkey_.append(v.hospital).push_back('\x1f');
    bkey_.append(v.unit).push_back('\x1f');
    bkey_.append(v.id.empty() ? std::string_view("0") : v.id);   // no bed component: the unit is bed "0"
  } else {
    bkey_.push_back('r');
    bkey_.append(v.raw);
  }
  const K128 h0 = key_of(KeyKind::bed, bkey_);
  K128 h = h0;
  const Bed3* b3 = nullptr;
  for (std::size_t n = 0;; ++n) {
    const auto it = beds_.find(h);
    if (it == beds_.end()) break;
    if (it->second.key == bkey_) {
      b3 = &it->second;
      break;
    }
    if (n >= probe_bound(beds_.size())) chain_limit();
    ++h.lo;
  }
  if (!b3) {
    if (!(h == h0)) ++collisions_;
    const bool reuse = !bfree_.empty();   // frugal: ISS-524  an id the sweep freed
    const AdtId bid = reuse ? bfree_.back() : nbeds_ + 1;
    b3 = &beds_.emplace(h, Bed3{bkey_, std::string(v.hospital), std::string(v.unit), std::string(v.id), bid}).first->second;
    if (reuse) bfree_.pop_back();
    else ++nbeds_;
  }
  if (ch) bmemo_.emplace(ch, BedMemo{std::string(v.input), v.seps, b3});
  return b3;
}

// frugal: ISS-502  a patient's placeholder visit: a visit id with no name (memo)
AdtId AdtState::placeholder_of(AdtId pk) {
  const std::uint32_t i = pk & kSeqMask;
  if (i >= ph_.size()) ph_.resize(i + 1, 0);
  if (!ph_[i]) ph_[i] = (2u << 30) | new_slot(KeyKind::visit, Key{});
  return ph_[i];
}

// ---- placements

void AdtState::open(AdtId pk, AdtId vk) {
  Key K = key(pk);
  ++K.n_open, K.xo = id_xor(K.xo, vk);
  kput(pk, K);
}
void AdtState::close(AdtId vk, const Entry& e) {
  place_.del(vk);
  Key K = key(e.patient);
  --K.n_open, K.xo = id_xor(K.xo, vk);
  kput(e.patient, K);
}
// the placement of visit vk goes to patient `to`; returns its visit id afterwards.
// frugal: ISS-503  F4 (owner 2026-11-23): a placeholder visit belongs to its patient, so a moved placeholder placement becomes `to`'s
// placeholder (same bed); when `to` already has a placeholder placement, the moved one ends (its bed freed) and the result is none.
AdtId AdtState::repoint(AdtId vk, Entry e, AdtId to) {
  if (e.patient == to) return vk;
  if (!e.placeholder) {
    close(vk, e);
    e.patient = to;
    place_.put(vk, e);
    open(to, vk);
    return vk;
  }
  const AdtId nk = placeholder_of(to);
  const AdtId* ov = occ_.get(e.bed);
  const bool indexed = ov && *ov == vk;
  if (indexed) occ_.del(e.bed);
  close(vk, e);
  if (place_.get(nk)) return AdtId{};
  e.patient = to;
  place_.put(nk, e);
  if (indexed) occ_.put(e.bed, nk);
  open(to, nk);
  return nk;
}
void AdtState::unindex(AdtId bk, AdtId vk) {
  if (const AdtId* v = occ_.get(bk); v && *v == vk) occ_.del(bk);
}

// the open visits of a patient into scratch_.
// frugal: ISS-528  two or more: ordered by visit ID text, shorter first (a placeholder, which has none, first; unique per patient), not by hash-map
// order, which depends on the library and on node order after a rollback
void AdtState::visits_of(AdtId pk) {
  scratch_.clear();
  const Key& K = key(pk);
  if (K.n_open == 0) return;
  if (K.n_open == 1) {
    scratch_.push_back(K.xo);
    return;
  }
  place_.each([&](AdtId k, const Entry& e) {
    if (e.patient == pk) scratch_.push_back(k);
  });
  std::sort(scratch_.begin(), scratch_.end(), [&](AdtId a, AdtId b) {   // by length, then bytes (a total order of the texts)
    const std::string_view x = visit_text(a, *place_.get(a)), y = visit_text(b, *place_.get(b));
    if (x.size() != y.size()) return x.size() < y.size();
    return !x.empty() && std::memcmp(x.data(), y.data(), x.size()) < 0;
  });
}

// frugal: ISS-526  the patient's surviving name changed from `old`: a merge row for each of its placements (prior_patient_id = old)
void AdtState::renamed_rows(AdtId pk, const Name* old) {
  if (!old || key(pk).cur == old) return;
  visits_of(pk);
  for (const AdtId v : scratch_) merge_row(v, *place_.get(v), cur_text(pk), old->text);
}

// frugal: ISS-502  a message with no visit ID: the patient's placement in this bed, else its only placement, else its placeholder visit.
// frugal: ISS-533  the placeholder memo as it is (none when not made yet: observe makes it only when it stores the placement)
AdtId AdtState::visit_less(AdtId pk, AdtId bk) {
  if (has_id(bk))
    if (const AdtId* ov = occ_.get(bk))
      if (const Entry* e = place_.get(*ov); e && e->patient == pk) return *ov;
  const Key& K = key(pk);
  if (K.n_open == 1) return K.xo;
  return ph_peek(pk);
}

void AdtState::end_row(AdtId vk, const Entry& e, Change ch, bool no_pid) {
  Row& r = next();
  r.change = ch;
  r.patient = cur_text(e.patient);
  r.own_bed = true, r.no_pid = no_pid;
  r.bed = {e.bed3->hospital, e.bed3->unit, e.bed3->id, e.raw ? &e.raw->text : &kEmpty};
  r.has_prior_bed = true;
  r.prior_bed_raw = e.raw ? std::string_view(e.raw->text) : std::string_view();
  r.visit_id = vid(vk, e);
  r.start_time = e.time;   // frugal: ISS-508  the time of the row that opened or last moved the stay
  stay_closed(vk, e);      // frugal: REQ-084
}

AdtState::Row& AdtState::merge_row(AdtId vk, const Entry& e, std::string_view patient, std::string_view prior) {
  Row& r = next();
  r.change = Change::merge;
  r.patient = patient;
  r.has_prior_patient = !prior.empty();
  r.prior_patient = prior;
  r.own_bed = true;
  r.bed = {e.bed3->hospital, e.bed3->unit, e.bed3->id, e.raw ? &e.raw->text : &kEmpty};
  r.visit_id = vid(vk, e);
  return r;
}

// frugal: ISS-510  the open stay of visit vk now carries another visit ID: a merge row names the one its earlier rows carried
// (prior_visit; empty: a placeholder visit)
void AdtState::rename_row(AdtId vk, const Entry& e, std::string_view prior_visit) {
  merge_row(vk, e, cur_text(e.patient), {}).prior_visit_id = prior_visit;
}

// Q2: another visit mapped to `bk` is displaced: its placement ends (an end row with its own bed and no text of the message)
// frugal: ISS-508  an inferred end: change 4; a unit-only bed counts unit_displaced
void AdtState::displace(AdtId bk, AdtId vk, Counts& c) {
  const AdtId* ov = occ_.get(bk);
  if (!ov || *ov == vk) return;
  const AdtId o = *ov;
  if (const Entry* oe = place_.get(o)) {
    const Entry e = *oe;
    end_row(o, e, Change::end_inferred, true);
    close(o, e);
    ++c.displaced;
    if (e.bed3->id.empty() && e.bed3->key[0] == 'd') ++c.unit_displaced;
  }
  occ_.del(bk);
}

// frugal: REQ-079
// frugal: ISS-476
// frugal: ISS-502  placements keyed by visit: one visit, one bed
std::span<const AdtState::Row> AdtState::observe(const Obs& o, Counts& c, bool displace_on) {
  nrows_ = 0;
  note(o);   // frugal: ISS-521
  if (o.bed.none()) {
    ++c.unchanged;
    return rows();
  }
  const Bed3* b3 = bed_lookup(o.bed);
  const AdtId bk = b3->bid;
  const std::string_view sel = visit_id(o);
  // frugal: ISS-505  no change: the bed's occupant is this patient (its surviving ID is the text sent) under this visit (its surviving
  // ID is the text sent; none sent: the occupant's visit is the one the no-visit rule picks). Any merge, ID change, new visit or other
  // patient makes a text differ and takes the full path.
  // frugal: ISS-542  the bed's occupant (visit ov, placement oe) is looked up once: no edit happens before the G4 check below
  const AdtId* ov = occ_.get(bk);
  const Entry* oe = ov ? place_.get(*ov) : nullptr;
  if (shortcut_ && oe && same(cur_text(oe->patient), o.patient) &&
      (sel.empty() || (!oe->placeholder && same(cur_text(*ov), sel)))) {
    ++c.unchanged;
    ++st_.shortcut;
    return rows();
  }
  // frugal: ISS-542  each name's hash once per observation (the stale check and intern share it)
  const K128 hp = key_of(KeyKind::patient, o.patient);
  const K128 hv = sel.empty() ? K128{} : key_of(KeyKind::visit, sel);
  // frugal: ISS-511  the common stale case first, with no visit lookup: another patient's observation older than the bed's
  // occupant from the same source (a replayed or late stream: every message would take the full path otherwise)
  if (displace_on && oe && older(o, *oe)) {
    const Name* pn = find_live_h(KeyKind::patient, hp, o.patient);   // frugal: REQ-084  a reader: the store on a miss
    const Name* vn = sel.empty() ? nullptr : find_live_h(KeyKind::visit, hv, sel);
    if ((!pn || key_of_name(*pn) != oe->patient) && !(vn && key_of_name(*vn) == *ov)) {
      ++c.stale;
      return rows();
    }
  }
  const AdtId pk = key_of_name(intern_h(KeyKind::patient, hp, o.patient));
  AdtId vk{}, pv{};   // pv: the patient's placeholder visit, placed, that the real visit vk re-keys
  bool ph = false;    // vk is the patient's placeholder visit (none: not made yet, ISS-533)
  const Entry* vp = nullptr;   // frugal: ISS-542  vk's placement (one lookup)
  if (!sel.empty()) {
    vk = key_of_name(intern_h(KeyKind::visit, hv, sel));
    vp = place_.get(vk);
    if (!vp && key(pk).n_open > 0)
      if (const AdtId p = ph_peek(pk); has_id(p) && place_.get(p)) pv = p;
  } else {
    vk = visit_less(pk, bk);
    ph = !has_id(vk) || vk == ph_peek(pk);
    if (has_id(vk)) vp = place_.get(vk);
  }
  // frugal: ISS-511  G4: an observation that would displace the bed's occupant but is older than the occupant's placement, from the
  // same source, is stale: no row, no state change (checked before any edit; across sources, or with a null time: arrival order)
  if (displace_on) {
    const AdtId at = has_id(pv) ? pv : vk;
    const Entry* ep = has_id(pv) ? place_.get(pv) : vp;
    if (!(ep && ep->patient == pk && ep->bed == bk))
      if (ov && *ov != at && oe && older(o, *oe)) {
        ++c.stale;
        return rows();
      }
  }
  if (has_id(pv)) {   // a real visit for a patient placed under its placeholder: re-key it
    // frugal: ISS-527  F-I9: a late message of the same source that would move the placeholder stay is stale before the re-key
    Entry e = *place_.get(pv);
    if (e.bed != bk && older(o, e)) {
      ++c.stale;
      return rows();
    }
    e.placeholder = false;
    place_.del(pv);
    place_.put(vk, e);
    if (const AdtId* ov = occ_.get(e.bed); ov && *ov == pv) occ_.put(e.bed, vk);
    Key K = key(pk);
    K.xo = id_xor(id_xor(K.xo, pv), vk);
    kput(pk, K);
    ++st_.rekeys;
    rename_row(vk, e, {});   // frugal: ISS-510  G11: the stay's rows so far carried no visit ID
  }
  std::optional<Entry> cur;
  if (has_id(pv)) vp = place_.get(vk);   // re-keyed above (ISS-542: else vp is vk's placement as looked up)
  if (vp) cur = *vp;
  if (cur) {
    if (cur->patient == pk && cur->bed == bk) {
      ++c.unchanged;
      return rows();
    }
    // a late message of the same source. frugal: ISS-527  F-I5: also before the end of a visit seen under another patient
    if (older(o, *cur)) {
      ++c.stale;
      return rows();
    }
  }
  if (cur && cur->patient != pk) {   // the visit was another patient's: its placement ends
    end_row(vk, *cur, Change::end_inferred, true);   // frugal: ISS-508
    unindex(cur->bed, vk);
    close(vk, *cur);
    ++st_.repatient;
    cur.reset();
  }
  const bool moved = cur.has_value();
  if (!has_id(vk)) vk = placeholder_of(pk);   // frugal: ISS-533  the placeholder becomes the visit: made now
  Entry ne = moved ? *cur : Entry{};
  if (moved) unindex(cur->bed, vk);
  if (displace_on) displace(bk, vk, c);
  else hold(bk, vk);   // frugal: ISS-529  for swap_end
  if (!o.account.empty()) ne.account = key_of_name(intern(KeyKind::account, o.account));
  ne.patient = pk;
  ne.bed = bk;
  ne.bed3 = b3;
  ne.raw = o.bed.raw.empty() ? nullptr : &intern(KeyKind::raw, o.bed.raw);
  ne.time = o.time;
  ne.msg = msg_;   // frugal: ISS-521
  ne.source = o.source;
  if (!moved) ne.placeholder = ph;
  if (o.reopen && !moved) [[unlikely]] reopen(vk, ne);   // frugal: REQ-084  an A13
  place_.put(vk, ne);
  if (!moved) {
    open(pk, vk);
    if (ph) ++st_.placeholders;
  }
  occ_.put(bk, vk);
  Row& r = next();
  r.change = moved ? Change::move : Change::start;
  r.patient = cur_text(pk);
  r.has_prior_bed = moved;
  if (moved && cur->raw) r.prior_bed_raw = cur->raw->text;
  r.visit_id = vid(vk, ne);
  return rows();
}

// frugal: ISS-476  A03 / A11: the visit's placement ends; the bed is PV1-3, else the stored one (own_bed)
std::span<const AdtState::Row> AdtState::end(const Obs& o, Counts& c) {
  nrows_ = 0;
  note(o);   // frugal: ISS-521
  const Name* pn = find_live(KeyKind::patient, o.patient);   // frugal: REQ-084  find_live: a reader asks the store on a miss
  const std::string_view sel = visit_id(o);
  AdtId vk{};
  // frugal: ISS-525  F-I2: a visit ID names the stay whatever PID-3 says (a dropped, never-placed PID-3 is no reason to keep it: the
  // rows are the same in every sweep mode); the patient is needed only without a visit ID and for the by-bed rule
  if (!sel.empty()) {
    if (const Name* vn = find_live(KeyKind::visit, sel)) vk = key_of_name(*vn);
  } else if (pn) {
    AdtId bk{};
    if (!o.bed.none()) bk = bed_lookup(o.bed)->bid;
    vk = visit_less(key_of_name(*pn), bk);
  }
  const Entry* ep = has_id(vk) ? place_.get(vk) : nullptr;
  bool by_bed = false;
  // frugal: ISS-512  G7: a visit ID with no placement (another visit ID than the placement's, or a placeholder): the patient's
  // placement in the PV1-3 bed ends (end_by_bed)
  if (!ep && pn && !sel.empty() && !o.bed.none())
    if (const AdtId* ov = occ_.get(bed_lookup(o.bed)->bid))
      if (const Entry* be = place_.get(*ov); be && be->patient == key_of_name(*pn)) vk = *ov, ep = be, by_bed = true;
  if (!ep) {
    ++c.unchanged;
    return rows();
  }
  const Entry e = *ep;
  if (older(o, e)) {
    ++c.stale;
    return rows();
  }
  if (by_bed) ++c.end_by_bed;
  Row& r = next();
  r.change = Change::end;
  r.patient = cur_text(e.patient);
  r.has_prior_bed = true;
  r.prior_bed_raw = e.raw ? std::string_view(e.raw->text) : std::string_view();
  if (o.bed.none()) r.own_bed = true, r.bed = {e.bed3->hospital, e.bed3->unit, e.bed3->id, e.raw ? &e.raw->text : &kEmpty};
  r.visit_id = vid(vk, e);   // the placement's visit (owner 2026-11-23: never the account)
  r.start_time = e.time;     // frugal: ISS-508
  unindex(e.bed, vk);
  close(vk, e);
  stay_closed(vk, e);   // frugal: REQ-084
  return rows();
}

void AdtState::reindex(std::string_view patient) {
  const Name* pn = find_live(KeyKind::patient, patient);
  if (!pn) return;
  visits_of(key_of_name(*pn));
  for (const AdtId v : scratch_)
    if (const Entry* e = place_.get(v); e && !occ_.get(e->bed)) occ_.put(e->bed, v);
}

// frugal: ISS-529  F-I7: an A17 with one pair (or a pair naming another bed) leaves the bed's earlier occupant placed but out of the
// bed index; it ends here (change 4, as a displacement) unless its patient is one of the swap's
std::span<const AdtState::Row> AdtState::swap_end(std::span<const std::string> swapped, Counts& c) {
  nrows_ = 0;
  for (const auto& [bk, v] : held_) {
    const Entry* ep = place_.get(v);
    if (!ep || ep->bed != bk) continue;   // moved by the swap's other pair, or ended
    bool in_swap = false;
    for (const std::string& s : swapped)
      if (const Name* n = find_live(KeyKind::patient, s); n && key_of_name(*n) == ep->patient) in_swap = true;
    if (in_swap) continue;
    const Entry e = *ep;
    end_row(v, e, Change::end_inferred, true);
    unindex(bk, v);
    close(v, e);
    ++c.displaced;
    if (e.bed3->id.empty() && e.bed3->key[0] == 'd') ++c.unit_displaced;
  }
  held_.clear();
  return rows();
}

// ---- merges (owner 2026-11-23: the surviving record wins)

// frugal: REQ-080
// frugal: ISS-477
// frugal: ISS-503  only the prior patient placed: its visits go to the survivor, placements stay in their beds, a merge row each. Both
// placed (owner correction 2026-11-23): the survivor keeps its bed(s), the prior's placements end (beds freed), one merge row each with
// the survivor's bed and the prior bed's raw text, merge_conflict.
std::span<const AdtState::Row> AdtState::merge_patient(std::string_view prior, std::string_view survivor, Counts& c) {
  nrows_ = 0;
  if (prior.empty() || survivor.empty() || prior == survivor) return rows();
  const Name& pn = intern(KeyKind::patient, prior);
  const Name& sn = intern(KeyKind::patient, survivor);
  const AdtId k0 = key_of_name(pn), k1 = key_of_name(sn);
  if (k0 == k1 && key(k0).cur == &sn) return rows();   // merged already
  ++st_.merges;
  // frugal: ISS-526  the survivor's surviving name before the merge: its stays' rows carried it
  const Name* old1 = key(k1).cur;
  if (k0 != k1 && key(k0).n_open > 0 && key(k1).n_open > 0) {
    visits_of(k1);
    const AdtId sv = scratch_.front();
    const Entry se = *place_.get(sv);
    visits_of(k0);
    for (const AdtId v : scratch_) {
      const Entry e = *place_.get(v);
      ++c.merge_conflict;
      end_row(v, e, Change::end_inferred, true);   // frugal: ISS-509  the ended stay's closing row (its own ids), then the merge row
      unindex(e.bed, v);
      close(v, e);
      merge_row(sv, se, sn.text, prior);
    }
    remap(k0, k1, &sn);
    renamed_rows(k1, old1);
    return rows();
  }
  visits_of(k0);
  if (k0 == k1) {   // a name of the group becomes the surviving one: its stays' rows carried the old one
    set_cur(k0, &sn);
    for (const AdtId v : scratch_) merge_row(v, *place_.get(v), sn.text, old1->text);
    return rows();
  }
  if (key(k0).n_open > 0 && key(k1).n_open == 0) {
    remap(k1, k0, &sn);   // the survivor's names join the prior id: no placement changes
    for (const AdtId v : scratch_) merge_row(v, *place_.get(v), sn.text, prior);
    return rows();
  }
  // the prior has no placement here (both placed: the conflict rule above); the survivor's stays get a merge row when its surviving
  // name changed
  renamed_rows(remap(k0, k1, &sn, key(k1).n_open == 0), old1);
  return rows();
}

// frugal: REQ-080
// frugal: ISS-503  an account merge follows MRG's surviving account; placements stay (their account is re-pointed)
std::span<const AdtState::Row> AdtState::merge_account(std::string_view prior, std::string_view survivor) {
  nrows_ = 0;
  merge_account_rows(prior, survivor);
  return rows();
}

void AdtState::merge_account_rows(std::string_view prior, std::string_view survivor) {
  if (prior.empty() || survivor.empty() || prior == survivor) return;
  const Name& pn = intern(KeyKind::account, prior);
  const Name& sn = intern(KeyKind::account, survivor);
  const AdtId k0 = key_of_name(pn), k1 = key_of_name(sn);
  ++st_.account_merges;
  // frugal: ISS-522  either slot may stay (fewer names move); the placements of the other are re-pointed
  const AdtId kept = remap(k0, k1, &sn, true);
  if (k0 != k1) {
    const AdtId gone = kept == k1 ? k0 : k1;
    scratch_.clear();
    place_.each([&](AdtId k, const Entry& e) {
      if (e.account == gone) scratch_.push_back(k);
    });
    for (const AdtId v : scratch_) {
      Entry e = *place_.get(v);
      e.account = kept;
      place_.put(v, e);
    }
  }
  // D15: a visit whose ID came from PID-18 (PV1-19 empty: the fallback) follows the surviving account: its names are merged and its
  // placement stays (otherwise the next message would be a new visit in the same bed, F6). frugal: ISS-510  G12: a placed visit
  // that changes its ID writes a merge row naming the ID its rows carried.
  // frugal: ISS-525  F-I3: when PID-18 is one of the site's visit ID sources, both visit names are interned and merged always (a
  // dropped or never-seen prior visit gets the alias too: the rows are the same in every sweep mode); otherwise never
  if (std::find(vsrc_.begin(), vsrc_.begin() + static_cast<std::ptrdiff_t>(nvsrc_), std::uint8_t{1}) !=
      vsrc_.begin() + static_cast<std::ptrdiff_t>(nvsrc_)) {
    const Name* vp = &intern(KeyKind::visit, prior);
    const Name& vs = intern(KeyKind::visit, survivor);
    const AdtId v0 = key_of_name(*vp), v1 = key_of_name(vs);
    const bool p0 = place_.get(v0) != nullptr, p1 = place_.get(v1) != nullptr;
    AdtId kept{};   // the placed visit whose ID becomes `survivor`
    std::string_view old;
    if (v0 == v1) {
      if (p0) kept = v0, old = cur_text(v0);
      set_cur(v0, &vs);
    } else if (p0 && !p1) {
      kept = v0, old = cur_text(v0);
      remap(v1, v0, &vs);
    } else if (!p0) {
      if (p1) kept = v1, old = cur_text(v1);
      remap(v0, v1, &vs, !p1);   // frugal: ISS-522  neither placed: either slot may stay
    }
    // both placed: two open visits, left as they are
    if (has_id(kept) && old != vs.text) rename_row(kept, *place_.get(kept), old);
  }
}

// frugal: REQ-080
// frugal: ISS-503  the prior visit merges into the surviving one: only the prior placed: its placement becomes the survivor's (same
// bed); both placed: the survivor keeps its bed, the prior's placement ends (merge_conflict, prior_bed_raw). A merge row.
std::span<const AdtState::Row> AdtState::merge_visit(std::string_view prior, std::string_view survivor, Counts& c) {
  nrows_ = 0;
  if (prior.empty() || survivor.empty() || prior == survivor) return rows();
  const Name& pn = intern(KeyKind::visit, prior);
  const Name& sn = intern(KeyKind::visit, survivor);
  const AdtId k0 = key_of_name(pn), k1 = key_of_name(sn);
  if (k0 == k1 && key(k0).cur == &sn) return rows();
  ++st_.visit_merges;
  std::optional<Entry> e0, e1;
  if (const Entry* e = place_.get(k0)) e0 = *e;
  if (const Entry* e = place_.get(k1)) e1 = *e;
  // frugal: ISS-510  prior_visit_id: the visit ID the stay's rows carried (the merged visit's, when the survivor keeps its ID)
  const std::string_view old0 = cur_text(k0), old1 = cur_text(k1);
  if (k0 == k1) {
    set_cur(k0, &sn);
    if (e0) merge_row(k0, *e0, cur_text(e0->patient), {}).prior_visit_id = old0;
  } else if (e0 && !e1) {
    remap(k1, k0, &sn);
    merge_row(k0, *e0, cur_text(e0->patient), {}).prior_visit_id = old0;
  } else if (e0 && e1) {
    ++c.merge_conflict;
    end_row(k0, *e0, Change::end_inferred, true);   // frugal: ISS-509  before the remap: the row carries the prior visit ID
    unindex(e0->bed, k0);
    close(k0, *e0);
    remap(k0, k1, &sn);
    merge_row(k1, *e1, cur_text(e1->patient), {}).prior_visit_id = old1 != sn.text ? old1 : old0;
  } else {
    remap(k0, k1, &sn, !e1);   // frugal: ISS-522  neither placed: either slot may stay
    if (e1 && old1 != sn.text) merge_row(k1, *e1, cur_text(e1->patient), {}).prior_visit_id = old1;
  }
  return rows();
}

// frugal: ISS-477  A44: the prior patient's placements with account `account` (empty: any) go to the survivor (merge rows)
// frugal: ISS-503  the one event that selects placements by account (owner 2026-11-24, X8)
std::span<const AdtState::Row> AdtState::move_account(std::string_view prior_patient, std::string_view account, std::string_view survivor,
                                                     std::string_view new_account, Counts& c) {
  nrows_ = 0;
  if (prior_patient.empty() || survivor.empty() || prior_patient == survivor) return rows();
  if (!account.empty() && !new_account.empty()) merge_account_rows(account, new_account);
  const Name* pn = find_live(KeyKind::patient, prior_patient);
  if (!pn) return rows();
  const AdtId k0 = key_of_name(*pn);
  const AdtId k1 = key_of_name(intern(KeyKind::patient, survivor));
  if (k0 == k1) return rows();
  AdtId ak{};
  if (!account.empty()) {
    const Name* an = find_live(KeyKind::account, account);
    if (!an) return rows();
    ak = key_of_name(*an);
  }
  visits_of(k0);
  for (const AdtId v : scratch_) {
    const Entry e = *place_.get(v);
    if (has_id(ak) && !(e.account == ak)) continue;
    ++st_.account_moves;
    const AdtId nv = repoint(v, e, k1);
    if (has_id(nv)) {
      merge_row(nv, *place_.get(nv), survivor, prior_patient);
      continue;
    }
    // F4: the survivor's own placeholder placement stays; the moved one ended (merge_conflict)
    ++c.merge_conflict;
    end_row(v, e, Change::end_inferred, true);   // frugal: ISS-509  the moved placement's closing row (its own ids), then the merge row
    const AdtId sv = placeholder_of(k1);
    merge_row(sv, *place_.get(sv), survivor, prior_patient);
  }
  return rows();
}

// ---- message marks

// frugal: ISS-504
// frugal: ISS-515  the sweep runs here, after commit(): between messages, with no undo record live
// frugal: ISS-524  also when the bed table and the bed cache have doubled (a stale or unchanged message looks its bed up too)
void AdtState::mark() {
  commit();   // the previous message's records are dropped here too
  if (++msg_ == 0) [[unlikely]] msg_ = 1, top_ep_ = {};   // frugal: ISS-521  0 is none; no saved pair may match a reused ordinal
  const bool nm = names_.size() >= sweep_at_, bd = beds_.size() + bmemo_.size() >= bsweep_at_;
  if (nm || bd) sweep(nm, bd);
  st_mark_ = st_;
  nrows_ = 0;
  held_.clear();
  etime_.reset();   // frugal: REQ-084  the message sets its time (msg_time)
  mbuf_.clear();    // frugal: REQ-084  the previous message's merges were drained after its commit (or dropped: a store throw)
}

// ---- the sweep (design .frugal/plans/adt-prune.md)

// frugal: ISS-515  drops what an ID text re-derives: a single entity (one name, its own identity) that no open placement holds (a
// patient with none, a visit with none, an account on none), a raw-location name no placement points to, an emptied key (a merge
// moved its names: P3) and a placeholder visit with no placement (X6). Never a group's name. Freed slots go on the free lists. A
// dropped ID seen again is interned again with the same identity and no placement, so the rows are the same. Every allocation comes
// first: a failed one skips the sweep (never needed for correctness). The next sweep starts when the name table has doubled.
// frugal: ISS-524  the beds only when the bed table and bed cache have doubled (a site's beds are reused: dropping the unoccupied
// ones at every name sweep would look them up again)
void AdtState::sweep(bool names, bool beds) {
  const auto t0 = std::chrono::steady_clock::now();
  prune_closed();   // frugal: REQ-084  first: what is left pins its names and beds
  miss_.clear();    // frugal: REQ-084  a reader asks the store again for a text it saw new before (the writer may have merged it)
  try {
    if (names) sweep_pass();
    if (beds) sweep_beds();
  } catch (const std::bad_alloc&) {
  }
  if (names) sweep_at_ = sweep_ == SweepMode::always ? 0 : std::max<std::size_t>(1, 2 * names_.size());
  if (beds) bsweep_at_ = sweep_ == SweepMode::always ? 0 : std::max<std::size_t>(1, 2 * (beds_.size() + bmemo_.size()));
  ++st_.sweeps;
  const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - t0).count();
  st_.sweep_ns_max = std::max<std::uint64_t>(st_.sweep_ns_max, static_cast<std::uint64_t>(ns));
}

// frugal: ISS-524  beds no placement and no bed index entry holds leave (P2 rule as for names: only one in its own hash slot with the
// next slot free); their ids go on a free list. The bed cache (recipe input -> bed, lossless) is cleared when a bed left (its entries
// may point to it) or when it holds more than twice the beds (many texts for the same beds). A dropped bed seen again is looked up
// again: the rows carry its texts, never its id, so they are the same.
void AdtState::sweep_beds() {
  bpin_.assign(std::size_t{nbeds_} + 1, 0);   // every allocation first
  bfree_.reserve(bfree_.size() + beds_.size());
  place_.each([&](AdtId, const Entry& e) { bpin_[e.bed] = 1; });
  occ_.each([&](AdtId b, const AdtId&) { bpin_[b] = 1; });
  closed_.each([&](AdtId, const Closed& c) { bpin_[c.e.bed] = 1; });   // frugal: REQ-084
  bool dropped = false;
  for (auto it = beds_.begin(); it != beds_.end();) {
    const Bed3& b = it->second;
    K128 nx = it->first;
    ++nx.lo;
    if (bpin_[b.bid] || !(it->first == key_of(KeyKind::bed, b.key)) || beds_.find(nx) != beds_.end()) {
      ++it;
      continue;
    }
    bfree_.push_back(b.bid);
    ++st_.beds_swept;
    dropped = true;
    it = beds_.erase(it);
  }
  if (dropped || bmemo_.size() > 2 * beds_.size()) bmemo_.clear();
}

// frugal: ISS-515  an entity slot back on its kind's free list (room reserved by sweep_pass: no allocation)
void AdtState::free_slot(AdtId k) {
  free_[k >> 30].push_back(k & kSeqMask);
  keys_[k >> 30].raw_free(k);
  ++st_.swept;
}

void AdtState::sweep_pass() {
  for (std::size_t kind = 1; kind < 4; ++kind) {   // every allocation first
    free_[kind].reserve(free_[kind].size() + keys_[kind].size());
    pin_[kind].assign(keys_[kind].slots(), 0);
  }
  rawpin_.clear();
  rawpin_.reserve(place_.size() + closed_.size());
  place_.each([&](AdtId v, const Entry& e) {
    pin_[2][v & kSeqMask] = 1;
    if (has_id(e.account)) pin_[3][e.account & kSeqMask] = 1;
    if (e.raw) rawpin_.push_back(e.raw);
  });
  closed_.each([&](AdtId v, const Closed& c) {   // frugal: REQ-084  a closed stay holds its visit, patient, account and raw name
    pin_[2][v & kSeqMask] = 1;
    pin_[1][c.e.patient & kSeqMask] = 1;
    if (has_id(c.e.account)) pin_[3][c.e.account & kSeqMask] = 1;
    if (c.e.raw) rawpin_.push_back(c.e.raw);
  });
  occ_.each([&](AdtId, const AdtId& v) { pin_[2][v & kSeqMask] = 1; });
  const std::less<const Name*> lt;
  std::sort(rawpin_.begin(), rawpin_.end(), lt);
  // nothing below allocates or throws
  for (auto it = names_.begin(); it != names_.end();) {
    const Name& n = it->second;
    const AdtId k = n.link.key;
    K128 own{};
    bool keep;
    if (!has_id(k)) {   // a raw location text
      keep = std::binary_search(rawpin_.begin(), rawpin_.end(), &n, lt);
      if (!keep) own = key_of(KeyKind::raw, n.text);
    } else {
      const Key* K = kget(k);
      const std::size_t kind = k >> 30, s = k & kSeqMask;
      keep = !K || K->head != &n || n.link.next ||                // a group's name
             (kind == 1 ? K->n_open != 0 || pin_[1][s] || (s < ph_.size() && ph_[s] && pin_[2][ph_[s] & kSeqMask])
                        : pin_[kind][s] != 0);                     // held by an open placement
      if (!keep) own = K->ident;
    }
    // P2: a collision chain has no tombstone: only a name in its own hash slot, with the next slot free, leaves
    if (!keep) {
      K128 nx = it->first;
      ++nx.lo;
      keep = !(it->first == own) || names_.find(nx) != names_.end();
    }
    if (keep) {
      ++it;
      continue;
    }
    if (has_id(k)) free_slot(k);
    else ++st_.swept;
    it = names_.erase(it);
  }
  for (AdtId& pv : ph_)   // X6: a placeholder visit with no placement (a memo: placeholder_of makes another)
    if (pv && !pin_[2][pv & kSeqMask]) free_slot(pv), pv = 0;
  for (std::uint32_t kind = 1; kind < 4; ++kind) {   // P3: an emptied key (no name maps to it), and nothing holds it
    const UndoVec<Key>& kv = keys_[kind];
    for (std::uint32_t s = 0; s < kv.slots(); ++s) {
      const Key* K = kv.get(s);
      if (!K || K->head || K->n_open || pin_[kind][s] || (kind == 1 && s < ph_.size() && ph_[s])) continue;
      free_slot((kind << 30) | s);
    }
  }
}

// frugal: ISS-521  the placement's start time is confirmed: the newest time of another message of its source has reached it
bool AdtState::confirmed(const Entry& e) const {
  if (e.source >= kSources) return false;
  const SrcTop& s = top_[e.source];
  if (s.m1 && s.m1 != e.msg) return s.t1 >= *e.time;
  return s.m2 && s.t2 >= *e.time;
}

// frugal: ISS-521  an observation's time joins its source's two newest (two different messages; the message's newest counts)
void AdtState::note(const Obs& o) noexcept {
  if (!o.time || o.source >= kSources) [[unlikely]] return;
  SrcTop& s = top_[o.source];
  const std::int64_t t = *o.time;
  if (s.m2 && t < s.t2) return;   // older than both (a late or replayed stream): nothing changes
  if (top_ep_[o.source] != msg_) top_save_[o.source] = s, top_ep_[o.source] = msg_;   // roll_back restores it
  if (s.m1 == msg_) {
    if (t > s.t1) s.t1 = t;
  } else if (s.m2 == msg_) {
    if (t > s.t2) s.t2 = t;
    if (s.t2 >= s.t1) std::swap(s.t1, s.t2), std::swap(s.m1, s.m2);
  } else if (!s.m1 || t >= s.t1) {
    s.t2 = s.t1, s.m2 = s.m1, s.t1 = t, s.m1 = msg_;
  } else if (!s.m2 || t >= s.t2) {
    s.t2 = t, s.m2 = msg_;
  }
}

// frugal: ISS-504
void AdtState::commit() {
  next_epoch();
  for (UndoVec<Key>& k : keys_) k.commit();
  place_.commit(), occ_.commit(), closed_.commit();
  nl_ = 0;
}

// frugal: ISS-504  allocates nothing and cannot throw
void AdtState::roll_back() noexcept {
  for (std::size_t i = nl_; i-- > 0;) lrec_[i].n->link = lrec_[i].l;
  nl_ = 0;
  for (std::size_t i = 0; i < kSources; ++i)   // frugal: ISS-521  a rolled-back message confirms nothing
    if (top_ep_[i] == msg_) top_[i] = top_save_[i], top_ep_[i] = 0;
  next_epoch();
  for (UndoVec<Key>& k : keys_) k.revert();
  place_.revert(), occ_.revert(), closed_.revert();
  st_ = st_mark_;
  nrows_ = 0;
  held_.clear();
  mbuf_.clear();   // frugal: REQ-084  a rolled-back message sends no merge
}

void AdtState::clear() {
  for (UndoVec<Key>& k : keys_) k.clear();
  for (auto& f : free_) f.clear();
  ph_.clear(), nbeds_ = 0, bfree_.clear();
  place_.clear(), occ_.clear(), closed_.clear(), etime_.reset();
  names_.clear(), beds_.clear(), bmemo_.clear();
  lrec_.clear(), nl_ = 0;
  st_ = st_mark_ = {};
  nrows_ = 0;
  held_.clear();
  sweep_at_ = bsweep_at_ = sweep_start();
  top_ = {}, top_ep_ = {};   // frugal: ISS-521
  miss_.clear(), mbuf_.clear();   // frugal: REQ-084  the store stays attached
}

// ---- closed stays and the snapshot (REQ-084, DES-059; plan .frugal/plans/concurrent-humming-giraffe.md, design 1)

static_assert(AdtSnapshot::kHashRule == kKeySeed, "AdtSnapshot::kHashRule names the identity seed of hash128.hpp");

// frugal: REQ-084  a stay that closed (a closing row): kept with the closing message's time (none: not kept, no window to judge)
void AdtState::stay_closed(AdtId vk, const Entry& e) {
  if (etime_) closed_.put(vk, Closed{e, *etime_});
}

// frugal: REQ-084  the newest MSH-7 the stale rule has seen (adt, pid sources; the obx source carries the OBR time)
std::optional<std::int64_t> AdtState::newest() const {
  std::optional<std::int64_t> n;
  for (std::size_t s = 0; s < 2; ++s)
    if (top_[s].m1 && (!n || top_[s].t1 > *n)) n = top_[s].t1;
  return n;
}
bool AdtState::in_window(const Closed& c) const {
  const std::optional<std::int64_t> n = newest();
  return !n || c.end >= *n - kClosedWindowNs;
}
// frugal: REQ-084  a closed stay an A13 can still reach: in the window, its patient not merged away, its visit still named (a placeholder:
// still its patient's placeholder)
bool AdtState::closed_live(AdtId vk, const Closed& c) const {
  if (!in_window(c)) return false;
  const Key* P = kget(c.e.patient);
  if (!P || !P->cur) return false;
  if (c.e.placeholder) return ph_peek(c.e.patient) == vk;
  const Key* V = kget(vk);
  return V && V->cur;
}
void AdtState::prune_closed() {
  closed_.erase_if([&](AdtId vk, const Closed& c) { return !closed_live(vk, c); });
}

// frugal: REQ-084  an A13 places a visit whose stay closed within the window, in the same bed, for the same patient: the stay is reopened
// (its time, the message that set it and its source come back), so its next closing row carries the start it would have had without the
// discharge. The A13's own row is unchanged (a start row: the ISS-517 consumer rule). Another bed: a move had there been no discharge, so
// today's start.
void AdtState::reopen(AdtId vk, Entry& ne) {
  const Closed* c = closed_.get(vk);
  if (!c || c->e.patient != ne.patient || c->e.bed != ne.bed || c->e.placeholder != ne.placeholder || !in_window(*c)) return;
  ne.time = c->e.time, ne.msg = c->e.msg, ne.source = c->e.source;
  closed_.del(vk);
}

namespace {
void bed_out(const AdtState::Bed3& b3, const std::string* raw, AdtSnapshot::Bed& o) {
  o.hospital = b3.hospital, o.unit = b3.unit, o.id = b3.id;
  o.raw = raw ? *raw : std::string();
}
[[noreturn]] void bad_snapshot(const char* what) { throw std::invalid_argument(std::string("adt snapshot: ") + what); }
}  // namespace

// frugal: REQ-084
// frugal: DES-059  groups (2+ names), open placements, live closed stays, the stale-rule times; ids become texts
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
  closed_.each([&](AdtId vk, const Closed& c) {
    if (!closed_live(vk, c)) return;   // pruned on export as in the sweep
    const Entry& e = c.e;
    AdtSnapshot::ClosedStay& p = s.closed.emplace_back();
    p.visit = std::string(visit_text(vk, e));
    p.patient = std::string(cur_text(e.patient));
    if (has_id(e.account)) p.account = std::string(cur_text(e.account));
    bed_out(*e.bed3, e.raw ? &e.raw->text : nullptr, p.bed);
    p.start_time_ns = e.time, p.end_time_ns = c.end, p.source = e.source, p.placeholder = e.placeholder;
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
  AdtStore* const r = reader_;   // frugal: REQ-084  the snapshot's names are not looked up in the store, its merges not sent
  reader_ = nullptr;
  try {
    import_into(s);
  } catch (...) {
    reader_ = r;
    clear();
    throw;
  }
  reader_ = r;
  mbuf_.clear();
}

// frugal: REQ-084  the message ordinal a restored placement gets. The stale rule asks only whether its time was set by its source's newest
// message (confirmed() then needs the second newest); that message is the only one whose time can exceed the second newest's, so the
// answer is the time test below. The source's newest message becomes ordinal 2, the second newest 1, any other 0; msg_ continues at 3.
std::uint32_t AdtState::synth_msg(const Entry& e) const {
  if (!e.time || e.source >= kSources) return 0;
  const SrcTop& t = top_[e.source];
  return t.m1 && (!t.m2 || *e.time > t.t2) ? 2u : 0u;
}

// frugal: REQ-084  a placement's or closed stay's ids from its texts: names interned (ID text compared on a hash collision, ISS-523 bound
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
  for (const AdtSnapshot::ClosedStay& c : s.closed) {
    Entry e;
    const AdtId vk = import_stay(c.patient, c.visit, c.account, c.bed, c.placeholder, e);
    e.time = c.start_time_ns, e.source = c.source;
    e.msg = synth_msg(e);
    closed_.put(vk, Closed{e, c.end_time_ns});
  }
  const std::uint64_t aliases = st_.aliases;   // one per merge of two entities, as the merges made them
  st_ = {};
  st_.aliases = aliases;
  st_mark_ = st_;
  commit();   // the import's records dropped: nothing to roll back to
}

// ---- the store hooks (REQ-084, DES-059; plan .frugal/plans/concurrent-humming-giraffe.md, design 2)

static_assert(static_cast<int>(KeyKind::patient) == AdtSnapshot::patient && static_cast<int>(KeyKind::visit) == AdtSnapshot::visit &&
                  static_cast<int>(KeyKind::account) == AdtSnapshot::account,
              "AdtSnapshot::Kind numbers the entity kinds as KeyKind");

// frugal: REQ-084
// frugal: DES-059  a reader's miss: a text in the negative memo is new; else find_group once. No group: memo (cleared past kMissCap).
// A group: installed (its names are not looked up again while it is), the memo cleared (the store has changed), the text found again.
// Inside a message: the install's edits are logged, so a message that fails takes it back; a find_group that throws fails the message.
const AdtState::Name* AdtState::store_find(KeyKind kind, K128 h, std::string_view t) {
  if (miss_.count(h)) return nullptr;
  grp_.kind = static_cast<std::uint8_t>(kind);
  grp_.surviving.clear(), grp_.aliases.clear();
  if (!reader_->find_group(static_cast<AdtSnapshot::Kind>(kind), t, grp_)) {
    if (miss_.size() >= kMissCap) miss_.clear();
    miss_.insert(h);
    return nullptr;
  }
  AdtStore* const r = reader_;   // the install's own interns are not looked up
  reader_ = nullptr;
  try {
    install_group(kind, grp_);
  } catch (...) {
    reader_ = r;
    throw;
  }
  reader_ = r;
  miss_.clear();
  return find_name_h(h, t);
}

// frugal: REQ-084  an entity a placement or a closed stay holds by its id (its slot must stay)
bool AdtState::held(KeyKind kind, AdtId k) const {
  if (kind == KeyKind::patient) return key(k).n_open != 0;
  if (kind == KeyKind::visit) return place_.get(k) != nullptr || closed_.get(k) != nullptr;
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
  for (const std::string& a : g.aliases) {
    const AdtId ka = key_of_name(*find_name(kind, a));
    if (ka != to && !held(kind, ka)) remap(ka, to, &sn);
  }
  set_cur(to, &sn);
}

}  // namespace hl7core::detail
