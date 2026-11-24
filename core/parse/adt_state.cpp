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

// frugal: ISS-501  a name's table slot: its hash, else (a collision: another text there) the next one
const AdtState::Name* AdtState::find_name(KeyKind kind, std::string_view t, K128* slot) const {
  K128 h = key_of(kind, t);
  for (;;) {
    const auto it = names_.find(h);
    if (it == names_.end()) {
      if (slot) *slot = h;
      return nullptr;
    }
    if (it->second.text == t) return &it->second;
    ++h.lo;   // a collision: the next slot
  }
}

// frugal: ISS-501  a name, interned when new: a new entity (a slot of its kind, its identity the hash of this first ID), its
// surviving and only name
AdtState::Name& AdtState::intern(KeyKind kind, std::string_view t) {
  K128 h;
  if (const Name* n = find_name(kind, t, &h)) return const_cast<Name&>(*n);
  const K128 ident = key_of(kind, t);
  if (!(h == ident)) ++collisions_;
  Name& n = names_.emplace(h, Name{std::string(t), Link{}}).first->second;
  if (kind != KeyKind::raw) {
    try {
      n.link.key = (static_cast<AdtId>(kind) << 30) | new_slot(kind, Key{&n, &n, 0, {}, ident});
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

void AdtState::set_link(Name& n, const Link& l) {
  bool logged = false;
  for (std::size_t i = 0; i < nl_ && !logged; ++i) logged = lrec_[i].n == &n;
  if (!logged) {
    if (nl_ == lrec_.size()) lrec_.emplace_back();
    lrec_[nl_++] = {&n, n.link};
  }
  n.link = l;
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
}

// frugal: ISS-503  every name of `from` maps to `to` (one table lookup per ID afterwards, no chain); `to`'s surviving name is `survivor`
void AdtState::remap(AdtId from, AdtId to, const Name* survivor) {
  if (from == to) {
    set_cur(to, survivor);
    return;
  }
  Key F = key(from), T = key(to);
  Name* last = nullptr;
  for (Name* n = F.head; n;) {
    Link l = link(*n);
    Name* nx = l.next;
    l.key = to;
    set_link(*n, l);
    last = n, n = nx;
    ++st_.aliases;
  }
  if (last) {
    Link l = link(*last);
    l.next = T.head;
    set_link(*last, l);
    T.head = F.head;
  }
  T.n_open += F.n_open, T.xo = id_xor(T.xo, F.xo), T.cur = survivor;
  F = Key{};
  kput(from, F);
  kput(to, T);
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
    for (;;) {
      const auto it = bmemo_.find(ch);
      if (it == bmemo_.end()) break;
      if (it->second.input == v.input && it->second.seps == v.seps) return it->second.b3;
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
  for (;;) {
    const auto it = beds_.find(h);
    if (it == beds_.end()) break;
    if (it->second.key == bkey_) {
      b3 = &it->second;
      break;
    }
    ++h.lo;
  }
  if (!b3) {
    if (!(h == h0)) ++collisions_;
    const AdtId bid = nbeds_ + 1;
    b3 = &beds_.emplace(h, Bed3{bkey_, std::string(v.hospital), std::string(v.unit), std::string(v.id), bid}).first->second;
    ++nbeds_;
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

// the open visits of a patient into scratch_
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
}

// frugal: ISS-502  a message with no visit ID: the patient's placement in this bed, else its only placement, else its placeholder visit
AdtId AdtState::visit_less(AdtId pk, AdtId bk) {
  if (has_id(bk))
    if (const AdtId* ov = occ_.get(bk))
      if (const Entry* e = place_.get(*ov); e && e->patient == pk) return *ov;
  const Key& K = key(pk);
  if (K.n_open == 1) return K.xo;
  return placeholder_of(pk);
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
  if (shortcut_)
    if (const AdtId* ov = occ_.get(bk))
      if (const Entry* e = place_.get(*ov); e && cur_text(e->patient) == o.patient &&
                                            (sel.empty() || (!e->placeholder && cur_text(*ov) == sel))) {
        ++c.unchanged;
        ++st_.shortcut;
        return rows();
      }
  // frugal: ISS-511  the common stale case first, with no visit lookup: another patient's observation older than the bed's
  // occupant from the same source (a replayed or late stream: every message would take the full path otherwise)
  if (displace_on)
    if (const AdtId* ov = occ_.get(bk))
      if (const Entry* oe = place_.get(*ov); oe && oe->source == o.source && o.time && oe->time && *o.time < *oe->time) {
        const Name* pn = find_name(KeyKind::patient, o.patient);
        const Name* vn = sel.empty() ? nullptr : find_name(KeyKind::visit, sel);
        if ((!pn || key_of_name(*pn) != oe->patient) && !(vn && key_of_name(*vn) == *ov)) {
          ++c.stale;
          return rows();
        }
      }
  const AdtId pk = key_of_name(intern(KeyKind::patient, o.patient));
  AdtId vk{}, pv{};   // pv: the patient's placeholder visit, placed, that the real visit vk re-keys
  bool ph = false;
  if (!sel.empty()) {
    vk = key_of_name(intern(KeyKind::visit, sel));
    if (!place_.get(vk) && key(pk).n_open > 0)
      if (const AdtId p = placeholder_of(pk); place_.get(p)) pv = p;
  } else {
    vk = visit_less(pk, bk);
    ph = vk == placeholder_of(pk);
  }
  // frugal: ISS-511  G4: an observation that would displace the bed's occupant but is older than the occupant's placement, from the
  // same source, is stale: no row, no state change (checked before any edit; across sources, or with a null time: arrival order)
  if (displace_on) {
    const AdtId at = has_id(pv) ? pv : vk;
    const Entry* ep = place_.get(at);
    if (!(ep && ep->patient == pk && ep->bed == bk))
      if (const AdtId* ov = occ_.get(bk); ov && *ov != at)
        if (const Entry* oe = place_.get(*ov); oe && oe->source == o.source && o.time && oe->time && *o.time < *oe->time) {
          ++c.stale;
          return rows();
        }
  }
  if (has_id(pv)) {   // a real visit for a patient placed under its placeholder: re-key it
    Entry e = *place_.get(pv);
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
  if (const Entry* ep = place_.get(vk)) cur = *ep;
  if (cur && cur->patient != pk) {   // the visit was another patient's: its placement ends
    end_row(vk, *cur, Change::end_inferred, true);   // frugal: ISS-508
    unindex(cur->bed, vk);
    close(vk, *cur);
    ++st_.repatient;
    cur.reset();
  }
  if (cur) {
    if (cur->bed == bk) {
      ++c.unchanged;
      return rows();
    }
    if (cur->source == o.source && o.time && cur->time && *o.time < *cur->time) {   // a late message of the same source
      ++c.stale;
      return rows();
    }
  }
  const bool moved = cur.has_value();
  Entry ne = moved ? *cur : Entry{};
  if (moved) unindex(cur->bed, vk);
  if (displace_on) displace(bk, vk, c);
  if (!o.account.empty()) ne.account = key_of_name(intern(KeyKind::account, o.account));
  ne.patient = pk;
  ne.bed = bk;
  ne.bed3 = b3;
  ne.raw = o.bed.raw.empty() ? nullptr : &intern(KeyKind::raw, o.bed.raw);
  ne.time = o.time;
  ne.source = o.source;
  if (!moved) ne.placeholder = ph;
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
  const Name* pn = find_name(KeyKind::patient, o.patient);
  const std::string_view sel = visit_id(o);
  AdtId vk{};
  if (pn && !sel.empty()) {
    if (const Name* vn = find_name(KeyKind::visit, sel)) vk = key_of_name(*vn);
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
  if (e.source == o.source && o.time && e.time && *o.time < *e.time) {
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
  return rows();
}

void AdtState::reindex(std::string_view patient) {
  const Name* pn = find_name(KeyKind::patient, patient);
  if (!pn) return;
  visits_of(key_of_name(*pn));
  for (const AdtId v : scratch_)
    if (const Entry* e = place_.get(v); e && !occ_.get(e->bed)) occ_.put(e->bed, v);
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
    return rows();
  }
  visits_of(k0);
  if (k0 == k1) {
    set_cur(k0, &sn);
  } else if (key(k0).n_open > 0 && key(k1).n_open == 0) {
    remap(k1, k0, &sn);   // the survivor's names join the prior id: no placement changes
  } else {
    remap(k0, k1, &sn);   // the prior has no placement here (both placed: the conflict rule above)
  }
  for (const AdtId v : scratch_) merge_row(v, *place_.get(v), sn.text, prior);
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
  remap(k0, k1, &sn);
  if (k0 != k1) {
    scratch_.clear();
    place_.each([&](AdtId k, const Entry& e) {
      if (e.account == k0) scratch_.push_back(k);
    });
    for (const AdtId v : scratch_) {
      Entry e = *place_.get(v);
      e.account = k1;
      place_.put(v, e);
    }
  }
  // D15: a visit whose ID came from PID-18 (PV1-19 empty: the fallback) follows the surviving account: its names are merged and its
  // placement stays (otherwise the next message would be a new visit in the same bed, F6). frugal: ISS-510  G12: a placed visit
  // that changes its ID writes a merge row naming the ID its rows carried
  if (const Name* vp = find_name(KeyKind::visit, prior)) {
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
      remap(v0, v1, &vs);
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
    remap(k0, k1, &sn);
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
  const Name* pn = find_name(KeyKind::patient, prior_patient);
  if (!pn) return rows();
  const AdtId k0 = key_of_name(*pn);
  const AdtId k1 = key_of_name(intern(KeyKind::patient, survivor));
  if (k0 == k1) return rows();
  AdtId ak{};
  if (!account.empty()) {
    const Name* an = find_name(KeyKind::account, account);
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
void AdtState::mark() {
  commit();   // the previous message's records are dropped here too
  if (names_.size() >= sweep_at_) sweep();
  st_mark_ = st_;
  nrows_ = 0;
}

// ---- the sweep (design .frugal/plans/adt-prune.md)

// frugal: ISS-515  drops what an ID text re-derives: a single entity (one name, its own identity) that no open placement holds (a
// patient with none, a visit with none, an account on none), a raw-location name no placement points to, an emptied key (a merge
// moved its names: P3) and a placeholder visit with no placement (X6). Never a group's name. Freed slots go on the free lists. A
// dropped ID seen again is interned again with the same identity and no placement, so the rows are the same. Every allocation comes
// first: a failed one skips the sweep (never needed for correctness). The next sweep starts when the name table has doubled.
void AdtState::sweep() {
  const auto t0 = std::chrono::steady_clock::now();
  try {
    sweep_pass();
  } catch (const std::bad_alloc&) {
  }
  sweep_at_ = sweep_ == SweepMode::always ? 0 : std::max<std::size_t>(1, 2 * names_.size());
  ++st_.sweeps;
  const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - t0).count();
  st_.sweep_ns_max = std::max<std::uint64_t>(st_.sweep_ns_max, static_cast<std::uint64_t>(ns));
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
  rawpin_.reserve(place_.size());
  place_.each([&](AdtId v, const Entry& e) {
    pin_[2][v & kSeqMask] = 1;
    if (has_id(e.account)) pin_[3][e.account & kSeqMask] = 1;
    if (e.raw) rawpin_.push_back(e.raw);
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
             (kind == 1 ? K->n_open != 0 || (s < ph_.size() && ph_[s] && pin_[2][ph_[s] & kSeqMask])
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

// frugal: ISS-504
void AdtState::commit() {
  for (UndoVec<Key>& k : keys_) k.commit();
  place_.commit(), occ_.commit();
  nl_ = 0;
}

// frugal: ISS-504  allocates nothing and cannot throw
void AdtState::roll_back() noexcept {
  for (std::size_t i = nl_; i-- > 0;) lrec_[i].n->link = lrec_[i].l;
  nl_ = 0;
  for (UndoVec<Key>& k : keys_) k.revert();
  place_.revert(), occ_.revert();
  st_ = st_mark_;
  nrows_ = 0;
}

void AdtState::clear() {
  for (UndoVec<Key>& k : keys_) k.clear();
  for (auto& f : free_) f.clear();
  ph_.clear(), nbeds_ = 0;
  place_.clear(), occ_.clear();
  names_.clear(), beds_.clear(), bmemo_.clear();
  lrec_.clear(), nl_ = 0;
  st_ = st_mark_ = {};
  nrows_ = 0;
  sweep_at_ = sweep_start();
}

}  // namespace hl7core::detail
