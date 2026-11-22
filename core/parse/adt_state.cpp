// The ADT state (adt_state.hpp; plan .frugal/plans/adt-mrg.md section 3). Every edit of a map is logged first (undo_), so a message
// that throws leaves the state as at its start (ISS-465 rule). Edits happen on changes only: an unchanged observation is one alias
// probe (none while no merge happened) and one lookup.
// frugal: ISS-476
#include "adt_state.hpp"

#include <utility>

namespace hl7core::detail {

// frugal: ISS-477  the chain prior -> survivor is followed to its root (the survivor of a merge is always unaliased, so the chain has
// no cycle; the hop bound only guards that rule)
std::string_view AdtState::root(const StrMap<std::string>& m, std::string_view id) {
  if (m.empty() || id.empty()) return id;
  for (std::size_t hops = 0; hops <= m.size(); ++hops) {
    const auto it = m.find(id);
    if (it == m.end()) return id;
    id = it->second;
  }
  return id;
}

StrMap<std::string>& AdtState::smap(Map m) {
  switch (m) {
    case Map::beds: return beds_;
    case Map::palias: return palias_;
    case Map::aalias: return aalias_;
    default: return valias_;
  }
}

AdtState::Row& AdtState::next() {
  if (nrows_ == rows_.size()) rows_.emplace_back();
  Row& r = rows_[nrows_++];
  r.change = Change::start;
  r.patient.clear(), r.prior_patient.clear(), r.prior_bed_raw.clear(), r.account.clear(), r.visit.clear();
  r.has_prior_patient = r.has_prior_bed = r.own_bed = r.no_pid = false;
  return r;
}

// frugal: ISS-476  storage reuse (owner 2026-11-22: no allocation per change in steady state): the undo log keeps its elements
// (their strings keep their capacity; n_undo_ counts the live ones), and an erased map node goes to a free list from which the
// next insert takes it (node handles: key and value strings keep their capacity), so a displacement (one erase, one insert)
// allocates nothing once the pools are warm.
// The next undo slot, filled by the caller and then committed (++n_undo_): a copy that throws leaves no half-written entry live.
AdtState::Undo& AdtState::push_undo(Map m, std::string_view k) {
  if (n_undo_ == undo_.size()) undo_.emplace_back();
  Undo& u = undo_[n_undo_];
  u.map = m;
  u.key.assign(k);
  u.had = false;
  return u;
}
void AdtState::save_cur(std::string_view k) {
  Undo& u = push_undo(Map::cur, k);
  if (const auto it = cur_.find(k); it != cur_.end()) u.entry = it->second, u.had = true;
  ++n_undo_;
}
void AdtState::save(Map m, std::string_view k) {
  const StrMap<std::string>& s = smap(m);
  Undo& u = push_undo(m, k);
  if (const auto it = s.find(k); it != s.end()) u.value = it->second, u.had = true;
  ++n_undo_;
}
AdtState::Entry& AdtState::upsert_cur(std::string_view k) {
  save_cur(k);
  if (const auto it = cur_.find(k); it != cur_.end()) return it->second;
  if (free_cur_.empty()) return cur_.emplace(std::string(k), Entry{}).first->second;
  auto nh = std::move(free_cur_.back());
  free_cur_.pop_back();
  nh.key().assign(k);
  return cur_.insert(std::move(nh)).position->second;
}
void AdtState::set_cur(std::string_view k, const Entry& e) { upsert_cur(k) = e; }
void AdtState::erase_cur(std::string_view k) {
  if (const auto it = cur_.find(k); it != cur_.end()) {
    save_cur(k);
    free_cur_.push_back(cur_.extract(it));
  }
}
void AdtState::set(Map m, std::string_view k, std::string_view v) {
  save(m, k);
  StrMap<std::string>& s = smap(m);
  if (const auto it = s.find(k); it != s.end()) {
    it->second.assign(v);
    return;
  }
  if (free_str_.empty()) {
    s.emplace(std::string(k), std::string(v));
    return;
  }
  auto nh = std::move(free_str_.back());
  free_str_.pop_back();
  nh.key().assign(k);
  nh.mapped().assign(v);
  s.insert(std::move(nh));
}
void AdtState::erase(Map m, std::string_view k) {
  StrMap<std::string>& s = smap(m);
  const auto it = s.find(k);
  if (it == s.end()) return;
  save(m, k);
  free_str_.push_back(s.extract(it));
}

void AdtState::roll_back() noexcept {
  for (std::size_t i = n_undo_; i-- > 0;) {   // cold: may allocate (a failure here is fatal, as in SiteLayer::roll_back)
    const Undo& u = undo_[i];
    if (u.map == Map::cur) {
      if (u.had) cur_.insert_or_assign(u.key, u.entry);
      else if (const auto it = cur_.find(u.key); it != cur_.end()) cur_.erase(it);
    } else {
      StrMap<std::string>& s = smap(u.map);
      if (u.had) s.insert_or_assign(u.key, u.value);
      else if (const auto it = s.find(u.key); it != s.end()) s.erase(it);
    }
  }
  n_undo_ = 0;
  nrows_ = 0;
}

void AdtState::clear() {
  cur_.clear(), beds_.clear(), palias_.clear(), aalias_.clear(), valias_.clear();
  free_cur_.clear(), free_str_.clear();
  n_undo_ = 0;
  nrows_ = 0;
}

// the bed index entry of `bed`, when it names `patient`
void AdtState::unindex(std::string_view bed, std::string_view patient) {
  if (const auto b = beds_.find(bed); b != beds_.end() && b->second == patient) erase(Map::beds, bed);
}

// Q2: another patient mapped to `bed` is displaced: its entry ends (an end row with its own bed and no text of the message)
void AdtState::displace(std::string_view bed, std::string_view patient, Counts& c) {
  const auto b = beds_.find(bed);
  if (b == beds_.end() || b->second == patient) return;
  std::string& occ = occ_;
  occ.assign(b->second);
  if (const auto oc = cur_.find(occ); oc != cur_.end()) {
    Row& r = next();
    r.change = Change::end;
    r.patient = occ;
    r.own_bed = r.no_pid = true;
    r.bed = oc->second.bed;
    r.has_prior_bed = true;
    r.prior_bed_raw = oc->second.bed.raw;
    r.account = oc->second.account;
    r.visit = oc->second.visit;
    erase_cur(occ);
    ++c.displaced;
  }
  erase(Map::beds, bed);
}

// frugal: REQ-079
// frugal: ISS-476
std::span<const AdtState::Row> AdtState::observe(const Obs& o, Counts& c, bool displace_on) {
  nrows_ = 0;
  if (o.bed.key.empty()) {
    ++c.unchanged;
    return rows();
  }
  const std::string_view p = patient(o.patient);
  const auto it = cur_.find(p);
  if (it != cur_.end()) {
    const Entry& e = it->second;
    if (e.bed.key == o.bed.key) {
      ++c.unchanged;
      return rows();
    }
    if (e.source == o.source && o.time && e.time && *o.time < *e.time) {   // a late message of the same source
      ++c.stale;
      return rows();
    }
  }
  pid_.assign(p);
  const bool moved = it != cur_.end();
  if (moved) {
    prior_raw_.assign(it->second.bed.raw);
    unindex(it->second.bed.key, pid_);
  }
  if (displace_on) displace(o.bed.key, pid_, c);
  Entry& e = upsert_cur(pid_);   // in place: the strings keep their capacity
  e.bed.key.assign(o.bed.key), e.bed.raw.assign(o.bed.raw), e.bed.hospital.assign(o.bed.hospital);
  e.bed.unit.assign(o.bed.unit), e.bed.id.assign(o.bed.id);
  e.account.assign(account(o.account));
  e.visit.assign(visit(o.visit));
  e.time = o.time;
  e.source = o.source;
  Row& r = next();
  r.change = moved ? Change::move : Change::start;
  r.patient = pid_;
  r.has_prior_bed = moved;
  if (moved) r.prior_bed_raw = prior_raw_;
  r.account = e.account;
  r.visit = e.visit;
  set(Map::beds, o.bed.key, pid_);
  return rows();
}

// frugal: ISS-476  A03 / A11: the bed is PV1-3, else the stored one (own_bed)
std::span<const AdtState::Row> AdtState::end(const Obs& o, Counts& c) {
  nrows_ = 0;
  pid_.assign(patient(o.patient));
  const auto it = cur_.find(pid_);
  if (it == cur_.end()) {
    ++c.unchanged;
    return rows();
  }
  const Entry& e = it->second;
  if (e.source == o.source && o.time && e.time && *o.time < *e.time) {
    ++c.stale;
    return rows();
  }
  Row& r = next();
  r.change = Change::end;
  r.patient = pid_;
  r.has_prior_bed = true;
  r.prior_bed_raw = e.bed.raw;
  if (o.bed.key.empty()) r.own_bed = true, r.bed = e.bed;
  const bool sent = !o.account.empty() || !o.visit.empty();
  r.account.assign(sent ? account(o.account) : std::string_view(e.account));
  r.visit.assign(sent ? visit(o.visit) : std::string_view(e.visit));
  unindex(e.bed.key, pid_);
  erase_cur(pid_);
  return rows();
}

void AdtState::reindex(std::string_view patient) {
  pid_.assign(this->patient(patient));
  if (const auto it = cur_.find(pid_); it != cur_.end() && beds_.find(it->second.bed.key) == beds_.end())
    set(Map::beds, it->second.bed.key, pid_);
}

// frugal: ISS-477  prior -> survivor in an alias map: the survivor is active again (its own alias, if any, is dropped: a merge back
// re-roots), the prior points at it
void AdtState::alias(Map m, std::string_view prior, std::string_view survivor) {
  const std::string pr(prior), sv(survivor);
  erase(m, sv);
  set(m, pr, sv);
}

// frugal: REQ-080
// frugal: ISS-477
std::span<const AdtState::Row> AdtState::merge_patient(std::string_view prior, std::string_view survivor, Counts& c) {
  nrows_ = 0;
  if (prior.empty() || survivor.empty() || prior == survivor) return rows();
  const std::string pr(prior), sv(survivor);
  alias(Map::palias, pr, sv);
  return move_account(pr, {}, sv, {}, c);
}

void AdtState::merge_account(std::string_view prior, std::string_view survivor) {
  if (prior.empty() || survivor.empty() || prior == survivor) return;
  const std::string pr(prior), sv(survivor);
  alias(Map::aalias, pr, sv);
  std::vector<std::string> keys;
  for (const auto& [k, e] : cur_)
    if (e.account == pr) keys.push_back(k);
  for (const std::string& k : keys) upsert_cur(k).account = sv;   // an existing key: logged, changed in place
}

void AdtState::merge_visit(std::string_view prior, std::string_view survivor) {
  if (prior.empty() || survivor.empty() || prior == survivor) return;
  const std::string pr(prior), sv(survivor);
  alias(Map::valias, pr, sv);
  std::vector<std::string> keys;
  for (const auto& [k, e] : cur_)
    if (e.visit == pr) keys.push_back(k);
  for (const std::string& k : keys) upsert_cur(k).visit = sv;
}

// frugal: ISS-477  the prior patient's entry moves to the survivor (A44: only when its account is `account`; empty: any). A merge row;
// a survivor with an entry of its own keeps its bed (merge_conflict) and the prior's bed is left (prior_bed_raw).
std::span<const AdtState::Row> AdtState::move_account(std::string_view prior_patient, std::string_view account, std::string_view survivor,
                                                     std::string_view new_account, Counts& c) {
  nrows_ = 0;
  if (prior_patient.empty() || survivor.empty() || prior_patient == survivor) return rows();
  const std::string pr(prior_patient), sv(survivor);
  if (!account.empty() && !new_account.empty()) merge_account(account, new_account);
  const auto pit = cur_.find(pr);
  if (pit == cur_.end()) return rows();
  if (!account.empty() && pit->second.account != this->account(account)) return rows();
  Entry pe = pit->second;
  unindex(pe.bed.key, pr);
  erase_cur(pr);
  Row& r = next();
  r.change = Change::merge;
  r.patient = sv;
  r.has_prior_patient = true;
  r.prior_patient = pr;
  r.own_bed = true;
  if (const auto sit = cur_.find(sv); sit != cur_.end()) {
    ++c.merge_conflict;
    r.bed = sit->second.bed;
    r.has_prior_bed = true;
    r.prior_bed_raw = pe.bed.raw;
    r.account = sit->second.account;
    r.visit = sit->second.visit;
    return rows();
  }
  r.bed = pe.bed;
  r.account = pe.account;
  r.visit = pe.visit;
  if (beds_.find(pe.bed.key) == beds_.end()) set(Map::beds, pe.bed.key, sv);
  set_cur(sv, std::move(pe));
  return rows();
}

}  // namespace hl7core::detail
