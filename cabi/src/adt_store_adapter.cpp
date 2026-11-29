// The ADT store adapter of the C ABI (REQ-084, DES-059; ABI 10): see adt_store_adapter.hpp.
// frugal: REQ-084
#include "adt_store_adapter.hpp"

#include <new>
#include <stdexcept>
#include <utility>

#include "hl7core/parse/extract.hpp"
#include "hl7core/parse/session.hpp"

namespace hl7c_detail {
namespace {

hl7c_status ok() { return {HL7C_OK, -1}; }
hl7c_status err(int32_t code, std::int64_t pos) { return {code, pos}; }

void store_check(std::int32_t rc) {
  if (rc != HL7C_OK) throw StoreFailure(rc);
}

hl7c_text text_of(std::string_view s) { return {s.data(), static_cast<int64_t>(s.size())}; }

// a text from the store into `out`: false for a negative length or a NULL pointer with a length
bool read_text(const hl7c_text& t, std::string& out) {
  if (t.len < 0 || (t.len > 0 && !t.ptr)) return false;
  out.assign(t.ptr ? t.ptr : "", static_cast<std::size_t>(t.len));
  return true;
}

void position_of(const hl7core::AdtSnapshot::Position& p, hl7c_adt_position& o) {
  o = hl7c_adt_position{};
  o.committed = p.source_offset.has_value();
  o.source_offset = p.source_offset.value_or(0);
  o.has_msh_time = p.msh_time_ns.has_value();
  o.msh_time_ns = p.msh_time_ns.value_or(0);
  o.control_id = text_of(p.control_id);
  o.seq = p.seq;   // frugal: REQ-084
}

hl7c_adt_bed bed_of(const hl7core::AdtSnapshot::Bed& b) { return {text_of(b.hospital), text_of(b.unit), text_of(b.id), text_of(b.raw)}; }

bool read_bed(const hl7c_adt_bed& b, hl7core::AdtSnapshot::Bed& o) {
  return read_text(b.hospital, o.hospital) && read_text(b.unit, o.unit) && read_text(b.id, o.id) && read_text(b.raw, o.raw);
}

// frugal: ISS-551  the fold stream's records: the message begun last (in the meta) and one sender
void last_of(const std::optional<hl7core::TimeStreamState::Last>& l, hl7c_adt_time_last& o) {
  o = hl7c_adt_time_last{};
  if (!l) return;
  o.present = 1;
  o.outcome = l->outcome;
  o.flags = (l->have ? HL7C_ADT_LAST_HAVE : 0) | (l->near ? HL7C_ADT_LAST_NEAR : 0) | (l->fold ? HL7C_ADT_LAST_FOLD : 0) |
            (l->pre_have ? HL7C_ADT_LAST_PRE_HAVE : 0) | (l->pre_second ? HL7C_ADT_LAST_PRE_SECOND : 0);
  o.fold_seconds = l->fold_seconds;
  o.msh3 = text_of(l->msh3), o.msh4 = text_of(l->msh4), o.msh7 = text_of(l->msh7), o.msh10 = text_of(l->msh10);
  o.a_ns = l->a_ns, o.first_ns = l->first_ns, o.pre_ns = l->pre_ns, o.pre_s = l->pre_s;
}
// false: a bad text or an outcome outside 0..255
bool read_last(const hl7c_adt_time_last& t, std::optional<hl7core::TimeStreamState::Last>& out) {
  out.reset();
  if (!t.present) return true;
  if (t.outcome < 0 || t.outcome > 255) return false;
  hl7core::TimeStreamState::Last l;
  if (!read_text(t.msh3, l.msh3) || !read_text(t.msh4, l.msh4) || !read_text(t.msh7, l.msh7) || !read_text(t.msh10, l.msh10))
    return false;
  l.outcome = static_cast<std::uint8_t>(t.outcome);
  l.have = t.flags & HL7C_ADT_LAST_HAVE, l.near = t.flags & HL7C_ADT_LAST_NEAR, l.fold = t.flags & HL7C_ADT_LAST_FOLD;
  l.pre_have = t.flags & HL7C_ADT_LAST_PRE_HAVE, l.pre_second = t.flags & HL7C_ADT_LAST_PRE_SECOND;
  l.fold_seconds = t.fold_seconds;
  l.a_ns = t.a_ns, l.first_ns = t.first_ns, l.pre_ns = t.pre_ns, l.pre_s = t.pre_s;
  out = std::move(l);
  return true;
}
hl7c_adt_time time_of(const hl7core::TimeStreamState::Sender& s) {
  hl7c_adt_time c{};
  c.msh3 = text_of(s.msh3), c.msh4 = text_of(s.msh4);
  c.flags = (s.anchored ? HL7C_ADT_TIME_ANCHORED : 0) | (s.sticky ? HL7C_ADT_TIME_STICKY : 0) |
            (s.content_second ? HL7C_ADT_TIME_CONTENT_SECOND : 0);
  c.last_ns = s.last_ns, c.sticky_s = s.sticky_s, c.delay_ns = s.delay_ns, c.delay_at_ns = s.delay_at_ns;
  c.gap_ns = s.gap_ns, c.gap_at_ns = s.gap_at_ns, c.content_ns = s.content_ns, c.content_s = s.content_s;
  return c;
}

bool valid_kind(std::int32_t k) { return k >= HL7C_ADT_PATIENT && k <= HL7C_ADT_ACCOUNT; }
bool valid_source(std::int32_t s) { return s >= 0 && s <= 255; }
static_assert(HL7C_ADT_PATIENT == hl7core::AdtSnapshot::patient && HL7C_ADT_VISIT == hl7core::AdtSnapshot::visit &&
              HL7C_ADT_ACCOUNT == hl7core::AdtSnapshot::account);
static_assert(HL7C_ADT_WRITER == static_cast<int>(hl7core::AdtStoreRole::writer) &&
              HL7C_ADT_READER == static_cast<int>(hl7core::AdtStoreRole::reader));

// frugal: REQ-084  the library's side of load / find_group / find_closed (hl7c_adt_sink): records copied into a snapshot (load), one
// group (find_group) or one closed stay (find_closed). A failed call is remembered (failed), so a store that ignores it still fails
// the call.
struct Sink {
  hl7core::AdtSnapshot* snap = nullptr;           // load
  hl7core::AdtSnapshot::Group* group = nullptr;   // find_group
  hl7core::AdtClosedStay* closed = nullptr;       // find_closed
  std::int32_t want_kind = 0;
  bool meta = false;
  int groups = 0, closeds = 0;
  std::int32_t failed = HL7C_OK;
};

template <class F>
std::int32_t sink_call(void* lib, F&& f) noexcept {
  Sink& k = *static_cast<Sink*>(lib);
  if (k.failed != HL7C_OK) return k.failed;
  try {
    k.failed = f(k);
  } catch (const std::bad_alloc&) {
    k.failed = HL7C_E_NOMEM;
  } catch (...) {
    k.failed = HL7C_E_INTERNAL;
  }
  return k.failed;
}

std::int32_t sink_meta(void* lib, const hl7c_adt_meta* m) {
  return sink_call(lib, [&](Sink& k) -> std::int32_t {
    if (!m || !k.snap || k.meta) return HL7C_E_ARG;
    hl7core::AdtSnapshot& s = *k.snap;
    if (m->visit_id_source_count > 0 && !m->visit_id_sources) return HL7C_E_ARG;
    s.format_version = m->format_version;
    s.hash_rule = m->hash_rule;
    s.visit_id_sources.assign(m->visit_id_sources, m->visit_id_sources + m->visit_id_source_count);
    const hl7c_adt_position& p = m->position;
    s.position = {};
    if (p.committed) s.position.source_offset = p.source_offset;
    if (p.has_msh_time) s.position.msh_time_ns = p.msh_time_ns;
    s.position.seq = p.seq;
    if (!read_text(p.control_id, s.position.control_id)) return HL7C_E_ARG;
    if (!read_last(m->time_last, s.time.last)) return HL7C_E_ARG;   // frugal: ISS-551
    k.meta = true;
    return HL7C_OK;
  });
}

std::int32_t sink_group(void* lib, const hl7c_adt_group* g) {
  return sink_call(lib, [&](Sink& k) -> std::int32_t {
    if (!g || !valid_kind(g->kind) || g->alias_count < 0 || (g->alias_count > 0 && !g->aliases)) return HL7C_E_ARG;
    hl7core::AdtSnapshot::Group out;
    if (k.snap) {
      if (!k.meta) return HL7C_E_ARG;
    } else if (!k.group || ++k.groups > 1 || g->kind != k.want_kind) {
      return HL7C_E_ARG;
    }
    out.kind = static_cast<std::uint8_t>(g->kind);
    if (!read_text(g->surviving, out.surviving)) return HL7C_E_ARG;
    out.aliases.resize(static_cast<std::size_t>(g->alias_count));
    for (std::size_t i = 0; i < out.aliases.size(); ++i)
      if (!read_text(g->aliases[i], out.aliases[i])) return HL7C_E_ARG;
    if (k.snap) k.snap->groups.push_back(std::move(out));
    else *k.group = std::move(out);
    return HL7C_OK;
  });
}

std::int32_t sink_placement(void* lib, const hl7c_adt_placement* p) {
  return sink_call(lib, [&](Sink& k) -> std::int32_t {
    if (!p || !k.snap || !k.meta || !valid_source(p->source)) return HL7C_E_ARG;
    hl7core::AdtSnapshot::Placement o;
    if (!read_text(p->visit, o.visit) || !read_text(p->patient, o.patient) || !read_text(p->account, o.account) || !read_bed(p->bed, o.bed))
      return HL7C_E_ARG;
    if (p->has_time) o.time_ns = p->time_ns;
    o.source = static_cast<std::uint8_t>(p->source);
    o.placeholder = p->placeholder != 0;
    o.indexed = p->indexed != 0;
    k.snap->placements.push_back(std::move(o));
    return HL7C_OK;
  });
}

// frugal: REQ-084  find_closed's one row, a stay (a load pushes none: closed stays are not in the checkpoint; a tombstone is "none",
// which the store says with found 0)
std::int32_t sink_closed(void* lib, const hl7c_adt_closed* c) {
  return sink_call(lib, [&](Sink& k) -> std::int32_t {
    if (!c || !k.closed || ++k.closeds > 1 || !valid_source(c->source) || c->tombstone) return HL7C_E_ARG;
    hl7core::AdtClosedStay& o = *k.closed;
    if (!read_text(c->visit, o.visit) || !read_text(c->patient, o.patient) || !read_text(c->account, o.account) || !read_bed(c->bed, o.bed))
      return HL7C_E_ARG;
    o.start_time_ns.reset();
    if (c->has_start_time) o.start_time_ns = c->start_time_ns;
    o.end_time_ns = c->end_time_ns;
    o.source = static_cast<std::uint8_t>(c->source);
    o.placeholder = c->placeholder != 0;
    o.seq = c->seq, o.tombstone = false;
    return HL7C_OK;
  });
}

std::int32_t sink_top(void* lib, const hl7c_adt_top* t) {
  return sink_call(lib, [&](Sink& k) -> std::int32_t {
    if (!t || !k.snap || !k.meta || !valid_source(t->source)) return HL7C_E_ARG;
    auto& tops = k.snap->tops;
    const auto i = static_cast<std::size_t>(t->source);
    if (tops.size() <= i) tops.resize(i + 1);
    tops[i] = {};
    if (t->has_t1) tops[i].t1 = t->t1;
    if (t->has_t2) tops[i].t2 = t->t2;
    return HL7C_OK;
  });
}

// frugal: REQ-084
// frugal: ISS-551  one fold-stream sender of a load
std::int32_t sink_time(void* lib, const hl7c_adt_time* t) {
  return sink_call(lib, [&](Sink& k) -> std::int32_t {
    if (!t || !k.snap || !k.meta) return HL7C_E_ARG;
    hl7core::TimeStreamState::Sender o;
    if (!read_text(t->msh3, o.msh3) || !read_text(t->msh4, o.msh4)) return HL7C_E_ARG;
    o.anchored = t->flags & HL7C_ADT_TIME_ANCHORED, o.sticky = t->flags & HL7C_ADT_TIME_STICKY;
    o.content_second = t->flags & HL7C_ADT_TIME_CONTENT_SECOND;
    o.last_ns = t->last_ns, o.sticky_s = t->sticky_s, o.delay_ns = t->delay_ns, o.delay_at_ns = t->delay_at_ns;
    o.gap_ns = t->gap_ns, o.gap_at_ns = t->gap_at_ns, o.content_ns = t->content_ns, o.content_s = t->content_s;
    k.snap->time.senders.push_back(std::move(o));
    return HL7C_OK;
  });
}

hl7c_adt_sink sink_table(Sink* k) { return {k, sink_meta, sink_group, sink_placement, sink_closed, sink_top, sink_time}; }

// after the store's load / find_group returned rc: the sink's own failure first (an allocation failure as std::bad_alloc), then rc
void sink_done(const Sink& k, std::int32_t rc) {
  if (k.failed == HL7C_E_NOMEM) throw std::bad_alloc();
  store_check(k.failed);
  store_check(rc);
}

// a table the library accepts: the ABI 10 size at least, every callback set
bool valid_store(const hl7c_adt_store& v) {
  return v.size >= sizeof(hl7c_adt_store) && v.save_begin && v.put_group && v.put_placement && v.put_top && v.save_end && v.load &&
         v.find_group && v.put_merge && v.put_closed && v.find_closed && v.rollback_closed && v.put_time &&
         v.rollback_groups;
}

hl7c_adt_closed closed_of(const hl7core::AdtClosedStay& p) {
  hl7c_adt_closed c{};
  c.visit = text_of(p.visit), c.patient = text_of(p.patient), c.account = text_of(p.account), c.bed = bed_of(p.bed);
  c.start_time_ns = p.start_time_ns.value_or(0), c.has_start_time = p.start_time_ns.has_value();
  c.end_time_ns = p.end_time_ns, c.source = p.source, c.placeholder = p.placeholder;
  c.tombstone = p.tombstone, c.seq = p.seq;
  return c;
}

template <class X>
hl7c_status attach_impl(X& x, std::unique_ptr<CAdtStore>& slot, const hl7c_adt_store* store, const char* feed, int64_t feed_len,
                        int32_t role, uint64_t checkpoint_every) {
  if (!store) {
    x.attach_adt_store(nullptr, std::string(), hl7core::AdtStoreRole::writer, 0);
    slot.reset();
    return ok();
  }
  if (!valid_store(*store)) return err(HL7C_E_ARG, 1);
  if (!feed) return err(HL7C_E_ARG, 2);
  if (role != HL7C_ADT_WRITER && role != HL7C_ADT_READER) return err(HL7C_E_ARG, 4);
  auto a = std::make_unique<CAdtStore>(*store);
  const std::string_view f = feed_len < 0 ? std::string_view(feed) : std::string_view(feed, static_cast<std::size_t>(feed_len));
  x.attach_adt_store(a.get(), std::string(f), static_cast<hl7core::AdtStoreRole>(role), checkpoint_every);
  slot = std::move(a);
  return ok();
}

// a checkpoint core rejects on import (std::invalid_argument; AdtChainLimit, a std::length_error) -> HL7C_E_STORE, -1
template <class X>
hl7c_status load_impl(X& x, bool attached, int32_t* loaded) {
  if (loaded) *loaded = 0;
  if (!attached) return err(HL7C_E_ARG, 0);
  bool got = false;
  try {
    got = x.adt_load();
  } catch (const std::logic_error&) {
    return err(HL7C_E_STORE, -1);
  }
  if (loaded) *loaded = got ? 1 : 0;
  return ok();
}

template <class X>
hl7c_status position_impl(const X& x, std::string& keep, hl7c_adt_position* out) {
  if (!out) return err(HL7C_E_ARG, 1);
  *out = hl7c_adt_position{};
  hl7core::AdtSnapshot s;
  x.adt_export(s);
  keep = std::move(s.position.control_id);
  s.position.control_id.clear();
  position_of(s.position, *out);
  out->control_id = text_of(keep);
  return ok();
}

}  // namespace

// frugal: REQ-084
void CAdtStore::save(std::string_view feed, const hl7core::AdtSnapshot& s, std::int64_t closed_before_ns) {
  hl7c_adt_meta m{};
  m.format_version = s.format_version;
  m.visit_id_source_count = static_cast<std::uint32_t>(s.visit_id_sources.size());
  m.hash_rule = s.hash_rule;
  m.visit_id_sources = s.visit_id_sources.data();
  position_of(s.position, m.position);
  last_of(s.time.last, m.time_last);   // frugal: ISS-551
  store_check(v_.save_begin(v_.ctx, feed.data(), static_cast<int64_t>(feed.size()), &m, closed_before_ns));
  try {
    for (const auto& g : s.groups) {
      const hl7c_adt_group cg = group_of(g.kind, g.surviving, g.aliases);
      store_check(v_.put_group(v_.ctx, &cg));
    }
    for (const auto& p : s.placements) {
      hl7c_adt_placement c{};
      c.visit = text_of(p.visit), c.patient = text_of(p.patient), c.account = text_of(p.account), c.bed = bed_of(p.bed);
      c.time_ns = p.time_ns.value_or(0), c.has_time = p.time_ns.has_value();
      c.source = p.source, c.placeholder = p.placeholder, c.indexed = p.indexed;
      store_check(v_.put_placement(v_.ctx, &c));
    }
    for (std::size_t i = 0; i < s.tops.size(); ++i) {
      hl7c_adt_top c{};
      c.source = static_cast<int32_t>(i);
      c.has_t1 = s.tops[i].t1.has_value(), c.t1 = s.tops[i].t1.value_or(0);
      c.has_t2 = s.tops[i].t2.has_value(), c.t2 = s.tops[i].t2.value_or(0);
      store_check(v_.put_top(v_.ctx, &c));
    }
    for (const auto& t : s.time.senders) {   // frugal: ISS-551
      const hl7c_adt_time c = time_of(t);
      store_check(v_.put_time(v_.ctx, &c));
    }
  } catch (...) {
    v_.save_end(v_.ctx, 0);   // the store discards the partial save; the first failure is reported
    throw;
  }
  store_check(v_.save_end(v_.ctx, 1));
}

// frugal: REQ-084
bool CAdtStore::load(std::string_view feed, hl7core::AdtSnapshot& s) {
  s = hl7core::AdtSnapshot{};
  Sink k;
  k.snap = &s;
  const hl7c_adt_sink sink = sink_table(&k);
  int32_t found = 0;
  sink_done(k, v_.load(v_.ctx, feed.data(), static_cast<int64_t>(feed.size()), &sink, &found));
  if (!found) return false;
  if (!k.meta) throw StoreFailure(HL7C_E_ARG);   // a checkpoint without its header
  return true;
}

// frugal: REQ-084
bool CAdtStore::find_group(hl7core::AdtSnapshot::Kind kind, std::string_view text, hl7core::AdtSnapshot::Group& g) {
  Sink k;
  k.group = &g;
  k.want_kind = kind;
  const hl7c_adt_sink sink = sink_table(&k);
  int32_t found = 0;
  sink_done(k, v_.find_group(v_.ctx, kind, text.data(), static_cast<int64_t>(text.size()), &sink, &found));
  if (!found) return false;
  if (k.groups != 1) throw StoreFailure(HL7C_E_ARG);   // found, but no group pushed
  return true;
}

// frugal: REQ-084
// frugal: ISS-552  with the writer's feed and the commit sequence (the store versions the group changes by them)
void CAdtStore::put_merge(std::string_view feed, std::uint64_t seq, hl7core::AdtSnapshot::Kind kind, std::string_view surviving,
                          const std::vector<std::string>& aliases) {
  const hl7c_adt_group g = group_of(kind, surviving, aliases);
  store_check(v_.put_merge(v_.ctx, feed.data(), static_cast<int64_t>(feed.size()), seq, kind, g.surviving.ptr, g.surviving.len,
                           g.aliases, g.alias_count));
}

// frugal: REQ-084
void CAdtStore::put_closed(std::string_view feed, const hl7core::AdtClosedStay& c) {
  const hl7c_adt_closed cc = closed_of(c);
  store_check(v_.put_closed(v_.ctx, feed.data(), static_cast<int64_t>(feed.size()), &cc));
}

// frugal: REQ-084
bool CAdtStore::find_closed(std::string_view feed, bool placeholder, std::string_view key, hl7core::AdtClosedStay& c) {
  Sink k;
  k.closed = &c;
  const hl7c_adt_sink sink = sink_table(&k);
  int32_t found = 0;
  sink_done(k, v_.find_closed(v_.ctx, feed.data(), static_cast<int64_t>(feed.size()), placeholder ? 1 : 0, key.data(),
                              static_cast<int64_t>(key.size()), &sink, &found));
  if (!found) return false;
  if (k.closeds != 1) throw StoreFailure(HL7C_E_ARG);   // found, but no row pushed
  return true;
}

// frugal: REQ-084
void CAdtStore::rollback_closed(std::string_view feed, std::uint64_t after_seq) {
  store_check(v_.rollback_closed(v_.ctx, feed.data(), static_cast<int64_t>(feed.size()), after_seq));
}

// frugal: ISS-552
void CAdtStore::rollback_groups(std::string_view feed, std::uint64_t after_seq) {
  store_check(v_.rollback_groups(v_.ctx, feed.data(), static_cast<int64_t>(feed.size()), after_seq));
}

hl7c_adt_group CAdtStore::group_of(std::uint8_t kind, std::string_view surviving, const std::vector<std::string>& aliases) {
  texts_.clear();
  for (const std::string& a : aliases) texts_.push_back(text_of(a));
  return {kind, 0, text_of(surviving), texts_.data(), static_cast<int64_t>(texts_.size())};
}

// frugal: REQ-084
hl7c_status adt_attach(hl7core::Session& x, std::unique_ptr<CAdtStore>& slot, const hl7c_adt_store* store, const char* feed,
                       int64_t feed_len, int32_t role, uint64_t checkpoint_every) {
  return attach_impl(x, slot, store, feed, feed_len, role, checkpoint_every);
}
hl7c_status adt_attach(hl7core::ParsePlanExtractor& x, std::unique_ptr<CAdtStore>& slot, const hl7c_adt_store* store, const char* feed,
                       int64_t feed_len, int32_t role, uint64_t checkpoint_every) {
  return attach_impl(x, slot, store, feed, feed_len, role, checkpoint_every);
}
hl7c_status adt_load(hl7core::Session& x, bool attached, int32_t* loaded) { return load_impl(x, attached, loaded); }
hl7c_status adt_load(hl7core::ParsePlanExtractor& x, bool attached, int32_t* loaded) { return load_impl(x, attached, loaded); }
hl7c_status adt_position(const hl7core::Session& x, std::string& keep, hl7c_adt_position* out) { return position_impl(x, keep, out); }
hl7c_status adt_position(const hl7core::ParsePlanExtractor& x, std::string& keep, hl7c_adt_position* out) {
  return position_impl(x, keep, out);
}

}  // namespace hl7c_detail
