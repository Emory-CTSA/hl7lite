// hl7store C face (REQ-084, DES-059): hl7store_handle owns a DuckDbAdtStore or SqliteAdtStore; the hl7c_adt_store callbacks turn
// the records the library pushes into an hl7core::AdtSnapshot (save) and push the store's snapshot or group back through the
// library's sink (load, find_group). See hl7store/hl7store_c.h.
// frugal: REQ-084
#include "hl7store/hl7store_c.h"

#include <cstring>
#include <exception>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "hl7core/parse/adt_snapshot.hpp"
#include "hl7store/adt_store.hpp"

using hl7core::AdtSnapshot;

// frugal: REQ-084  the store and, per thread, the save in progress (save_begin .. save_end)
struct hl7store_handle {
  struct Pending {
    std::string feed;
    AdtSnapshot snap;
    std::int64_t closed_before_ns = 0;   // frugal: REQ-084  save_begin's bound, applied at save_end
  };
  std::unique_ptr<hl7core::AdtStore> store;
  std::mutex mu;   // guards saves only; the engines lock their own calls
  std::unordered_map<std::thread::id, Pending> saves;
};

namespace {

thread_local std::string g_error;          // hl7store_last_error
thread_local const char* g_callback = "";   // hl7store_last_callback

hl7c_status ok() { return {HL7C_OK, -1}; }

hl7c_text text_of(std::string_view s) { return {s.data(), static_cast<int64_t>(s.size())}; }

// a text from the library into `out`: false for a negative length or a NULL pointer with a length
bool read_text(const hl7c_text& t, std::string& out) {
  if (t.len < 0 || (t.len > 0 && !t.ptr)) return false;
  out.assign(t.ptr ? t.ptr : "", static_cast<std::size_t>(t.len));
  return true;
}
bool read_view(const char* p, int64_t len, std::string_view& out) {
  if (len < 0 || (len > 0 && !p)) return false;
  out = std::string_view(p ? p : "", static_cast<std::size_t>(len));
  return true;
}

bool read_bed(const hl7c_adt_bed& b, AdtSnapshot::Bed& o) {
  return read_text(b.hospital, o.hospital) && read_text(b.unit, o.unit) && read_text(b.id, o.id) && read_text(b.raw, o.raw);
}
hl7c_adt_bed bed_of(const AdtSnapshot::Bed& b) { return {text_of(b.hospital), text_of(b.unit), text_of(b.id), text_of(b.raw)}; }

bool valid_kind(int32_t k) { return k >= HL7C_ADT_PATIENT && k <= HL7C_ADT_ACCOUNT; }
bool valid_source(int32_t s) { return s >= 0 && s <= 255; }

struct Fail {   // a protocol error found by a callback: its code and message
  int32_t code;
  const char* what;
};

// frugal: REQ-084  runs a callback body: the last error cleared (unless keep: save_end(0) follows the failed put it reports), an
// exception turned into a code, the message "name: what" and the callback's name
template <class F>
int32_t guard(const char* name, F&& f, bool keep = false) noexcept {
  const auto fail = [name](const char* what, int32_t code) noexcept {
    g_callback = name;
    try {
      g_error = std::string(name) + ": " + what;
    } catch (...) {
      g_error.clear();
    }
    return code;
  };
  try {
    if (!keep) g_error.clear(), g_callback = "";
    return f();
  } catch (const Fail& e) {
    return fail(e.what, e.code);
  } catch (const std::bad_alloc&) {
    return fail("out of memory", HL7C_E_NOMEM);
  } catch (const std::exception& e) {
    return fail(e.what(), HL7C_E_STORE);
  } catch (...) {
    return fail("unknown error", HL7C_E_INTERNAL);
  }
}

hl7store_handle& handle(void* ctx) {
  if (!ctx) throw Fail{HL7C_E_ARG, "no handle (ctx is NULL)"};
  return *static_cast<hl7store_handle*>(ctx);
}

// this thread's save in progress
AdtSnapshot& pending(hl7store_handle& h) {
  const std::lock_guard<std::mutex> l(h.mu);
  const auto it = h.saves.find(std::this_thread::get_id());
  if (it == h.saves.end()) throw Fail{HL7C_E_ARG, "no save_begin on this thread"};
  return it->second.snap;
}

void position_of(const AdtSnapshot::Position& p, hl7c_adt_position& o) {
  o = hl7c_adt_position{};
  o.committed = p.source_offset.has_value();
  o.source_offset = p.source_offset.value_or(0);
  o.has_msh_time = p.msh_time_ns.has_value();
  o.msh_time_ns = p.msh_time_ns.value_or(0);
  o.control_id = text_of(p.control_id);
  o.seq = p.seq;   // frugal: REQ-084
}

// frugal: ISS-551  the fold stream's records: the message begun last (the meta's time_last) and one sender (put_time, sink->time)
using TimeLast = hl7core::TimeStreamState::Last;
using TimeSender = hl7core::TimeStreamState::Sender;
void last_of(const std::optional<TimeLast>& l, hl7c_adt_time_last& o) {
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
void read_last(const hl7c_adt_time_last& t, std::optional<TimeLast>& out) {
  out.reset();
  if (!t.present) return;
  TimeLast l;
  if (t.outcome < 0 || t.outcome > 255 || !read_text(t.msh3, l.msh3) || !read_text(t.msh4, l.msh4) || !read_text(t.msh7, l.msh7) ||
      !read_text(t.msh10, l.msh10))
    throw Fail{HL7C_E_ARG, "bad time_last"};
  l.outcome = static_cast<std::uint8_t>(t.outcome);
  l.have = t.flags & HL7C_ADT_LAST_HAVE, l.near = t.flags & HL7C_ADT_LAST_NEAR, l.fold = t.flags & HL7C_ADT_LAST_FOLD;
  l.pre_have = t.flags & HL7C_ADT_LAST_PRE_HAVE, l.pre_second = t.flags & HL7C_ADT_LAST_PRE_SECOND;
  l.fold_seconds = t.fold_seconds;
  l.a_ns = t.a_ns, l.first_ns = t.first_ns, l.pre_ns = t.pre_ns, l.pre_s = t.pre_s;
  out = std::move(l);
}

int32_t cb_save_begin(void* ctx, const char* feed, int64_t feed_len, const hl7c_adt_meta* m, int64_t closed_before_ns) {
  return guard("save_begin", [&]() -> int32_t {
    hl7store_handle& h = handle(ctx);
    std::string_view f;
    if (!m || !read_view(feed, feed_len, f) || (m->visit_id_source_count > 0 && !m->visit_id_sources))
      throw Fail{HL7C_E_ARG, "bad argument"};
    hl7store_handle::Pending p;
    p.feed.assign(f);
    p.closed_before_ns = closed_before_ns;
    AdtSnapshot& s = p.snap;
    s.format_version = m->format_version;
    s.hash_rule = m->hash_rule;
    s.visit_id_sources.assign(m->visit_id_sources, m->visit_id_sources + m->visit_id_source_count);
    if (m->position.committed) s.position.source_offset = m->position.source_offset;
    if (m->position.has_msh_time) s.position.msh_time_ns = m->position.msh_time_ns;
    s.position.seq = m->position.seq;
    if (!read_text(m->position.control_id, s.position.control_id)) throw Fail{HL7C_E_ARG, "bad control_id"};
    read_last(m->time_last, s.time.last);   // frugal: ISS-551
    const std::lock_guard<std::mutex> l(h.mu);
    h.saves[std::this_thread::get_id()] = std::move(p);   // replaces a save never ended
    return HL7C_OK;
  });
}

int32_t cb_put_group(void* ctx, const hl7c_adt_group* g) {
  return guard("put_group", [&]() -> int32_t {
    AdtSnapshot& s = pending(handle(ctx));
    if (!g || !valid_kind(g->kind) || g->alias_count < 0 || (g->alias_count > 0 && !g->aliases)) throw Fail{HL7C_E_ARG, "bad group"};
    AdtSnapshot::Group o;
    o.kind = static_cast<std::uint8_t>(g->kind);
    o.aliases.resize(static_cast<std::size_t>(g->alias_count));
    bool good = read_text(g->surviving, o.surviving);
    for (std::size_t i = 0; good && i < o.aliases.size(); ++i) good = read_text(g->aliases[i], o.aliases[i]);
    if (!good) throw Fail{HL7C_E_ARG, "bad group text"};
    s.groups.push_back(std::move(o));
    return HL7C_OK;
  });
}

int32_t cb_put_placement(void* ctx, const hl7c_adt_placement* p) {
  return guard("put_placement", [&]() -> int32_t {
    AdtSnapshot& s = pending(handle(ctx));
    AdtSnapshot::Placement o;
    if (!p || !valid_source(p->source) || !read_text(p->visit, o.visit) || !read_text(p->patient, o.patient) ||
        !read_text(p->account, o.account) || !read_bed(p->bed, o.bed))
      throw Fail{HL7C_E_ARG, "bad placement"};
    if (p->has_time) o.time_ns = p->time_ns;
    o.source = static_cast<std::uint8_t>(p->source);
    o.placeholder = p->placeholder != 0;
    o.indexed = p->indexed != 0;
    s.placements.push_back(std::move(o));
    return HL7C_OK;
  });
}

int32_t cb_put_top(void* ctx, const hl7c_adt_top* t) {
  return guard("put_top", [&]() -> int32_t {
    AdtSnapshot& s = pending(handle(ctx));
    if (!t || !valid_source(t->source)) throw Fail{HL7C_E_ARG, "bad top"};
    const auto i = static_cast<std::size_t>(t->source);
    if (s.tops.size() <= i) s.tops.resize(i + 1);
    s.tops[i] = {};
    if (t->has_t1) s.tops[i].t1 = t->t1;
    if (t->has_t2) s.tops[i].t2 = t->t2;
    return HL7C_OK;
  });
}

// frugal: REQ-084
// frugal: ISS-551  one fold-stream sender of the save in progress
int32_t cb_put_time(void* ctx, const hl7c_adt_time* t) {
  return guard("put_time", [&]() -> int32_t {
    AdtSnapshot& s = pending(handle(ctx));
    TimeSender o;
    if (!t || !read_text(t->msh3, o.msh3) || !read_text(t->msh4, o.msh4)) throw Fail{HL7C_E_ARG, "bad time record"};
    o.anchored = t->flags & HL7C_ADT_TIME_ANCHORED, o.sticky = t->flags & HL7C_ADT_TIME_STICKY;
    o.content_second = t->flags & HL7C_ADT_TIME_CONTENT_SECOND;
    o.last_ns = t->last_ns, o.sticky_s = t->sticky_s, o.delay_ns = t->delay_ns, o.delay_at_ns = t->delay_at_ns;
    o.gap_ns = t->gap_ns, o.gap_at_ns = t->gap_at_ns, o.content_ns = t->content_ns, o.content_s = t->content_s;
    s.time.senders.push_back(std::move(o));
    return HL7C_OK;
  });
}

// commit 0: the partial save is dropped (the feed's previous checkpoint stays)
int32_t cb_save_end(void* ctx, int32_t commit) {
  return guard("save_end", [&]() -> int32_t {
    hl7store_handle& h = handle(ctx);
    hl7store_handle::Pending p;
    {
      const std::lock_guard<std::mutex> l(h.mu);
      const auto it = h.saves.find(std::this_thread::get_id());
      if (it == h.saves.end()) throw Fail{HL7C_E_ARG, "no save_begin on this thread"};
      p = std::move(it->second);
      h.saves.erase(it);
    }
    if (commit) h.store->save(p.feed, p.snap, p.closed_before_ns);
    return HL7C_OK;
  }, commit == 0);   // after a failed put: keep its message
}

// a sink call's code: nonzero stops the push (the library remembers it too)
void sink_check(int32_t rc) {
  if (rc != HL7C_OK) throw Fail{rc, "the library rejected a record"};
}

hl7c_adt_group group_of(const AdtSnapshot::Group& g, std::vector<hl7c_text>& texts) {
  texts.clear();
  for (const std::string& a : g.aliases) texts.push_back(text_of(a));
  return {g.kind, 0, text_of(g.surviving), texts.data(), static_cast<int64_t>(texts.size())};
}

int32_t cb_load(void* ctx, const char* feed, int64_t feed_len, const hl7c_adt_sink* sink, int32_t* found) {
  return guard("load", [&]() -> int32_t {
    hl7store_handle& h = handle(ctx);
    std::string_view f;
    if (!sink || !found || !read_view(feed, feed_len, f)) throw Fail{HL7C_E_ARG, "bad argument"};
    *found = 0;
    AdtSnapshot s;
    if (!h.store->load(f, s)) return HL7C_OK;
    *found = 1;
    hl7c_adt_meta m{};
    m.format_version = s.format_version;
    m.visit_id_source_count = static_cast<std::uint32_t>(s.visit_id_sources.size());
    m.hash_rule = s.hash_rule;
    m.visit_id_sources = s.visit_id_sources.data();
    position_of(s.position, m.position);
    last_of(s.time.last, m.time_last);   // frugal: ISS-551
    sink_check(sink->meta(sink->lib, &m));
    std::vector<hl7c_text> texts;
    for (const AdtSnapshot::Group& g : s.groups) {
      const hl7c_adt_group cg = group_of(g, texts);
      sink_check(sink->group(sink->lib, &cg));
    }
    for (const AdtSnapshot::Placement& p : s.placements) {
      hl7c_adt_placement c{};
      c.visit = text_of(p.visit), c.patient = text_of(p.patient), c.account = text_of(p.account), c.bed = bed_of(p.bed);
      c.time_ns = p.time_ns.value_or(0), c.has_time = p.time_ns.has_value();
      c.source = p.source, c.placeholder = p.placeholder, c.indexed = p.indexed;
      sink_check(sink->placement(sink->lib, &c));
    }
    for (std::size_t i = 0; i < s.tops.size(); ++i) {
      hl7c_adt_top c{};
      c.source = static_cast<int32_t>(i);
      c.has_t1 = s.tops[i].t1.has_value(), c.t1 = s.tops[i].t1.value_or(0);
      c.has_t2 = s.tops[i].t2.has_value(), c.t2 = s.tops[i].t2.value_or(0);
      sink_check(sink->top(sink->lib, &c));
    }
    for (const TimeSender& t : s.time.senders) {   // frugal: ISS-551
      hl7c_adt_time c{};
      c.msh3 = text_of(t.msh3), c.msh4 = text_of(t.msh4);
      c.flags = (t.anchored ? HL7C_ADT_TIME_ANCHORED : 0) | (t.sticky ? HL7C_ADT_TIME_STICKY : 0) |
                (t.content_second ? HL7C_ADT_TIME_CONTENT_SECOND : 0);
      c.last_ns = t.last_ns, c.sticky_s = t.sticky_s, c.delay_ns = t.delay_ns, c.delay_at_ns = t.delay_at_ns;
      c.gap_ns = t.gap_ns, c.gap_at_ns = t.gap_at_ns, c.content_ns = t.content_ns, c.content_s = t.content_s;
      sink_check(sink->time(sink->lib, &c));
    }
    return HL7C_OK;
  });
}

int32_t cb_find_group(void* ctx, int32_t kind, const char* text, int64_t text_len, const hl7c_adt_sink* sink, int32_t* found) {
  return guard("find_group", [&]() -> int32_t {
    hl7store_handle& h = handle(ctx);
    std::string_view t;
    if (!sink || !found || !valid_kind(kind) || !read_view(text, text_len, t)) throw Fail{HL7C_E_ARG, "bad argument"};
    *found = 0;
    AdtSnapshot::Group g;
    if (!h.store->find_group(static_cast<AdtSnapshot::Kind>(kind), t, g)) return HL7C_OK;
    *found = 1;
    std::vector<hl7c_text> texts;
    const hl7c_adt_group cg = group_of(g, texts);
    sink_check(sink->group(sink->lib, &cg));
    return HL7C_OK;
  });
}

// frugal: ISS-552  feed and seq version the group changes (rollback_groups undoes them)
int32_t cb_put_merge(void* ctx, const char* feed, int64_t feed_len, uint64_t seq, int32_t kind, const char* surviving,
                     int64_t surviving_len, const hl7c_text* aliases, int64_t n) {
  return guard("put_merge", [&]() -> int32_t {
    hl7store_handle& h = handle(ctx);
    std::string_view f, sv;
    if (!read_view(feed, feed_len, f) || !valid_kind(kind) || !read_view(surviving, surviving_len, sv) || n < 0 || (n > 0 && !aliases))
      throw Fail{HL7C_E_ARG, "bad argument"};
    std::vector<std::string> al(static_cast<std::size_t>(n));
    for (std::size_t i = 0; i < al.size(); ++i)
      if (!read_text(aliases[i], al[i])) throw Fail{HL7C_E_ARG, "bad alias text"};
    h.store->put_merge(f, seq, static_cast<AdtSnapshot::Kind>(kind), sv, al);
    return HL7C_OK;
  });
}

// frugal: REQ-084  the feed's closed stays (owner 2026-11-29): straight to the engine, each call its own transaction
int32_t cb_put_closed(void* ctx, const char* feed, int64_t feed_len, const hl7c_adt_closed* c) {
  return guard("put_closed", [&]() -> int32_t {
    hl7store_handle& h = handle(ctx);
    std::string_view f;
    hl7core::AdtClosedStay o;
    if (!c || !read_view(feed, feed_len, f) || !valid_source(c->source) || !read_text(c->visit, o.visit) ||
        !read_text(c->patient, o.patient) || !read_text(c->account, o.account) || !read_bed(c->bed, o.bed))
      throw Fail{HL7C_E_ARG, "bad closed stay"};
    if (c->has_start_time) o.start_time_ns = c->start_time_ns;
    o.end_time_ns = c->end_time_ns;
    o.source = static_cast<std::uint8_t>(c->source);
    o.placeholder = c->placeholder != 0;
    o.tombstone = c->tombstone != 0;
    o.seq = c->seq;
    h.store->put_closed(f, o);
    return HL7C_OK;
  });
}

int32_t cb_find_closed(void* ctx, const char* feed, int64_t feed_len, int32_t placeholder, const char* key, int64_t key_len,
                       const hl7c_adt_sink* sink, int32_t* found) {
  return guard("find_closed", [&]() -> int32_t {
    hl7store_handle& h = handle(ctx);
    std::string_view f, k;
    if (!sink || !found || !read_view(feed, feed_len, f) || !read_view(key, key_len, k)) throw Fail{HL7C_E_ARG, "bad argument"};
    *found = 0;
    hl7core::AdtClosedStay s;
    if (!h.store->find_closed(f, placeholder != 0, k, s)) return HL7C_OK;
    *found = 1;
    hl7c_adt_closed c{};
    c.visit = text_of(s.visit), c.patient = text_of(s.patient), c.account = text_of(s.account), c.bed = bed_of(s.bed);
    c.start_time_ns = s.start_time_ns.value_or(0), c.has_start_time = s.start_time_ns.has_value();
    c.end_time_ns = s.end_time_ns, c.source = s.source, c.placeholder = s.placeholder, c.seq = s.seq;
    sink_check(sink->closed(sink->lib, &c));
    return HL7C_OK;
  });
}

int32_t cb_rollback_closed(void* ctx, const char* feed, int64_t feed_len, uint64_t after_seq) {
  return guard("rollback_closed", [&]() -> int32_t {
    hl7store_handle& h = handle(ctx);
    std::string_view f;
    if (!read_view(feed, feed_len, f)) throw Fail{HL7C_E_ARG, "bad argument"};
    h.store->rollback_closed(f, after_seq);
    return HL7C_OK;
  });
}

// frugal: ISS-552
int32_t cb_rollback_groups(void* ctx, const char* feed, int64_t feed_len, uint64_t after_seq) {
  return guard("rollback_groups", [&]() -> int32_t {
    hl7store_handle& h = handle(ctx);
    std::string_view f;
    if (!read_view(feed, feed_len, f)) throw Fail{HL7C_E_ARG, "bad argument"};
    h.store->rollback_groups(f, after_seq);
    return HL7C_OK;
  });
}

// frugal: REQ-084  the open calls' shared part: argument checks, the engine opened by `make`, the table filled
template <class Make>
hl7c_status open_with(const char* name, const char* path, int64_t len, hl7c_adt_store* out, hl7store_handle** h, Make&& make) {
  g_error.clear();
  if (h) *h = nullptr;
  if (out) *out = hl7c_adt_store{};
  if (!path) return {HL7C_E_ARG, 0};
  if (!out) return {HL7C_E_ARG, 3};
  if (!h) return {HL7C_E_ARG, 4};
  const std::string p = len < 0 ? std::string(path) : std::string(path, static_cast<std::size_t>(len));
  std::unique_ptr<hl7store_handle> x;
  const int32_t rc = guard(name, [&]() -> int32_t {
    x = std::make_unique<hl7store_handle>();
    x->store = make(p);
    return HL7C_OK;
  });
  if (rc != HL7C_OK) return {rc == HL7C_E_NOMEM ? HL7C_E_NOMEM : HL7C_E_STORE, -1};
  hl7c_adt_store& t = *out;
  t.size = sizeof(hl7c_adt_store);
  t.ctx = x.get();
  t.save_begin = cb_save_begin;
  t.put_group = cb_put_group;
  t.put_placement = cb_put_placement;
  t.put_top = cb_put_top;
  t.save_end = cb_save_end;
  t.load = cb_load;
  t.find_group = cb_find_group;
  t.put_merge = cb_put_merge;
  t.put_closed = cb_put_closed;
  t.find_closed = cb_find_closed;
  t.rollback_closed = cb_rollback_closed;
  t.put_time = cb_put_time;   // frugal: ISS-551
  t.rollback_groups = cb_rollback_groups;   // frugal: ISS-552
  *h = x.release();
  return ok();
}

}  // namespace

extern "C" {

// frugal: REQ-084
int32_t hl7store_has_duckdb(void) {
#ifdef HL7STORE_HAVE_DUCKDB
  return 1;
#else
  return 0;
#endif
}

// frugal: REQ-084
int32_t hl7store_has_sqlite(void) {
#ifdef HL7STORE_HAVE_SQLITE
  return 1;
#else
  return 0;
#endif
}

// frugal: REQ-084
hl7c_status hl7store_open_duckdb(const char* path, int64_t len, hl7c_adt_store* out, hl7store_handle** h) {
  return open_with("open_duckdb", path, len, out, h, [](const std::string& p) -> std::unique_ptr<hl7core::AdtStore> {
#ifdef HL7STORE_HAVE_DUCKDB
    return std::make_unique<hl7store::DuckDbAdtStore>(p);
#else
    (void)p;
    throw Fail{HL7C_E_STORE, "this hl7store was built without DuckDB"};
#endif
  });
}

// frugal: REQ-084
hl7c_status hl7store_open_sqlite(const char* path, int64_t len, int32_t busy_timeout_ms, hl7c_adt_store* out, hl7store_handle** h) {
  return open_with("open_sqlite", path, len, out, h, [busy_timeout_ms](const std::string& p) -> std::unique_ptr<hl7core::AdtStore> {
#ifdef HL7STORE_HAVE_SQLITE
    return std::make_unique<hl7store::SqliteAdtStore>(p, busy_timeout_ms > 0 ? busy_timeout_ms : 10000);
#else
    (void)p, (void)busy_timeout_ms;
    throw Fail{HL7C_E_STORE, "this hl7store was built without SQLite"};
#endif
  });
}

// frugal: REQ-084
void hl7store_close(hl7store_handle* h) { delete h; }

// frugal: REQ-084
const char* hl7store_last_error(int64_t* len) {
  if (len) *len = static_cast<int64_t>(g_error.size());
  return g_error.c_str();
}

// frugal: REQ-084
const char* hl7store_last_callback(void) { return g_callback; }

}  // extern "C"
