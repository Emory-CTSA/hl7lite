// The schema and the statements both adapters run (REQ-084, DES-059). One DDL for DuckDB and SQLite: BIGINT and TEXT columns only,
// positional `?` parameters, INSERT ... ON CONFLICT DO UPDATE upserts.
//   adt_schema       the schema version (one row)
//   adt_meta         one row per feed: the snapshot's versions, the save's wall-clock time and the resume position
//   adt_group_name   every name of a merge group -> its survivor (kind, text); shared by all feeds, written only by put_merge (and
//                    rollback_groups); always the newest version
//   adt_group_undo   frugal: ISS-552  the group history: per put_merge (feed, seq; ord numbers the calls), what each name it changed
//                    pointed to before (surviving NULL: the name was new). rollback_groups applies the feed's rows above a seq,
//                    newest first, and drops them; save drops the feed's rows at or below its checkpoint's seq
//   adt_feed_group   the feed's checkpoint groups as saved (pos -1: the survivor's own row, then the aliases in order)
//   adt_placement, adt_stale_top: the feed's open placements and stale-rule times, in snapshot order
//   adt_closed_stay  the feed's closed stays (owner 2026-11-29: not in the checkpoint): versioned rows, one per (feed, placeholder,
//                    stay_key, seq), stay_key the visit text or, for a placeholder stay, the patient text, seq the commit
//                    sequence of the message that wrote it, tombstone 1 for a reopen; written by put_closed, the key's highest
//                    seq read by find_closed, deleted by rollback_closed (seq above a bound) and by save (end_time_ns below its
//                    bound; a tombstone carries its stay's end time, so the pair goes together)
//   adt_meta.seq     the checkpoint's commit sequence (the bound a load rolls the closed stays back to)
//   adt_meta.tl_*    frugal: ISS-551  the fold stream's message begun last (AdtSnapshot::time.last; tl_outcome NULL: none; tl_flags
//                    bits 1 have, 2 near, 4 fold, 8 pre_have, 16 pre_second, as HL7C_ADT_LAST_*)
//   adt_time_sender  frugal: ISS-551  the feed's fold-stream senders (AdtSnapshot::time.senders), in snapshot order; flags bits 1
//                    anchored, 2 sticky, 4 content_second (as HL7C_ADT_TIME_*)
// frugal: REQ-084
// frugal: DES-059
#include "sql_store.hpp"

#include <chrono>
#include <cstdint>

#include "hl7store/adt_store.hpp"   // kSchemaVersion
#include <map>
#include <optional>
#include <set>
#include <stdexcept>

namespace hl7store::detail {

namespace {

using hl7core::AdtClosedStay;
using hl7core::AdtSnapshot;

constexpr const char* kDdl[] = {
    "CREATE TABLE IF NOT EXISTS adt_schema (version BIGINT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS adt_meta (feed TEXT PRIMARY KEY, format_version BIGINT NOT NULL, hash_rule BIGINT NOT NULL, "
    "saved_at BIGINT NOT NULL, source_offset BIGINT, control_id TEXT NOT NULL, msh_time_ns BIGINT, visit_id_sources TEXT NOT NULL, "
    "seq BIGINT NOT NULL, tl_outcome BIGINT, tl_flags BIGINT, tl_fold_seconds BIGINT, tl_msh3 TEXT, tl_msh4 TEXT, tl_msh7 TEXT, "
    "tl_msh10 TEXT, tl_a_ns BIGINT, tl_first_ns BIGINT, tl_pre_ns BIGINT, tl_pre_s BIGINT)",
    "CREATE TABLE IF NOT EXISTS adt_time_sender (feed TEXT NOT NULL, seq BIGINT NOT NULL, msh3 TEXT NOT NULL, msh4 TEXT NOT NULL, "
    "flags BIGINT NOT NULL, last_ns BIGINT NOT NULL, sticky_s BIGINT NOT NULL, delay_ns BIGINT NOT NULL, delay_at_ns BIGINT NOT NULL, "
    "gap_ns BIGINT NOT NULL, gap_at_ns BIGINT NOT NULL, content_ns BIGINT NOT NULL, content_s BIGINT NOT NULL)",
    "CREATE INDEX IF NOT EXISTS adt_time_sender_feed ON adt_time_sender (feed)",
    "CREATE TABLE IF NOT EXISTS adt_group_name (kind BIGINT NOT NULL CHECK (kind BETWEEN 1 AND 3), text TEXT NOT NULL, "
    "surviving TEXT NOT NULL, PRIMARY KEY (kind, text))",
    "CREATE INDEX IF NOT EXISTS adt_group_name_surviving ON adt_group_name (kind, surviving)",
    "CREATE TABLE IF NOT EXISTS adt_group_undo (feed TEXT NOT NULL, seq BIGINT NOT NULL, ord BIGINT NOT NULL, "
    "kind BIGINT NOT NULL, text TEXT NOT NULL, surviving TEXT)",   // frugal: ISS-552
    "CREATE INDEX IF NOT EXISTS adt_group_undo_feed ON adt_group_undo (feed, seq)",
    "CREATE TABLE IF NOT EXISTS adt_feed_group (feed TEXT NOT NULL, grp BIGINT NOT NULL, pos BIGINT NOT NULL, "
    "kind BIGINT NOT NULL CHECK (kind BETWEEN 1 AND 3), surviving TEXT NOT NULL, alias TEXT NOT NULL)",
    "CREATE INDEX IF NOT EXISTS adt_feed_group_feed ON adt_feed_group (feed)",
    "CREATE TABLE IF NOT EXISTS adt_placement (feed TEXT NOT NULL, seq BIGINT NOT NULL, visit TEXT NOT NULL, patient TEXT NOT NULL, "
    "account TEXT NOT NULL, bed_hospital TEXT NOT NULL, bed_unit TEXT NOT NULL, bed_id TEXT NOT NULL, bed_raw TEXT NOT NULL, "
    "time_ns BIGINT, source BIGINT NOT NULL, placeholder BIGINT NOT NULL, in_bed_index BIGINT NOT NULL)",
    "CREATE INDEX IF NOT EXISTS adt_placement_feed ON adt_placement (feed)",
    "CREATE TABLE IF NOT EXISTS adt_closed_stay (feed TEXT NOT NULL, placeholder BIGINT NOT NULL, stay_key TEXT NOT NULL, "
    "visit TEXT NOT NULL, patient TEXT NOT NULL, account TEXT NOT NULL, bed_hospital TEXT NOT NULL, bed_unit TEXT NOT NULL, "
    "bed_id TEXT NOT NULL, bed_raw TEXT NOT NULL, start_time_ns BIGINT, end_time_ns BIGINT NOT NULL, source BIGINT NOT NULL, "
    "seq BIGINT NOT NULL, tombstone BIGINT NOT NULL, PRIMARY KEY (feed, placeholder, stay_key, seq))",
    "CREATE INDEX IF NOT EXISTS adt_closed_stay_end ON adt_closed_stay (feed, end_time_ns)",
    "CREATE TABLE IF NOT EXISTS adt_stale_top (feed TEXT NOT NULL, source BIGINT NOT NULL, t1 BIGINT, t2 BIGINT)",
    "CREATE INDEX IF NOT EXISTS adt_stale_top_feed ON adt_stale_top (feed)",
};

// visit_id_sources as text: "0,1"
std::string sources_text(const std::vector<std::uint8_t>& v) {
  std::string r;
  for (std::size_t i = 0; i < v.size(); ++i) r += (i ? "," : "") + std::to_string(v[i]);
  return r;
}
std::vector<std::uint8_t> sources_of(const std::string& t) {
  std::vector<std::uint8_t> r;
  std::size_t i = 0;
  while (i < t.size()) {
    const std::size_t j = t.find(',', i);
    const std::string part = t.substr(i, j == std::string::npos ? std::string::npos : j - i);
    r.push_back(static_cast<std::uint8_t>(std::stoi(part)));
    if (j == std::string::npos) break;
    i = j + 1;
  }
  return r;
}

// resets a statement however the scope ends (a SQLite statement left stepping holds its read snapshot)
struct Use {
  Stmt& s;
  explicit Use(Stmt& x) : s(x) {}
  ~Use() { s.reset(); }
  Use(const Use&) = delete;
  Use& operator=(const Use&) = delete;
};
void run(Stmt& s) {
  while (s.step()) {
  }
}

}  // namespace

struct SqlAdtStore::Stmts {
  std::unique_ptr<Stmt> put_meta, del_place, del_top, del_fgroup, put_place, put_top, put_fgroup;
  std::unique_ptr<Stmt> get_meta, get_place, get_top, get_fgroup;
  std::unique_ptr<Stmt> survivor_of, repoint, put_name, get_group;
  std::unique_ptr<Stmt> names_of, del_name, undo_ord, put_undo, get_undo, rollback_undo, prune_undo;   // frugal: ISS-552
  std::unique_ptr<Stmt> put_closed, get_closed, rollback_closed, prune_closed;   // frugal: REQ-084
  std::unique_ptr<Stmt> del_time, put_time, get_time;                             // frugal: ISS-551
};

SqlAdtStore::SqlAdtStore(std::unique_ptr<Db> db) : db_(std::move(db)) {
  // every opener runs the DDL (IF NOT EXISTS) in one write transaction: two processes opening a new file at once both succeed
  db_->exec(db_->begin_write());
  try {
    for (const char* ddl : kDdl) db_->exec(ddl);
    auto v = db_->prepare("SELECT version FROM adt_schema");
    std::optional<std::int64_t> have;
    {
      Use u(*v);
      if (v->step()) have = v->i64(0);
    }
    if (!have) {
      db_->exec(("INSERT INTO adt_schema (version) VALUES (" + std::to_string(kSchemaVersion) + ")").c_str());
    } else if (*have != kSchemaVersion) {
      throw std::runtime_error("hl7store: the database has schema version " + std::to_string(*have) + ", this library writes " +
                               std::to_string(kSchemaVersion));
    }
    db_->exec("COMMIT");
  } catch (...) {
    try {
      db_->exec("ROLLBACK");
    } catch (...) {
    }
    throw;
  }
  st_ = std::make_unique<Stmts>();
  Stmts& s = *st_;
  s.put_meta = db_->prepare(
      "INSERT INTO adt_meta (feed, format_version, hash_rule, saved_at, source_offset, control_id, msh_time_ns, visit_id_sources, seq, "
      "tl_outcome, tl_flags, tl_fold_seconds, tl_msh3, tl_msh4, tl_msh7, tl_msh10, tl_a_ns, tl_first_ns, tl_pre_ns, tl_pre_s) "
      "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (feed) DO UPDATE SET "
      "format_version = excluded.format_version, "
      "hash_rule = excluded.hash_rule, saved_at = excluded.saved_at, source_offset = excluded.source_offset, "
      "control_id = excluded.control_id, msh_time_ns = excluded.msh_time_ns, visit_id_sources = excluded.visit_id_sources, "
      "seq = excluded.seq, tl_outcome = excluded.tl_outcome, tl_flags = excluded.tl_flags, tl_fold_seconds = excluded.tl_fold_seconds, "
      "tl_msh3 = excluded.tl_msh3, tl_msh4 = excluded.tl_msh4, tl_msh7 = excluded.tl_msh7, tl_msh10 = excluded.tl_msh10, "
      "tl_a_ns = excluded.tl_a_ns, tl_first_ns = excluded.tl_first_ns, tl_pre_ns = excluded.tl_pre_ns, tl_pre_s = excluded.tl_pre_s");
  s.del_time = db_->prepare("DELETE FROM adt_time_sender WHERE feed = ?");   // frugal: ISS-551
  s.put_time = db_->prepare(
      "INSERT INTO adt_time_sender (feed, seq, msh3, msh4, flags, last_ns, sticky_s, delay_ns, delay_at_ns, gap_ns, gap_at_ns, "
      "content_ns, content_s) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)");
  s.get_time = db_->prepare(
      "SELECT msh3, msh4, flags, last_ns, sticky_s, delay_ns, delay_at_ns, gap_ns, gap_at_ns, content_ns, content_s "
      "FROM adt_time_sender WHERE feed = ? ORDER BY seq");
  s.del_place = db_->prepare("DELETE FROM adt_placement WHERE feed = ?");
  s.del_top = db_->prepare("DELETE FROM adt_stale_top WHERE feed = ?");
  s.del_fgroup = db_->prepare("DELETE FROM adt_feed_group WHERE feed = ?");
  s.put_place = db_->prepare(
      "INSERT INTO adt_placement (feed, seq, visit, patient, account, bed_hospital, bed_unit, bed_id, bed_raw, time_ns, source, "
      "placeholder, in_bed_index) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)");
  s.put_closed = db_->prepare(
      "INSERT INTO adt_closed_stay (feed, placeholder, stay_key, visit, patient, account, bed_hospital, bed_unit, bed_id, bed_raw, "
      "start_time_ns, end_time_ns, source, seq, tombstone) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
      "ON CONFLICT (feed, placeholder, stay_key, seq) "
      "DO UPDATE SET visit = excluded.visit, patient = excluded.patient, account = excluded.account, "
      "bed_hospital = excluded.bed_hospital, bed_unit = excluded.bed_unit, bed_id = excluded.bed_id, bed_raw = excluded.bed_raw, "
      "start_time_ns = excluded.start_time_ns, end_time_ns = excluded.end_time_ns, source = excluded.source, "
      "tombstone = excluded.tombstone");
  s.get_closed = db_->prepare(
      "SELECT visit, patient, account, bed_hospital, bed_unit, bed_id, bed_raw, start_time_ns, end_time_ns, source, seq, tombstone "
      "FROM adt_closed_stay WHERE feed = ? AND placeholder = ? AND stay_key = ? ORDER BY seq DESC LIMIT 1");
  s.rollback_closed = db_->prepare("DELETE FROM adt_closed_stay WHERE feed = ? AND seq > ?");
  s.prune_closed = db_->prepare("DELETE FROM adt_closed_stay WHERE feed = ? AND end_time_ns < ?");
  s.put_top = db_->prepare("INSERT INTO adt_stale_top (feed, source, t1, t2) VALUES (?, ?, ?, ?)");
  s.put_fgroup = db_->prepare("INSERT INTO adt_feed_group (feed, grp, pos, kind, surviving, alias) VALUES (?, ?, ?, ?, ?, ?)");
  s.get_meta = db_->prepare(
      "SELECT format_version, hash_rule, source_offset, control_id, msh_time_ns, visit_id_sources, seq, tl_outcome, tl_flags, "
      "tl_fold_seconds, tl_msh3, tl_msh4, tl_msh7, tl_msh10, tl_a_ns, tl_first_ns, tl_pre_ns, tl_pre_s FROM adt_meta WHERE feed = ?");
  s.get_place = db_->prepare(
      "SELECT visit, patient, account, bed_hospital, bed_unit, bed_id, bed_raw, time_ns, source, placeholder, in_bed_index "
      "FROM adt_placement WHERE feed = ? ORDER BY seq");
  s.get_top = db_->prepare("SELECT t1, t2 FROM adt_stale_top WHERE feed = ? ORDER BY source");
  s.get_fgroup = db_->prepare("SELECT grp, pos, kind, surviving, alias FROM adt_feed_group WHERE feed = ? ORDER BY grp, pos");
  s.survivor_of = db_->prepare("SELECT surviving FROM adt_group_name WHERE kind = ? AND text = ?");
  s.repoint = db_->prepare("UPDATE adt_group_name SET surviving = ? WHERE kind = ? AND surviving = ?");
  s.put_name = db_->prepare(
      "INSERT INTO adt_group_name (kind, text, surviving) VALUES (?, ?, ?) "
      "ON CONFLICT (kind, text) DO UPDATE SET surviving = excluded.surviving");
  s.get_group = db_->prepare(
      "SELECT text, surviving FROM adt_group_name WHERE kind = ? AND surviving = "
      "(SELECT surviving FROM adt_group_name WHERE kind = ? AND text = ?) ORDER BY text");
  // frugal: ISS-552
  s.names_of = db_->prepare("SELECT text FROM adt_group_name WHERE kind = ? AND surviving = ?");
  s.del_name = db_->prepare("DELETE FROM adt_group_name WHERE kind = ? AND text = ?");
  s.undo_ord = db_->prepare("SELECT COALESCE(MAX(ord), 0) FROM adt_group_undo");
  s.put_undo = db_->prepare("INSERT INTO adt_group_undo (feed, seq, ord, kind, text, surviving) VALUES (?, ?, ?, ?, ?, ?)");
  s.get_undo = db_->prepare("SELECT kind, text, surviving FROM adt_group_undo WHERE feed = ? AND seq > ? ORDER BY ord");
  s.rollback_undo = db_->prepare("DELETE FROM adt_group_undo WHERE feed = ? AND seq > ?");
  s.prune_undo = db_->prepare("DELETE FROM adt_group_undo WHERE feed = ? AND seq <= ?");
}

SqlAdtStore::~SqlAdtStore() {
  st_.reset();   // the statements before the connection
  db_.reset();
}

template <class F>
void SqlAdtStore::in_write(F&& f) {
  db_->exec(db_->begin_write());
  try {
    f();
    db_->exec("COMMIT");
  } catch (...) {
    try {
      db_->exec("ROLLBACK");
    } catch (...) {
    }
    throw;
  }
}

// frugal: DES-059  the feed's rows (its groups in adt_feed_group included) replaced in one transaction; the shared adt_group_name
// is left alone (a reader's stale checkpoint must not undo the writer's merges). frugal: REQ-084  the feed's closed stays that
// ended before closed_before_ns go in the same transaction (INT64_MIN: none)
void SqlAdtStore::save(std::string_view feed, const AdtSnapshot& snap, std::int64_t closed_before_ns) {
  const std::lock_guard<std::mutex> lock(mu_);
  Stmts& s = *st_;
  const std::int64_t now =
      std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
  in_write([&] {
    {
      Use u(*s.put_meta);
      s.put_meta->bind_text(1, feed);
      s.put_meta->bind_i64(2, snap.format_version);
      s.put_meta->bind_i64(3, static_cast<std::int64_t>(snap.hash_rule));
      s.put_meta->bind_i64(4, now);
      s.put_meta->bind_opt(5, snap.position.source_offset);
      s.put_meta->bind_text(6, snap.position.control_id);
      s.put_meta->bind_opt(7, snap.position.msh_time_ns);
      s.put_meta->bind_text(8, sources_text(snap.visit_id_sources));
      s.put_meta->bind_i64(9, static_cast<std::int64_t>(snap.position.seq));
      if (const auto& l = snap.time.last) {   // frugal: ISS-551
        s.put_meta->bind_i64(10, l->outcome);
        s.put_meta->bind_i64(11, (l->have ? 1 : 0) | (l->near ? 2 : 0) | (l->fold ? 4 : 0) | (l->pre_have ? 8 : 0) | (l->pre_second ? 16 : 0));
        s.put_meta->bind_i64(12, l->fold_seconds);
        s.put_meta->bind_text(13, l->msh3);
        s.put_meta->bind_text(14, l->msh4);
        s.put_meta->bind_text(15, l->msh7);
        s.put_meta->bind_text(16, l->msh10);
        s.put_meta->bind_i64(17, l->a_ns);
        s.put_meta->bind_i64(18, l->first_ns);
        s.put_meta->bind_i64(19, l->pre_ns);
        s.put_meta->bind_i64(20, l->pre_s);
      } else {
        for (int i = 10; i <= 20; ++i) s.put_meta->bind_null(i);
      }
      run(*s.put_meta);
    }
    for (Stmt* d : {s.del_place.get(), s.del_top.get(), s.del_fgroup.get(), s.del_time.get()}) {
      Use u(*d);
      d->bind_text(1, feed);
      run(*d);
    }
    {   // frugal: ISS-552  no load of this feed rolls the groups back below its checkpoint's seq: that history goes
      Stmt& q = *s.prune_undo;
      Use u(q);
      q.bind_text(1, feed);
      q.bind_i64(2, static_cast<std::int64_t>(snap.position.seq));
      run(q);
    }
    if (closed_before_ns != INT64_MIN) {   // frugal: REQ-084
      Stmt& q = *s.prune_closed;
      Use u(q);
      q.bind_text(1, feed);
      q.bind_i64(2, closed_before_ns);
      run(q);
    }
    for (std::size_t i = 0; i < snap.placements.size(); ++i) {
      const AdtSnapshot::Placement& p = snap.placements[i];
      Stmt& q = *s.put_place;
      Use u(q);
      q.bind_text(1, feed);
      q.bind_i64(2, static_cast<std::int64_t>(i));
      q.bind_text(3, p.visit);
      q.bind_text(4, p.patient);
      q.bind_text(5, p.account);
      q.bind_text(6, p.bed.hospital);
      q.bind_text(7, p.bed.unit);
      q.bind_text(8, p.bed.id);
      q.bind_text(9, p.bed.raw);
      q.bind_opt(10, p.time_ns);
      q.bind_i64(11, p.source);
      q.bind_i64(12, p.placeholder ? 1 : 0);
      q.bind_i64(13, p.indexed ? 1 : 0);
      run(q);
    }
    for (std::size_t i = 0; i < snap.tops.size(); ++i) {
      Stmt& q = *s.put_top;
      Use u(q);
      q.bind_text(1, feed);
      q.bind_i64(2, static_cast<std::int64_t>(i));
      q.bind_opt(3, snap.tops[i].t1);
      q.bind_opt(4, snap.tops[i].t2);
      run(q);
    }
    for (std::size_t i = 0; i < snap.time.senders.size(); ++i) {   // frugal: ISS-551
      const hl7core::TimeStreamState::Sender& t = snap.time.senders[i];
      Stmt& q = *s.put_time;
      Use u(q);
      q.bind_text(1, feed);
      q.bind_i64(2, static_cast<std::int64_t>(i));
      q.bind_text(3, t.msh3);
      q.bind_text(4, t.msh4);
      q.bind_i64(5, (t.anchored ? 1 : 0) | (t.sticky ? 2 : 0) | (t.content_second ? 4 : 0));
      q.bind_i64(6, t.last_ns);
      q.bind_i64(7, t.sticky_s);
      q.bind_i64(8, t.delay_ns);
      q.bind_i64(9, t.delay_at_ns);
      q.bind_i64(10, t.gap_ns);
      q.bind_i64(11, t.gap_at_ns);
      q.bind_i64(12, t.content_ns);
      q.bind_i64(13, t.content_s);
      run(q);
    }
    for (std::size_t i = 0; i < snap.groups.size(); ++i) {
      const AdtSnapshot::Group& g = snap.groups[i];
      for (std::int64_t pos = -1; pos < static_cast<std::int64_t>(g.aliases.size()); ++pos) {
        Stmt& q = *s.put_fgroup;
        Use u(q);
        q.bind_text(1, feed);
        q.bind_i64(2, static_cast<std::int64_t>(i));
        q.bind_i64(3, pos);
        q.bind_i64(4, g.kind);
        q.bind_text(5, g.surviving);
        q.bind_text(6, pos < 0 ? g.surviving : g.aliases[static_cast<std::size_t>(pos)]);
        run(q);
      }
    }
  });   // adt_group_name is not written here: only put_merge (the one writer session) writes it
}

// frugal: DES-059  the feed's checkpoint as saved, read in one transaction
bool SqlAdtStore::load(std::string_view feed, AdtSnapshot& out) {
  const std::lock_guard<std::mutex> lock(mu_);
  Stmts& s = *st_;
  AdtSnapshot snap;
  bool found = false;
  db_->exec(db_->begin_read());
  try {
    {
      Stmt& q = *s.get_meta;
      Use u(q);
      q.bind_text(1, feed);
      if (q.step()) {
        found = true;
        snap.format_version = static_cast<std::uint32_t>(q.i64(0));
        snap.hash_rule = static_cast<std::uint64_t>(q.i64(1));
        snap.position.source_offset = q.opt(2);
        snap.position.control_id = q.text(3);
        snap.position.msh_time_ns = q.opt(4);
        snap.visit_id_sources = sources_of(q.text(5));
        snap.position.seq = static_cast<std::uint64_t>(q.i64(6));
        if (!q.is_null(7)) {   // frugal: ISS-551
          hl7core::TimeStreamState::Last l;
          l.outcome = static_cast<std::uint8_t>(q.i64(7));
          const std::int64_t f = q.i64(8);
          l.have = f & 1, l.near = f & 2, l.fold = f & 4, l.pre_have = f & 8, l.pre_second = f & 16;
          l.fold_seconds = static_cast<std::int32_t>(q.i64(9));
          l.msh3 = q.text(10), l.msh4 = q.text(11), l.msh7 = q.text(12), l.msh10 = q.text(13);
          l.a_ns = q.i64(14), l.first_ns = q.i64(15), l.pre_ns = q.i64(16), l.pre_s = q.i64(17);
          snap.time.last = std::move(l);
        }
      }
    }
    if (found) {
      const auto bed = [](Stmt& q) { return AdtSnapshot::Bed{q.text(3), q.text(4), q.text(5), q.text(6)}; };
      {
        Stmt& q = *s.get_place;
        Use u(q);
        q.bind_text(1, feed);
        while (q.step()) {
          AdtSnapshot::Placement p;
          p.visit = q.text(0), p.patient = q.text(1), p.account = q.text(2), p.bed = bed(q);
          p.time_ns = q.opt(7);
          p.source = static_cast<std::uint8_t>(q.i64(8));
          p.placeholder = q.i64(9) != 0;
          p.indexed = q.i64(10) != 0;
          snap.placements.push_back(std::move(p));
        }
      }
      {
        Stmt& q = *s.get_top;
        Use u(q);
        q.bind_text(1, feed);
        while (q.step()) snap.tops.push_back({q.opt(0), q.opt(1)});
      }
      {   // frugal: ISS-551
        Stmt& q = *s.get_time;
        Use u(q);
        q.bind_text(1, feed);
        while (q.step()) {
          hl7core::TimeStreamState::Sender t;
          t.msh3 = q.text(0), t.msh4 = q.text(1);
          const std::int64_t f = q.i64(2);
          t.anchored = f & 1, t.sticky = f & 2, t.content_second = f & 4;
          t.last_ns = q.i64(3), t.sticky_s = q.i64(4), t.delay_ns = q.i64(5), t.delay_at_ns = q.i64(6);
          t.gap_ns = q.i64(7), t.gap_at_ns = q.i64(8), t.content_ns = q.i64(9), t.content_s = q.i64(10);
          snap.time.senders.push_back(std::move(t));
        }
      }
      {
        Stmt& q = *s.get_fgroup;
        Use u(q);
        q.bind_text(1, feed);
        while (q.step()) {
          if (q.i64(1) < 0) {
            snap.groups.push_back({static_cast<std::uint8_t>(q.i64(2)), q.text(3), {}});
          } else if (!snap.groups.empty()) {
            snap.groups.back().aliases.push_back(q.text(4));
          }
        }
      }
    }
    db_->exec("COMMIT");
  } catch (...) {
    try {
      db_->exec("ROLLBACK");
    } catch (...) {
    }
    throw;
  }
  if (found) out = std::move(snap);
  return found;
}

// every name of the group -> surviving; the names that pointed to an old survivor of one of them follow to the new survivor.
// frugal: ISS-552  what each changed name pointed to before (none: new) is written to adt_group_undo under (feed, seq) first
void SqlAdtStore::merge(std::string_view feed, std::uint64_t seq, std::int64_t kind, std::string_view surviving,
                        const std::vector<std::string>& aliases) {
  Stmts& s = *st_;
  std::vector<std::string_view> names{surviving};
  names.insert(names.end(), aliases.begin(), aliases.end());
  std::set<std::string> olds;
  std::map<std::string, std::optional<std::string>, std::less<>> before;   // name -> its survivor before the merge
  for (std::string_view n : names) {
    Stmt& q = *s.survivor_of;
    Use u(q);
    q.bind_i64(1, kind);
    q.bind_text(2, n);
    if (q.step()) {
      std::string old = q.text(0);
      before.emplace(std::string(n), old);
      if (old != surviving) olds.insert(std::move(old));
    } else {
      before.emplace(std::string(n), std::nullopt);
    }
  }
  for (const std::string& old : olds) {   // the names re-pointed below
    Stmt& q = *s.names_of;
    Use u(q);
    q.bind_i64(1, kind);
    q.bind_text(2, old);
    while (q.step()) before.emplace(q.text(0), old);
  }
  std::int64_t ord = 1;
  {
    Stmt& q = *s.undo_ord;
    Use u(q);
    if (q.step()) ord = q.i64(0) + 1;
  }
  for (const auto& [name, was] : before) {
    if (was && *was == surviving) continue;   // unchanged
    Stmt& q = *s.put_undo;
    Use u(q);
    q.bind_text(1, feed);
    q.bind_i64(2, static_cast<std::int64_t>(seq));
    q.bind_i64(3, ord);
    q.bind_i64(4, kind);
    q.bind_text(5, name);
    if (was) q.bind_text(6, *was);
    else q.bind_null(6);
    run(q);
  }
  for (const std::string& old : olds) {
    Stmt& q = *s.repoint;
    Use u(q);
    q.bind_text(1, surviving);
    q.bind_i64(2, kind);
    q.bind_text(3, old);
    run(q);
  }
  for (std::string_view n : names) {
    Stmt& q = *s.put_name;
    Use u(q);
    q.bind_i64(1, kind);
    q.bind_text(2, n);
    q.bind_text(3, surviving);
    run(q);
  }
}

// frugal: DES-059  the writer's merge, in one transaction (frugal: ISS-552  with its undo rows)
void SqlAdtStore::put_merge(std::string_view feed, std::uint64_t seq, AdtSnapshot::Kind kind, std::string_view surviving,
                            const std::vector<std::string>& aliases) {
  const std::lock_guard<std::mutex> lock(mu_);
  in_write([&] { merge(feed, seq, kind, surviving, aliases); });
}

// frugal: ISS-552  in one transaction: each name the feed's merges above after_seq changed gets the survivor it had before the
// first of them (the oldest undo row of the name: newest first, applied once per name), none -> its row goes; then those undo rows go
void SqlAdtStore::rollback_groups(std::string_view feed, std::uint64_t after_seq) {
  const std::lock_guard<std::mutex> lock(mu_);
  Stmts& s = *st_;
  in_write([&] {
    std::map<std::pair<std::int64_t, std::string>, std::optional<std::string>> to;
    {
      Stmt& q = *s.get_undo;   // ascending ord: the first row of a name is its value before the rolled-back merges
      Use u(q);
      q.bind_text(1, feed);
      q.bind_i64(2, static_cast<std::int64_t>(after_seq));
      while (q.step()) {
        std::optional<std::string> was;
        if (!q.is_null(2)) was = q.text(2);
        to.emplace(std::make_pair(q.i64(0), q.text(1)), std::move(was));
      }
    }
    for (const auto& [key, was] : to) {
      Stmt& q = was ? *s.put_name : *s.del_name;
      Use u(q);
      q.bind_i64(1, key.first);
      q.bind_text(2, key.second);
      if (was) q.bind_text(3, *was);
      run(q);
    }
    Stmt& q = *s.rollback_undo;
    Use u(q);
    q.bind_text(1, feed);
    q.bind_i64(2, static_cast<std::int64_t>(after_seq));
    run(q);
  });
}

// frugal: DES-059  one statement (its own snapshot): every name whose survivor is the survivor of `text`
bool SqlAdtStore::find_group(AdtSnapshot::Kind kind, std::string_view text, AdtSnapshot::Group& g) {
  const std::lock_guard<std::mutex> lock(mu_);
  Stmt& q = *st_->get_group;
  Use u(q);
  q.bind_i64(1, kind);
  q.bind_i64(2, kind);
  q.bind_text(3, text);
  AdtSnapshot::Group r;
  r.kind = kind;
  bool any = false;
  while (q.step()) {
    std::string name = q.text(0);
    if (!any) r.surviving = q.text(1), any = true;
    if (name != r.surviving) r.aliases.push_back(std::move(name));
  }
  if (r.aliases.empty()) return false;
  g = std::move(r);
  return true;
}

// frugal: REQ-084  one upsert (its own transaction) of the row's (feed, placeholder, key, seq): the same message's later row replaces
// it; a later message's row is a new version
void SqlAdtStore::put_closed(std::string_view feed, const AdtClosedStay& c) {
  const std::lock_guard<std::mutex> lock(mu_);
  Stmt& q = *st_->put_closed;
  in_write([&] {
    Use u(q);
    q.bind_text(1, feed);
    q.bind_i64(2, c.placeholder ? 1 : 0);
    q.bind_text(3, c.key());
    q.bind_text(4, c.visit);
    q.bind_text(5, c.patient);
    q.bind_text(6, c.account);
    q.bind_text(7, c.bed.hospital);
    q.bind_text(8, c.bed.unit);
    q.bind_text(9, c.bed.id);
    q.bind_text(10, c.bed.raw);
    q.bind_opt(11, c.start_time_ns);
    q.bind_i64(12, c.end_time_ns);
    q.bind_i64(13, c.source);
    q.bind_i64(14, static_cast<std::int64_t>(c.seq));
    q.bind_i64(15, c.tombstone ? 1 : 0);
    run(q);
  });
}

// frugal: REQ-084  one statement (its own snapshot): the key's highest-seq row; a tombstone is none
bool SqlAdtStore::find_closed(std::string_view feed, bool placeholder, std::string_view key, AdtClosedStay& c) {
  const std::lock_guard<std::mutex> lock(mu_);
  Stmt& q = *st_->get_closed;
  Use u(q);
  q.bind_text(1, feed);
  q.bind_i64(2, placeholder ? 1 : 0);
  q.bind_text(3, key);
  if (!q.step() || q.i64(11) != 0) return false;
  AdtClosedStay r;
  r.visit = q.text(0), r.patient = q.text(1), r.account = q.text(2);
  r.bed = AdtSnapshot::Bed{q.text(3), q.text(4), q.text(5), q.text(6)};
  r.start_time_ns = q.opt(7);
  r.end_time_ns = q.i64(8);
  r.source = static_cast<std::uint8_t>(q.i64(9));
  r.seq = static_cast<std::uint64_t>(q.i64(10));
  r.placeholder = placeholder;
  c = std::move(r);
  return true;
}

// frugal: REQ-084  the feed's rows above after_seq go, in one transaction (a load's rollback to its checkpoint)
void SqlAdtStore::rollback_closed(std::string_view feed, std::uint64_t after_seq) {
  const std::lock_guard<std::mutex> lock(mu_);
  Stmt& q = *st_->rollback_closed;
  in_write([&] {
    Use u(q);
    q.bind_text(1, feed);
    q.bind_i64(2, static_cast<std::int64_t>(after_seq));
    run(q);
  });
}

}  // namespace hl7store::detail
