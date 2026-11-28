// The schema and the statements both adapters run (REQ-084, DES-059). One DDL for DuckDB and SQLite: BIGINT and TEXT columns only,
// positional `?` parameters, INSERT ... ON CONFLICT DO UPDATE upserts.
//   adt_schema       the schema version (one row)
//   adt_meta         one row per feed: the snapshot's versions, the save's wall-clock time and the resume position
//   adt_group_name   every name of a merge group -> its survivor (kind, text); shared by all feeds, written only by put_merge
//   adt_feed_group   the feed's checkpoint groups as saved (pos -1: the survivor's own row, then the aliases in order)
//   adt_placement, adt_closed_stay, adt_stale_top: the feed's open placements, closed stays and stale-rule times, in snapshot order
// frugal: REQ-084
// frugal: DES-059
#include "sql_store.hpp"

#include <chrono>

#include "hl7store/adt_store.hpp"   // kSchemaVersion
#include <set>
#include <stdexcept>

namespace hl7store::detail {

namespace {

using hl7core::AdtSnapshot;

constexpr const char* kDdl[] = {
    "CREATE TABLE IF NOT EXISTS adt_schema (version BIGINT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS adt_meta (feed TEXT PRIMARY KEY, format_version BIGINT NOT NULL, hash_rule BIGINT NOT NULL, "
    "saved_at BIGINT NOT NULL, source_offset BIGINT, control_id TEXT NOT NULL, msh_time_ns BIGINT, visit_id_sources TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS adt_group_name (kind BIGINT NOT NULL CHECK (kind BETWEEN 1 AND 3), text TEXT NOT NULL, "
    "surviving TEXT NOT NULL, PRIMARY KEY (kind, text))",
    "CREATE INDEX IF NOT EXISTS adt_group_name_surviving ON adt_group_name (kind, surviving)",
    "CREATE TABLE IF NOT EXISTS adt_feed_group (feed TEXT NOT NULL, grp BIGINT NOT NULL, pos BIGINT NOT NULL, "
    "kind BIGINT NOT NULL CHECK (kind BETWEEN 1 AND 3), surviving TEXT NOT NULL, alias TEXT NOT NULL)",
    "CREATE INDEX IF NOT EXISTS adt_feed_group_feed ON adt_feed_group (feed)",
    "CREATE TABLE IF NOT EXISTS adt_placement (feed TEXT NOT NULL, seq BIGINT NOT NULL, visit TEXT NOT NULL, patient TEXT NOT NULL, "
    "account TEXT NOT NULL, bed_hospital TEXT NOT NULL, bed_unit TEXT NOT NULL, bed_id TEXT NOT NULL, bed_raw TEXT NOT NULL, "
    "time_ns BIGINT, source BIGINT NOT NULL, placeholder BIGINT NOT NULL, in_bed_index BIGINT NOT NULL)",
    "CREATE INDEX IF NOT EXISTS adt_placement_feed ON adt_placement (feed)",
    "CREATE TABLE IF NOT EXISTS adt_closed_stay (feed TEXT NOT NULL, seq BIGINT NOT NULL, visit TEXT NOT NULL, patient TEXT NOT NULL, "
    "account TEXT NOT NULL, bed_hospital TEXT NOT NULL, bed_unit TEXT NOT NULL, bed_id TEXT NOT NULL, bed_raw TEXT NOT NULL, "
    "start_time_ns BIGINT, end_time_ns BIGINT NOT NULL, source BIGINT NOT NULL, placeholder BIGINT NOT NULL)",
    "CREATE INDEX IF NOT EXISTS adt_closed_stay_feed ON adt_closed_stay (feed)",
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
  std::unique_ptr<Stmt> put_meta, del_place, del_closed, del_top, del_fgroup, put_place, put_closed, put_top, put_fgroup;
  std::unique_ptr<Stmt> get_meta, get_place, get_closed, get_top, get_fgroup;
  std::unique_ptr<Stmt> survivor_of, repoint, put_name, get_group;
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
      "INSERT INTO adt_meta (feed, format_version, hash_rule, saved_at, source_offset, control_id, msh_time_ns, visit_id_sources) "
      "VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (feed) DO UPDATE SET format_version = excluded.format_version, "
      "hash_rule = excluded.hash_rule, saved_at = excluded.saved_at, source_offset = excluded.source_offset, "
      "control_id = excluded.control_id, msh_time_ns = excluded.msh_time_ns, visit_id_sources = excluded.visit_id_sources");
  s.del_place = db_->prepare("DELETE FROM adt_placement WHERE feed = ?");
  s.del_closed = db_->prepare("DELETE FROM adt_closed_stay WHERE feed = ?");
  s.del_top = db_->prepare("DELETE FROM adt_stale_top WHERE feed = ?");
  s.del_fgroup = db_->prepare("DELETE FROM adt_feed_group WHERE feed = ?");
  s.put_place = db_->prepare(
      "INSERT INTO adt_placement (feed, seq, visit, patient, account, bed_hospital, bed_unit, bed_id, bed_raw, time_ns, source, "
      "placeholder, in_bed_index) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)");
  s.put_closed = db_->prepare(
      "INSERT INTO adt_closed_stay (feed, seq, visit, patient, account, bed_hospital, bed_unit, bed_id, bed_raw, start_time_ns, "
      "end_time_ns, source, placeholder) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)");
  s.put_top = db_->prepare("INSERT INTO adt_stale_top (feed, source, t1, t2) VALUES (?, ?, ?, ?)");
  s.put_fgroup = db_->prepare("INSERT INTO adt_feed_group (feed, grp, pos, kind, surviving, alias) VALUES (?, ?, ?, ?, ?, ?)");
  s.get_meta = db_->prepare(
      "SELECT format_version, hash_rule, source_offset, control_id, msh_time_ns, visit_id_sources FROM adt_meta WHERE feed = ?");
  s.get_place = db_->prepare(
      "SELECT visit, patient, account, bed_hospital, bed_unit, bed_id, bed_raw, time_ns, source, placeholder, in_bed_index "
      "FROM adt_placement WHERE feed = ? ORDER BY seq");
  s.get_closed = db_->prepare(
      "SELECT visit, patient, account, bed_hospital, bed_unit, bed_id, bed_raw, start_time_ns, end_time_ns, source, placeholder "
      "FROM adt_closed_stay WHERE feed = ? ORDER BY seq");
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
// is left alone (a reader's stale checkpoint must not undo the writer's merges)
void SqlAdtStore::save(std::string_view feed, const AdtSnapshot& snap) {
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
      run(*s.put_meta);
    }
    for (Stmt* d : {s.del_place.get(), s.del_closed.get(), s.del_top.get(), s.del_fgroup.get()}) {
      Use u(*d);
      d->bind_text(1, feed);
      run(*d);
    }
    const auto bind_stay = [&](Stmt& q, std::int64_t seq, const std::string& visit, const std::string& patient,
                               const std::string& account, const AdtSnapshot::Bed& bed) {
      q.bind_text(1, feed);
      q.bind_i64(2, seq);
      q.bind_text(3, visit);
      q.bind_text(4, patient);
      q.bind_text(5, account);
      q.bind_text(6, bed.hospital);
      q.bind_text(7, bed.unit);
      q.bind_text(8, bed.id);
      q.bind_text(9, bed.raw);
    };
    for (std::size_t i = 0; i < snap.placements.size(); ++i) {
      const AdtSnapshot::Placement& p = snap.placements[i];
      Stmt& q = *s.put_place;
      Use u(q);
      bind_stay(q, static_cast<std::int64_t>(i), p.visit, p.patient, p.account, p.bed);
      q.bind_opt(10, p.time_ns);
      q.bind_i64(11, p.source);
      q.bind_i64(12, p.placeholder ? 1 : 0);
      q.bind_i64(13, p.indexed ? 1 : 0);
      run(q);
    }
    for (std::size_t i = 0; i < snap.closed.size(); ++i) {
      const AdtSnapshot::ClosedStay& c = snap.closed[i];
      Stmt& q = *s.put_closed;
      Use u(q);
      bind_stay(q, static_cast<std::int64_t>(i), c.visit, c.patient, c.account, c.bed);
      q.bind_opt(10, c.start_time_ns);
      q.bind_i64(11, c.end_time_ns);
      q.bind_i64(12, c.source);
      q.bind_i64(13, c.placeholder ? 1 : 0);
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
        Stmt& q = *s.get_closed;
        Use u(q);
        q.bind_text(1, feed);
        while (q.step()) {
          AdtSnapshot::ClosedStay c;
          c.visit = q.text(0), c.patient = q.text(1), c.account = q.text(2), c.bed = bed(q);
          c.start_time_ns = q.opt(7);
          c.end_time_ns = q.i64(8);
          c.source = static_cast<std::uint8_t>(q.i64(9));
          c.placeholder = q.i64(10) != 0;
          snap.closed.push_back(std::move(c));
        }
      }
      {
        Stmt& q = *s.get_top;
        Use u(q);
        q.bind_text(1, feed);
        while (q.step()) snap.tops.push_back({q.opt(0), q.opt(1)});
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

// every name of the group -> surviving; the names that pointed to an old survivor of one of them follow to the new survivor
void SqlAdtStore::merge(std::int64_t kind, std::string_view surviving, const std::vector<std::string>& aliases) {
  Stmts& s = *st_;
  std::vector<std::string_view> names{surviving};
  names.insert(names.end(), aliases.begin(), aliases.end());
  std::set<std::string> olds;
  for (std::string_view n : names) {
    Stmt& q = *s.survivor_of;
    Use u(q);
    q.bind_i64(1, kind);
    q.bind_text(2, n);
    if (q.step()) {
      std::string old = q.text(0);
      if (old != surviving) olds.insert(std::move(old));
    }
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

// frugal: DES-059  the writer's merge, in one transaction
void SqlAdtStore::put_merge(AdtSnapshot::Kind kind, std::string_view surviving, const std::vector<std::string>& aliases) {
  const std::lock_guard<std::mutex> lock(mu_);
  in_write([&] { merge(kind, surviving, aliases); });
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

}  // namespace hl7store::detail
