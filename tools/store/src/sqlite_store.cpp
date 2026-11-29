// SqliteAdtStore (REQ-084, DES-059): the shared SQL logic over one sqlite3 connection. WAL mode (one writer and concurrent readers
// across processes), a busy timeout, prepared statements; write transactions start with BEGIN IMMEDIATE, so a second writer waits
// for the lock (the busy timeout) instead of failing on a lock upgrade.
// frugal: REQ-084
// frugal: DES-059
#include <sqlite3.h>

#include <stdexcept>
#include <string>

#include "hl7store/adt_store.hpp"
#include "sql_store.hpp"

namespace hl7store {

namespace {

[[noreturn]] void fail(sqlite3* db, const char* what) {
  throw std::runtime_error(std::string("hl7store sqlite: ") + what + ": " + (db ? sqlite3_errmsg(db) : "out of memory"));
}

class SqliteStmt final : public detail::Stmt {
 public:
  SqliteStmt(sqlite3* db, const char* sql) : db_(db) {
    if (sqlite3_prepare_v3(db, sql, -1, SQLITE_PREPARE_PERSISTENT, &s_, nullptr) != SQLITE_OK) fail(db, "prepare");
  }
  ~SqliteStmt() override { sqlite3_finalize(s_); }
  SqliteStmt(const SqliteStmt&) = delete;
  SqliteStmt& operator=(const SqliteStmt&) = delete;

  void bind_null(int i) override { check(sqlite3_bind_null(s_, i)); }
  void bind_i64(int i, std::int64_t v) override { check(sqlite3_bind_int64(s_, i, v)); }
  void bind_text(int i, std::string_view v) override {
    check(sqlite3_bind_text64(s_, i, v.data(), v.size(), SQLITE_TRANSIENT, SQLITE_UTF8));
  }
  bool step() override {
    const int rc = sqlite3_step(s_);
    if (rc == SQLITE_ROW) return true;
    if (rc == SQLITE_DONE) return false;
    fail(db_, "step");
  }
  void reset() override {
    sqlite3_reset(s_);
    sqlite3_clear_bindings(s_);
  }
  bool is_null(int col) override { return sqlite3_column_type(s_, col) == SQLITE_NULL; }
  std::int64_t i64(int col) override { return sqlite3_column_int64(s_, col); }
  std::string text(int col) override {
    const auto* p = reinterpret_cast<const char*>(sqlite3_column_text(s_, col));
    const int n = sqlite3_column_bytes(s_, col);
    return p ? std::string(p, static_cast<std::size_t>(n)) : std::string();
  }

 private:
  void check(int rc) {
    if (rc != SQLITE_OK) fail(db_, "bind");
  }
  sqlite3* db_;
  sqlite3_stmt* s_ = nullptr;
};

class SqliteDb final : public detail::Db {
 public:
  SqliteDb(const std::string& path, int busy_timeout_ms) {
    const int rc = sqlite3_open_v2(path.c_str(), &db_, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_NOMUTEX, nullptr);
    if (rc != SQLITE_OK) {
      const std::string msg = db_ ? sqlite3_errmsg(db_) : "out of memory";
      sqlite3_close(db_);
      throw std::runtime_error("hl7store sqlite: open " + path + ": " + msg);
    }
    try {
      sqlite3_busy_timeout(db_, busy_timeout_ms);
      SqliteStmt wal(db_, "PRAGMA journal_mode=WAL");
      const std::string mode = wal.step() ? wal.text(0) : std::string();
      wal.reset();
      if (mode != "wal" && path != ":memory:" && !path.empty())
        throw std::runtime_error("hl7store sqlite: " + path + ": WAL mode refused (journal_mode " + mode + ")");
    } catch (...) {
      sqlite3_close(db_);
      throw;
    }
  }
  ~SqliteDb() override { sqlite3_close(db_); }
  SqliteDb(const SqliteDb&) = delete;
  SqliteDb& operator=(const SqliteDb&) = delete;

  void exec(const char* sql) override {
    char* err = nullptr;
    if (sqlite3_exec(db_, sql, nullptr, nullptr, &err) != SQLITE_OK) {
      const std::string msg = err ? err : sqlite3_errmsg(db_);
      sqlite3_free(err);
      throw std::runtime_error(std::string("hl7store sqlite: ") + msg);
    }
  }
  std::unique_ptr<detail::Stmt> prepare(const char* sql) override { return std::make_unique<SqliteStmt>(db_, sql); }
  const char* begin_write() const override { return "BEGIN IMMEDIATE"; }
  const char* begin_read() const override { return "BEGIN"; }

 private:
  sqlite3* db_ = nullptr;
};

}  // namespace

SqliteAdtStore::SqliteAdtStore(const std::string& path, int busy_timeout_ms)
    : s_(std::make_unique<detail::SqlAdtStore>(std::make_unique<SqliteDb>(path, busy_timeout_ms))) {}
SqliteAdtStore::~SqliteAdtStore() = default;
void SqliteAdtStore::save(std::string_view feed, const hl7core::AdtSnapshot& s, std::int64_t closed_before_ns) {
  s_->save(feed, s, closed_before_ns);
}
bool SqliteAdtStore::load(std::string_view feed, hl7core::AdtSnapshot& s) { return s_->load(feed, s); }
bool SqliteAdtStore::find_group(hl7core::AdtSnapshot::Kind kind, std::string_view text, hl7core::AdtSnapshot::Group& g) {
  return s_->find_group(kind, text, g);
}
void SqliteAdtStore::put_merge(std::string_view feed, std::uint64_t seq, hl7core::AdtSnapshot::Kind kind, std::string_view surviving,
                               const std::vector<std::string>& aliases) {
  s_->put_merge(feed, seq, kind, surviving, aliases);
}
// frugal: ISS-552
void SqliteAdtStore::rollback_groups(std::string_view feed, std::uint64_t after_seq) { s_->rollback_groups(feed, after_seq); }
// frugal: REQ-084
void SqliteAdtStore::put_closed(std::string_view feed, const hl7core::AdtClosedStay& c) { s_->put_closed(feed, c); }
bool SqliteAdtStore::find_closed(std::string_view feed, bool placeholder, std::string_view key, hl7core::AdtClosedStay& c) {
  return s_->find_closed(feed, placeholder, key, c);
}
void SqliteAdtStore::rollback_closed(std::string_view feed, std::uint64_t after_seq) { s_->rollback_closed(feed, after_seq); }

}  // namespace hl7store
