// The SQL logic both adapters share (REQ-084, DES-059): one schema, the save / load / put_merge / find_group and closed-stay statements, over a small
// engine interface (Db, Stmt) that duckdb_store.cpp and sqlite_store.cpp implement. Internal to hl7store.
// frugal: REQ-084
// frugal: DES-059
#pragma once

#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "hl7core/parse/adt_snapshot.hpp"

namespace hl7store::detail {

// A prepared statement. Parameters are 1-based, result columns 0-based; every integer column is BIGINT, every text column TEXT.
// step(): executes on its first call after the binds; true while a row is current. reset(): ends the execution, clears the binds.
class Stmt {
 public:
  virtual ~Stmt() = default;
  virtual void bind_null(int i) = 0;
  virtual void bind_i64(int i, std::int64_t v) = 0;
  virtual void bind_text(int i, std::string_view v) = 0;
  virtual bool step() = 0;
  virtual void reset() = 0;
  virtual bool is_null(int col) = 0;
  virtual std::int64_t i64(int col) = 0;
  virtual std::string text(int col) = 0;

  void bind_opt(int i, const std::optional<std::int64_t>& v) { v ? bind_i64(i, *v) : bind_null(i); }
  std::optional<std::int64_t> opt(int col) { return is_null(col) ? std::nullopt : std::optional<std::int64_t>(i64(col)); }
};

// One engine connection. exec: a statement with no parameters (DDL, transaction control); begin_write: the statement that starts a
// write transaction (SQLite: BEGIN IMMEDIATE, so a writer waits for the lock up front instead of failing on the upgrade).
class Db {
 public:
  virtual ~Db() = default;
  virtual void exec(const char* sql) = 0;
  virtual std::unique_ptr<Stmt> prepare(const char* sql) = 0;
  virtual const char* begin_write() const = 0;
  virtual const char* begin_read() const = 0;
};

// frugal: DES-059  the AdtStore operations over one connection; every call holds the mutex for its whole transaction
class SqlAdtStore {
 public:
  explicit SqlAdtStore(std::unique_ptr<Db> db);   // creates the schema on first open; another schema version: std::runtime_error
  ~SqlAdtStore();
  void save(std::string_view feed, const hl7core::AdtSnapshot& s, std::int64_t closed_before_ns);
  bool load(std::string_view feed, hl7core::AdtSnapshot& s);
  bool find_group(hl7core::AdtSnapshot::Kind kind, std::string_view text, hl7core::AdtSnapshot::Group& g);
  void put_merge(hl7core::AdtSnapshot::Kind kind, std::string_view surviving, const std::vector<std::string>& aliases);
  // frugal: REQ-084  the feed's closed stays (one row per feed, placeholder, key)
  void put_closed(std::string_view feed, const hl7core::AdtClosedStay& c);
  bool find_closed(std::string_view feed, bool placeholder, std::string_view key, hl7core::AdtClosedStay& c);
  void remove_closed(std::string_view feed, bool placeholder, std::string_view key);

 private:
  void merge(std::int64_t kind, std::string_view surviving, const std::vector<std::string>& aliases);   // inside a write transaction
  template <class F>
  void in_write(F&& f);

  std::mutex mu_;
  std::unique_ptr<Db> db_;
  struct Stmts;
  std::unique_ptr<Stmts> st_;
};

}  // namespace hl7store::detail
