// hl7store: database adapters for hl7core::AdtStore (REQ-084, DES-059; plan .frugal/plans/concurrent-humming-giraffe.md, design 4).
// An optional library (CMake option HL7CORE_BUILD_STORE, OFF by default), not part of libhl7core: each adapter is built only when
// its database library is found (HL7STORE_HAVE_DUCKDB, HL7STORE_HAVE_SQLITE are defined for the adapters built).
//   DuckDbAdtStore: feeds in one process. One DuckDB file per process (DuckDB lets one process read and write a file); the sessions
//   of all feeds, on any threads, share one store object (one database handle and one connection, guarded by a mutex).
//   SqliteAdtStore: feeds in separate processes. Each process opens its own store object on the shared file (WAL mode: one writer
//   at a time and concurrent readers across processes; a busy timeout, 10 s by default, waits for the write lock). synchronous is
//   left at SQLite's default FULL (a committed checkpoint survives a power loss). Thread safe too (a mutex).
// Both use one schema (adt_schema, adt_meta, adt_group_name, adt_feed_group, adt_placement, adt_closed_stay, adt_stale_top,
// adt_time_sender),
// created on first open; a file of another schema version is refused (std::runtime_error).
//   save(feed, s, closed_before_ns): replaces the feed's checkpoint in one transaction (a failed save leaves the previous
//   checkpoint) and, in it, drops the feed's closed stays that ended before closed_before_ns. The snapshot's groups are kept with
//   the checkpoint (adt_feed_group) only; save never writes the shared group table, so a reader's checkpoint (even a stale one,
//   holding {S: a} after the writer merged S into T) leaves the writer's groups as they are.
//   put_closed / find_closed / rollback_closed (owner 2026-11-29): the feed's closed stays, versioned rows (feed, placeholder, key,
//   seq), each call its own transaction: put an upsert of its four, find the key's highest-seq row (a tombstone: none), rollback a
//   delete of the feed's rows above a seq.
//   load(feed, s): the feed's checkpoint as saved, its own groups included (false: none).
//   put_merge(kind, surviving, aliases): the only writer of the shared group table (one writer session per store, the owner's
//   rule): every alias and the survivor map to the survivor; names that pointed to an old survivor of any of these names are
//   re-pointed to the new one.
//   find_group(kind, text): the whole current group of the text's survivor (false: the store knows no group of the text).
// Database errors throw std::runtime_error (the engine's message).
// frugal: REQ-084
// frugal: DES-059
#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "hl7core/parse/adt_snapshot.hpp"

namespace hl7store {

// adt_schema.version of the files this library writes (2: adt_closed_stay keyed per (feed, placeholder, key), outside the checkpoint;
// 3: closed-stay rows versioned by commit sequence, tombstones, adt_meta.seq; 4: the fold stream, adt_time_sender and adt_meta.tl_*,
// ISS-551)
inline constexpr int kSchemaVersion = 4;

namespace detail {
class SqlAdtStore;   // the shared SQL logic over one engine connection (tools/store/src/sql_store.hpp)
}

// frugal: DES-059  DuckDB C API; path: a database file (created on first open) or ":memory:"
class DuckDbAdtStore final : public hl7core::AdtStore {
 public:
  explicit DuckDbAdtStore(const std::string& path);
  ~DuckDbAdtStore() override;
  DuckDbAdtStore(const DuckDbAdtStore&) = delete;
  DuckDbAdtStore& operator=(const DuckDbAdtStore&) = delete;

  void save(std::string_view feed, const hl7core::AdtSnapshot& s, std::int64_t closed_before_ns) override;
  bool load(std::string_view feed, hl7core::AdtSnapshot& s) override;
  bool find_group(hl7core::AdtSnapshot::Kind kind, std::string_view text, hl7core::AdtSnapshot::Group& g) override;
  void put_merge(hl7core::AdtSnapshot::Kind kind, std::string_view surviving, const std::vector<std::string>& aliases) override;
  void put_closed(std::string_view feed, const hl7core::AdtClosedStay& c) override;
  bool find_closed(std::string_view feed, bool placeholder, std::string_view key, hl7core::AdtClosedStay& c) override;
  void rollback_closed(std::string_view feed, std::uint64_t after_seq) override;

 private:
  std::unique_ptr<detail::SqlAdtStore> s_;
};

// frugal: DES-059  sqlite3 C API; path: a database file (created on first open, WAL mode); busy_timeout_ms: how long a write waits
// for another process's write lock before it fails (10 s); synchronous stays FULL
class SqliteAdtStore final : public hl7core::AdtStore {
 public:
  explicit SqliteAdtStore(const std::string& path, int busy_timeout_ms = 10000);
  ~SqliteAdtStore() override;
  SqliteAdtStore(const SqliteAdtStore&) = delete;
  SqliteAdtStore& operator=(const SqliteAdtStore&) = delete;

  void save(std::string_view feed, const hl7core::AdtSnapshot& s, std::int64_t closed_before_ns) override;
  bool load(std::string_view feed, hl7core::AdtSnapshot& s) override;
  bool find_group(hl7core::AdtSnapshot::Kind kind, std::string_view text, hl7core::AdtSnapshot::Group& g) override;
  void put_merge(hl7core::AdtSnapshot::Kind kind, std::string_view surviving, const std::vector<std::string>& aliases) override;
  void put_closed(std::string_view feed, const hl7core::AdtClosedStay& c) override;
  bool find_closed(std::string_view feed, bool placeholder, std::string_view key, hl7core::AdtClosedStay& c) override;
  void rollback_closed(std::string_view feed, std::uint64_t after_seq) override;

 private:
  std::unique_ptr<detail::SqlAdtStore> s_;
};

}  // namespace hl7store
