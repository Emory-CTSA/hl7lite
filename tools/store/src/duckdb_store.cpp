// DuckDbAdtStore (REQ-084, DES-059): the shared SQL logic over one DuckDB database handle and one connection (the SqlAdtStore mutex
// guards it), so the sessions of all feeds in a process, on any threads, share one store object. Results are read chunk by chunk
// (duckdb_fetch_chunk); every column the statements select is BIGINT or VARCHAR.
// frugal: REQ-084
// frugal: DES-059
#include <duckdb.h>

#include <stdexcept>
#include <string>

#include "hl7store/adt_store.hpp"
#include "sql_store.hpp"

namespace hl7store {

namespace {

class DuckStmt final : public detail::Stmt {
 public:
  DuckStmt(duckdb_connection con, const char* sql) {
    if (duckdb_prepare(con, sql, &p_) == DuckDBError) {
      const std::string msg = p_ ? duckdb_prepare_error(p_) : "out of memory";
      duckdb_destroy_prepare(&p_);
      throw std::runtime_error("hl7store duckdb: prepare: " + msg);
    }
  }
  ~DuckStmt() override {
    reset();
    duckdb_destroy_prepare(&p_);
  }
  DuckStmt(const DuckStmt&) = delete;
  DuckStmt& operator=(const DuckStmt&) = delete;

  void bind_null(int i) override { check(duckdb_bind_null(p_, static_cast<idx_t>(i))); }
  void bind_i64(int i, std::int64_t v) override { check(duckdb_bind_int64(p_, static_cast<idx_t>(i), v)); }
  void bind_text(int i, std::string_view v) override {
    check(duckdb_bind_varchar_length(p_, static_cast<idx_t>(i), v.data(), static_cast<idx_t>(v.size())));
  }
  bool step() override {
    if (!ran_) {
      ran_ = true;
      if (duckdb_execute_prepared(p_, &res_) == DuckDBError) {
        const std::string msg = duckdb_result_error(&res_) ? duckdb_result_error(&res_) : "execute failed";
        duckdb_destroy_result(&res_);
        res_ = {};
        throw std::runtime_error("hl7store duckdb: " + msg);
      }
      have_res_ = true;
    }
    if (chunk_ && row_ + 1 < n_) {
      ++row_;
      return true;
    }
    for (;;) {
      if (chunk_) duckdb_destroy_data_chunk(&chunk_);
      chunk_ = duckdb_fetch_chunk(res_);
      if (!chunk_) return false;
      n_ = duckdb_data_chunk_get_size(chunk_);
      row_ = 0;
      if (n_ > 0) return true;
    }
  }
  void reset() override {
    if (chunk_) duckdb_destroy_data_chunk(&chunk_);
    chunk_ = nullptr;
    if (have_res_) duckdb_destroy_result(&res_);
    have_res_ = false, ran_ = false, n_ = 0, row_ = 0;
    if (p_) duckdb_clear_bindings(p_);
  }
  bool is_null(int col) override {
    uint64_t* valid = duckdb_vector_get_validity(vec(col));
    return valid && !duckdb_validity_row_is_valid(valid, row_);
  }
  std::int64_t i64(int col) override { return static_cast<const int64_t*>(duckdb_vector_get_data(vec(col)))[row_]; }
  std::string text(int col) override {
    auto* d = static_cast<duckdb_string_t*>(duckdb_vector_get_data(vec(col)));
    return std::string(duckdb_string_t_data(&d[row_]), duckdb_string_t_length(d[row_]));
  }

 private:
  duckdb_vector vec(int col) { return duckdb_data_chunk_get_vector(chunk_, static_cast<idx_t>(col)); }
  void check(duckdb_state st) {
    if (st == DuckDBError) throw std::runtime_error("hl7store duckdb: bind failed");
  }
  duckdb_prepared_statement p_ = nullptr;
  duckdb_result res_{};
  duckdb_data_chunk chunk_ = nullptr;
  idx_t n_ = 0, row_ = 0;
  bool ran_ = false, have_res_ = false;
};

class DuckDb final : public detail::Db {
 public:
  explicit DuckDb(const std::string& path) {
    char* err = nullptr;
    const char* p = path == ":memory:" || path.empty() ? nullptr : path.c_str();
    if (duckdb_open_ext(p, &db_, nullptr, &err) == DuckDBError) {
      const std::string msg = err ? err : "open failed";
      duckdb_free(err);
      throw std::runtime_error("hl7store duckdb: open " + path + ": " + msg);
    }
    if (duckdb_connect(db_, &con_) == DuckDBError) {
      duckdb_close(&db_);
      throw std::runtime_error("hl7store duckdb: connect " + path);
    }
  }
  ~DuckDb() override {
    duckdb_disconnect(&con_);
    duckdb_close(&db_);
  }
  DuckDb(const DuckDb&) = delete;
  DuckDb& operator=(const DuckDb&) = delete;

  void exec(const char* sql) override {
    duckdb_result r;
    const duckdb_state st = duckdb_query(con_, sql, &r);
    std::string msg;
    if (st == DuckDBError) msg = duckdb_result_error(&r) ? duckdb_result_error(&r) : "query failed";
    duckdb_destroy_result(&r);
    if (st == DuckDBError) throw std::runtime_error("hl7store duckdb: " + msg);
  }
  std::unique_ptr<detail::Stmt> prepare(const char* sql) override { return std::make_unique<DuckStmt>(con_, sql); }
  const char* begin_write() const override { return "BEGIN TRANSACTION"; }
  const char* begin_read() const override { return "BEGIN TRANSACTION"; }

 private:
  duckdb_database db_ = nullptr;
  duckdb_connection con_ = nullptr;
};

}  // namespace

DuckDbAdtStore::DuckDbAdtStore(const std::string& path)
    : s_(std::make_unique<detail::SqlAdtStore>(std::make_unique<DuckDb>(path))) {}
DuckDbAdtStore::~DuckDbAdtStore() = default;
void DuckDbAdtStore::save(std::string_view feed, const hl7core::AdtSnapshot& s, std::int64_t closed_before_ns) {
  s_->save(feed, s, closed_before_ns);
}
bool DuckDbAdtStore::load(std::string_view feed, hl7core::AdtSnapshot& s) { return s_->load(feed, s); }
bool DuckDbAdtStore::find_group(hl7core::AdtSnapshot::Kind kind, std::string_view text, hl7core::AdtSnapshot::Group& g) {
  return s_->find_group(kind, text, g);
}
void DuckDbAdtStore::put_merge(std::string_view feed, std::uint64_t seq, hl7core::AdtSnapshot::Kind kind, std::string_view surviving,
                               const std::vector<std::string>& aliases) {
  s_->put_merge(feed, seq, kind, surviving, aliases);
}
// frugal: ISS-552
void DuckDbAdtStore::rollback_groups(std::string_view feed, std::uint64_t after_seq) { s_->rollback_groups(feed, after_seq); }
// frugal: REQ-084
void DuckDbAdtStore::put_closed(std::string_view feed, const hl7core::AdtClosedStay& c) { s_->put_closed(feed, c); }
bool DuckDbAdtStore::find_closed(std::string_view feed, bool placeholder, std::string_view key, hl7core::AdtClosedStay& c) {
  return s_->find_closed(feed, placeholder, key, c);
}
void DuckDbAdtStore::rollback_closed(std::string_view feed, std::uint64_t after_seq) { s_->rollback_closed(feed, after_seq); }

}  // namespace hl7store
