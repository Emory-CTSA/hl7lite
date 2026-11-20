// frugal: ISS-207 (R8: compiler and pin loader moved to tools/codegen/profile/coding_compile.*; SHA-256 to sha256.cpp)
#include "coding.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <utility>

#include "hl7core/parse/dispatch/sha256.hpp"

namespace hl7core {

// ---- file layout -----------------------------------------------------------------------------------------------------
//
//   0  "H7CT"  4  format_version u32  8  table_version u32  12 ncols u32  16 nkeys u32  20 reserved u32
//   24 nrows u64   32 body_size u64   40 sha256(body) [32]   72..127 zero
//   body: column-name offsets (ncols x u32, padded to 8) | row index (nrows x ncols x u32, padded to 8) | arena
//   arena: strings as u32 length + bytes; an offset in the name table or the row index points at the length.
// All integers little-endian. Offsets are relative to the arena start, so the arena is limited to 4 GiB.

const char* coding_err_name(CodingErr e) {
  switch (e) {
    case CodingErr::ok: return "ok";
    case CodingErr::missing: return "missing";
    case CodingErr::bad_magic: return "bad_magic";
    case CodingErr::bad_format_version: return "bad_format_version";
    case CodingErr::corrupt: return "corrupt";
    case CodingErr::hash_mismatch: return "hash_mismatch";
    case CodingErr::version_mismatch: return "version_mismatch";
  }
  return "unknown";
}

namespace {

inline std::uint32_t rd32(const unsigned char* p) {
  return std::uint32_t(p[0]) | (std::uint32_t(p[1]) << 8) | (std::uint32_t(p[2]) << 16) | (std::uint32_t(p[3]) << 24);
}
inline std::uint64_t rd64(const unsigned char* p) { return rd32(p) | (std::uint64_t(rd32(p + 4)) << 32); }
inline std::uint64_t align8(std::uint64_t n) { return (n + 7) & ~std::uint64_t{7}; }

}  // namespace

// ---- CodingRow / CodingTable ----------------------------------------------------------------------------------------

std::size_t CodingRow::size() const { return t_->ncols_; }
std::string_view CodingRow::operator[](std::size_t col) const { return col < t_->ncols_ ? t_->cell(row_, col) : std::string_view(); }

// A cell is read through the row index; every offset is bounds checked so a damaged file cannot read outside the map.
std::string_view CodingTable::cell(std::size_t r, std::size_t c) const {
  const unsigned char* b = body();
  const std::uint32_t off = rd32(b + index_off_ + (std::uint64_t(r) * ncols_ + c) * 4);
  if (std::uint64_t(off) + 4 > arena_size_) return {};
  const unsigned char* s = b + arena_off_ + off;
  const std::uint32_t len = rd32(s);
  if (std::uint64_t(off) + 4 + len > arena_size_) return {};
  return std::string_view(reinterpret_cast<const char*>(s + 4), len);
}

std::string_view CodingTable::column_name(std::size_t i) const {
  if (!open_ || i >= ncols_) return {};
  const unsigned char* b = body();
  const std::uint32_t off = rd32(b + names_off_ + i * 4);
  if (std::uint64_t(off) + 4 > arena_size_) return {};
  const unsigned char* s = b + arena_off_ + off;
  const std::uint32_t len = rd32(s);
  if (std::uint64_t(off) + 4 + len > arena_size_) return {};
  return std::string_view(reinterpret_cast<const char*>(s + 4), len);
}

std::string CodingTable::body_sha256() const {
  if (!open_) return {};
  return sha256_digest_hex(data_ + 40);
}

CodingErr CodingTable::verify() const {
  if (!open_) return CodingErr::missing;
  Sha256 h;
  h.update(body(), body_size_);
  std::uint8_t d[32];
  h.final(d);
  return std::memcmp(d, data_ + 40, 32) == 0 ? CodingErr::ok : CodingErr::hash_mismatch;
}

// frugal: REQ-038
// frugal: ISS-400  read into memory (a mapping would change under a concurrent truncation: SIGBUS); load() then verifies the copy
CodingErr CodingTable::open(const char* path, const CodingExpect& expect) {
  open_ = false;
  std::vector<unsigned char> f;
  const int fd = ::open(path, O_RDONLY | O_CLOEXEC);
  if (fd < 0) return CodingErr::missing;
  bool ok = true;
  unsigned char buf[1 << 16];
  for (;;) {
    const ssize_t r = ::read(fd, buf, sizeof buf);
    if (r < 0 && errno == EINTR) continue;
    if (r < 0) { ok = false; break; }
    if (r == 0) break;
    f.insert(f.end(), buf, buf + r);
  }
  ::close(fd);
  if (!ok) return CodingErr::missing;
  const CodingErr e = load(f.data(), f.size(), expect);
  if (e != CodingErr::ok) return e;
  file_ = std::move(f);
  data_ = file_.data();
  return CodingErr::ok;
}

// frugal: REQ-038
CodingErr CodingTable::load(const std::uint8_t* h, std::size_t size, const CodingExpect& expect) {
  open_ = false;
  if (size < 4 || std::memcmp(h, "H7CT", 4) != 0) return CodingErr::bad_magic;
  if (size < kCodingHeaderSize) return CodingErr::corrupt;
  if (rd32(h + 4) != kCodingFormat) return CodingErr::bad_format_version;
  const std::uint32_t version = rd32(h + 8), ncols = rd32(h + 12), nkeys = rd32(h + 16);
  const std::uint64_t nrows = rd64(h + 24), body_size = rd64(h + 32);
  if (ncols == 0 || nkeys == 0 || nkeys > ncols || body_size != size - kCodingHeaderSize) return CodingErr::corrupt;
  if (nrows > 0xFFFFFFFFull || ncols > 4096) return CodingErr::corrupt;
  const std::uint64_t names = align8(std::uint64_t(ncols) * 4);
  const std::uint64_t index = align8(nrows * ncols * 4);  // nrows < 2^32 and ncols <= 4096: no overflow
  if (names + index > body_size) return CodingErr::corrupt;
  if (expect.check_version && version != expect.version) return CodingErr::version_mismatch;
  // frugal: ISS-400  the body hash is always verified; a pin is checked on top
  if (!expect.sha256.empty() && expect.sha256 != sha256_digest_hex(h + 40)) return CodingErr::hash_mismatch;
  {
    Sha256 s;
    s.update(h + kCodingHeaderSize, body_size);
    std::uint8_t d[32];
    s.final(d);
    if (std::memcmp(d, h + 40, 32) != 0) return CodingErr::hash_mismatch;
  }
  file_.clear();
  data_ = h;
  version_ = version;
  ncols_ = ncols;
  nkeys_ = nkeys;
  nrows_ = nrows;
  body_size_ = body_size;
  names_off_ = 0;
  index_off_ = names;
  arena_off_ = names + index;
  arena_size_ = body_size - arena_off_;
  // frugal: ISS-400  lookup_n binary-searches the key columns: the rows must be in key order (a hashed file can still be unsorted)
  for (std::uint64_t r = 1; r < nrows; ++r) {
    int cmp = 0;
    for (std::size_t c = 0; c < nkeys_ && cmp == 0; ++c) cmp = cell(r - 1, c).compare(cell(r, c));
    if (cmp > 0) {
      data_ = nullptr;
      return CodingErr::corrupt;
    }
  }
  open_ = true;
  return CodingErr::ok;
}

std::optional<CodingRow> CodingTable::lookup_n(const std::string_view* key, std::size_t n) const {
  if (!open_ || n != nkeys_) return std::nullopt;
  std::size_t lo = 0, hi = static_cast<std::size_t>(nrows_);
  while (lo < hi) {
    const std::size_t mid = lo + (hi - lo) / 2;
    int cmp = 0;
    for (std::size_t c = 0; c < nkeys_ && cmp == 0; ++c) cmp = cell(mid, c).compare(key[c]);
    if (cmp == 0) return CodingRow(this, mid);
    if (cmp < 0) lo = mid + 1;
    else hi = mid;
  }
  return std::nullopt;
}

// ---- CodingSet --------------------------------------------------------------------------------------------------------

bool CodingSet::set_base(CodingTable&& t) {
  if (!t.is_open() || !tables_.empty()) return false;
  tables_.push_back(std::move(t));
  return true;
}

bool CodingSet::add_overlay(CodingTable&& t) {
  if (tables_.empty() || !t.is_open()) return false;
  const CodingTable& b = tables_.front();
  if (t.columns() != b.columns() || t.key_columns() != b.key_columns()) return false;
  for (std::size_t i = 0; i < b.columns(); ++i)
    if (t.column_name(i) != b.column_name(i)) return false;
  tables_.push_back(std::move(t));
  return true;
}

std::optional<CodingRow> CodingSet::lookup_n(const std::string_view* key, std::size_t n) const {
  for (std::size_t i = tables_.size(); i-- > 0;)
    if (auto r = tables_[i].lookup_n(key, n)) return r;
  return std::nullopt;
}

}  // namespace hl7core
