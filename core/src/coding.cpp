#include "hl7core/coding.hpp"

#include <algorithm>
#include <cstring>
#include <filesystem>
#include <utility>

namespace hl7core {

// ---- SHA-256 ---------------------------------------------------------------------------------------------------------

namespace {

constexpr std::uint32_t kK[64] = {
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5, 0xd807aa98,
    0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786,
    0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8,
    0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13,
    0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819,
    0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a,
    0x5b9cca4f, 0x682e6ff3, 0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
    0xc67178f2};

inline std::uint32_t rotr(std::uint32_t x, int n) { return (x >> n) | (x << (32 - n)); }

}  // namespace

Sha256::Sha256() {
  static constexpr std::uint32_t init[8] = {0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
                                            0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19};
  std::memcpy(h_, init, sizeof h_);
}

void Sha256::block(const std::uint8_t* p) {
  std::uint32_t w[64];
  for (int i = 0; i < 16; ++i)
    w[i] = (std::uint32_t(p[4 * i]) << 24) | (std::uint32_t(p[4 * i + 1]) << 16) | (std::uint32_t(p[4 * i + 2]) << 8) |
           std::uint32_t(p[4 * i + 3]);
  for (int i = 16; i < 64; ++i) {
    const std::uint32_t s0 = rotr(w[i - 15], 7) ^ rotr(w[i - 15], 18) ^ (w[i - 15] >> 3);
    const std::uint32_t s1 = rotr(w[i - 2], 17) ^ rotr(w[i - 2], 19) ^ (w[i - 2] >> 10);
    w[i] = w[i - 16] + s0 + w[i - 7] + s1;
  }
  std::uint32_t a = h_[0], b = h_[1], c = h_[2], d = h_[3], e = h_[4], f = h_[5], g = h_[6], h = h_[7];
  for (int i = 0; i < 64; ++i) {
    const std::uint32_t t1 = h + (rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25)) + ((e & f) ^ (~e & g)) + kK[i] + w[i];
    const std::uint32_t t2 = (rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22)) + ((a & b) ^ (a & c) ^ (b & c));
    h = g; g = f; f = e; e = d + t1; d = c; c = b; b = a; a = t1 + t2;
  }
  h_[0] += a; h_[1] += b; h_[2] += c; h_[3] += d; h_[4] += e; h_[5] += f; h_[6] += g; h_[7] += h;
}

void Sha256::update(const void* data, std::size_t n) {
  const auto* p = static_cast<const std::uint8_t*>(data);
  total_ += n;
  if (fill_) {
    const std::size_t take = std::min(n, std::size_t{64} - fill_);
    std::memcpy(buf_ + fill_, p, take);
    fill_ += take;
    p += take;
    n -= take;
    if (fill_ < 64) return;
    block(buf_);
    fill_ = 0;
  }
  for (; n >= 64; n -= 64, p += 64) block(p);
  if (n) {
    std::memcpy(buf_, p, n);
    fill_ = n;
  }
}

void Sha256::final(std::uint8_t out[32]) {
  const std::uint64_t bits = total_ * 8;
  const std::uint8_t pad = 0x80;
  update(&pad, 1);
  const std::uint8_t zero = 0;
  while (fill_ != 56) update(&zero, 1);
  std::uint8_t len[8];
  for (int i = 0; i < 8; ++i) len[i] = static_cast<std::uint8_t>(bits >> (56 - 8 * i));
  update(len, 8);
  for (int i = 0; i < 8; ++i) {
    out[4 * i] = static_cast<std::uint8_t>(h_[i] >> 24);
    out[4 * i + 1] = static_cast<std::uint8_t>(h_[i] >> 16);
    out[4 * i + 2] = static_cast<std::uint8_t>(h_[i] >> 8);
    out[4 * i + 3] = static_cast<std::uint8_t>(h_[i]);
  }
}

namespace {
std::string hex32(const std::uint8_t d[32]) {
  static const char* digits = "0123456789abcdef";
  std::string s(64, '0');
  for (int i = 0; i < 32; ++i) {
    s[2 * i] = digits[d[i] >> 4];
    s[2 * i + 1] = digits[d[i] & 15];
  }
  return s;
}
}  // namespace

std::string sha256_hex(std::string_view data) {
  Sha256 h;
  h.update(data.data(), data.size());
  std::uint8_t d[32];
  h.final(d);
  return hex32(d);
}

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

const char* csv_err_name(CsvErr e) {
  switch (e) {
    case CsvErr::ok: return "ok";
    case CsvErr::empty: return "empty";
    case CsvErr::bad_header: return "bad_header";
    case CsvErr::bad_quote: return "bad_quote";
    case CsvErr::bad_row_width: return "bad_row_width";
    case CsvErr::unsorted: return "unsorted";
    case CsvErr::duplicate_key: return "duplicate_key";
    case CsvErr::too_large: return "too_large";
  }
  return "unknown";
}

namespace {

inline std::uint32_t rd32(const unsigned char* p) {
  return std::uint32_t(p[0]) | (std::uint32_t(p[1]) << 8) | (std::uint32_t(p[2]) << 16) | (std::uint32_t(p[3]) << 24);
}
inline std::uint64_t rd64(const unsigned char* p) { return rd32(p) | (std::uint64_t(rd32(p + 4)) << 32); }
inline void wr32(std::string& s, std::size_t at, std::uint32_t v) {
  for (int i = 0; i < 4; ++i) s[at + i] = static_cast<char>(v >> (8 * i));
}
inline void wr64(std::string& s, std::size_t at, std::uint64_t v) {
  for (int i = 0; i < 8; ++i) s[at + i] = static_cast<char>(v >> (8 * i));
}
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
  return hex32(reinterpret_cast<const std::uint8_t*>(file_.view().data()) + 40);
}

CodingErr CodingTable::verify() const {
  if (!open_) return CodingErr::missing;
  Sha256 h;
  h.update(body(), body_size_);
  std::uint8_t d[32];
  h.final(d);
  return std::memcmp(d, file_.view().data() + 40, 32) == 0 ? CodingErr::ok : CodingErr::hash_mismatch;
}

// frugal: REQ-038
CodingErr CodingTable::open(const char* path, const CodingExpect& expect) {
  open_ = false;
  MappedFile f;
  if (!f.open(path)) return CodingErr::missing;
  const std::string_view v = f.view();
  if (v.size() < 4 || std::memcmp(v.data(), "H7CT", 4) != 0) return CodingErr::bad_magic;
  if (v.size() < kCodingHeaderSize) return CodingErr::corrupt;
  const auto* h = reinterpret_cast<const unsigned char*>(v.data());
  if (rd32(h + 4) != kCodingFormat) return CodingErr::bad_format_version;
  const std::uint32_t version = rd32(h + 8), ncols = rd32(h + 12), nkeys = rd32(h + 16);
  const std::uint64_t nrows = rd64(h + 24), body_size = rd64(h + 32);
  if (ncols == 0 || nkeys == 0 || nkeys > ncols || body_size != v.size() - kCodingHeaderSize) return CodingErr::corrupt;
  if (nrows > 0xFFFFFFFFull || ncols > 4096) return CodingErr::corrupt;
  const std::uint64_t names = align8(std::uint64_t(ncols) * 4);
  const std::uint64_t index = align8(nrows * ncols * 4);  // nrows < 2^32 and ncols <= 4096: no overflow
  if (names + index > body_size) return CodingErr::corrupt;
  if (expect.check_version && version != expect.version) return CodingErr::version_mismatch;
  if (!expect.sha256.empty()) {
    if (expect.sha256 != hex32(h + 40)) return CodingErr::hash_mismatch;
    Sha256 s;
    s.update(h + kCodingHeaderSize, body_size);
    std::uint8_t d[32];
    s.final(d);
    if (std::memcmp(d, h + 40, 32) != 0) return CodingErr::hash_mismatch;
  }
  file_ = std::move(f);
  version_ = version;
  ncols_ = ncols;
  nkeys_ = nkeys;
  nrows_ = nrows;
  body_size_ = body_size;
  names_off_ = 0;
  index_off_ = names;
  arena_off_ = names + index;
  arena_size_ = body_size - arena_off_;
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

// ---- CSV compile -----------------------------------------------------------------------------------------------------

namespace {

// RFC 4180 record reader over a buffer. Fields are unescaped into `fields` (capacity reused). Quoted fields may hold
// commas, quotes ("") and line breaks; records end at CRLF, LF or end of input; a final empty line is not a record.
class CsvReader {
 public:
  explicit CsvReader(std::string_view s) : s_(s) {
    if (s_.size() >= 3 && s_.substr(0, 3) == "\xEF\xBB\xBF") pos_ = 3;  // UTF-8 byte order mark
  }
  bool at_end() const { return pos_ >= s_.size(); }
  // false on malformed quoting (bad = true); true with fields filled otherwise.
  bool next(std::vector<std::string>& fields, bool& bad) {
    bad = false;
    std::size_t n = 0;
    auto slot = [&]() -> std::string& {
      if (n == fields.size()) fields.emplace_back();
      std::string& f = fields[n++];
      f.clear();
      return f;
    };
    std::string* f = &slot();
    for (;;) {
      if (pos_ >= s_.size()) break;
      const char c = s_[pos_];
      if (c == '"' && f->empty()) {
        ++pos_;
        for (;;) {
          if (pos_ >= s_.size()) { bad = true; return false; }
          const char q = s_[pos_++];
          if (q == '"') {
            if (pos_ < s_.size() && s_[pos_] == '"') { f->push_back('"'); ++pos_; }
            else break;
          } else {
            f->push_back(q);
          }
        }
        if (pos_ < s_.size() && s_[pos_] != ',' && s_[pos_] != '\n' && s_[pos_] != '\r') { bad = true; return false; }
        continue;
      }
      if (c == ',') { ++pos_; f = &slot(); continue; }
      if (c == '\n') { ++pos_; break; }
      if (c == '\r' && pos_ + 1 < s_.size() && s_[pos_ + 1] == '\n') { pos_ += 2; break; }
      if (c == '"') { bad = true; return false; }  // a quote inside an unquoted field
      f->push_back(c);
      ++pos_;
    }
    fields.resize(n);
    return true;
  }

 private:
  std::string_view s_;
  std::size_t pos_ = 0;
};

}  // namespace

// frugal: REQ-038
CsvError compile_coding_csv(std::string_view csv, std::uint32_t version, std::string& out) {
  CsvReader rd(csv);
  std::vector<std::string> fields, prev;
  bool bad = false;
  auto fail = [](CsvErr c, std::size_t row) { return CsvError{c, row}; };

  if (rd.at_end()) return fail(CsvErr::empty, 0);
  if (!rd.next(fields, bad)) return fail(CsvErr::bad_quote, 1);
  const std::size_t ncols = fields.size();
  std::vector<std::string> names(ncols);
  std::size_t nkeys = 0;
  for (std::size_t i = 0; i < ncols; ++i) {
    std::string n = fields[i];
    const bool key = !n.empty() && n.back() == '*';
    if (key) n.pop_back();
    if (n.empty()) return fail(CsvErr::bad_header, 1);
    if (key && nkeys != i) return fail(CsvErr::bad_header, 1);  // keys must lead
    if (key) ++nkeys;
    for (std::size_t j = 0; j < i; ++j)
      if (names[j] == n) return fail(CsvErr::bad_header, 1);
    names[i] = std::move(n);
  }
  if (nkeys == 0) return fail(CsvErr::bad_header, 1);

  std::string arena;
  std::vector<std::uint32_t> index;
  auto put = [&](std::string_view s) -> bool {
    if (arena.size() + 4 + s.size() > 0xFFFFFFFFull) return false;
    const std::size_t at = arena.size();
    arena.resize(at + 4);
    wr32(arena, at, static_cast<std::uint32_t>(s.size()));
    arena.append(s);
    return true;
  };
  std::vector<std::uint32_t> name_offs(ncols);
  for (std::size_t i = 0; i < ncols; ++i) {
    name_offs[i] = static_cast<std::uint32_t>(arena.size());
    if (!put(names[i])) return fail(CsvErr::too_large, 1);
  }

  std::size_t record = 1, nrows = 0;
  while (!rd.at_end()) {
    ++record;
    if (!rd.next(fields, bad)) return fail(CsvErr::bad_quote, record);
    if (fields.size() == 1 && fields[0].empty()) continue;  // blank line (an empty cell alone is not a row)
    if (fields.size() != ncols) return fail(CsvErr::bad_row_width, record);
    if (nrows) {
      int cmp = 0;
      for (std::size_t c = 0; c < nkeys && cmp == 0; ++c) cmp = fields[c].compare(prev[c]);
      if (cmp < 0) return fail(CsvErr::unsorted, record);
      if (cmp == 0) return fail(CsvErr::duplicate_key, record);
    }
    for (std::size_t c = 0; c < ncols; ++c) {
      index.push_back(static_cast<std::uint32_t>(arena.size()));
      if (!put(fields[c])) return fail(CsvErr::too_large, record);
    }
    prev.assign(fields.begin(), fields.begin() + static_cast<std::ptrdiff_t>(nkeys));
    ++nrows;
  }

  const std::uint64_t names_sz = align8(std::uint64_t(ncols) * 4), index_sz = align8(std::uint64_t(index.size()) * 4);
  const std::uint64_t body_size = names_sz + index_sz + arena.size();
  out.assign(kCodingHeaderSize + body_size, '\0');
  std::memcpy(out.data(), "H7CT", 4);
  wr32(out, 4, kCodingFormat);
  wr32(out, 8, version);
  wr32(out, 12, static_cast<std::uint32_t>(ncols));
  wr32(out, 16, static_cast<std::uint32_t>(nkeys));
  wr64(out, 24, nrows);
  wr64(out, 32, body_size);
  std::size_t at = kCodingHeaderSize;
  for (std::size_t i = 0; i < ncols; ++i) wr32(out, at + i * 4, name_offs[i]);
  at += names_sz;
  for (std::size_t i = 0; i < index.size(); ++i) wr32(out, at + i * 4, index[i]);
  at += index_sz;
  std::memcpy(out.data() + at, arena.data(), arena.size());
  Sha256 h;
  h.update(out.data() + kCodingHeaderSize, body_size);
  h.final(reinterpret_cast<std::uint8_t*>(out.data()) + 40);
  return {};
}

// ---- profile pins ----------------------------------------------------------------------------------------------------

// frugal: REQ-038
ProfileError load_coding(const Profile& profile, std::span<const std::string> dirs, LoadedCoding& out) {
  namespace fs = std::filesystem;
  out = {};
  ProfileError err;
  auto fail = [&](ProfileErr c, std::size_t i) {
    err.code = c;
    err.path = "/coding/" + std::to_string(i);
    return err;
  };
  for (std::size_t i = 0; i < profile.coding.size(); ++i) {
    const CodingRef& ref = profile.coding[i];
    if (ref.file.empty()) continue;  // a pin without a file is a placeholder
    std::error_code ec;
    std::string path;
    const fs::path rel(ref.file);
    if (rel.is_absolute()) {
      path = ref.file;
    } else {
      for (const std::string& d : dirs) {
        const fs::path cand = fs::path(d) / rel;
        if (fs::exists(cand, ec)) { path = cand.string(); break; }
      }
    }
    if (path.empty()) return fail(ProfileErr::coding_missing, i);
    CodingExpect ex;
    ex.sha256 = ref.sha256;
    // the pinned version is the decimal release number; anything else cannot match
    std::uint64_t v = 0;
    bool dec = !ref.version.empty() && ref.version.size() <= 9;
    for (char ch : ref.version) {
      dec = dec && ch >= '0' && ch <= '9';
      if (dec) v = v * 10 + std::uint64_t(ch - '0');
    }
    if (!dec) return fail(ProfileErr::coding_version_mismatch, i);
    ex.check_version = true;
    ex.version = static_cast<std::uint32_t>(v);
    CodingTable t;
    switch (t.open(path.c_str(), ex)) {
      case CodingErr::ok: break;
      case CodingErr::missing: return fail(ProfileErr::coding_missing, i);
      case CodingErr::version_mismatch: return fail(ProfileErr::coding_version_mismatch, i);
      default: return fail(ProfileErr::coding_hash_mismatch, i);  // bad magic, damaged or different content
    }
    std::size_t k = 0;
    while (k < out.ids.size() && out.ids[k] != ref.id) ++k;
    if (k == out.ids.size()) {
      out.ids.push_back(ref.id);
      out.sets.emplace_back();
      out.sets[k].set_base(std::move(t));
    } else if (!out.sets[k].add_overlay(std::move(t))) {
      return fail(ProfileErr::bad_value, i);  // overlay with other columns than its base
    }
  }
  return err;
}

}  // namespace hl7core
