// frugal: ISS-207
// Coding table compiler (CSV -> .h7ct) and profile pin loader: authoring-time code, moved out of libhl7core (R8).
#include "coding_compile.hpp"

#include <cstring>
#include <filesystem>
#include <utility>

#include "hl7core/parse/dispatch/sha256.hpp"

namespace hl7core {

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

inline void wr32(std::string& s, std::size_t at, std::uint32_t v) {
  for (int i = 0; i < 4; ++i) s[at + i] = static_cast<char>(v >> (8 * i));
}
inline void wr64(std::string& s, std::size_t at, std::uint64_t v) {
  for (int i = 0; i < 8; ++i) s[at + i] = static_cast<char>(v >> (8 * i));
}
inline std::uint64_t align8(std::uint64_t n) { return (n + 7) & ~std::uint64_t{7}; }

}  // namespace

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
ProfileError load_pinned_coding(const Profile& profile, std::span<const std::string> dirs, LoadedCoding& out) {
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
