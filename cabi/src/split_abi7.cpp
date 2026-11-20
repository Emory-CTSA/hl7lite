// Frozen ABI 7 implementation of the deprecated hl7c_split_buffer (ISS-409). Buffer splitting left libhl7core for tools/io
// (hl7core_split, hl7io_split_buffer); this private copy keeps the ABI 7 results exactly as they were (scalar boundary search,
// "any 0x0B selects mllp" in auto mode, an mllp frame runs to the next 0x1C) and is deleted at ABI 8 with its CMake line.
// It holds the only byte logic in cabi/: CON-010 exception until ABI 8 (ISS-409); c_api.cpp stays free of it.
// frugal: ISS-409
// frugal: ISS-132
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <new>
#include <string_view>
#include <utility>
#include <vector>

#include "hl7core/cabi/hl7core_c.h"

namespace {

using Spans = std::vector<std::pair<std::int64_t, std::int64_t>>;

// The scalar tier of the former RecordSplitter: pieces between runs of two or more line terminators, trimmed of CR/LF only.
class Blank {
 public:
  explicit Blank(std::string_view d) : data_(d) {}
  bool next(std::string_view& rec) {
    const char* const base = data_.data();
    const std::size_t n = data_.size();
    while (pos_ < n) {
      const std::size_t start = pos_;
      std::size_t piece_end = n, resume = n;
      const std::size_t k = boundary(base, n, start);
      if (k < n) {
        const std::size_t run_start = (k > start && base[k - 1] == '\r') ? k - 1 : k;
        std::size_t e = k + 1;
        for (;;) {
          if (e < n && base[e] == '\n') ++e;
          else if (e + 1 < n && base[e] == '\r' && base[e + 1] == '\n') e += 2;
          else break;
        }
        piece_end = run_start;
        resume = e;
      }
      pos_ = resume;
      std::size_t b = start, e = piece_end;
      while (b < e && (base[b] == '\r' || base[b] == '\n')) ++b;
      while (e > b && (base[e - 1] == '\r' || base[e - 1] == '\n')) --e;
      if (e > b) {
        rec = std::string_view(base + b, e - b);
        return true;
      }
    }
    return false;
  }

 private:
  // The first LF at k >= scan that is followed by LF or CR LF, or n.
  static std::size_t boundary(const char* base, std::size_t n, std::size_t scan) {
    for (std::size_t i = scan; i < n;) {
      const void* q = std::memchr(base + i, '\n', n - i);
      if (!q) return n;
      const std::size_t k = static_cast<std::size_t>(static_cast<const char*>(q) - base);
      if (k + 1 < n && base[k + 1] == '\n') return k;
      if (k + 2 < n && base[k + 1] == '\r' && base[k + 2] == '\n') return k;
      i = k + 1;
    }
    return n;
  }
  std::string_view data_;
  std::size_t pos_ = 0;
};

// false: unknown mode (spans untouched)
bool split(std::string_view buf, std::int32_t mode, Spans& spans) {
  // leading whitespace and trailing blank lines trimmed (spaces before the last terminator stay); blank pieces dropped
  auto push = [&](std::size_t b, std::size_t e) {
    while (b < e && (buf[b] == '\r' || buf[b] == '\n' || buf[b] == ' ' || buf[b] == '\t')) ++b;
    for (std::size_t k = e; k > b; --k) {
      const char c = buf[k - 1];
      if (c == '\r' || c == '\n') e = k - 1;
      else if (c != ' ' && c != '\t') break;
    }
    std::size_t k = b;
    while (k < e && (buf[k] == ' ' || buf[k] == '\t')) ++k;
    if (k < e) spans.emplace_back(static_cast<std::int64_t>(b), static_cast<std::int64_t>(e - b));
  };
  if (mode == HL7C_SPLIT_AUTO) mode = buf.find('\x0b') != std::string_view::npos ? HL7C_SPLIT_MLLP : HL7C_SPLIT_MSH;
  switch (mode) {
    case HL7C_SPLIT_BLANK: {
      Blank sp(buf);
      std::string_view r;
      while (sp.next(r)) spans.emplace_back(r.data() - buf.data(), static_cast<std::int64_t>(r.size()));
      return true;
    }
    case HL7C_SPLIT_MLLP: {
      std::size_t p = 0;
      while ((p = buf.find('\x0b', p)) != std::string_view::npos) {
        const std::size_t b = p + 1;
        std::size_t e = buf.find('\x1c', b);
        if (e == std::string_view::npos) e = buf.size();
        push(b, e);
        p = e;
      }
      return true;
    }
    case HL7C_SPLIT_MSH: {
      std::size_t start = 0;
      for (std::size_t i = 0; i + 3 <= buf.size(); ++i) {
        if ((i == 0 || buf[i - 1] == '\r' || buf[i - 1] == '\n') && buf.compare(i, 3, "MSH") == 0) {
          push(start, i);
          start = i;
        }
      }
      push(start, buf.size());
      return true;
    }
    default: return false;
  }
}

hl7c_status status(int32_t code, std::int64_t pos) { return {code, pos}; }

}  // namespace

hl7c_status hl7c_split_buffer(const char* buf, int64_t len, int32_t split_mode, int64_t* offsets, int64_t* lengths, int64_t cap,
                              int64_t* n) {
  try {
    if (!buf && len != 0) return status(HL7C_E_ARG, 0);
    if (len < 0) return status(HL7C_E_ARG, 1);
    if (cap < 0 || (cap > 0 && (!offsets || !lengths))) return status(HL7C_E_ARG, 3);
    if (!n) return status(HL7C_E_ARG, 6);
    Spans sp;
    if (!split(std::string_view(buf ? buf : "", static_cast<std::size_t>(len)), split_mode, sp)) return status(HL7C_E_RANGE, split_mode);
    for (std::size_t i = 0; i < sp.size() && static_cast<std::int64_t>(i) < cap; ++i) {
      offsets[i] = sp[i].first;
      lengths[i] = sp[i].second;
    }
    *n = static_cast<int64_t>(sp.size());
    return status(HL7C_OK, -1);
  } catch (const std::bad_alloc&) {
    return status(HL7C_E_NOMEM, -1);
  } catch (...) {
    return status(HL7C_E_INTERNAL, -1);
  }
}
