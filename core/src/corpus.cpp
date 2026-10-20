#include "hl7core/corpus.hpp"

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cstring>
#include <utility>

namespace hl7core {

// frugal: REQ-016
bool RecordSplitter::next(std::string_view& rec) {
  const char* const base = data_.data();
  const std::size_t n = data_.size();
  while (pos_ < n) {
    const std::size_t start = pos_;
    std::size_t piece_end = n, resume = n;
    std::size_t scan = start;
    while (scan < n) {
      const void* q = std::memchr(base + scan, '\n', n - scan);
      if (!q) break;
      const std::size_t k = static_cast<std::size_t>(static_cast<const char*>(q) - base);
      // chain of terminators beginning at this LF (a preceding CR belongs to it)
      const std::size_t run_start = (k > start && base[k - 1] == '\r') ? k - 1 : k;
      std::size_t e = k + 1;
      std::size_t terms = 1;
      for (;;) {
        if (e < n && base[e] == '\n') { ++e; ++terms; }
        else if (e + 1 < n && base[e] == '\r' && base[e + 1] == '\n') { e += 2; ++terms; }
        else break;
      }
      if (terms >= 2) {
        piece_end = run_start;
        resume = e;
        const std::size_t len = e - run_start;
        if (terms == 2 && len == 2) ++counts_.lf_lf;
        else if (terms == 2 && len == 4) ++counts_.crlf_crlf;
        else ++counts_.other;
        break;
      }
      scan = k + 1;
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

MappedFile::MappedFile(MappedFile&& o) noexcept
    : mapped_(std::exchange(o.mapped_, nullptr)), size_(std::exchange(o.size_, 0)), fallback_(std::move(o.fallback_)) {}

MappedFile& MappedFile::operator=(MappedFile&& o) noexcept {
  if (this != &o) {
    close();
    mapped_ = std::exchange(o.mapped_, nullptr);
    size_ = std::exchange(o.size_, 0);
    fallback_ = std::move(o.fallback_);
  }
  return *this;
}

void MappedFile::close() {
  if (mapped_) munmap(const_cast<char*>(mapped_), size_);
  mapped_ = nullptr;
  size_ = 0;
  fallback_.clear();
}

bool MappedFile::open(const char* path) {
  close();
  const int fd = ::open(path, O_RDONLY | O_CLOEXEC);
  if (fd < 0) return false;
  struct stat st;
  bool ok = fstat(fd, &st) == 0;
  if (ok && S_ISREG(st.st_mode) && st.st_size > 0) {
    void* p = mmap(nullptr, static_cast<std::size_t>(st.st_size), PROT_READ, MAP_PRIVATE, fd, 0);
    if (p != MAP_FAILED) {
      mapped_ = static_cast<const char*>(p);
      size_ = static_cast<std::size_t>(st.st_size);
      ::close(fd);
      return true;
    }
  }
  if (ok) {  // empty file, pipe or failed mapping: read it
    char buf[1 << 16];
    for (;;) {
      const ssize_t r = ::read(fd, buf, sizeof buf);
      if (r < 0) { ok = false; break; }
      if (r == 0) break;
      fallback_.append(buf, static_cast<std::size_t>(r));
    }
  }
  ::close(fd);
  if (!ok) fallback_.clear();
  return ok;
}

}  // namespace hl7core
