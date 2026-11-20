#include "hl7core/io/mapped_file.hpp"

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <utility>

namespace hl7core {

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
      if (r < 0 && errno == EINTR) continue;   // frugal: ISS-400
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
