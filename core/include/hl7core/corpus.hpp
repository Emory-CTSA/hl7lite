// Canonical record splitting of a corpus file (bench/SPEC.md "Record splitting") and a read-only file mapping.
#pragma once

#include <cstddef>
#include <string>
#include <string_view>

namespace hl7core {

// How many separators of each kind were seen. A separator is a run of two or more line terminators ("\n" or "\r\n").
struct SeparatorCounts {
  std::size_t lf_lf = 0;      // exactly "\n\n"
  std::size_t crlf_crlf = 0;  // exactly "\r\n\r\n"
  std::size_t other = 0;      // every other run (mixed, longer)
};

// Yields the records of one buffer as views into it (no copies): pieces between separators, trimmed of leading and
// trailing CR/LF bytes only, empty pieces dropped, a trailing partial record kept. A lone CR, CR CR or a single
// newline is not a separator. A record never spans buffers: use one splitter per file.
// frugal: REQ-016
class RecordSplitter {
 public:
  explicit RecordSplitter(std::string_view data) : data_(data) {}
  bool next(std::string_view& record);  // false when exhausted
  const SeparatorCounts& counts() const { return counts_; }  // separators passed so far

 private:
  std::string_view data_;
  std::size_t pos_ = 0;
  SeparatorCounts counts_;
};

// Read-only mapping of a whole file, released on destruction. Empty files and files that cannot be mapped (pipes)
// are read into memory instead. Move-only.
class MappedFile {
 public:
  MappedFile() = default;
  MappedFile(const MappedFile&) = delete;
  MappedFile& operator=(const MappedFile&) = delete;
  MappedFile(MappedFile&& o) noexcept;
  MappedFile& operator=(MappedFile&& o) noexcept;
  ~MappedFile() { close(); }

  bool open(const char* path);  // false on any failure (no message; the caller knows the path)
  void close();
  std::string_view view() const { return mapped_ ? std::string_view(mapped_, size_) : std::string_view(fallback_); }

 private:
  const char* mapped_ = nullptr;
  std::size_t size_ = 0;
  std::string fallback_;
};

}  // namespace hl7core
