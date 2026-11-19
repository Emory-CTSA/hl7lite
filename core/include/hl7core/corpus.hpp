// A read-only file mapping. Record splitting (RecordSplitter, SeparatorCounts) lives in framing.hpp.
#pragma once

#include <cstddef>
#include <string>
#include <string_view>

#include "hl7core/parse/framing/framing.hpp"

namespace hl7core {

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
