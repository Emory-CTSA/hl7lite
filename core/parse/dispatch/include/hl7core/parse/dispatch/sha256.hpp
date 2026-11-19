// SHA-256 (FIPS 180-4), dependency-free. Pins coding tables (coding.hpp) and the H7FE2 routing table (plan_routing.cpp).
#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

namespace hl7core {

class Sha256 {
 public:
  Sha256();
  void update(const void* data, std::size_t n);
  void final(std::uint8_t out[32]);  // the object is spent afterwards
 private:
  void block(const std::uint8_t* p);
  std::uint32_t h_[8];
  std::uint8_t buf_[64];
  std::uint64_t total_ = 0;
  std::size_t fill_ = 0;
};
std::string sha256_hex(std::string_view data);       // 64 lowercase hex characters
std::string sha256_digest_hex(const std::uint8_t d[32]);  // a finished digest as 64 lowercase hex characters

}  // namespace hl7core
