// SWAR digit primitives shared by the number engines (f64, ints). Split from text.hpp (ISS-087).
#pragma once

#include <cstdint>
#include <cstring>

#include "hl7core/parse/parsers/kernels/simd.hpp"

namespace hl7core {

namespace detail {
// True when the first n bytes (1 <= n <= 8) at p are all ASCII digits; v receives their value (first byte most
// significant). Reads 8 bytes at p (the caller guarantees they exist). Little-endian only (the caller guards).
// frugal: DES-018
HL7CORE_HOT bool swar_int(const char* p, unsigned n, std::uint64_t& v) {
  if (n <= 4) {  // 32-bit lanes: two multiplies instead of three
    std::uint32_t w4;
    std::memcpy(&w4, p, 4);
    const std::uint32_t x4 = w4 ^ 0x30303030u;
    const std::uint32_t bad4 = (((x4 & 0x7F7F7F7Fu) + 0x76767676u) | x4) & 0x80808080u;
    std::uint32_t y4 = x4 << (8 * (4 - n));
    y4 = ((y4 & 0x0F0F0F0Fu) * 2561u) >> 8;
    y4 = ((y4 & 0x00FF00FFu) * 6553601u) >> 16;
    v = y4;
    // countr_zero(0) is 32: no branch (a `bad4 ? .. : 4` was laid out as cold by GCC, yet short tokens always take it)
    return (static_cast<unsigned>(std::countr_zero(bad4)) >> 3) >= n;
  }
  std::uint64_t w;
  std::memcpy(&w, p, 8);
  const std::uint64_t x = w ^ 0x3030303030303030ull;  // digit bytes become 0..9
  const std::uint64_t bad = (((x & 0x7F7F7F7F7F7F7F7Full) + 0x7676767676767676ull) | x) & 0x8080808080808080ull;
  const unsigned digits = static_cast<unsigned>(std::countr_zero(bad)) >> 3;  // countr_zero(0) is 64
  std::uint64_t y = x << (8 * (8 - n));  // the n digits to the top bytes, zeros (leading zeros) below
  y = ((y & 0x0F0F0F0F0F0F0F0Full) * 2561) >> 8;
  y = ((y & 0x00FF00FF00FF00FFull) * 6553601) >> 16;
  v = ((y & 0x0000FFFF0000FFFFull) * 42949672960001ull) >> 32;
  return digits >= n;
}

inline bool is_number_char(char c) { return (c >= '0' && c <= '9') || c == '.' || c == '+' || c == '-'; }

// Value of an aligned digit word: byte i (address order) holds a digit 0..9, the token's digits occupy the top
// bytes and zeros the bytes below (the layout swar_int builds). Three SWAR multiplies, no validity test.
// frugal: DES-024
HL7CORE_HOT std::uint64_t swar_value(std::uint64_t y) {
  y = ((y & 0x0F0F0F0F0F0F0F0Full) * 2561) >> 8;
  y = ((y & 0x00FF00FF00FF00FFull) * 6553601) >> 16;
  return ((y & 0x0000FFFF0000FFFFull) * 42949672960001ull) >> 32;
}
}  // namespace detail

}  // namespace hl7core
