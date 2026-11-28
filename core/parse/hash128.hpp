// MurmurHash3_x64_128 (Austin Appleby, public domain), in-tree: explicit little-endian reads, so a key is the same on every platform.
// The ADT state's identities and table keys (adt_state.hpp). Internal header.
//
// The identity rule (frozen, owner 2026-11-24, plan adt-state-redesign X7; identities are persisted and shared across feeds, so
// changing any part of it changes every persisted identity):
//   identity = MurmurHash3_x64_128(the bytes of the ID text, seed), seed = 0x686c37636f726531 ("hl7core1") + kind, used for both
//   h1 and h2; kind: patient 1, visit 2, account 3, bed 4, raw location 5, placeholder 6; the 16-byte blocks are read as two
//   8-byte little-endian words on every platform; the key is (lo = h1, hi = h2). The ID text is the one the state interns: PID-3
//   after recipe pid_3, PID-18 after pid_18, PV1-19.1.
#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>

namespace hl7core::detail {

struct K128 {
  std::uint64_t lo = 0, hi = 0;
  constexpr bool operator==(const K128&) const = default;
  constexpr explicit operator bool() const { return (lo | hi) != 0; }
};
struct K128Hash {   // the key is already a mixed hash: its low word is the bucket hash
  std::size_t operator()(K128 k) const noexcept { return static_cast<std::size_t>(k.lo); }
};

namespace murmur {
inline std::uint64_t rotl(std::uint64_t x, int r) { return (x << r) | (x >> (64 - r)); }
inline std::uint64_t fmix(std::uint64_t k) {
  k ^= k >> 33;
  k *= 0xff51afd7ed558ccdULL;
  k ^= k >> 33;
  k *= 0xc4ceb9fe1a85ec53ULL;
  k ^= k >> 33;
  return k;
}
inline std::uint64_t le64(const unsigned char* p) {
  std::uint64_t v = 0;
  for (int i = 7; i >= 0; --i) v = (v << 8) | p[i];
  return v;
}
}  // namespace murmur

// frugal: ISS-501  always inlined (ISS-522 screen: the grown callers in adt_state.cpp stopped inlining it)
[[gnu::always_inline]] inline K128 murmur3_128(const void* data, std::size_t len, std::uint64_t seed) {
  using namespace murmur;
  const auto* p = static_cast<const unsigned char*>(data);
  const std::size_t nblocks = len / 16;
  std::uint64_t h1 = seed, h2 = seed;
  constexpr std::uint64_t c1 = 0x87c37b91114253d5ULL, c2 = 0x4cf5ad432745937fULL;
  for (std::size_t i = 0; i < nblocks; ++i) {
    std::uint64_t k1 = le64(p + i * 16), k2 = le64(p + i * 16 + 8);
    k1 *= c1, k1 = rotl(k1, 31), k1 *= c2, h1 ^= k1;
    h1 = rotl(h1, 27), h1 += h2, h1 = h1 * 5 + 0x52dce729;
    k2 *= c2, k2 = rotl(k2, 33), k2 *= c1, h2 ^= k2;
    h2 = rotl(h2, 31), h2 += h1, h2 = h2 * 5 + 0x38495ab5;
  }
  const unsigned char* t = p + nblocks * 16;
  std::uint64_t k1 = 0, k2 = 0;
  switch (len & 15) {
    case 15: k2 ^= std::uint64_t(t[14]) << 48; [[fallthrough]];
    case 14: k2 ^= std::uint64_t(t[13]) << 40; [[fallthrough]];
    case 13: k2 ^= std::uint64_t(t[12]) << 32; [[fallthrough]];
    case 12: k2 ^= std::uint64_t(t[11]) << 24; [[fallthrough]];
    case 11: k2 ^= std::uint64_t(t[10]) << 16; [[fallthrough]];
    case 10: k2 ^= std::uint64_t(t[9]) << 8; [[fallthrough]];
    case 9: k2 ^= std::uint64_t(t[8]); k2 *= c2, k2 = rotl(k2, 33), k2 *= c1, h2 ^= k2; [[fallthrough]];
    case 8: k1 ^= std::uint64_t(t[7]) << 56; [[fallthrough]];
    case 7: k1 ^= std::uint64_t(t[6]) << 48; [[fallthrough]];
    case 6: k1 ^= std::uint64_t(t[5]) << 40; [[fallthrough]];
    case 5: k1 ^= std::uint64_t(t[4]) << 32; [[fallthrough]];
    case 4: k1 ^= std::uint64_t(t[3]) << 24; [[fallthrough]];
    case 3: k1 ^= std::uint64_t(t[2]) << 16; [[fallthrough]];
    case 2: k1 ^= std::uint64_t(t[1]) << 8; [[fallthrough]];
    case 1: k1 ^= std::uint64_t(t[0]); k1 *= c1, k1 = rotl(k1, 31), k1 *= c2, h1 ^= k1; break;
    default: break;
  }
  h1 ^= len, h2 ^= len;
  h1 += h2, h2 += h1;
  h1 = fmix(h1), h2 = fmix(h2);
  h1 += h2, h2 += h1;
  return {h1, h2};
}

// The identity of an ID text of one kind (the rule above): the kind namespaces the hash through the seed.
enum class KeyKind : std::uint8_t { patient = 1, visit = 2, account = 3, bed = 4, raw = 5, placeholder = 6 };
constexpr std::uint64_t kKeySeed = 0x686c37636f726531ULL;   // "hl7core1"; frugal: REQ-084  AdtSnapshot::kHashRule names it
// frugal: ISS-501
[[gnu::always_inline]] inline K128 key_of(KeyKind kind, std::string_view s) {
  return murmur3_128(s.data(), s.size(), kKeySeed + static_cast<std::uint64_t>(kind));
}

}  // namespace hl7core::detail
