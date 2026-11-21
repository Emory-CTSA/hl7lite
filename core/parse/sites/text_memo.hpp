// frugal: ISS-264  a bounded text-keyed memo shared by Resolver (recipe results) and Session (dispatch). Internal header.
#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <deque>
#include <random>
#include <string>
#include <string_view>
#include <vector>

namespace hl7core::detail {

// frugal: ISS-396  a per-process random seed (drawn once at startup): message-chosen keys cannot be crafted to collide. Only the memos'
// lookup slots depend on the hash (entries keep insertion order), so no output, id or golden varies with the seed.
inline std::uint64_t make_text_seed() {
  std::random_device rd;
  return (static_cast<std::uint64_t>(rd()) << 32) | rd();
}
inline const std::uint64_t kTextSeed = make_text_seed();

// Multiply-xorshift hash of the whole text (every byte counts), seeded per process.
inline std::uint64_t text_hash(std::string_view s) {
  constexpr std::uint64_t kM = 0x9E3779B97F4A7C15ull;
  std::uint64_t h = (0x243F6A8885A308D3ull ^ kTextSeed) ^ (s.size() * kM);
  std::size_t i = 0;
  for (; i + 8 <= s.size(); i += 8) {
    std::uint64_t w;
    std::memcpy(&w, s.data() + i, 8);
    h = (h ^ w) * kM;
    h ^= h >> 31;
  }
  if (i < s.size()) {
    const char* const e = s.data() + s.size();
    s.remove_prefix(i);
    std::uint64_t w;
    if (s.size() >= 4) {
      std::uint32_t a, b;
      std::memcpy(&a, s.data(), 4);
      std::memcpy(&b, e - 4, 4);
      w = a | (static_cast<std::uint64_t>(b) << 32);
    } else {
      w = static_cast<unsigned char>(s[0]) | (static_cast<std::uint64_t>(static_cast<unsigned char>(s[s.size() / 2])) << 8) |
          (static_cast<std::uint64_t>(static_cast<unsigned char>(e[-1])) << 16);
    }
    h = (h ^ w) * kM;
  }
  h ^= h >> 29;
  h *= 0xBF58476D1CE4E5B9ull;
  return h ^ (h >> 32);
}

// At most `cap` entries (cap > 0), open addressing over entries in a deque (an entry's address is stable while it is held), least
// recently used evicted first: a value returned by find() or add() stays valid until cap - 1 later add() calls (or clear()). An
// evicted entry is reused in place, so its value keeps its buffers' capacity: add() returns it as it was, the caller overwrites it.
template <class V>
class TextMemo {
 public:
  explicit TextMemo(std::size_t cap) : cap_(cap) {}
  std::size_t size() const { return e_.size(); }

  V* find(std::string_view key, std::uint64_t h) {
    if (slot_.empty()) return nullptr;
    const std::size_t mask = slot_.size() - 1;
    for (std::size_t s = static_cast<std::size_t>(h) & mask; slot_[s] != 0; s = (s + 1) & mask) {
      const std::uint32_t i = slot_[s] - 1;
      Entry& x = e_[i];
      if (x.hash == h && x.key == key) {
        touch(i);
        return &x.v;
      }
    }
    return nullptr;
  }
  // `key` must not be present.
  V& add(std::string_view key, std::uint64_t h) {
    std::uint32_t i;
    if (e_.size() < cap_) {
      if (2 * (e_.size() + 1) > slot_.size()) rehash(slot_.empty() ? 16 : 2 * slot_.size());
      i = static_cast<std::uint32_t>(e_.size());
      e_.emplace_back();
      link_tail(i);
    } else {
      i = lru_;
      unslot(i);
      touch(i);
    }
    Entry& x = e_[i];
    x.key.assign(key);
    x.hash = h;
    const std::size_t mask = slot_.size() - 1;
    std::size_t t = static_cast<std::size_t>(h) & mask;
    while (slot_[t]) t = (t + 1) & mask;
    slot_[t] = i + 1;
    return x.v;
  }
  void clear() {
    e_.clear();
    std::fill(slot_.begin(), slot_.end(), 0u);
    lru_ = mru_ = kEnd;
  }

 private:
  static constexpr std::uint32_t kEnd = ~std::uint32_t{0};
  struct Entry {
    std::string key;
    std::uint64_t hash = 0;
    std::uint32_t prev = kEnd, next = kEnd;  // use order: prev is less recent
    V v{};
  };

  void link_tail(std::uint32_t i) {
    e_[i].prev = mru_;
    e_[i].next = kEnd;
    if (mru_ != kEnd) e_[mru_].next = i;
    else lru_ = i;
    mru_ = i;
  }
  void touch(std::uint32_t i) {  // i becomes the most recently used
    if (i == mru_) return;
    Entry& x = e_[i];
    if (x.prev != kEnd) e_[x.prev].next = x.next;
    else lru_ = x.next;
    e_[x.next].prev = x.prev;  // x.next != kEnd: i is not the tail
    link_tail(i);
  }
  void rehash(std::size_t n) {
    slot_.assign(n, 0u);
    const std::size_t mask = n - 1;
    for (std::uint32_t i = 0; i < e_.size(); ++i) {
      std::size_t t = static_cast<std::size_t>(e_[i].hash) & mask;
      while (slot_[t]) t = (t + 1) & mask;
      slot_[t] = i + 1;
    }
  }
  void unslot(std::uint32_t i) {  // remove entry i from the table; backward-shift deletion keeps every probe chain whole
    const std::size_t mask = slot_.size() - 1;
    std::size_t s = static_cast<std::size_t>(e_[i].hash) & mask;
    while (slot_[s] != i + 1) s = (s + 1) & mask;
    for (std::size_t j = (s + 1) & mask; slot_[j] != 0; j = (j + 1) & mask) {
      const std::size_t home = static_cast<std::size_t>(e_[slot_[j] - 1].hash) & mask;
      if (((j - home) & mask) >= ((j - s) & mask)) {  // home is not in (s, j]: the entry may move back to s
        slot_[s] = slot_[j];
        s = j;
      }
    }
    slot_[s] = 0;
  }

  std::size_t cap_;
  std::deque<Entry> e_;
  std::vector<std::uint32_t> slot_;  // entry index + 1; 0 empty
  std::uint32_t lru_ = kEnd, mru_ = kEnd;
};

}  // namespace hl7core::detail
