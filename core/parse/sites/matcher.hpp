// Linear-time regex matcher for the site regex subset (DES-021, ISS-392). Private to the site loader and the recipe engine;
// not installed.
//
// compile() parses a pattern of the subset (docs/PROFILES.md: grammar, rejects, count limit) iteratively into a Thompson NFA
// (Prog). Matching never throws and never recurses: the Pike VM runs in O(program size x text length) time with capture slots per
// thread. Results equal libstdc++ std::regex (ECMAScript, "C" locale) on every pattern compile() accepts; a shape where they would
// differ is rejected at compile time.
//
// A Prog is immutable and shared between threads. A Scratch holds the per-thread working state (thread lists); one Scratch belongs
// to one thread.
#pragma once

#include <array>
#include <bitset>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace hl7core::rx {

enum class Op : std::uint8_t { byte, split, save, nop, bol, eol, word_b, not_word_b, match };

struct Inst {
  Op op = Op::nop;
  std::uint32_t out = 0;  // next pc (split: the preferred branch)
  std::uint32_t arg = 0;  // byte: set index; split: the other branch; save: slot
};

struct Prog {
  std::string source;
  bool icase = false;
  std::uint32_t ngroups = 0;  // capture groups; group 0 (the whole match) is not counted
  std::uint32_t start = 0;
  std::vector<Inst> inst;
  std::vector<std::bitset<256>> sets;
  bool word_boundary = false;  // contains \b or \B: searched on the Pike VM only
  // DFA alphabet: bytes that no set tells apart share a class (count derived from the pattern)
  std::array<std::uint8_t, 256> byte_class{};
  std::vector<std::uint8_t> class_byte;  // a representative byte per class
  std::uint32_t size() const { return static_cast<std::uint32_t>(inst.size()); }
  std::uint32_t groups() const { return ngroups; }
};

// The replacement of regex_rewrite, parsed once (the libstdc++ match_results::format rules, format_default).
struct Format {
  enum class K : std::uint8_t { lit, group, prefix, suffix };
  struct Piece {
    K k = K::lit;
    std::uint32_t n = 0;  // group number
    std::string text;     // literal
  };
  std::vector<Piece> pieces;
};

// The lazily built DFA of one Prog (match-only search). A state is a set of NFA pcs (byte, match and $ instructions after the
// epsilon closure); at most Prog::size() states are kept, then a search that needs a new state runs on the Pike VM instead.
struct Dfa {
  std::vector<std::uint32_t> pcs;       // state s: pcs[off[s] .. off[s + 1])
  std::vector<std::uint32_t> off;
  std::vector<std::uint8_t> flags;      // kMatch, kDead, kEndKnown, kEndMatch
  std::vector<std::int32_t> next;       // [state * classes + class]; -1: not built yet
  std::vector<std::uint32_t> restart;   // closure of the start at a position after the first (unanchored search)
  std::unordered_multimap<std::uint64_t, std::int32_t> index;  // hash of a pc set -> state
  bool ready = false;
};

// Per-thread working state. Sized for the largest Prog at construction; grows on first use with a larger one.
// frugal: ISS-392  policy default of Scratch::dead_budget when no limit is set: the pruning bits of one field stay within 64 MiB.
inline constexpr std::size_t kDeadBudgetPolicy = std::size_t{64} << 20;

struct Scratch {
  explicit Scratch(std::span<const std::shared_ptr<const Prog>> progs = {});
  ~Scratch();
  Scratch(const Scratch&) = delete;
  Scratch& operator=(const Scratch&) = delete;

  // Work done so far: NFA states visited, threads stepped and DFA bytes scanned. Read by tests to show linear time (ISS-392);
  // never reset.
  std::uint64_t steps = 0;

  std::vector<Dfa> dfas;  // [regex id]
  std::vector<std::uint32_t> mark, dstack, work;
  std::uint32_t gen = 0;

  struct List {
    std::vector<std::uint32_t> dense, sparse;
    std::vector<std::size_t> caps;  // [dense index * ncap + slot]
    std::uint32_t n = 0;
  };
  struct Entry {
    std::uint32_t pc;
    std::uint32_t slot;  // kNoSlot: visit pc; else restore cap[slot] = val
    std::size_t val;
  };
  List a, b;
  std::vector<std::size_t> cap, best;
  std::vector<Entry> stack;
  // replace_all pruning (ISS-392): bit (pos, pc) set = that NFA state at that position cannot reach a match; all zero between calls.
  std::vector<std::uint64_t> dead;
  std::size_t dead_hi = 0;  // highest row a bit was set in
  // frugal: ISS-392  the most bytes the dead bits may take; a field needing more prunes within a window of the rows that fit
  // (ISS-449). 0: kDeadBudgetPolicy (no
  // Session limit). A Session with max_message_bytes sets it to that: a field is no longer than a message, so the bits stay within one
  // message's worth of memory (a 1x factor, the owner's decision of 2026-11-20, not a tuned value).
  std::size_t dead_budget = 0;
  // frugal: ISS-392  free the dead bits (the Session calls it after an outlier message, as it frees the parse index)
  void release_dead() {
    std::vector<std::uint64_t>().swap(dead);   // `dead = {}` would keep the capacity
    dead_hi = 0;
  }
  std::uint32_t m = 0, ncap = 0;  // sizes the buffers hold
  void reserve(const Prog& p);
};

// Null when the pattern is outside the subset.
// frugal: ISS-392
// frugal: DES-021
std::shared_ptr<const Prog> compile(std::string_view pattern, bool icase);

// regex_search: does the pattern occur in text?
// frugal: ISS-392
// frugal: DES-021
bool search(Scratch& s, std::uint32_t id, const Prog& p, std::string_view text);

// regex_search with the match's groups: out[g] = (offset, length), (-1, 0) for a group that did not take part.
// frugal: ISS-392
// frugal: DES-021
bool captures(Scratch& s, const Prog& p, std::string_view text, std::vector<std::pair<int, int>>& out);

Format parse_format(std::string_view repl);

// regex_replace(in, p, fmt) with format_default: every match replaced; no match copies in.
// frugal: ISS-392
// frugal: DES-021
void replace_all(Scratch& s, std::uint32_t id, const Prog& p, const Format& f, std::string_view in, std::string& out);

}  // namespace hl7core::rx
