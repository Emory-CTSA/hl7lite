// Shape counters of the number kernels (perf hook; compiled out unless HL7CORE_NUMBER_STATS=1). Split from text.hpp (ISS-087).
#pragma once

#include <cstdint>



namespace hl7core {

// Shape counters of the number decode (for_each_number_f64, decode_numbers_f64): which kernel took how many tokens, how often
// a shape was sniffed, locked and lost. Counted only when the build defines HL7CORE_NUMBER_STATS=1 (every counting
// site expands to nothing otherwise, so the default build pays nothing); per thread, cumulative until reset. Every
// non-empty token is counted once, in exactly one tok_* field (the sum equals parsed + bad). Counts only, no text.
// frugal: REQ-049
// frugal: DES-026
struct NumberStats {
  std::uint64_t tok_split = 0;      // split-then-parse path (a separator is a number character)
  std::uint64_t tok_general = 0;    // general per-token path (decimals, junk, short fields, tails)
  std::uint64_t tok_w16 = 0;        // 16-byte window, per token
  std::uint64_t tok_single32 = 0;   // 32-byte window, per token (empty tokens or 9-byte tokens in the window)
  std::uint64_t tok_walk = 0;       // 32-byte window, batched separator-mask walk
  std::uint64_t tok_stride[9] = {}; // 32-byte window, equal-length stride groups, by length L (sign included)
  std::uint64_t tok_lock[9] = {};   // shape-locked group kernel, 4 tokens per group, by L
  std::uint64_t tok_lock8[5] = {};  // shape-locked narrow kernel, 8 tokens per group, by L (L <= 4)
  std::uint64_t tok_dlock = 0;      // shape-locked decimal kernel (fixed-width [sign]digits.digits tokens, 4 per group)
  std::uint64_t windows32 = 0, windows16 = 0;  // window tests
  std::uint64_t groups = 0;         // locked groups converted (field tails included)
  std::uint64_t sniffs = 0;         // lock attempts
  std::uint64_t locks = 0;          // sniffs that took at least one group
  std::uint64_t lock_fails = 0;     // locks left at a group that failed the layout test (re-sniffed after it)
  std::uint64_t sniff_backoffs = 0; // failed sniffs that paused sniffing
  std::uint64_t backoffs = 0;       // windows that failed at once and sent general tokens (9..72) to the general path
  std::uint64_t ints_lock_tok = 0;  // decode_ints: tokens converted by the typed locked kernels
  std::uint64_t ints_window_tok = 0;  // decode_ints: tokens converted by the typed 32-byte window
  std::uint64_t ints_window_fails = 0;  // decode_ints: windows the typed path could not take (bad byte, empty token, 9+ digits, value out of range)
  std::uint64_t ints_scalar_tok = 0;  // decode_ints: tokens converted by the scalar tier (also those that were bad)
  std::uint64_t floats_window_tok = 0;  // decode_floats: tokens converted by the float 32-byte window
  std::uint64_t floats_window_fails = 0;  // decode_floats: windows the float path could not take (bad byte, empty token, 9+ byte token, second dot, mantissa above 2^24)
  std::uint64_t floats_scalar_tok = 0;  // decode_floats: tokens converted by the scalar tier (also those that were bad)
  std::uint64_t floats_lock_tok = 0;  // decode_floats: tokens converted by the shape-locked decimal kernels
  std::uint64_t floats_sniffs = 0, floats_locks = 0, floats_layout_exits = 0;  // lock attempts, attempts that took a block, locks left on a layout failure
  std::uint64_t ints_sniffs = 0, ints_locks = 0, ints_layout_exits = 0, ints_range_blocks = 0;  // lock attempts, attempts that took a block, locks left on a layout failure, blocks redone token by token (a value out of range)
  NumberStats& operator+=(const NumberStats& o) {  // merges another thread's counters
    tok_split += o.tok_split, tok_general += o.tok_general, tok_w16 += o.tok_w16, tok_single32 += o.tok_single32;
    tok_walk += o.tok_walk, tok_dlock += o.tok_dlock;
    for (unsigned i = 0; i < 9; ++i) tok_stride[i] += o.tok_stride[i], tok_lock[i] += o.tok_lock[i];
    for (unsigned i = 0; i < 5; ++i) tok_lock8[i] += o.tok_lock8[i];
    windows32 += o.windows32, windows16 += o.windows16, groups += o.groups, sniffs += o.sniffs, locks += o.locks;
    lock_fails += o.lock_fails, sniff_backoffs += o.sniff_backoffs, backoffs += o.backoffs;
    ints_lock_tok += o.ints_lock_tok, ints_window_tok += o.ints_window_tok, ints_window_fails += o.ints_window_fails, ints_scalar_tok += o.ints_scalar_tok, ints_sniffs += o.ints_sniffs, ints_locks += o.ints_locks;
    ints_layout_exits += o.ints_layout_exits, ints_range_blocks += o.ints_range_blocks;
    floats_window_tok += o.floats_window_tok, floats_window_fails += o.floats_window_fails, floats_scalar_tok += o.floats_scalar_tok;
    floats_lock_tok += o.floats_lock_tok, floats_sniffs += o.floats_sniffs, floats_locks += o.floats_locks, floats_layout_exits += o.floats_layout_exits;
    return *this;
  }
};
inline constexpr bool kNumberStats =
#if defined(HL7CORE_NUMBER_STATS) && HL7CORE_NUMBER_STATS
    true;
#else
    false;
#endif
// This thread's counters (all zero unless kNumberStats).
// frugal: REQ-049
inline NumberStats& number_stats() {
  thread_local NumberStats s;
  return s;
}
inline void number_stats_reset() { number_stats() = NumberStats{}; }
#if defined(HL7CORE_NUMBER_STATS) && HL7CORE_NUMBER_STATS
#define HL7CORE_NSTAT(field, n) (::hl7core::number_stats().field += static_cast<std::uint64_t>(n))
#else
#define HL7CORE_NSTAT(field, n) ((void)0)
#endif

}  // namespace hl7core
