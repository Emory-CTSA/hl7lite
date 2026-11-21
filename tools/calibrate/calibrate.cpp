// Build-time calibration of two measured kernel crossovers (ISS-410), run by cmake/Calibrate.cmake at configure time on the build host:
//   KJUMP       LF-free 32-byte blocks in a row after which the AVX2 boundary search hands the rest of a segment to memchr (tools/io/split.cpp)
//   LINEAR_MAX  largest code dictionary for which a linear scan beats the hash lookup (CodeEngine)
// Both run the product code (split_scan.hpp, code_engine.hpp) on synthetic data (no corpus). Each constant changes speed only, never
// results. Each measurement repeats hl7core_calibrate::kRuns times and the output is the median pick of the runs (pick.hpp), so repeated
// configures on one host agree. Output: two lines "KJUMP=n" and "LINEAR_MAX=n"; exit 1 when one run takes longer than kBudgetSeconds.
// Not installed. frugal: ISS-410
#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <string_view>
#include <vector>

#include "hl7core/io/split_scan.hpp"
#include "pick.hpp"
#include "hl7core/parse/dispatch/engines/code_engine.hpp"

namespace {

using Clock = std::chrono::steady_clock;
constexpr double kBudgetSeconds = 20.0;  // per run; a hang or a loaded host fails the calibration (the build falls back to the defaults)
Clock::time_point g_start = Clock::now();  // restarted for each run
volatile std::uint64_t g_sink = 0;
bool g_verbose = false;

double seconds_since(Clock::time_point t) { return std::chrono::duration<double>(Clock::now() - t).count(); }
void check_budget() {
  if (seconds_since(g_start) > kBudgetSeconds) {
    std::fputs("calibration over its time budget\n", stderr);
    std::exit(1);
  }
}

// ---- KJUMP ------------------------------------------------------------------------------------------------------------------------------
#ifdef HL7CORE_HAVE_AVX2
std::uint64_t rng_state = 0x9E3779B97F4A7C15ull;  // fixed seed: the data is the same on every run
std::uint32_t next_rand() {
  rng_state = rng_state * 6364136223846793005ull + 1442695040888963407ull;
  return static_cast<std::uint32_t>(rng_state >> 33);
}

// Records of `body` bytes: text without LF (segments separated by CR, as in a message) and "\n\n" at the end; `line` > 0 puts an LF every
// `line` bytes (a text file with LF line ends) and the record ends in "\n\n".
std::string make_stream(std::size_t total, std::size_t body, std::size_t line) {
  std::string s;
  s.reserve(total + body + 8);
  while (s.size() < total) {
    for (std::size_t k = 0; k < body; ++k) {
      if (line && k && k % line == 0) s += '\n';
      else if (k % 60 == 59) s += '\r';
      else s += static_cast<char>('A' + next_rand() % 26);
    }
    s += "\n\n";
  }
  return s;
}

template <unsigned J>
std::uint64_t split_all(const std::string& s) {
  std::uint64_t sum = 0;
  std::size_t pos = 0;
  const std::size_t n = s.size();
  while (pos < n) {
    const std::size_t k = hl7core::detail::boundary_search_avx2<J>(s.data(), n, pos);
    sum += k;
    pos = k + 2;
  }
  return sum;
}

constexpr unsigned kCandidates[] = {1, 2, 4, 8, 16, 32, 64};
constexpr std::size_t kNC = sizeof(kCandidates) / sizeof(kCandidates[0]);
using SplitFn = std::uint64_t (*)(const std::string&);
constexpr SplitFn kFns[kNC] = {split_all<1>, split_all<2>, split_all<4>, split_all<8>, split_all<16>, split_all<32>, split_all<64>};

unsigned calibrate_jump() {
  struct Load { std::size_t body, line; };
  // message sizes from a short record to a long segment (a waveform), and a file with an LF at every line end
  const Load loads[] = {{300, 0}, {2000, 0}, {20000, 0}, {64000, 0}, {1600, 80}};
  constexpr std::size_t kBytes = 512 * 1024;
  constexpr int kReps = 9, kPasses = 8;
  double score[kNC] = {};
  for (const Load& l : loads) {
    const std::string s = make_stream(kBytes, l.body, l.line);
    double best[kNC];
    std::fill(best, best + kNC, 1e30);
    for (int rep = 0; rep < kReps; ++rep) {
      for (std::size_t c = 0; c < kNC; ++c) {  // round robin: slow drift of the host hits every candidate
        const auto t = Clock::now();
        for (int p = 0; p < kPasses; ++p) g_sink = g_sink + kFns[c](s);
        best[c] = std::min(best[c], seconds_since(t));
      }
      check_budget();
    }
    const double lo = *std::min_element(best, best + kNC);
    for (std::size_t c = 0; c < kNC; ++c) score[c] += std::log(best[c] / lo);
    if (g_verbose) {  // time relative to the best candidate, per workload (run the program with any argument)
      std::fprintf(stderr, "kjump body=%zu line=%zu:", l.body, l.line);
      for (std::size_t c = 0; c < kNC; ++c) std::fprintf(stderr, " %u:%.3f", kCandidates[c], best[c] / lo);
      std::fputc('\n', stderr);
    }
  }
  // the smallest candidate within 1% of the best geometric-mean time (a deterministic tie-break)
  const double lowest = *std::min_element(score, score + kNC);
  const double tol = std::log(1.01) * static_cast<double>(sizeof(loads) / sizeof(loads[0]));
  for (std::size_t c = 0; c < kNC; ++c)
    if (score[c] <= lowest + tol) return kCandidates[c];
  return 8;
}
#else
unsigned calibrate_jump() { return 8; }  // no AVX2 tier: kJump is unused
#endif

// ---- LINEAR_MAX -------------------------------------------------------------------------------------------------------------------------
using LinearEngine = hl7core::CodeEngine<std::uint16_t, hl7core::ValueKind::code_idx, 1000>;  // always the scan
using HashEngine = hl7core::CodeEngine<std::uint16_t, hl7core::ValueKind::code_idx, 0>;       // the hash from one code up

unsigned calibrate_linear_max() {
  constexpr unsigned kMaxN = 32;
  constexpr int kReps = 15, kPasses = 64;
  std::uint64_t st = 12345;
  auto rnd = [&]() {
    st = st * 6364136223846793005ull + 1442695040888963407ull;
    return static_cast<std::uint32_t>(st >> 33);
  };
  std::vector<unsigned> hash_wins(kMaxN + 1, 0);
  for (unsigned n = 1; n <= kMaxN; ++n) {
    // n distinct codes of 1 to 4 letters, queries: half the codes (in a shuffled order) and half unknown tokens
    std::vector<std::string> codes;
    while (codes.size() < n) {
      std::string c;
      for (std::uint32_t k = 0, len = 1 + rnd() % 4; k < len; ++k) c += static_cast<char>('A' + rnd() % 26);
      if (std::find(codes.begin(), codes.end(), c) == codes.end()) codes.push_back(c);
    }
    std::vector<std::string_view> views(codes.begin(), codes.end());
    std::vector<std::string> qs;
    for (int i = 0; i < 2048; ++i) {
      if (i % 2 == 0) qs.push_back(codes[rnd() % n]);
      else qs.push_back(std::string(1 + rnd() % 5, static_cast<char>('a' + rnd() % 26)));  // lower case: never a code
    }
    std::vector<std::string_view> qv(qs.begin(), qs.end());
    const hl7core::CodeTableView view{views.data(), nullptr, static_cast<std::uint16_t>(n), 0, false};
    const LinearEngine lin(view);
    const HashEngine hsh(view);
    double bl = 1e30, bh = 1e30;
    for (int rep = 0; rep < kReps; ++rep) {
      auto t = Clock::now();
      for (int p = 0; p < kPasses; ++p)
        for (std::string_view q : qv) g_sink = g_sink + lin.index(q);
      bl = std::min(bl, seconds_since(t));
      t = Clock::now();
      for (int p = 0; p < kPasses; ++p)
        for (std::string_view q : qv) g_sink = g_sink + hsh.index(q);
      bh = std::min(bh, seconds_since(t));
      check_budget();
    }
    hash_wins[n] = bh < bl * 0.97 ? 1 : 0;  // the hash must win by more than 3%
    if (g_verbose) std::fprintf(stderr, "linear_max n=%u scan/hash=%.3f\n", n, bl / bh);
  }
  // the first size from which the hash wins twice in a row: the scan covers the sizes before it
  for (unsigned n = 1; n < kMaxN; ++n)
    if (hash_wins[n] && hash_wins[n + 1]) return n - 1;
  return kMaxN;
}

}  // namespace

int main(int argc, char**) {
  g_verbose = argc > 1;
  std::vector<unsigned> jumps, linears;
  for (int run = 0; run < hl7core_calibrate::kRuns; ++run) {
    g_start = Clock::now();
    jumps.push_back(calibrate_jump());
    linears.push_back(calibrate_linear_max());
  }
  const unsigned jump = hl7core_calibrate::median_pick(jumps);
  const unsigned linear = hl7core_calibrate::median_pick(linears);
  std::printf("KJUMP=%u\nLINEAR_MAX=%u\n", jump, linear);
  return 0;
}
