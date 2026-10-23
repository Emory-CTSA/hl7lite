// hl7core hl7bench/1 runner: parses each record with the hl7core library; CLI, threading and report are harness.hpp.
#include <cstdint>
#include <cstdio>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

#include "../cpp/harness.hpp"
#include "hl7core/corpus.hpp"
#include "hl7core/message.hpp"
#include "hl7core/text.hpp"

#if defined(HL7CORE_HAVE_AVX2) || defined(HL7CORE_HAVE_SSE2)
#include <immintrin.h>
#endif

#ifndef HL7CORE_RUNNER_FLAGS
#define HL7CORE_RUNNER_FLAGS ""
#endif
// -DHL7CORE_RUNNER_BULK=1: numeric OBX.5 through decode_numbers (array, no callback) instead of for_each_number,
// for the A/B comparison of the bulk API (plan dynamic-dazzling-rivest S2/S6). Same values and checks.
#ifndef HL7CORE_RUNNER_BULK
#define HL7CORE_RUNNER_BULK 0
#endif
// --number-stats: after the run, print the number-decode shape counters (REQ-049) summed over all threads and all
// passes (prefix checks, warm-up and measured passes): counts only, never field text. Needs a build with
// -DHL7CORE_RUNNER_NUMBER_STATS=ON (HL7CORE_NUMBER_STATS=1 for this runner); the default build has no counters.

using hl7bench::Checks;
using sv = std::string_view;

static volatile double g_sink;

namespace {

std::mutex g_stats_mu;
hl7core::NumberStats g_stats;  // threads add theirs when their State ends (the thread's counters are still alive)

// Prints the counters as `name value` lines (and the token total, which equals the parsed + bad tokens).
// frugal: REQ-049
void print_number_stats() {
    if constexpr (!hl7core::kNumberStats) {
        std::printf("number_stats: not compiled in (configure with -DHL7CORE_RUNNER_NUMBER_STATS=ON)\n");
        return;
    }
    const hl7core::NumberStats& s = g_stats;
    unsigned long long tok = s.tok_split + s.tok_general + s.tok_w16 + s.tok_single32 + s.tok_walk;
    const auto line = [](const char* name, unsigned long long v) { std::printf("number_stats %-16s %llu\n", name, v); };
    line("tok_split", s.tok_split);
    line("tok_general", s.tok_general);
    line("tok_w16", s.tok_w16);
    line("tok_single32", s.tok_single32);
    line("tok_walk", s.tok_walk);
    char name[32];
    for (unsigned L = 1; L <= 8; ++L) {
        std::snprintf(name, sizeof name, "tok_stride_L%u", L);
        line(name, s.tok_stride[L]);
        tok += s.tok_stride[L];
    }
    for (unsigned L = 1; L <= 8; ++L) {
        std::snprintf(name, sizeof name, "tok_lock_L%u", L);
        line(name, s.tok_lock[L]);
        tok += s.tok_lock[L];
    }
    for (unsigned L = 1; L <= 4; ++L) {
        std::snprintf(name, sizeof name, "tok_lock8_L%u", L);
        line(name, s.tok_lock8[L]);
        tok += s.tok_lock8[L];
    }
    line("tokens", tok);
    line("windows32", s.windows32);
    line("windows16", s.windows16);
    line("groups", s.groups);
    line("sniffs", s.sniffs);
    line("locks", s.locks);
    line("lock_fails", s.lock_fails);
    line("sniff_backoffs", s.sniff_backoffs);
    line("backoffs", s.backoffs);
}

// Number of '~' and '^' bytes (the lexical value count of bench/SPEC.md). Vector blocks, scalar tail; never reads past v.
// frugal: DES-017
long count_rep_comp(sv v) {
    const char* p = v.data();
    const std::size_t n = v.size();
    std::size_t i = 0;
    long c = 0;
#if defined(HL7CORE_HAVE_AVX2)
    const __m256i r = _mm256_set1_epi8('~'), k = _mm256_set1_epi8('^');
    for (; i + 32 <= n; i += 32) {
        const __m256i x = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(p + i));
        c += __builtin_popcount(static_cast<unsigned>(
            _mm256_movemask_epi8(_mm256_or_si256(_mm256_cmpeq_epi8(x, r), _mm256_cmpeq_epi8(x, k)))));
    }
#elif defined(HL7CORE_HAVE_SSE2)
    const __m128i r = _mm_set1_epi8('~'), k = _mm_set1_epi8('^');
    for (; i + 16 <= n; i += 16) {
        const __m128i x = _mm_loadu_si128(reinterpret_cast<const __m128i*>(p + i));
        c += __builtin_popcount(static_cast<unsigned>(_mm_movemask_epi8(_mm_or_si128(_mm_cmpeq_epi8(x, r), _mm_cmpeq_epi8(x, k)))));
    }
#endif
    for (; i < n; ++i) c += (p[i] == '~' || p[i] == '^');
    return c;
}

struct Hl7coreRunner {
    static const char* name() { return "hl7core"; }
    static std::string version() {
        return "hl7core g++-" + std::to_string(__GNUC__) + "." + std::to_string(__GNUC_MINOR__) + " " + HL7CORE_RUNNER_FLAGS +
               (HL7CORE_RUNNER_BULK ? " bulk" : "");
    }
    struct State {  // one per worker, capacities reused across records
        hl7core::Message msg;
        std::vector<double> nums;  // HL7CORE_RUNNER_BULK: decode_numbers output
        State() = default;
        State(const State&) = delete;
        State& operator=(const State&) = delete;
        ~State() {  // ends on its worker thread: hand this thread's number-decode counters to the total
            if constexpr (hl7core::kNumberStats) {
                std::lock_guard<std::mutex> lk(g_stats_mu);
                g_stats += hl7core::number_stats();
                hl7core::number_stats_reset();
            }
        }
    };
    struct File {
        hl7core::MappedFile map;
        bool open(const char* path) { return map.open(path); }
        // frugal: REQ-016
        void records(std::vector<sv>& out) {
            hl7core::RecordSplitter sp(map.view());
            sv r;
            while (sp.next(r)) out.push_back(r);
        }
    };

    static constexpr std::uint32_t kObx = hl7core::segment_tag("OBX"), kPid = hl7core::segment_tag("PID"),
                                   kPv1 = hl7core::segment_tag("PV1"), kObr = hl7core::segment_tag("OBR");

    // A record that fails to parse is an error (false, checks untouched); the rest of the stream still runs.
    // frugal: REQ-034
    // frugal: REQ-015
    static bool process(State& st, sv rec, bool extract, Checks& c) {
        const hl7core::Message& m = st.msg;
        if (!hl7core::parse(rec, st.msg).ok()) return false;
        double acc = 0;
        long obx = 0, val = 0;
        const std::size_t n = m.segment_count();
        for (std::size_t i = 0; i < n; ++i) {
            const std::uint32_t tg = m.tag(i);
            if (tg == kObx && m.is_segment(i, kObx)) {
                ++obx;
                const sv v = m.field(i, 5);
                if (!v.empty()) {
                    const long seps = count_rep_comp(v);
                    val += 1 + seps;
                    if (extract) {
                        const sv type = m.field(i, 2);
                        if (type == "NM" || type == "NA") {
                            if constexpr (HL7CORE_RUNNER_BULK) {
                                // at most seps + 1 tokens when the separators are '~' and '^'; any rest is counted,
                                // not stored
                                if (st.nums.size() < static_cast<std::size_t>(seps) + 1) st.nums.resize(seps + 1);
                                hl7core::NumberCount nc;
                                const std::size_t k = hl7core::decode_numbers(v, m.separators(), st.nums.data(), st.nums.size(), nc);
                                for (std::size_t j = 0; j < k; ++j) acc += st.nums[j];
                            } else {
                                hl7core::for_each_number(v, m.separators(), [&](double d) { acc += d; });
                            }
                        } else {
                            hl7core::for_each_repetition(v, m.separators(), [&](sv rep) { acc += (double)rep.size(); });
                        }
                    }
                }
            } else if (extract && (tg == kPid || tg == kPv1 || tg == kObr) && m.is_segment(i, tg)) {
                m.for_each_field(i, [&](std::size_t, sv v) { acc += (double)v.size(); });
            }
        }
        c.seg += (long)n; c.obx += obx; c.val += val;
        g_sink = g_sink + acc;
        return true;
    }
};

}  // namespace

int main(int argc, char** argv) {
    bool stats = false;
    for (int i = 1; i < argc; ++i) stats = stats || std::string_view(argv[i]) == "--number-stats";  // the harness ignores it
    const int rc = hl7bench::run<Hl7coreRunner>(argc, argv);
    if (stats && rc == 0) print_number_stats();
    return rc;
}
