// hl7core hl7bench/1 runner: parses each record with the hl7core library; CLI, threading and report are harness.hpp.
#include <cstdint>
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

using hl7bench::Checks;
using sv = std::string_view;

static volatile double g_sink;

namespace {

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
        return "hl7core g++-" + std::to_string(__GNUC__) + "." + std::to_string(__GNUC_MINOR__) + " " + HL7CORE_RUNNER_FLAGS;
    }
    struct State { hl7core::Message msg; };  // one Message per worker, capacity reused across records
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
            if (m.is_segment(i, kObx)) {
                ++obx;
                const sv v = m.field(i, 5);
                if (!v.empty()) {
                    val += 1;
                    val += count_rep_comp(v);
                    if (extract) {
                        const sv type = m.field(i, 2);
                        if (type == "NM" || type == "NA") {
                            hl7core::for_each_number(v, m.separators(), [&](double d) { acc += d; });
                        } else {
                            hl7core::for_each_repetition(v, m.separators(), [&](sv rep) { acc += (double)rep.size(); });
                        }
                    }
                }
            } else if (extract && (m.is_segment(i, kPid) || m.is_segment(i, kPv1) || m.is_segment(i, kObr))) {
                const std::size_t fc = m.field_count(i);
                for (std::size_t f = 1; f <= fc; ++f) acc += (double)m.field(i, f).size();
            }
        }
        c.seg += (long)n; c.obx += obx; c.val += val;
        g_sink = g_sink + acc;
        return true;
    }
};

}  // namespace

int main(int argc, char** argv) { return hl7bench::run<Hl7coreRunner>(argc, argv); }
