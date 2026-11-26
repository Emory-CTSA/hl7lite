// hl7core hl7bench/1 runner: parses each record with the hl7core library; CLI, threading and report are harness.hpp.
#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iterator>
#include <map>
#include <memory>
#include <atomic>
#include <span>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

#include "../cpp/harness.hpp"
#include "records.hpp"
#include "hl7core/io/split.hpp"
#include "hl7core/io/mapped_file.hpp"
#include "hl7core/parse/parsers/message.hpp"
#include "hl7core/parse/parsers/text.hpp"
#if !HL7CORE_RUNNER_LEGACY_LIB
#include "hl7core/parse/session.hpp"
#include "hl7core/generated/hl7/field_types.hpp"
#include "hl7core/parse/extract.hpp"
#include "hl7core/parse/dispatch/plan_routing.hpp"
#include "hl7core/parse/dispatch/slicer.hpp"
#include "hl7core/parse/validate.hpp"
#include "hl7core/cabi/hl7core_c.h"   // frugal: ISS-435  --c-store
#include "hl7core/testing/source_root.hpp"   // profile dirs from source_root() (no absolute path in this unit's compile command)
#endif

#if defined(HL7CORE_HAVE_AVX2) || defined(HL7CORE_HAVE_SSE2)
#include <immintrin.h>
#endif

#ifndef HL7CORE_RUNNER_FLAGS
#define HL7CORE_RUNNER_FLAGS ""
#endif
// -DHL7CORE_RUNNER_LEGACY_LIB=1: this runner source against a library older than the number-shape counters and ParseOptions (the "before" tree of
// eval/perf/e2e_bench.sh); --number-stats and --no-escape-flag are then no-ops.
#ifndef HL7CORE_RUNNER_LEGACY_LIB
#define HL7CORE_RUNNER_LEGACY_LIB 0
#endif
// Number engine of the extract task (plan D10): by default the float API, decode_numbers(float*) (bulk array, then summed). There is
// no float callback sink (decided n.a.), so the callback form is the double engine and is named so: `--f64` = for_each_number_f64
// (callback), `--f64-bulk` = decode_numbers_f64 (array). The legacy tree (ref 0e77a78) has only the double API and always runs `--f64`.
// The decoded-number digest (formerly `--checksum`, `--cast-f32`) is the tool eval/tests/core/number_digest.cpp (ISS-197).
#if HL7CORE_RUNNER_LEGACY_LIB
#define RUNNER_DECODE_NUMBERS hl7core::decode_numbers
#define RUNNER_FOR_EACH_NUMBER hl7core::for_each_number
#else
#define RUNNER_DECODE_NUMBERS hl7core::decode_numbers_f64
#define RUNNER_FOR_EACH_NUMBER hl7core::for_each_number_f64
#endif
// --number-stats: after the run, print the number-decode shape counters (REQ-049) summed over all threads and all
// passes (prefix checks, warm-up and measured passes): counts only, never field text. Needs a build with
// -DHL7CORE_RUNNER_NUMBER_STATS=ON (HL7CORE_NUMBER_STATS=1 for this runner); the default build has no counters.

using hl7bench::Checks;
using sv = std::string_view;

static volatile double g_sink;

namespace {

std::mutex g_stats_mu;
#if !HL7CORE_RUNNER_LEGACY_LIB
hl7core::NumberStats g_stats;  // threads add theirs when their State ends (the thread's counters are still alive)
#endif
bool g_escape_flag = true;     // --no-escape-flag: parse without the escape scan (ParseOptions)
enum class NumMode { f32, f64, f64_bulk };
NumMode g_mode = HL7CORE_RUNNER_LEGACY_LIB ? NumMode::f64 : NumMode::f32;
unsigned g_take_every = 512;   // frugal: ISS-183  --task full-take --group N: pending batches are taken every N messages (full: 512)
bool g_full = false;           // --task full: the profile-driven bed-centric builder (ISS-139)
bool g_tokenize = false;       // --task tokenize (ISS-173): the timed region is the parse only; the lexical counts are untimed_counts
bool g_records = false;        // --task records: the equal-work records task (ISS-168): Message walk + the shared epoch routine
bool g_eq = false;             // --eq: the equal-work extract task (ISS-169, eval/benches/SPEC.md "extract"): shared number rule, every PID/PV1/OBR field read
bool g_store_unbound = true;   // frugal: ISS-229  --store-unbound=1|0: extract-bed StoreBinding::store_unbound
bool g_bed = false;           // frugal: ISS-218  --extract-bed: the extract task builds the bed-kind columns with ParsePlanExtractor::store_rows (not the equal-work extract)
bool g_cstore = false;        // frugal: ISS-435  --c-store: the extract task stores each message through the C ABI (hl7c_parse_plan_extractor_store), binding once per worker
std::atomic<unsigned long long> g_bed_rows{0}, g_bed_msgs{0}, g_bed_typed{0}, g_bed_extras{0};   // frugal: ISS-218  all passes, all threads
#if !HL7CORE_RUNNER_LEGACY_LIB
// frugal: ISS-435  --c-store worker state: one C extractor bound once, row segment OBX (one row per OBX, as real use captures every OBX): OBX-5 float,
// MSH-7 time (3 columns), OBX-3 dictionary index (HL7C_ITEM_DICT_OBX3), extras for what is unbound; one batch replaced every g_take_every messages.
// The loop gates the per-store-call cost (the binding check, ISS-416 / I6). Rows and messages are summed when a batch is replaced or the worker ends.
std::atomic<unsigned long long> g_cstore_rows{0}, g_cstore_msgs{0};
struct CStore {
    hl7c_parse_plan_extractor* e = nullptr;
    hl7c_batch* b = nullptr;
    unsigned n = 0;
    static constexpr hl7c_column_spec kCols[] = {{"value", HL7C_T_FLOAT32, HL7C_T_FLOAT32, 1}, {"t", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, 1},
                                                 {"p", HL7C_T_UINT8, HL7C_T_UINT8, 1}, {"z", HL7C_T_INT16, HL7C_T_INT16, 1},
                                                 {"obx3", HL7C_T_UINT16, HL7C_T_UINT16, 1}, {"ex", HL7C_T_EXTRAS, HL7C_T_EXTRAS, 0}};
    static constexpr int32_t kN = int32_t(sizeof kCols / sizeof kCols[0]);
    CStore() {
        const bool ok = hl7c_parse_plan_extractor_create(nullptr, -1, &e).code == HL7C_OK && hl7c_parse_plan_extractor_bind(e, "OBX", 5, 0, 1).code == HL7C_OK &&
                        hl7c_parse_plan_extractor_bind(e, "MSH", 7, 1, 3).code == HL7C_OK &&
                        hl7c_parse_plan_extractor_bind_kind(e, HL7C_ITEM_DICT_OBX3, 4, 1).code == HL7C_OK &&
                        hl7c_parse_plan_extractor_set_dictionaries(e, 1).code == HL7C_OK && hl7c_parse_plan_extractor_set_extras(e, kN - 1).code == HL7C_OK &&
                        hl7c_batch_create_columns(kCols, kN, &b).code == HL7C_OK;
        if (!ok) { std::fprintf(stderr, "--c-store: binding failed\n"); std::exit(1); }
    }
    CStore(const CStore&) = delete;
    CStore& operator=(const CStore&) = delete;
    ~CStore() {
        flush();
        hl7c_batch_free(b);
        hl7c_parse_plan_extractor_free(e);
    }
    void flush() {   // the batch's rows and the messages stored into it
        g_cstore_rows.fetch_add(static_cast<unsigned long long>(hl7c_batch_row_count(b)), std::memory_order_relaxed);
        g_cstore_msgs.fetch_add(n, std::memory_order_relaxed);
        n = 0;
    }
    bool store(sv rec) {
        if (hl7c_parse_plan_extractor_store(e, b, rec.data(), static_cast<std::int64_t>(rec.size()), "OBX", 0).code != HL7C_OK) return false;
        if (++n >= g_take_every) {   // a new batch, as a take hands one out
            flush();
            hl7c_batch_free(b);
            b = nullptr;
            hl7c_batch_create_columns(kCols, kN, &b);
        }
        return true;
    }
};
#endif
// frugal: ISS-228  Session (full / full-take): messages added and rows stored per profile kind index, summed from each worker's SessionReport when it ends
constexpr std::size_t kSessKinds = 16;
std::atomic<unsigned long long> g_sess_msgs{0}, g_sess_rows[kSessKinds];
std::atomic<unsigned long long> g_sess_vtb_rows{0}, g_sess_vtb_stale{0};   // frugal: ISS-534  visit_to_bed rows stored / observations dropped as stale, all passes
std::atomic<unsigned long long> g_bed_rows_shape[2];   // frugal: ISS-228  extract-bed rows by batch shape: [0] float column, [1] float list
bool g_plan_routing = false;         // --router: the extract task types OBX.5 through the router plan (P6b); default off = the NM/NA test

// Sum of an array with four independent accumulators (a single accumulator is a dependent add chain of ~4 cycles per element,
// longer than the decode of a locked token).
template <class T>
double sum_array(const T* a, std::size_t n) {
    double s0 = 0, s1 = 0, s2 = 0, s3 = 0;
    std::size_t i = 0;
    for (; i + 4 <= n; i += 4) {
        s0 += a[i];
        s1 += a[i + 1];
        s2 += a[i + 2];
        s3 += a[i + 3];
    }
    for (; i < n; ++i) s0 += a[i];
    return (s0 + s1) + (s2 + s3);
}
#if defined(HL7CORE_HAVE_AVX2) || defined(HL7CORE_HAVE_SSE2)
// Floats: four vector accumulators in float (cvtss2sd per element has a false dependency on its destination and serialised the loop:
// 30% of the f32 waveform extract time). The sum is only a sink that keeps the decode alive.
double sum_array(const float* a, std::size_t n) {
    if (n < 16) {  // vitals / lab: one to a few values per field: no vector setup and horizontal sum
        double s = 0;
        for (std::size_t i = 0; i < n; ++i) s += a[i];
        return s;
    }
    __m128 s0 = _mm_setzero_ps(), s1 = s0, s2 = s0, s3 = s0;
    std::size_t i = 0;
    for (; i + 16 <= n; i += 16) {
        s0 = _mm_add_ps(s0, _mm_loadu_ps(a + i));
        s1 = _mm_add_ps(s1, _mm_loadu_ps(a + i + 4));
        s2 = _mm_add_ps(s2, _mm_loadu_ps(a + i + 8));
        s3 = _mm_add_ps(s3, _mm_loadu_ps(a + i + 12));
    }
    s0 = _mm_add_ps(_mm_add_ps(s0, s1), _mm_add_ps(s2, s3));
    alignas(16) float t[4];
    _mm_store_ps(t, s0);
    double s = (double(t[0]) + t[1]) + (double(t[2]) + t[3]);
    for (; i < n; ++i) s += a[i];
    return s;
}
#endif

// Prints the counters as `name value` lines (and the token total, which equals the parsed + bad tokens).
// frugal: REQ-049
void print_number_stats() {
#if HL7CORE_RUNNER_LEGACY_LIB
    std::printf("number_stats: not available in the legacy library\n");
    return;
#else
    if constexpr (!hl7core::kNumberStats) {
        std::printf("number_stats: not compiled in (configure with -DHL7CORE_RUNNER_NUMBER_STATS=ON)\n");
        return;
    }
    const hl7core::NumberStats& s = g_stats;
    unsigned long long tok = s.tok_split + s.tok_general + s.tok_w16 + s.tok_single32 + s.tok_walk + s.tok_dlock;
    const auto line = [](const char* name, unsigned long long v) { std::printf("number_stats %-16s %llu\n", name, v); };
    line("tok_split", s.tok_split);
    line("tok_general", s.tok_general);
    line("tok_w16", s.tok_w16);
    line("tok_single32", s.tok_single32);
    line("tok_walk", s.tok_walk);
    line("tok_dlock", s.tok_dlock);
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
    line("floats_scalar_tok", s.floats_scalar_tok);  // f32 engine (default mode)
    line("floats_window_tok", s.floats_window_tok);
    line("floats_window_fails", s.floats_window_fails);
    line("floats_lock_tok", s.floats_lock_tok);    line("floats_sniffs", s.floats_sniffs);
    line("floats_locks", s.floats_locks);
    line("floats_layout_exits", s.floats_layout_exits);
#endif
}

// Number of '~' and '^' bytes (the lexical value count of eval/benches/SPEC.md). Vector blocks, scalar tail; never reads past v.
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

#if !HL7CORE_RUNNER_LEGACY_LIB
// full task (ISS-139): per message Session::add with profiles/sites/emory.profile.json (all bed kinds, adt_event, visit_to_bed).
// Pending batches are taken every kTakeEvery messages (bounded memory) and, per column buffer, the sizes and the last data byte are
// summed into the sink (not every byte; the Python contestants' sink does the same), so the rows are materialized and cannot be optimized away. A reject (utf8, parse, multiple_msh, missing_pid) is an error.
constexpr unsigned kTakeEvery = 512;

std::shared_ptr<const hl7core::Site> full_site() {
    static std::shared_ptr<const hl7core::Site> p = [] {
        std::ifstream f((HL7CORE_PROFILES_DIR) + "/sites/emory.profile.json", std::ios::binary);
        const std::string txt((std::istreambuf_iterator<char>(f)), std::istreambuf_iterator<char>());
        const hl7core::LoadResult lr = hl7core::load_site(txt);
        if (!lr.ok()) { std::fprintf(stderr, "cannot load emory profile: %s\n", hl7core::site_err_name(lr.error.code)); std::exit(1); }
        return lr.site;
    }();
    return p;
}

// frugal: ISS-206, ISS-201  equal-work extract/5: the benchmark profile (eval/benches/profiles/extract4.profile.json) whose value_rules pick the
// OBX-5 plan: na_f32 for NA in the waveform class, nm_f64 for every other NM/NA. A benchmark file, not a core path.
std::shared_ptr<const hl7core::Site> extract_profile() {
    static std::shared_ptr<const hl7core::Site> p = [] {
        std::ifstream f((HL7CORE_BENCH_PROFILES_DIR) + "/extract4.profile.json", std::ios::binary);
        const std::string txt((std::istreambuf_iterator<char>(f)), std::istreambuf_iterator<char>());
        const hl7core::LoadResult lr = hl7core::load_site(txt);
        if (!lr.ok() || lr.site->value_rules.empty()) {
            std::fprintf(stderr, "cannot load bench extract4 profile: %s\n", hl7core::site_err_name(lr.error.code));
            std::exit(1);
        }
        return lr.site;
    }();
    return p;
}

double column_bytes(const hl7core::Column& c) {
    double s = double(c.length) + double(c.validity.size() + c.data.size() + c.offsets.size());
    if (!c.data.empty()) s += c.data.back();
    for (const auto& ch : c.children) s += column_bytes(ch);
    return s;
}
double batch_bytes(const hl7core::RecordBatch& b) {
    if (b.rows() == 0) return 0;  // frugal: ISS-543  an empty batch is skipped (as in run_bench.py _touch_bytes)
    double s = double(b.rows());
    for (std::size_t i = 0; i < b.column_count(); ++i) s += column_bytes(b.column(i));
    return s;
}

// Lexical segments / OBX / values of SPEC.md on the raw text (segments split on CR or LF; OBX.5 = text after the 5th '|').
void lexical_counts(sv r, Checks& c) {
    std::size_t i = 0;
    while (i < r.size()) {
        std::size_t j = i;
        while (j < r.size() && r[j] != '\r' && r[j] != '\n') ++j;
        if (j > i) {
            ++c.seg;
            if (j - i >= 4 && std::memcmp(r.data() + i, "OBX|", 4) == 0) {
                ++c.obx;
                sv s = r.substr(i, j - i);
                std::size_t p = 0;
                for (int k = 0; k < 5 && p != sv::npos; ++k) { p = s.find('|', p); if (p != sv::npos) ++p; }
                if (p != sv::npos) {
                    const std::size_t e = s.find('|', p);
                    const sv v = s.substr(p, e == sv::npos ? sv::npos : e - p);
                    if (!v.empty()) c.val += 1 + count_rep_comp(v);
                }
            }
        }
        i = j + 1;
    }
}
#endif

struct Hl7coreRunner {
    static constexpr bool kHasFull = !HL7CORE_RUNNER_LEGACY_LIB;
    static constexpr bool kHasRecords = true;   // frugal: ISS-168
    static constexpr bool kArgsChecked = true;  // frugal: ISS-235  main() rejects unknown arguments (unknown_arg)
    static constexpr bool kHasGet = true;       // frugal: ISS-332  get: Message::field by segment index (partial: no path strings)
    static constexpr bool kHasValidate = !HL7CORE_RUNNER_LEGACY_LIB;   // frugal: ISS-426
    static const char* name() { return "hl7core"; }
    static std::string version() {
        return "hl7core g++-" + std::to_string(__GNUC__) + "." + std::to_string(__GNUC_MINOR__) + " " + HL7CORE_RUNNER_FLAGS +
               (g_mode == NumMode::f32 ? " f32" : g_mode == NumMode::f64 ? " f64" : " f64-bulk");
    }
    struct State {  // one per worker, capacities reused across records
        hl7core::Message msg;
#if !HL7CORE_RUNNER_LEGACY_LIB
        std::unique_ptr<hl7core::Session> sess;        // full task only (ISS-234)
        unsigned bed_pending = 0;
#endif
        recbench::Checksum rec;       // records task: checksum of the messages this worker accepted
        std::uint64_t eq_numeric = 0, eq_touched = 0;   // frugal: ISS-169  --eq: numeric tokens / PID,PV1,OBR field characters of the accepted messages
        double eq_sum = 0;                              // ... and their running double sum (message order, token order)
        std::vector<float> nums;      // f32: decode_numbers output
        std::vector<double> nums64;   // f64-bulk: decode_numbers_f64 output
#if !HL7CORE_RUNNER_LEGACY_LIB
        // frugal: ISS-218  --extract-bed: two batch shapes (OBX-5 as a float column / as a float list), taken every g_take_every; one extractor per
        // binding ([0] numeric, [1] waveform), as Session keeps one per bed record, so each keeps its prepared binding (ISS-234)
        std::unique_ptr<hl7core::TimeParser> bed_tp;
        std::unique_ptr<hl7core::ParsePlanExtractor> bed_ex[2];
        std::unique_ptr<hl7core::RecordBatch> bed_num, bed_wave;
        hl7core::BatchReport bed_rep;
        unsigned bed_n = 0;
        std::unique_ptr<CStore> cstore;   // frugal: ISS-435  --c-store
        std::unique_ptr<hl7core::ParsePlanExtractor> ex;   // --router and --eq (with the extract4 value_rules): version selected once per message, then plan lookups
#endif
        State() = default;
        State(const State&) = delete;
        State& operator=(const State&) = delete;
        ~State() {  // ends on its worker thread: hand this thread's number-decode counters to the total
#if !HL7CORE_RUNNER_LEGACY_LIB
            if (sess) {   // frugal: ISS-228, ISS-234
                const auto& r = sess->report();
                g_sess_msgs.fetch_add(r.messages, std::memory_order_relaxed);
                g_sess_vtb_rows.fetch_add(r.visit_to_bed.rows, std::memory_order_relaxed);   // frugal: ISS-534
                g_sess_vtb_stale.fetch_add(r.visit_to_bed.stale, std::memory_order_relaxed);
                for (std::size_t i = 0; i < r.rows.size() && i < kSessKinds; ++i) g_sess_rows[i].fetch_add(r.rows[i], std::memory_order_relaxed);
            }
            if constexpr (hl7core::kNumberStats) {
                std::lock_guard<std::mutex> lk(g_stats_mu);
                g_stats += hl7core::number_stats();
                hl7core::number_stats_reset();
            }
#endif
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
                                   kPv1 = hl7core::segment_tag("PV1"), kObr = hl7core::segment_tag("OBR"),
                                   recMsh = hl7core::segment_tag("MSH");

    // frugal: ISS-176  the legacy library has no ParseOptions: its 2-argument parse (the escape flag does not exist there)
    static bool parse_rec(sv rec, hl7core::Message& msg) {
#if HL7CORE_RUNNER_LEGACY_LIB
        return hl7core::parse(rec, msg).ok();
#else
        return hl7core::parse(rec, msg, hl7core::ParseOptions{g_escape_flag}).ok();
#endif
    }

    // A record that fails to parse is an error (false, checks untouched); the rest of the stream still runs.
    // frugal: REQ-034
    // frugal: REQ-015
    static bool process(State& st, sv rec, bool extract, Checks& c) {
        const hl7core::Message& m = st.msg;
        if (g_records) return process_records(st, rec);
        if (g_eq && extract) return process_eq(st, rec, c);
#if !HL7CORE_RUNNER_LEGACY_LIB
        if (g_bed && extract) return process_bed(st, rec);   // frugal: ISS-218
        if (g_cstore && extract) {   // frugal: ISS-435  the C ABI store loop: no parse here, the call parses
            if (!st.cstore) st.cstore = std::make_unique<CStore>();
            return st.cstore->store(rec);
        }
#endif
#if HL7CORE_RUNNER_LEGACY_LIB
        if (!hl7core::parse(rec, st.msg).ok()) return false;
#else
        if (g_full) return process_full(st, rec, c);
        if (g_plan_routing) return process_plan_routing(st, rec, extract, c);   // a separate function: the router-off loop below is the old code
        if (!hl7core::parse(rec, st.msg, hl7core::ParseOptions{g_escape_flag}).ok()) return false;
        // frugal: ISS-173  tokenize does no value work: the parse is the timed region, segments/OBX/values are counted after the timer
        if (!extract) { g_sink = g_sink + double(m.segment_count()); return true; }
#endif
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
#if !HL7CORE_RUNNER_LEGACY_LIB
                            if (g_mode == NumMode::f32) {
                                // at most seps + 1 tokens when the separators are '~' and '^'; any rest is counted,
                                // not stored
                                if (st.nums.size() < static_cast<std::size_t>(seps) + 1) st.nums.resize(seps + 1);
                                hl7core::NumberCounts nc;
                                const std::size_t k = hl7core::decode_numbers(v, m.separators(), st.nums.data(), st.nums.size(), nc);
                                acc += sum_array(st.nums.data(), k);
                            } else if (g_mode == NumMode::f64_bulk) {
                                if (st.nums64.size() < static_cast<std::size_t>(seps) + 1) st.nums64.resize(seps + 1);
                                hl7core::NumberCounts nc;
                                const std::size_t k = RUNNER_DECODE_NUMBERS(v, m.separators(), st.nums64.data(), st.nums64.size(), nc);
                                acc += sum_array(st.nums64.data(), k);
                            } else
#endif
                            {
                                RUNNER_FOR_EACH_NUMBER(v, m.separators(), [&](double d) { acc += d; });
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

    // frugal: ISS-169
    // Equal-work `extract` (eval/benches/SPEC.md "extract"): parse, one walk; every field of every PID, PV1 and OBR segment read (its text length added to
    // `touched`); extract/5 (ISS-206, ISS-201): the OBX-5 of an OBX whose OBX-2 is exactly NM or NA (the benchmark's gate, as every contestant)
    // goes through the parse_plan routing: ParsePlanExtractor::plan with the benchmark profile's value_rules names the plan, whose engine decodes the
    // tokens (f32 engine for na_f32 = waveform NA, each float widened for the sum only; f64 engine for nm_f64); each number is added to one running
    // double sum (message order, token order). Every other OBX-2 adds nothing. Nothing is committed when the parse fails.
    static bool process_eq(State& st, sv rec, Checks& c) {
        if (!parse_rec(rec, st.msg)) return false;
        const hl7core::Message& m = st.msg;
        const hl7core::Separators& sp = m.separators();
        double sum = st.eq_sum;
        std::uint64_t numeric = 0, touched = 0;
        long obx = 0, val = 0;
        const std::size_t n = m.segment_count();
#if !HL7CORE_RUNNER_LEGACY_LIB
        if (!st.ex) {
            st.ex = std::make_unique<hl7core::ParsePlanExtractor>(hl7core::EngineContext{});
            st.ex->set_value_rules(extract_profile());
        }
        st.ex->begin(m);   // once per message: resets the value_rules per-message cache (Resolver::begin_message)
        for (std::size_t i = 0; i < n; ++i) {
            const std::uint32_t tg = m.tag(i);
            if (tg == kObx && m.is_segment(i, kObx)) {
                ++obx;
                const sv v = m.field(i, 5);
                if (v.empty()) continue;
                const long seps = count_rep_comp(v);
                val += 1 + seps;   // the lexical `values` check (tokens = separators + 1)
                const sv ty = m.field(i, 2);
                if (ty != "NM" && ty != "NA") continue;
                const hl7core::ParsePlanRef& plan = st.ex->plan(m, i, 5);   // value_rules route (has_rules: the profile always has them)
                if (plan.n != 1 || plan.e[0].comp != 0) continue;
                if (plan.e[0].engine == static_cast<std::uint8_t>(hl7core::EngineId::f32)) {
                    if (st.nums.size() < static_cast<std::size_t>(seps) + 1) st.nums.resize(seps + 1);
                    hl7core::NumberCounts nc;
                    const std::size_t k = hl7core::decode_numbers(v, sp, st.nums.data(), st.nums.size(), nc);
                    for (std::size_t j = 0; j < k; ++j) sum += static_cast<double>(st.nums[j]);   // sequential, not sum_array
                    numeric += k;
                } else if (plan.e[0].engine == static_cast<std::uint8_t>(hl7core::EngineId::f64)) {
                    hl7core::for_each_number_f64(v, sp, [&](double d) { sum += d; ++numeric; });
                }
            } else if ((tg == kPid || tg == kPv1 || tg == kObr) && m.is_segment(i, tg)) {
                m.for_each_field(i, [&](std::size_t, sv v) { touched += v.size(); });
            }
        }
#else   // the legacy tree has no plan routing: the extract/3 rule (no OBX-2 gate, recbench::number), rows not comparable with extract/5
        for (std::size_t i = 0; i < n; ++i) {
            const std::uint32_t tg = m.tag(i);
            if (tg == kObx && m.is_segment(i, kObx)) {
                ++obx;
                const sv v = m.field(i, 5);
                if (v.empty()) continue;
                std::size_t a = 0;
                for (std::size_t k = 0; k <= v.size(); ++k) {
                    if (k == v.size() || v[k] == sp.comp || v[k] == sp.rep) {
                        ++val;   // the lexical `values` check is a by-product of the split (tokens = separators + 1), no separate pass
                        double d;
                        if (k > a && recbench::number(v.substr(a, k - a), d)) { ++numeric; sum += d; }
                        a = k + 1;
                    }
                }
            } else if ((tg == kPid || tg == kPv1 || tg == kObr) && m.is_segment(i, tg)) {
                m.for_each_field(i, [&](std::size_t, sv v) { touched += v.size(); });
            }
        }
#endif
        c.seg += (long)n; c.obx += obx; c.val += val;
        st.eq_numeric += numeric; st.eq_touched += touched; st.eq_sum = sum;
        g_sink = g_sink + sum;
        return true;
    }
    static std::string eq_string(const State& st) {   // frugal: ISS-169  canonical "numeric:touched:sum_bits"
        std::uint64_t bits;
        std::memcpy(&bits, &st.eq_sum, 8);
        char b[96];
        std::snprintf(b, sizeof b, "%llu:%llu:%016llx", (unsigned long long)st.eq_numeric, (unsigned long long)st.eq_touched, (unsigned long long)bits);
        return b;
    }

    // frugal: ISS-168
    // Equal-work `records` (eval/benches/records.py definition): one Message walk, raw field texts straight from Message::field (no copy), the shared
    // epoch/number routines (records.hpp), accumulation into the worker's Checksum. A message that fails to parse, has an empty MSH-10 or MSH-12 or an
    // MSH-7 that is not a timestamp is an error and adds nothing. PID-3's first component is cut at the message's component/repetition separators.
    static bool process_records(State& st, sv rec) {
        if (!parse_rec(rec, st.msg)) return false;
        const hl7core::Message& m = st.msg;
        const hl7core::Separators& sp = m.separators();
        sv cid, ts7, ver, bed, pid3;
        bool msh = false, pv1 = false, pid = false;
        std::uint64_t e = 0, rows = 0, n = 0;
        double acc = st.rec.num_sum;
        const std::size_t ns = m.segment_count();
        for (std::size_t i = 0; i < ns; ++i) {
            const std::uint32_t tg = m.tag(i);
            if (tg == kObx && m.is_segment(i, kObx)) {
                ++rows;
                const sv t3 = m.field(i, 3), t4 = m.field(i, 4), t5 = m.field(i, 5), t6 = m.field(i, 6), t11 = m.field(i, 11), t14 = m.field(i, 14);
                n += t3.size() + t4.size() + t6.size() + t11.size();
                double d;
                if (recbench::number(t5, d)) acc += d; else n += t5.size();
                std::uint64_t v;
                if (recbench::epoch_wrap(t14, v)) e += v;
            } else if (tg == recMsh && m.is_segment(i, recMsh)) {
                if (!msh) { msh = true; cid = m.field(i, 10); ts7 = m.field(i, 7); ver = m.field(i, 12); }
            } else if (tg == kPv1 && m.is_segment(i, kPv1)) {
                if (!pv1) { pv1 = true; bed = m.field(i, 3); }
            } else if (tg == kPid && m.is_segment(i, kPid)) {
                if (!pid) {
                    pid = true;
                    pid3 = m.field(i, 3);
                    const std::size_t k = pid3.find(sp.comp);
                    const std::size_t r = pid3.find(sp.rep);
                    const std::size_t cut = std::min(k, r);
                    if (cut != sv::npos) pid3 = pid3.substr(0, cut);
                }
            }
        }
        std::uint64_t v7;
        if (!msh || cid.empty() || ver.empty() || !recbench::epoch_wrap(ts7, v7)) return false;
        recbench::Checksum& c = st.rec;
        c.num_sum = acc;
        c.messages += 1;
        c.rows += rows;
        c.epoch_sum += e + v7;
        c.str_len += n + cid.size() + bed.size() + pid3.size();
        return true;
    }
    static std::string rec_string(const State& st) { return st.rec.str(); }   // frugal: ISS-168

#if !HL7CORE_RUNNER_LEGACY_LIB
    // frugal: ISS-150  called by the harness after the timer stops, for a message `process` accepted
    // frugal: ISS-332  get (eval/benches/SPEC.md "Operation tasks"): the parse is untimed (prep); the 6 reads are Message::field of the first
    // segment of a name (found by segment_name) or the last OBX (its index counted at prep), and the first repetition / first component
    // through the library's splitters (for_each_repetition / for_each_component).
    struct Parsed { hl7core::Message msg; std::size_t last_obx = SIZE_MAX; };
    static bool prep(State&, sv rec, Parsed& p) {
        if (!parse_rec(rec, p.msg)) return false;
        p.last_obx = SIZE_MAX;
        for (std::size_t i = 0; i < p.msg.segment_count(); ++i) if (p.msg.is_segment(i, hl7core::segment_tag("OBX"))) p.last_obx = i;
        return true;
    }
    // frugal: ISS-382  the library's segment find over the parse's tag array
    template <std::size_t N>
    static std::size_t first_seg(const hl7core::Message& m, const char (&name)[N]) {
        return m.find_segment(hl7core::segment_tag(name));
    }
    static sv comp1(sv f, const hl7core::Separators& s) {
        sv r1, c1;
        bool first = true;
        hl7core::for_each_repetition(f, s, [&](sv x) { if (first) { r1 = x; first = false; } });
        first = true;
        hl7core::for_each_component(r1, s, [&](sv x) { if (first) { c1 = x; first = false; } });
        return c1;
    }
    static void get(const Parsed& p, hl7bench::OpSum& o) {
        const auto& m = p.msg;
        const auto& s = m.separators();
        const sv v[6] = {m.field(first_seg(m, "MSH"), 10), comp1(m.field(first_seg(m, "PID"), 3), s), comp1(m.field(first_seg(m, "PID"), 5), s),
                         m.field(first_seg(m, "PV1"), 3), comp1(m.field(first_seg(m, "OBR"), 4), s), m.field(p.last_obx, 5)};
        for (sv x : v) if (!x.empty()) { ++o.a; o.b += x.size(); }
    }
    // frugal: ISS-426  validate: the parse is untimed (prep); the timed call is Validator::validate on it (field rules from the HAPI structures;
    // SPEC.md "Operation tasks"), counts only (no issue list): a += errors, b += warnings. The Validator is built by validate_warm() before the clock.
    static const hl7core::Validator& validator() {
        static const hl7core::Validator v;
        return v;
    }
    static void validate_warm() { (void)validator(); }
    static void validate(const Parsed& p, hl7bench::OpSum& o) {
        hl7core::ValidationReport r;
        validator().validate(p.msg, r);
        o.a += r.errors();
        o.b += r.warnings();
    }
    static void untimed_counts(sv rec, Checks& c) { if (g_full || g_records || g_tokenize || g_bed) lexical_counts(rec, c); }  // frugal: ISS-173
    // frugal: ISS-139
    static bool process_full(State& st, sv rec, Checks&) {
        std::unique_ptr<hl7core::Session>& b = st.sess;   // frugal: ISS-234
        if (!b) b = std::make_unique<hl7core::Session>(full_site());
        const auto& o = b->add(rec);   // frugal: ISS-415
        if (o.err != hl7core::SessionErr::ok) return false;
        double acc = double(o.rows);
        if (++st.bed_pending >= g_take_every) {  // frugal: ISS-183
            st.bed_pending = 0;
            const hl7core::SessionOutputs out = b->take();
            for (const auto& k : out.bed) acc += batch_bytes(k);
            acc += batch_bytes(out.adt_events) + batch_bytes(out.visit_to_bed);
        }
        g_sink = g_sink + acc;  // frugal: ISS-150  lexical counts: untimed_counts, after the timer
        return true;
    }

    // frugal: ISS-534  harness hook, untimed, at each pass start (warm-up included): a pass replays the corpus as a new stream, so it must not meet
    // the end state of the pass before (under the stale rule every displacing message would be dropped). full: no ADT state, no fold stream, no
    // rows pending from the pass before. extract-bed: its extractors have no site layer (no ADT state, no stream); the pending batches go.
    static void begin_pass(State& st) {
#if !HL7CORE_RUNNER_LEGACY_LIB
        if (st.sess) {
            st.sess->reset_adt_state();
            st.sess->reset_stream();
            (void)st.sess->take();
        }
        st.bed_pending = 0;
        st.bed_n = 0;
        for (auto* b : {&st.bed_num, &st.bed_wave})
            if (*b) {
                auto next = std::make_unique<hl7core::RecordBatch>(std::span<const hl7core::schema::ColumnDesc>(bed_cols(b == &st.bed_wave)));
                next->reserve_like(**b);
                *b = std::move(next);
            }
        for (auto& e : st.bed_ex)
            if (e) e->clear_dictionaries();
#else
        (void)st;
#endif
    }

    // frugal: ISS-218
    // --extract-bed (extract task): Session's work as far as ParsePlanExtractor gets. Parse (same ParseOptions), then store_rows per OBX. Typed columns: MSH-7 and OBX-14
    // (dt), MSH-9 (partition_key: MSH-9.1/9.2 codes), MSH-3, MSH-4, OBX-3, OBX-6 (text dictionaries), MSH-11 and OBX-11 (code, if the version has a table), OBX-5 by
    // OBX-2 through the built-in router (NM -> float column; NA -> float list column); ISS-228 adds OBR-7/OBR-8 (dt, first OBR); ISS-229 binds 11 string columns as text items (MSH-10, PV1-3, PID-3, PID-5, OBR-4, OBR-21,
    // OBX-2, -4, -7, -8, -21; the message is UTF-8 validated once, text items run trusted); ISS-230 scopes (MSH/PID/PV1 message, OBR parent); ISS-231 OBX-5 as a
    // sibling group picked by the OBX-2 plan (value f32, samples list<f32> in the waveform batch) plus the raw-text sibling (value_text / samples_text). Not mirrored:
    // one row per OBX instead of per routed OBX (the waveform period OBX is its own row), recipes, rejects. Any field with no binding (or one it cannot type) goes as
    // text to the extras column of their row (store_unbound=1). No value_rules (the emory profile has none; Session routes by its own kind rules). A message goes to
    // the waveform batch when its first OBX-2 is NA, else the numeric batch (one scan, in the timed region). Batches are taken every g_take_every messages (--group),
    // summing their bytes as `full` does; the next batch is reserved like the one taken (Session's take(), ISS-154).
    static const std::vector<hl7core::schema::ColumnDesc>& bed_cols(bool wave) {
        using hl7core::schema::ColumnDesc;
        static const auto mk = [](bool w) {
            std::vector<ColumnDesc> v = {
                {"msh7_t", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}, {"msh7_p", HL7C_T_UINT8, HL7C_T_UINT8, true}, {"msh7_z", HL7C_T_INT16, HL7C_T_INT16, true},
                {"msh9_1", HL7C_T_UINT8, HL7C_T_UINT8, true}, {"msh9_1s", HL7C_T_STRING, HL7C_T_STRING, true},
                // table 0003 has 285-336 codes from v2.5: a u8 msh9_2 made store_special refuse the whole MSH-9 (ISS-099)
                {"msh9_2", HL7C_T_UINT16, HL7C_T_UINT16, true}, {"msh9_2s", HL7C_T_STRING, HL7C_T_STRING, true},
                {"msh3", HL7C_T_UINT16, HL7C_T_UINT16, true}, {"msh4", HL7C_T_UINT16, HL7C_T_UINT16, true},
                {"obx3", HL7C_T_UINT16, HL7C_T_UINT16, true}, {"obx6", HL7C_T_UINT16, HL7C_T_UINT16, true},
                {"obx14_t", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}, {"obx14_p", HL7C_T_UINT8, HL7C_T_UINT8, true}, {"obx14_z", HL7C_T_INT16, HL7C_T_INT16, true},
                {"msh11", HL7C_T_UINT8, HL7C_T_UINT8, true}, {"msh11s", HL7C_T_STRING, HL7C_T_STRING, true},
                {"obx11", HL7C_T_UINT8, HL7C_T_UINT8, true}, {"obx11s", HL7C_T_STRING, HL7C_T_STRING, true},
                // frugal: ISS-228  OBR-7 / OBR-8 (Session's obr_start_ns / obr_end_ns; the first OBR of the message, as Session's first routed OBR for a 1-OBR message)
                {"obr7_t", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}, {"obr7_p", HL7C_T_UINT8, HL7C_T_UINT8, true}, {"obr7_z", HL7C_T_INT16, HL7C_T_INT16, true},
                {"obr8_t", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}, {"obr8_p", HL7C_T_UINT8, HL7C_T_UINT8, true}, {"obr8_z", HL7C_T_INT16, HL7C_T_INT16, true},
                // frugal: ISS-229  text items (24..32): MSH-10, PV1-3, OBR-4, OBR-21, OBX-2, OBX-4, OBX-7, OBX-8, OBX-21
                {"msh10", HL7C_T_STRING, HL7C_T_STRING, true}, {"pv1_3", HL7C_T_STRING, HL7C_T_STRING, true},
                {"obr4", HL7C_T_STRING, HL7C_T_STRING, true}, {"obr21", HL7C_T_STRING, HL7C_T_STRING, true},
                {"obx2", HL7C_T_STRING, HL7C_T_STRING, true}, {"obx4", HL7C_T_STRING, HL7C_T_STRING, true},
                {"obx7", HL7C_T_STRING, HL7C_T_STRING, true}, {"obx8", HL7C_T_STRING, HL7C_T_STRING, true},
                {"obx21", HL7C_T_STRING, HL7C_T_STRING, true},
                {"pid3", HL7C_T_STRING, HL7C_T_STRING, true}, {"pid5", HL7C_T_STRING, HL7C_T_STRING, true},   // 33, 34 (Session's patient-id inputs, as text)
            };
            // frugal: ISS-231  OBX-5 sibling group (Session's columns): value f32 (numeric kind's value; waveform kind's period NM OBX),
            // samples list<f32> (waveform only), and the raw-text sibling (value_text / samples_text) when the typed value is not exact
            v.push_back({"value", HL7C_T_FLOAT32, HL7C_T_FLOAT32, true});   // 35
            if (w) v.push_back({"samples", HL7C_T_LIST, HL7C_T_FLOAT32, false});   // 36 (wave)
            v.push_back({w ? "samples_text" : "value_text", HL7C_T_STRING, HL7C_T_STRING, true});   // 36 / 37
            v.push_back({"extras", HL7C_T_EXTRAS, HL7C_T_EXTRAS, false});   // 37 / 38
            return v;
        };
        static const std::vector<ColumnDesc> num = mk(false), wave_ = mk(true);
        return wave ? wave_ : num;
    }
    static const hl7core::ParsePlanExtractor::StoreBinding& bed_binding(bool wave) {
        using SB = hl7core::ParsePlanExtractor::StoreBinding;
        static const auto mk = [](bool w) {
            const std::uint32_t msh = hl7core::segment_tag("MSH");
            SB sb;
            sb.items = {{msh, 7, 0, 3}, {0, 0, 3, 4, SB::partition_key}, {0, 0, 7, 1, SB::dict_msh3}, {0, 0, 8, 1, SB::dict_msh4},
                        {kObx, 0, 9, 1, SB::dict_obx3}, {kObx, 0, 10, 1, SB::dict_obx6}, {kObx, 14, 11, 3}, {msh, 11, 14, 2}, {kObx, 11, 16, 2},
                        {kObr, 7, 18, 3}, {kObr, 8, 21, 3},   // frugal: ISS-228
                        {kPv1, 3, 25, 1, SB::text}, {kObr, 4, 26, 1, SB::text}, {kObr, 21, 27, 1, SB::text},   // frugal: ISS-229 (whole-field text items)
                        {kObx, 2, 28, 1, SB::text}, {kObx, 4, 29, 1, SB::text}, {kObx, 7, 30, 1, SB::text}, {kObx, 8, 31, 1, SB::text}, {kObx, 21, 32, 1, SB::text},
                        {msh, 10, 24, 1, SB::text}, {hl7core::segment_tag("PID"), 3, 33, 1, SB::text}, {hl7core::segment_tag("PID"), 5, 34, 1, SB::text},
                        {kObx, 5, 35, 1}};
            // frugal: ISS-231  OBX-5 siblings: the OBX-2 plan picks value (NM, SI, ...) or samples (NA); the raw text when not exact
            const std::size_t raw = w ? 37 : 36;
            if (w) sb.items.push_back({kObx, 5, 36, 1});
            sb.items.push_back({kObx, 5, raw, 1, SB::text, false, 0, SB::row, SB::inexact});
            sb.extras_col = raw + 1;
            sb.store_unbound = g_store_unbound;   // frugal: ISS-229
            sb.version = 1;   // frugal: ISS-234  a static binding, never changed (StoreBinding::version)
            // frugal: ISS-230  scopes: MSH/PID/PV1 fields once per message, OBR fields once per OBR group, OBX fields per row
            for (auto& it : sb.items) {
                if (it.kind != SB::plan && it.kind != SB::text) continue;
                if (it.tag == msh || it.tag == hl7core::segment_tag("PID") || it.tag == kPv1) it.scope = SB::message;
                else if (it.tag == kObr) it.scope = SB::parent;
            }
            return sb;
        };
        static const SB num = mk(false), wave_ = mk(true);
        return wave ? wave_ : num;
    }
    static bool process_bed(State& st, sv rec) {
        if (!hl7core::valid_utf8(rec)) return false;   // frugal: ISS-229  once per message, as Session does; text items then run trusted
        if (!hl7core::parse(rec, st.msg, hl7core::ParseOptions{g_escape_flag}).ok()) return false;
        const hl7core::Message& m = st.msg;
        bool wave = false;
        for (std::size_t i = 0, n = m.segment_count(); i < n; ++i)
            if (m.tag(i) == kObx && m.is_segment(i, kObx)) { wave = m.field(i, 2) == "NA"; break; }
        if (!st.bed_tp) st.bed_tp = std::make_unique<hl7core::TimeParser>(full_site()->tz);
        auto& ex = st.bed_ex[wave ? 1 : 0];
        if (!ex) {
            ex = std::make_unique<hl7core::ParsePlanExtractor>(hl7core::EngineContext{*st.bed_tp});
            ex->set_dictionaries({true, true, true, true});
            ex->set_trusted_text(true);
        }
        auto& slot = wave ? st.bed_wave : st.bed_num;
        if (!slot) slot = std::make_unique<hl7core::RecordBatch>(std::span<const hl7core::schema::ColumnDesc>(bed_cols(wave)));
        const std::int64_t before = slot->rows();
        // frugal: ISS-230  row list: every OBX, with the OBR it follows as its parent (the site layer's job; Session's walk does the same)
        static thread_local std::vector<hl7core::ParsePlanExtractor::RowRef> rows;
        rows.clear();
        std::size_t obr = hl7core::ParsePlanExtractor::kNoSegment;
        for (std::size_t i = 0, n = m.segment_count(); i < n; ++i) {
            if (m.tag(i) == kObr) obr = i;
            else if (m.tag(i) == kObx) rows.push_back({i, obr});
        }
        const auto r = ex->store_rows(m, *slot, bed_binding(wave), std::span<const hl7core::ParsePlanExtractor::RowRef>(rows), st.bed_rep);
        g_bed_rows.fetch_add(static_cast<unsigned long long>(slot->rows() - before), std::memory_order_relaxed);
        g_bed_rows_shape[wave ? 1 : 0].fetch_add(static_cast<unsigned long long>(slot->rows() - before), std::memory_order_relaxed);   // frugal: ISS-228
        g_bed_msgs.fetch_add(1, std::memory_order_relaxed);
        g_bed_typed.fetch_add(r.typed, std::memory_order_relaxed);
        g_bed_extras.fetch_add(r.extras, std::memory_order_relaxed);
        double acc = double(slot->rows() - before);
        if (++st.bed_n >= g_take_every) {
            st.bed_n = 0;
            for (auto* b : {&st.bed_num, &st.bed_wave})
                if (*b) {   // frugal: ISS-231  as Session's take(): the next batch starts reserved like the one handed out (ISS-154)
                    acc += batch_bytes(**b);
                    auto next = std::make_unique<hl7core::RecordBatch>(std::span<const hl7core::schema::ColumnDesc>(bed_cols(b == &st.bed_wave)));
                    next->reserve_like(**b);
                    *b = std::move(next);
                }
            for (auto& e : st.bed_ex)
                if (e) e->clear_dictionaries();
        }
        g_sink = g_sink + acc;
        return true;
    }

    // --router (P6b): the same task with OBX.5 typed by the router plan of OBX.2 (ParsePlanExtractor: version selected once per message, plan
    // lookups cached) instead of the NM/NA test. A single f32 stream plan decodes as above; other non-empty plans are sliced (a sliced
    // field's slice sizes stand for its decode); no plan = repetition sizes, as for text. FNV checksums equal router off on NM/NA data.
    [[gnu::noinline]] static double plan_routing_slice(sv v, const hl7core::ParsePlanRef& plan, const hl7core::Message& m) {
        double acc = 0;
        hl7core::slice_field(v, plan, m.separators(), m.has_escape(), [&](std::uint32_t, std::uint8_t, sv t) {
            acc += (double)t.size();
            return true;
        });
        return acc;
    }
    // frugal: REQ-055
    static bool process_plan_routing(State& st, sv rec, bool extract, Checks& c) {
        const hl7core::Message& m = st.msg;
        if (!hl7core::parse(rec, st.msg, hl7core::ParseOptions{g_escape_flag}).ok()) return false;
        if (!extract) { g_sink = g_sink + double(m.segment_count()); return true; }   // frugal: ISS-173  as in process()
        double acc = 0;
        long obx = 0, val = 0;
        const std::size_t n = m.segment_count();
        if (extract) {
            if (!st.ex) st.ex = std::make_unique<hl7core::ParsePlanExtractor>(hl7core::EngineContext{});
        }
        const hl7core::ParsePlanExtractor::Routed* memo = nullptr;
        std::uint16_t memo_w = 0;
        for (std::size_t i = 0; i < n; ++i) {
            const std::uint32_t tg = m.tag(i);
            if (tg == kObx && m.is_segment(i, kObx)) {
                ++obx;
                const sv v = m.field(i, 5);
                if (!v.empty()) {
                    const long seps = count_rep_comp(v);
                    val += 1 + seps;
                    if (extract) {
                        // caller-side memo of the previous OBX's two-letter type (valid for this message: begin() above)
                        const sv ty = m.field(i, 2);
                        std::uint16_t w = 0;
                        if (ty.size() == 2) std::memcpy(&w, ty.data(), 2);
                        if (!memo || w != memo_w || ty.size() != 2) {
                            if (!memo) st.ex->begin(m);   // the first OBX of the message (memo is null): a message with no OBX never needs the version
                            memo = &st.ex->obx5(ty);
                            memo_w = ty.size() == 2 ? w : 0;
                        }
                        const auto& routed = *memo;
                        const hl7core::ParsePlanRef& plan = routed.plan;
                        if (routed.f32_stream) {
                            if (g_mode == NumMode::f32) {
                                if (st.nums.size() < static_cast<std::size_t>(seps) + 1) st.nums.resize(seps + 1);
                                hl7core::NumberCounts nc;
                                const std::size_t k = hl7core::decode_numbers(v, m.separators(), st.nums.data(), st.nums.size(), nc);
                                acc += sum_array(st.nums.data(), k);
                            } else if (g_mode == NumMode::f64_bulk) {
                                if (st.nums64.size() < static_cast<std::size_t>(seps) + 1) st.nums64.resize(seps + 1);
                                hl7core::NumberCounts nc;
                                const std::size_t k = RUNNER_DECODE_NUMBERS(v, m.separators(), st.nums64.data(), st.nums64.size(), nc);
                                acc += sum_array(st.nums64.data(), k);
                            } else {
                                RUNNER_FOR_EACH_NUMBER(v, m.separators(), [&](double d) { acc += d; });
                            }
                        } else if (plan.n) {
                            acc += plan_routing_slice(v, plan, m);   // out of line: keeps the segment loop as tight as the router-off one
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
#endif
};

}  // namespace

// frugal: ISS-168
// `--records-checksum [--limit N] FILE...`: per file `BASENAME checksum errors` of its first N records (the Python `records_glue.py` format).
int records_checksum_mode(int argc, char** argv) {
    g_records = true;
    long limit = -1;
    std::vector<std::string> files;
    for (int i = 1; i < argc; ++i) {
        const std::string_view a = argv[i];
        if (a == "--limit" && i + 1 < argc) limit = std::atol(argv[++i]);
        else if (a[0] != '-') files.push_back(std::string(a));
    }
    for (const auto& fn : files) {
        Hl7coreRunner::File f;
        if (!f.open(fn.c_str())) { std::fprintf(stderr, "cannot open file\n"); return 1; }
        std::vector<sv> recs;
        f.records(recs);
        Hl7coreRunner::State st;
        Checks sink;
        long errs = 0, k = 0;
        for (sv r : recs) {
            if (limit >= 0 && k++ >= limit) break;
            if (!Hl7coreRunner::process(st, r, false, sink)) ++errs;
        }
        const auto sl = fn.find_last_of('/');
        std::printf("hl7core %s %s %ld\n", fn.c_str() + (sl == std::string::npos ? 0 : sl + 1), Hl7coreRunner::rec_string(st).c_str(), errs);
    }
    return 0;
}

// frugal: ISS-169
// `--extract-checksum [--limit N] FILE...`: per file `hl7core BASENAME numeric:touched:sum_bits errors` of its first N records, run sequentially
// with the equal-work extract (--eq) path; the Python audit hook (run_bench.extract_checksum) prints the same string.
int extract_checksum_mode(int argc, char** argv) {
    g_eq = true;
    long limit = -1;
    std::vector<std::string> files;
    for (int i = 1; i < argc; ++i) {
        const std::string_view a = argv[i];
        if (a == "--limit" && i + 1 < argc) limit = std::atol(argv[++i]);
        else if (a[0] != '-') files.push_back(std::string(a));
    }
    for (const auto& fn : files) {
        Hl7coreRunner::File f;
        if (!f.open(fn.c_str())) { std::fprintf(stderr, "cannot open file\n"); return 1; }
        std::vector<sv> recs;
        f.records(recs);
        Hl7coreRunner::State st;
        Checks sink;
        long errs = 0, k = 0;
        for (sv r : recs) {
            if (limit >= 0 && k++ >= limit) break;
            if (!Hl7coreRunner::process(st, r, true, sink)) ++errs;
        }
        const auto sl = fn.find_last_of('/');
        std::printf("hl7core %s %s %ld\n", fn.c_str() + (sl == std::string::npos ? 0 : sl + 1), Hl7coreRunner::eq_string(st).c_str(), errs);
    }
    return 0;
}

// frugal: ISS-235  every argument must be known: an unknown flag (a typo, a removed one) is an error, never a silent default run.
// Flags without a value, flags taking one value, --corpus FILE...; bare FILE arguments only in the checksum modes.
const char* unknown_arg(int argc, char** argv) {
    static constexpr std::string_view kFlag0[] = {"--number-stats", "--no-escape-flag", "--f64", "--f64-bulk", "--router", "--eq",
                                                  "--store-unbound=0", "--store-unbound=1", "--extract-bed", "--no-check", "--records-checksum",
                                                  "--extract-checksum", "--reuse-parsed", "--reuse", "--c-store"};  // frugal: ISS-372, ISS-435
    // frugal: ISS-332  --op-checksum takes a value (the task), then bare FILE arguments
    static constexpr std::string_view kFlag1[] = {"--task", "--out", "--threads", "--budget", "--min-passes", "--group", "--corpus-list", "--limit", "--op-checksum"};
    const auto in = [](std::string_view a, const auto& set) { return std::find(std::begin(set), std::end(set), a) != std::end(set); };
    bool files_ok = false;
    for (int i = 1; i < argc; ++i) {
        const std::string_view a = argv[i];
        files_ok = files_ok || a == "--records-checksum" || a == "--extract-checksum" || a == "--op-checksum";
    }
    for (int i = 1; i < argc; ++i) {
        const std::string_view a = argv[i];
        if (in(a, kFlag0)) continue;
        if (in(a, kFlag1)) {
            if (++i >= argc) return argv[i - 1];   // a value flag without its value
            continue;
        }
        if (a == "--corpus") {
            while (i + 1 < argc && argv[i + 1][0] != '-') ++i;
            continue;
        }
        if (files_ok && !a.empty() && a[0] != '-') continue;
        return argv[i];
    }
    return nullptr;
}

int main(int argc, char** argv) {
    bool stats = false, take_task = false;
    unsigned take_group = 1;
    for (int i = 1; i < argc; ++i) {
        const std::string_view a = argv[i];
        if (a == "--old-session" || a == "--new-session") {   // frugal: ISS-235  the old-engine switch is gone
            std::fprintf(stderr, "hl7core_runner: %s was removed in 5f (ISS-235): full / full-take always run Session\n", argv[i]);
            return 2;
        }
    }
    if (const char* bad = unknown_arg(argc, argv)) {   // frugal: ISS-235
        std::fprintf(stderr, "hl7core_runner: unknown argument '%s'; usage: --task parse|tokenize|get|extract|records|full|full-take --corpus FILE... | "
                             "--corpus-list LIST --out report.json [--threads N] [--budget S] [--group N] [--no-check] [--eq] [--router] [--f64|--f64-bulk] "
                             "[--extract-bed] [--c-store] [--store-unbound=0|1] [--no-escape-flag] [--number-stats]; or --records-checksum|--extract-checksum|--op-checksum TASK\n", bad);
        return 2;
    }
    for (int i = 1; i < argc; ++i) {
        const std::string_view a = argv[i];
        stats = stats || a == "--number-stats";  // the harness ignores it
        if (a == "--no-escape-flag") g_escape_flag = false;
        if (a == "--f64") g_mode = NumMode::f64;
        if (a == "--f64-bulk") g_mode = NumMode::f64_bulk;
        if (a == "--router") g_plan_routing = true;
        if (a == "--eq") g_eq = true;
        if (a == "--store-unbound=0") g_store_unbound = false;   // frugal: ISS-229
        if (a == "--store-unbound=1") g_store_unbound = true;
        if (a == "--extract-bed") g_bed = true;   // frugal: ISS-218
        if (a == "--c-store") g_cstore = true;   // frugal: ISS-435
        if (a == "--task" && i + 1 < argc && std::string_view(argv[i + 1]) == "full") g_full = true;
        if (a == "--task" && i + 1 < argc && std::string_view(argv[i + 1]) == "full-take") { g_full = true; take_task = true; }   // frugal: ISS-183  the full task, take interval = --group
        if (a == "--group" && i + 1 < argc) take_group = unsigned(std::max(1, std::atoi(argv[i + 1])));
        if (a == "--task" && i + 1 < argc && std::string_view(argv[i + 1]) == "records") g_records = true;
        if (a == "--task" && i + 1 < argc && (std::string_view(argv[i + 1]) == "tokenize" || std::string_view(argv[i + 1]) == "parse")) g_tokenize = true;   // frugal: ISS-173; ISS-332 parse = tokenize
        if (a == "--op-checksum") { g_tokenize = true; return hl7bench::run<Hl7coreRunner>(argc, argv); }   // frugal: ISS-332 (parse counts: untimed_counts); ISS-426 run() picks get or validate
        if (a == "--records-checksum") return records_checksum_mode(argc, argv);
        if (a == "--extract-checksum") return extract_checksum_mode(argc, argv);
    }
    if (take_task || g_bed || g_cstore) g_take_every = take_group;   // frugal: ISS-183, ISS-218, ISS-435  (--extract-bed, --c-store: --group = the take interval, as full-take)
#if HL7CORE_RUNNER_LEGACY_LIB
    g_mode = NumMode::f64;
#endif
    const int rc = hl7bench::run<Hl7coreRunner>(argc, argv);
    if (g_bed)   // frugal: ISS-218  over all passes (warm-up included): rows per message is the comparable figure
        std::fprintf(stderr, "extract-bed: store_unbound=%d all-pass msgs=%llu rows=%llu rows/msg=%.3f typed=%llu extras=%llu\n", g_store_unbound ? 1 : 0, g_bed_msgs.load(), g_bed_rows.load(),
                     g_bed_msgs ? double(g_bed_rows) / double(g_bed_msgs) : 0.0, g_bed_typed.load(), g_bed_extras.load());
    if (g_cstore)   // frugal: ISS-435  all passes, all threads: rows per message is the comparable figure
        std::fprintf(stderr, "c-store: all-pass msgs=%llu rows=%llu rows/msg=%.3f\n", g_cstore_msgs.load(), g_cstore_rows.load(),
                     g_cstore_msgs ? double(g_cstore_rows) / double(g_cstore_msgs) : 0.0);
    if (g_bed)   // frugal: ISS-228  by batch shape, the rows of one message go to one shape
        std::fprintf(stderr, "extract-bed shape: all-pass float rows=%llu list rows=%llu\n", g_bed_rows_shape[0].load(), g_bed_rows_shape[1].load());
#if !HL7CORE_RUNNER_LEGACY_LIB
    if (g_full && !g_bed && g_sess_msgs) {   // frugal: ISS-228  Session rows per message, total and per profile kind (equal-work check against extract-bed)
        // msgs/rows sum every pass the harness drives (prefix checks, warm-up, measured passes; the runner cannot tell them
        // apart), so they are multiples of the corpus; rows/msg is the comparable figure. Labelled like the extract-bed line.
        unsigned long long tot = 0;
        for (auto& r : g_sess_rows) tot += r.load();
        const double msgs = double(g_sess_msgs.load());
        std::fprintf(stderr, "session: all-pass msgs=%llu rows=%llu rows/msg=%.3f\n", g_sess_msgs.load(), tot, double(tot) / msgs);
        std::fprintf(stderr, "session visit_to_bed: all-pass rows=%llu stale=%llu\n", g_sess_vtb_rows.load(), g_sess_vtb_stale.load());   // frugal: ISS-534
        const auto& kinds = full_site()->kinds;
        for (std::size_t i = 0; i < kinds.size() && i < kSessKinds; ++i)
            if (g_sess_rows[i]) std::fprintf(stderr, "session kind %s: all-pass rows=%llu rows/msg=%.3f\n", kinds[i].name.c_str(), g_sess_rows[i].load(), double(g_sess_rows[i]) / msgs);
    }
#endif
    if (stats && rc == 0) print_number_stats();
    return rc;
}
