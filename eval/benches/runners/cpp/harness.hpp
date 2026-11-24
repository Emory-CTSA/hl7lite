// Shared hl7bench/1 runner harness (eval/benches/SPEC.md): CLI, streaming file-level thread pool, pass/budget rules, timing,
// p50/p99, peak RSS, prefix checks, error locator and JSON report. A runner supplies a policy type R:
//   static const char* name();              contestant name
//   static std::string version();           version string (compiler and flags)
//   struct State {};                        per-worker scratch, default-constructible (e.g. a reused Message)
//   struct File { bool open(const char* path);                      // read or map the whole file (untimed)
//                 void records(std::vector<std::string_view>& out); // canonical split (SPEC.md), views into the file
//               };
//   static bool process(State&, std::string_view record, bool extract, Checks&);
//        // false = the record failed (counted as an error); it must then leave Checks untouched.
// Use: int main(int argc, char** argv) { return hl7bench::run<MyRunner>(argc, argv); }
#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <sys/utsname.h>
#include <thread>
#include <type_traits>
#include <vector>

namespace hl7bench {

using clk = std::chrono::steady_clock;
using sv = std::string_view;

struct Checks { long seg = 0, obx = 0, val = 0; };

inline long rss_kb() {
    std::ifstream f("/proc/self/status");
    std::string l;
    while (std::getline(f, l))
        if (l.rfind("VmHWM:", 0) == 0) return std::atol(l.c_str() + 6);
    return 0;
}

inline std::string cpu_model() {
    std::ifstream f("/proc/cpuinfo");
    std::string l;
    while (std::getline(f, l))
        if (l.rfind("model name", 0) == 0) { auto p = l.find(':'); return p == std::string::npos ? "" : l.substr(p + 2); }
    return "unknown";
}

inline std::string jesc(const std::string& s) {
    std::string o;
    for (char ch : s) { if (ch == '"' || ch == '\\') o += '\\'; if ((unsigned char)ch >= 32) o += ch; }
    return o;
}

// Number of non-empty pieces of a record split on CR and LF (SPEC.md "segments").
inline size_t count_segments(sv r) {
    size_t n = 0, i = 0;
    while (i < r.size()) {
        size_t j = i;
        while (j < r.size() && r[j] != '\r' && r[j] != '\n') ++j;
        if (j > i) ++n;
        i = j + 1;
    }
    return n;
}

// A runner opts into the `full` task with `static constexpr bool kHasFull = true;` (frugal: ISS-139).
template <class R, class = void> struct has_full : std::false_type {};
template <class R> struct has_full<R, std::void_t<decltype(R::kHasFull)>> : std::bool_constant<R::kHasFull> {};
// frugal: ISS-150  optional R::untimed_counts(rec, c): equivalence counts taken after the timer stops (the `full` task)
template <class R, class = void> struct has_untimed : std::false_type {};
template <class R> struct has_untimed<R, std::void_t<decltype(R::untimed_counts(std::declval<sv>(), std::declval<Checks&>()))>> : std::true_type {};

// frugal: ISS-168  optional equal-work `records` task: R::kHasRecords and R::rec_string(const State&) = canonical checksum of the
// messages that State's process() accepted (eval/benches/records.py format); the harness takes the prefix and whole-stream strings untimed.
template <class R, class = void> struct has_begin_pass : std::false_type {};   // frugal: ISS-534  optional untimed per-pass hook R::begin_pass(State&)
template <class R> struct has_begin_pass<R, std::void_t<decltype(R::begin_pass(std::declval<typename R::State&>()))>> : std::true_type {};
template <class R, class = void> struct has_records : std::false_type {};
template <class R> struct has_records<R, std::void_t<decltype(R::kHasRecords)>> : std::bool_constant<R::kHasRecords> {};

// frugal: ISS-332  operation tasks (eval/benches/SPEC.md "Operation tasks"). `parse` = the tokenize work. Optional `get`: R::kHasGet, R::Parsed
// (one parsed message), static bool prep(State&, sv, Parsed&) (the untimed parse) and static void get(const Parsed&, OpSum&) (the 6 reads).
struct OpSum { unsigned long long a = 0, b = 0; };
template <class R, class = void> struct has_get : std::false_type {};
template <class R> struct has_get<R, std::void_t<decltype(R::kHasGet)>> : std::bool_constant<R::kHasGet> {};
// A runner that validates its own command line (hl7core_runner: ISS-235) sets kArgsChecked; otherwise run() rejects unknown arguments.
template <class R, class = void> struct args_checked : std::false_type {};
template <class R> struct args_checked<R, std::void_t<decltype(R::kArgsChecked)>> : std::bool_constant<R::kArgsChecked> {};

template <class R, class = void> struct parsed_of { using type = char; };
template <class R> struct parsed_of<R, std::void_t<typename R::Parsed>> { using type = typename R::Parsed; };
template <class R> using ParsedT = typename parsed_of<R>::type;
// frugal: ISS-426  optional `validate`: R::kHasValidate, R::Parsed / prep as for `get`, static void validate(const Parsed&, OpSum&) (a = errors,
// b = warnings) and static void validate_warm() (builds what the timed call needs, before the clock). The timed operation is chosen at compile
// time: run<R>() instantiates run_op<R, GetOp<R>> or run_op<R, ValidateOp<R>> from the task name, so no operation branch is inside the timer and
// the `get` instantiation is the code it was before the hook.
template <class R, class = void> struct has_validate : std::false_type {};
template <class R> struct has_validate<R, std::void_t<decltype(R::kHasValidate)>> : std::bool_constant<R::kHasValidate> {};
template <class R> struct GetOp {
    static constexpr const char* kName = "get";
    static constexpr bool kAvail = has_get<R>::value;
    static void call(const ParsedT<R>& p, OpSum& o) { R::get(p, o); }
    static void warm() {}
};
template <class R> struct ValidateOp {
    static constexpr const char* kName = "validate";
    static constexpr bool kAvail = has_validate<R>::value;
    static void call(const ParsedT<R>& p, OpSum& o) { R::validate(p, o); }
    static void warm() { R::validate_warm(); }
};

// `--op-checksum TASK [--limit N] FILE...`: per file `NAME BASENAME CHECKSUM errors` (parse `segments:obx:values`, get `found:raw_len`,
// validate `errors:warnings`), untimed.
template <class R, class Op>
int op_checksum(int argc, char** argv) {
    std::string task;
    long limit = -1;
    std::vector<std::string> files;
    bool reuse_ck = false;   // frugal: ISS-372  --reuse: the operation runs twice on the parsed message, the second run is the checksum
    for (int i = 1; i < argc; ++i) {
        const std::string_view a = argv[i];
        if (a == "--op-checksum" && i + 1 < argc) task = argv[++i];
        else if (a == "--reuse") reuse_ck = true;
        else if (a == "--limit" && i + 1 < argc) limit = std::atol(argv[++i]);
        else if (!a.empty() && a[0] != '-') files.push_back(std::string(a));
    }
    if (task == "tokenize") task = "parse";
    if (task != "parse" && !(task == Op::kName && Op::kAvail)) { std::fprintf(stderr, "--op-checksum: task not run by this runner\n"); return 2; }
    for (const auto& fn : files) {
        typename R::File f;
        if (!f.open(fn.c_str())) { std::fprintf(stderr, "cannot open file\n"); return 1; }
        std::vector<sv> recs;
        f.records(recs);
        typename R::State st;
        Checks c;
        OpSum os;
        long errs = 0, k = 0;
        for (sv r : recs) {
            if (limit >= 0 && k++ >= limit) break;
            bool ok = false;
            if (task == "parse") {
                ok = R::process(st, r, false, c);
                if constexpr (has_untimed<R>::value) { if (ok) R::untimed_counts(r, c); }
            } else if constexpr (Op::kAvail) {
                typename R::Parsed p;
                ok = R::prep(st, r, p);
                if (ok && reuse_ck) { OpSum scratch; Op::call(p, scratch); }
                if (ok) Op::call(p, os);
            }
            if (!ok) ++errs;
        }
        const auto sl = fn.find_last_of('/');
        if (task == "parse") std::printf("%s %s %ld:%ld:%ld %ld\n", R::name(), fn.c_str() + (sl == std::string::npos ? 0 : sl + 1), c.seg, c.obx, c.val, errs);
        else std::printf("%s %s %llu:%llu %ld\n", R::name(), fn.c_str() + (sl == std::string::npos ? 0 : sl + 1), os.a, os.b, errs);
    }
    return 0;
}

// frugal: ISS-372  one file kept by --reuse-parsed: the mapped file (the parses view into it), its records and the untimed parse results
template <class R>
struct KeptFile {
    typename R::File f;
    std::vector<sv> recs;
    std::vector<ParsedT<R>> parsed;
    std::vector<char> ok;
};
inline std::atomic<unsigned long long> g_op_sink{0};
inline void sink_ops(const OpSum& o) { g_op_sink += o.a + o.b; }   // keeps the timed reads observable

// Lexical segments/obx/values of one record (SPEC.md equivalence checks), for the operation rows (untimed).
inline void lexical_checks(sv r, Checks& c) {
    size_t i = 0;
    while (i < r.size()) {
        size_t j = i;
        while (j < r.size() && r[j] != '\r' && r[j] != '\n') ++j;
        if (j > i) {
            ++c.seg;
            sv s = r.substr(i, j - i);
            if (s.rfind("OBX|", 0) == 0) {
                ++c.obx;
                size_t q = 0;
                for (int k = 0; k < 5 && q != sv::npos; ++k) { q = s.find('|', q); if (q != sv::npos) ++q; }
                if (q != sv::npos) {
                    const sv v = s.substr(q, s.find('|', q) == sv::npos ? sv::npos : s.find('|', q) - q);
                    if (!v.empty()) c.val += 1 + (long)std::count_if(v.begin(), v.end(), [](char ch) { return ch == '~' || ch == '^'; });
                }
            }
        }
        i = j + 1;
    }
}

template <class R, class Op>
int run_op(int argc, char** argv) {
    using State = typename R::State;
    using File = typename R::File;
    std::string task, out;
    std::vector<std::string> files;
    std::string list_path;
    int min_passes = 3, zero_passes = 1;  // --min-passes N sets both; at --budget 0 exactly zero_passes passes (ISS-187)
    double budget = 1e300;  // optional --budget SECS: stop after a pass once timed total >= budget
    int threads = (int)std::max(1u, std::thread::hardware_concurrency());
    size_t grp = 1;  // frugal: ISS-166  --group N: messages per timed call (tokenize/extract; p50/p99 then per call)
    bool reuse_parsed = false;  // frugal: ISS-372  --reuse-parsed: parse once per row, every pass runs get on the kept parsed messages
    bool checks = true;  // frugal: ISS-160  --no-check: skip the untimed prefix pass and untimed counts (perf_stage counts timed work only)
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--task" && i + 1 < argc) task = argv[++i];
        else if (a == "--out" && i + 1 < argc) out = argv[++i];
        else if (a == "--threads" && i + 1 < argc) threads = std::max(1, atoi(argv[++i]));
        else if (a == "--min-passes" && i + 1 < argc) min_passes = zero_passes = std::max(1, atoi(argv[++i]));
        else if (a == "--budget" && i + 1 < argc) budget = atof(argv[++i]);
        else if (a == "--no-check") checks = false;
        else if (a == "--reuse-parsed") reuse_parsed = true;
        else if (a == "--group" && i + 1 < argc) grp = (size_t)std::max(1, atoi(argv[++i]));
        else if (a == "--corpus-list" && i + 1 < argc) list_path = argv[++i];
        else if (a == "--corpus") { while (i + 1 < argc && argv[i + 1][0] != '-') files.push_back(argv[++i]); }
        else if (a == "--op-checksum") return op_checksum<R, Op>(argc, argv);   // frugal: ISS-332
        else if (!args_checked<R>::value) {   // an unknown flag (a typo, a removed one) is an error, never a silent default run
            std::fprintf(stderr, "unknown argument '%s'\n", argv[i]);
            return 2;
        }
    }
    if (!list_path.empty()) {
        std::ifstream lf(list_path);
        std::string l;
        while (std::getline(lf, l)) {
            while (!l.empty() && (l.back() == '\r' || l.back() == '\n')) l.pop_back();
            if (!l.empty()) files.push_back(l);
        }
    }
    const bool op_task = task == Op::kName && Op::kAvail;   // frugal: ISS-332, ISS-426
    if ((task != "tokenize" && task != "parse" && task != "extract" && !op_task && !((task == "full" || task == "full-take") && has_full<R>::value) &&
         !(task == "records" && has_records<R>::value)) ||
        out.empty() || files.empty()) {
        std::fprintf(stderr, "usage: --task parse|tokenize|extract|get[|validate|records|full|full-take] --corpus FILE... | --corpus-list LISTFILE --out report.json [--threads N] [--no-check]\n");
        return 2;
    }
    bool extract = task == "extract";
    if (task == "full") grp = 1;  // full groups internally (its own take interval): not a sweep task
    // frugal: ISS-189  records takes --group like tokenize/extract (batched mode: same per-message work, one clock pair per group)
    std::string rec_prefix;  // frugal: ISS-168  records checksum of the prefix / whole stream (untimed); empty = none
    std::string rec_full;
    utsname un; uname(&un);
    std::string os = std::string(un.sysname) + " " + un.release;
    std::string cpu = cpu_model();
    unsigned cores = std::thread::hardware_concurrency();
    std::string rows;
    // Untimed prefix checks: first records in file order until 100 records or >= 1 MiB of record bytes (SPEC.md).
    Checks pre;
    {
        State st;
        std::vector<sv> recs;
        size_t left = 100, pbytes = 0;
        for (size_t fi = 0; checks && fi < files.size() && left > 0; ++fi) {
            File f;
            if (!f.open(files[fi].c_str())) { std::fprintf(stderr, "cannot open corpus file\n"); return 1; }
            recs.clear();
            f.records(recs);
            for (sv r : recs) {
                if (left == 0) break;
                bool ok;
                if constexpr (Op::kAvail) {
                    if (op_task) {   // frugal: ISS-332  untimed parse + get; lexical counts of an accepted record
                        typename R::Parsed gp;
                        OpSum os;
                        ok = R::prep(st, r, gp);
                        if (ok) { Op::call(gp, os); lexical_checks(r, pre); }
                        --left; pbytes += r.size(); if (pbytes >= 1048576) left = 0;
                        continue;
                    }
                }
                ok = R::process(st, r, extract, pre);
                if constexpr (has_untimed<R>::value) { if (ok) R::untimed_counts(r, pre); }  // frugal: ISS-150
                --left;
                pbytes += r.size();
                if (pbytes >= 1048576) left = 0;
            }
        }
        if constexpr (has_records<R>::value) { if (checks && task == "records") rec_prefix = R::rec_string(st); }
    }
    using Pos = std::array<size_t, 4>;  // file_index, record_index, bytes, segments
    constexpr size_t kMaxPos = 20;
    struct Pass {
        double secs = 0; std::vector<double> lat; Checks c; size_t msgs = 0, bytes = 0, errors = 0; int T = 1; bool cut = false;
        std::vector<Pos> pos;
    };
    // One streaming pass: min(threads, files) workers (spawned once per run, reused by every pass) take files
    // dynamically; each reads (untimed), splits, processes every record (timed), frees, takes the next file.
    const int nW = std::max(1, std::min<int>(threads, (int)files.size()));
    std::atomic<size_t> next{0};
    std::atomic<bool> keep_flag{false}, stop_flag{false}, cut_flag{false}, any_done{false};
    clk::time_point deadline;  // per-pass wall deadline (pass start + budget); set before each pass starts
    auto expired = [&] { return any_done.load(std::memory_order_relaxed) && clk::now() > deadline; };
    // frugal: ISS-372  per file (shared by the workers: heap memory): built by the first worker that needs it (untimed), then read only
    const bool reuse = reuse_parsed && op_task;
    std::vector<std::unique_ptr<KeptFile<R>>> kcache(files.size());
    std::vector<std::once_flag> kflag(files.size());
    auto get_kept = [&](size_t fi, State& st) -> KeptFile<R>* {
        std::call_once(kflag[fi], [&] {
            auto k = std::make_unique<KeptFile<R>>();
            if (!k->f.open(files[fi].c_str())) { std::fprintf(stderr, "cannot open corpus file\n"); std::exit(1); }
            k->f.records(k->recs);
            if constexpr (Op::kAvail) {
                k->parsed.resize(k->recs.size());
                k->ok.assign(k->recs.size(), 1);
                for (size_t i = 0; i < k->recs.size(); ++i) k->ok[i] = R::prep(st, k->recs[i], k->parsed[i]);
            }
            kcache[fi] = std::move(k);
        });
        return kcache[fi].get();
    };
    std::vector<Pass> wres(nW);
    std::mutex mu; std::condition_variable cv_start, cv_done;
    long gen = 0; int done = 0;
    auto worker = [&](int w) {
        long seen = 0;
        State st;
        std::vector<sv> recs;
        std::vector<char> gok;   // frugal: ISS-173  per-record parse result of the current group
        std::vector<ParsedT<R>> parsed;   // frugal: ISS-332  get: the call's untimed parses (reused)
        OpSum os;
        for (;;) {
            { std::unique_lock<std::mutex> lk(mu); cv_start.wait(lk, [&] { return gen != seen; }); seen = gen; }
            if (stop_flag) return;
            if constexpr (has_begin_pass<R>::value) R::begin_pass(st);   // frugal: ISS-534  untimed, before any file of the pass (warm-up included)
            bool keep_lat = keep_flag;
            Pass p; Checks c;
            for (size_t fi; !cut_flag && (fi = next.fetch_add(1)) < files.size(); ) {
                if (expired()) { cut_flag = true; break; }
                File f;
                KeptFile<R>* kept = nullptr;
                if (reuse) { kept = get_kept(fi, st); recs = kept->recs; }
                else {
                if (!f.open(files[fi].c_str())) { std::fprintf(stderr, "cannot open corpus file\n"); std::exit(1); }
                recs.clear();
                f.records(recs);
                }
                if (keep_lat) p.lat.reserve(p.lat.size() + recs.size());
                double dur = 0;
                // frugal: ISS-166  group > 1: one timed call per `grp` records (one clock pair per group)
                for (size_t gi = 0; grp > 1 && gi < recs.size(); gi += grp) {
                    if (cut_flag || expired()) { cut_flag = true; break; }
                    const size_t ge = std::min(recs.size(), gi + grp);
                    std::array<size_t, 16> bad_ri{};   // first failing records of the group (positions need not be exact order)
                    size_t nbad = 0;
                    gok.assign(ge - gi, 1);
                    if constexpr (Op::kAvail) {   // frugal: ISS-332  the call's records parsed before the clock starts
                        if (op_task) {
                            if (parsed.size() < ge - gi) parsed.resize(ge - gi);
                            for (size_t ri = gi; ri < ge; ++ri)
                                if (!(kept ? (bool)kept->ok[ri] : R::prep(st, recs[ri], parsed[ri - gi]))) { gok[ri - gi] = 0; ++p.errors; if (nbad < bad_ri.size()) bad_ri[nbad++] = ri; }
                        }
                    }
                    auto g0 = clk::now();
                    if constexpr (Op::kAvail) {
                        if (op_task) for (size_t ri = gi; ri < ge; ++ri) { if (gok[ri - gi]) Op::call(kept ? kept->parsed[ri] : parsed[ri - gi], os); }
                    }
                    for (size_t ri = gi; !op_task && ri < ge; ++ri) {
                        if (!R::process(st, recs[ri], extract, c)) { gok[ri - gi] = 0; ++p.errors; if (nbad < bad_ri.size()) bad_ri[nbad++] = ri; }
                    }
                    auto g1 = clk::now();
                    if (op_task && checks) for (size_t ri = gi; ri < ge; ++ri) if (gok[ri - gi]) lexical_checks(recs[ri], c);
                    if constexpr (has_untimed<R>::value) {  // frugal: ISS-173  the group's equivalence counts, after the timer
                        if (checks && !op_task) for (size_t ri = gi; ri < ge; ++ri) if (gok[ri - gi]) R::untimed_counts(recs[ri], c);
                    }
                    for (size_t ri = gi; ri < ge; ++ri) { p.bytes += recs[ri].size(); ++p.msgs; }
                    for (size_t k = 0; k < nbad && p.pos.size() < kMaxPos; ++k)
                        p.pos.push_back({fi, bad_ri[k], recs[bad_ri[k]].size(), count_segments(recs[bad_ri[k]])});
                    const double d = std::chrono::duration<double>(g1 - g0).count();
                    dur += d;
                    if (keep_lat) p.lat.push_back(d * 1e6);
                    if (!any_done.load(std::memory_order_relaxed)) any_done = true;
                }
                for (size_t ri = 0; grp == 1 && ri < recs.size(); ++ri) {
                    sv r = recs[ri];
                    if (cut_flag || expired()) { cut_flag = true; break; }
                    p.bytes += r.size(); ++p.msgs;
                    bool ok = true;
                    if constexpr (Op::kAvail) {   // frugal: ISS-332  untimed parse, then the timed reads
                        if (op_task) {
                            if (parsed.empty()) parsed.resize(1);
                            ok = kept ? (bool)kept->ok[ri] : R::prep(st, r, parsed[0]);
                            if (!ok) {
                                ++p.errors;
                                if (p.pos.size() < kMaxPos) p.pos.push_back({fi, ri, r.size(), count_segments(r)});
                                continue;
                            }
                        }
                    }
                    auto t0 = clk::now();
                    if constexpr (Op::kAvail) { if (op_task) Op::call(kept ? kept->parsed[ri] : parsed[0], os); }
                    if (!op_task) ok = R::process(st, r, extract, c);
                    auto t1 = clk::now();
                    if (op_task && checks) lexical_checks(r, c);
                    if constexpr (has_untimed<R>::value) { if (ok && checks && !op_task) R::untimed_counts(r, c); }
                    double d = std::chrono::duration<double>(t1 - t0).count();
                    dur += d;
                    if (!ok) {
                        ++p.errors;
                        if (p.pos.size() < kMaxPos) p.pos.push_back({fi, ri, r.size(), count_segments(r)});
                    }
                    if (keep_lat) p.lat.push_back(d * 1e6);
                    if (!any_done.load(std::memory_order_relaxed)) any_done = true;
                }
                p.secs += dur;
            }
            p.c = c;
            sink_ops(os);
            wres[w] = std::move(p);
            { std::lock_guard<std::mutex> lk(mu); ++done; }
            cv_done.notify_one();
        }
    };
    if (op_task) Op::warm();   // frugal: ISS-426  what the timed operation needs is built before the clock
    std::vector<std::thread> pool;
    for (int w = 0; w < nW; ++w) pool.emplace_back(worker, w);
    auto run_pass = [&](bool keep_lat) {
        next = 0; keep_flag = keep_lat; cut_flag = false; any_done = false;
        {
            auto now = clk::now();
            deadline = (budget >= 1e9 || budget <= 0) ? clk::time_point::max()  // frugal: ISS-187  --budget 0: no time stop (SPEC.md)
                                     : now + std::chrono::duration_cast<clk::duration>(std::chrono::duration<double>(budget));
        }
        { std::lock_guard<std::mutex> lk(mu); done = 0; ++gen; }
        cv_start.notify_all();
        { std::unique_lock<std::mutex> lk(mu); cv_done.wait(lk, [&] { return done == nW; }); }
        Pass p; p.T = nW; p.cut = cut_flag;
        for (auto& w : wres) {
            p.secs = std::max(p.secs, w.secs);
            p.msgs += w.msgs; p.bytes += w.bytes; p.errors += w.errors;
            p.c.seg += w.c.seg; p.c.obx += w.c.obx; p.c.val += w.c.val;
            p.lat.insert(p.lat.end(), w.lat.begin(), w.lat.end());
            w.lat = std::vector<double>();
            p.pos.insert(p.pos.end(), w.pos.begin(), w.pos.end());
        }
        std::sort(p.pos.begin(), p.pos.end());
        if (p.pos.size() > kMaxPos) p.pos.resize(kMaxPos);
        return p;
    };
    std::string cls = list_path.empty() ? files[0] : list_path;
    cls = cls.substr(cls.find_last_of('/') == std::string::npos ? 0 : cls.find_last_of('/') + 1);
    if (auto p = cls.rfind('.'); p != std::string::npos) cls = cls.substr(0, p);
    run_pass(false);  // warm-up
    std::vector<Pass> passes; double total = 0;
    const auto loop_t0 = clk::now();
    std::vector<Pos> first_pos;  // error locator: first measured pass only
    bool subset = false;
    for (;;) {
        passes.push_back(run_pass(true)); total += passes.back().secs;
        if (passes.size() == 1) first_pos = passes.back().pos;
        if (passes.back().cut) { subset = true; break; }
        if (budget <= 0 ? (int)passes.size() >= zero_passes : (total >= budget || ((int)passes.size() >= min_passes && (total >= 2.0 || std::chrono::duration<double>(clk::now() - loop_t0).count() >= std::max(budget, 2.0) * 3)))) break;  // wall cap (SPEC.md Operation tasks) // frugal: ISS-373
    }
    if constexpr (has_records<R>::value) {  // frugal: ISS-168  whole-stream checksum: one sequential untimed pass in stream order (not for a cut pass)
        if (checks && task == "records" && !subset) {
            State st;
            std::vector<sv> recs;
            Checks sink;
            for (const auto& fn : files) {
                File f;
                if (!f.open(fn.c_str())) { std::fprintf(stderr, "cannot open corpus file\n"); return 1; }
                recs.clear();
                f.records(recs);
                for (sv r : recs) R::process(st, r, false, sink);
            }
            rec_full = R::rec_string(st);
        }
    }
    std::vector<size_t> idx(passes.size()); for (size_t i = 0; i < idx.size(); ++i) idx[i] = i;
    std::sort(idx.begin(), idx.end(), [&](size_t a, size_t b) { return passes[a].secs < passes[b].secs; });
    { std::lock_guard<std::mutex> lk(mu); stop_flag = true; ++gen; }
    cv_start.notify_all();
    for (auto& t : pool) t.join();
    Pass& m = passes[idx[idx.size() / 2]];
    std::sort(m.lat.begin(), m.lat.end());
    auto pct = [&](double q) { return m.lat.empty() ? 0.0 : m.lat[std::min(m.lat.size() - 1, (size_t)(q * m.lat.size()))]; };
    std::string posjson;
    if (m.errors > 0 && !first_pos.empty()) {
        posjson = ",\"error_positions\":[";
        for (size_t i = 0; i < first_pos.size(); ++i) {
            char pb[128];
            std::snprintf(pb, sizeof pb, "%s[%zu,%zu,%zu,%zu]", i ? "," : "", first_pos[i][0], first_pos[i][1], first_pos[i][2], first_pos[i][3]);
            posjson += pb;
        }
        posjson += "]";
    }
    std::string name = R::name(), version = R::version();
    char grpbuf[32] = "";  // frugal: ISS-166  `group` only for the tasks that take it (full groups on its own: stamped by run_bench)
    if (task != "full") std::snprintf(grpbuf, sizeof grpbuf, ",\"group\":%zu", grp);
    const char* grpjson = grpbuf;
    // frugal: ISS-168  records: `values` is not defined for the task (null) and the row carries the checksum strings
    const bool is_rec = task == "records";
    auto vtxt = [&](long v) { return is_rec ? std::string("null") : std::to_string(v); };
    const std::string mval = vtxt(m.c.val), pval = vtxt(pre.val);
    std::string rjson;
    if (is_rec) rjson = ",\"records_checksum\":{\"prefix\":" + (rec_prefix.empty() ? std::string("null") : "\"" + rec_prefix + "\"") +
                        ",\"full\":" + (rec_full.empty() ? std::string("null") : "\"" + rec_full + "\"") + "}";
    char buf[4096];
    std::snprintf(buf, sizeof buf,
        "{\"schema\":\"hl7bench/1\",\"contestant\":\"%s\",\"version\":\"%s\",\"task\":\"%s\",\"class\":\"%s\","
        "\"messages\":%zu,\"bytes\":%zu,\"passes\":%zu,\"seconds\":%.6f,\"msgs_per_s\":%.2f,\"mb_per_s\":%.2f,"
        "\"p50_us\":%.3f,\"p99_us\":%.3f,\"peak_rss_kb\":%ld,\"threads\":%d,\"errors\":%zu,"
        "\"checks\":{\"segments\":%ld,\"obx\":%ld,\"values\":%s},"
        "\"prefix_checks\":{\"segments\":%ld,\"obx\":%ld,\"values\":%s},"
        "\"machine\":{\"cpu_model\":\"%s\",\"cores\":%u,\"os\":\"%s\"}%s%s%s%s}",
        jesc(name).c_str(), jesc(version).c_str(), task.c_str(), jesc(cls).c_str(), m.msgs, m.bytes, passes.size(), m.secs,
        m.msgs / m.secs, m.bytes / 1e6 / m.secs, pct(0.5), pct(0.99), rss_kb(), m.T, m.errors, m.c.seg, m.c.obx, mval.c_str(),
        pre.seg, pre.obx, pval.c_str(), jesc(cpu).c_str(), cores, jesc(os).c_str(), posjson.c_str(), subset ? ",\"msgs_subset\":true" : "", grpjson,
        rjson.c_str());
    rows = buf;
    std::ofstream o(out);
    o << "[\n" << rows << "\n]\n";
    return 0;
}

// frugal: ISS-426  the operation task (--task or --op-checksum, the last one given) picks the instantiation once, before any timing.
template <class R>
int run(int argc, char** argv) {
    std::string_view op;
    for (int i = 1; i + 1 < argc; ++i) {
        const std::string_view a = argv[i];
        if (a == "--task" || a == "--op-checksum") op = argv[i + 1];
    }
    if constexpr (has_validate<R>::value) {
        if (op == "validate") return run_op<R, ValidateOp<R>>(argc, argv);
    }
    return run_op<R, GetOp<R>>(argc, argv);
}

}  // namespace hl7bench
