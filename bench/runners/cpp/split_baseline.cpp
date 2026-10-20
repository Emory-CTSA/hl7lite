// cpp-split-baseline: plain string_view split reference (NOT an HL7 library). hl7bench/1 runner.
// Build: g++ -O2 -std=c++17 -pthread split_baseline.cpp -o split_baseline
#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <mutex>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <sstream>
#include <string>
#include <string_view>
#include <sys/utsname.h>
#include <thread>
#include <vector>

using clk = std::chrono::steady_clock;
using sv = std::string_view;

struct Checks { long seg = 0, obx = 0, val = 0; };

static volatile double g_sink;

static inline void parse_num(sv s, double& acc) {
    double d;
    auto r = std::from_chars(s.data(), s.data() + s.size(), d);
    if (r.ec == std::errc()) acc += d;
}

// iterate delimiter-separated tokens (keeps empties)
template <class F> static inline void each_tok(sv s, char d, F f) {
    size_t p = 0;
    for (;;) {
        size_t q = s.find(d, p);
        if (q == sv::npos) { f(s.substr(p)); return; }
        f(s.substr(p, q - p));
        p = q + 1;
    }
}

static void process(sv rec, bool extract, Checks& c) {
    double acc = 0;
    size_t i = 0, n = rec.size();
    while (i < n) {
        size_t j = i;
        while (j < n && rec[j] != '\r' && rec[j] != '\n') ++j;
        if (j > i) {
            sv seg = rec.substr(i, j - i);
            ++c.seg;
            bool isobx = seg.size() >= 4 && std::memcmp(seg.data(), "OBX|", 4) == 0;
            bool isx = extract && seg.size() >= 4 &&
                       (std::memcmp(seg.data(), "PID|", 4) == 0 || std::memcmp(seg.data(), "PV1|", 4) == 0 ||
                        std::memcmp(seg.data(), "OBR|", 4) == 0);
            // tokenize: split into fields (tokenize task always splits all segments)
            sv f5, f2;
            int fi = 0;
            long total = 0;
            each_tok(seg, '|', [&](sv f) {
                if (fi == 2) f2 = f;
                if (fi == 5) f5 = f;
                total += (long)f.size();
                if (isx) { each_tok(f, '^', [&](sv) { ++total; }); }
                ++fi;
            });
            acc += (double)total * 0;  // keep total live
            if (isobx) {
                ++c.obx;
                if (!f5.empty()) {
                    c.val += 1 + (long)std::count_if(f5.begin(), f5.end(), [](char ch) { return ch == '~' || ch == '^'; });
                    each_tok(f5, '~', [&](sv rep) {
                        if (extract) {
                            if (f2 == "NM") parse_num(rep, acc);
                            else if (f2 == "NA") each_tok(rep, '^', [&](sv x) { parse_num(x, acc); });
                            else acc += (double)rep.size();
                        }
                    });
                }
            }
        }
        i = j + 1;
    }
    g_sink = g_sink + acc;
}

// Canonical split (bench/SPEC.md): separator = run of >=2 line terminators (\n or \r\n); pieces trimmed of \r/\n only.
static std::vector<std::pair<size_t, size_t>> split_records(const std::string& d) {
    std::vector<std::pair<size_t, size_t>> v;
    size_t n = d.size(), start = 0, i = 0;
    auto emit = [&](size_t s, size_t e) {
        while (s < e && (d[s] == '\r' || d[s] == '\n')) ++s;
        while (e > s && (d[e - 1] == '\r' || d[e - 1] == '\n')) --e;
        if (e > s) v.emplace_back(s, e - s);
    };
    while (i < n) {
        if (d[i] == '\n' || (d[i] == '\r' && i + 1 < n && d[i + 1] == '\n')) {
            size_t j = i, cnt = 0;
            for (;;) {
                if (j < n && d[j] == '\n') ++j;
                else if (j + 1 < n && d[j] == '\r' && d[j + 1] == '\n') j += 2;
                else break;
                ++cnt;
            }
            if (cnt >= 2) { emit(start, i); start = j; }
            i = j;
        } else ++i;
    }
    emit(start, n);
    return v;
}

static long rss_kb() {
    std::ifstream f("/proc/self/status");
    std::string l;
    while (std::getline(f, l))
        if (l.rfind("VmHWM:", 0) == 0) return std::atol(l.c_str() + 6);
    return 0;
}

static std::string cpu_model() {
    std::ifstream f("/proc/cpuinfo");
    std::string l;
    while (std::getline(f, l))
        if (l.rfind("model name", 0) == 0) { auto p = l.find(':'); return p == std::string::npos ? "" : l.substr(p + 2); }
    return "unknown";
}

static std::string jesc(const std::string& s) {
    std::string o;
    for (char ch : s) { if (ch == '"' || ch == '\\') o += '\\'; if ((unsigned char)ch >= 32) o += ch; }
    return o;
}

int main(int argc, char** argv) {
    std::string task, out;
    std::vector<std::string> files;
    std::string list_path;
    double budget = 1e300;  // optional --budget SECS: stop after a pass once timed total >= budget
    int threads = (int)std::max(1u, std::thread::hardware_concurrency());
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--task" && i + 1 < argc) task = argv[++i];
        else if (a == "--out" && i + 1 < argc) out = argv[++i];
        else if (a == "--threads" && i + 1 < argc) threads = std::max(1, atoi(argv[++i]));
        else if (a == "--budget" && i + 1 < argc) budget = atof(argv[++i]);
        else if (a == "--corpus-list" && i + 1 < argc) list_path = argv[++i];
        else if (a == "--corpus") { while (i + 1 < argc && argv[i + 1][0] != '-') files.push_back(argv[++i]); }
    }
    if (!list_path.empty()) {
        std::ifstream lf(list_path);
        std::string l;
        while (std::getline(lf, l)) {
            while (!l.empty() && (l.back() == '\r' || l.back() == '\n')) l.pop_back();
            if (!l.empty()) files.push_back(l);
        }
    }
    if ((task != "tokenize" && task != "extract") || out.empty() || files.empty()) {
        std::fprintf(stderr, "usage: --task tokenize|extract --corpus FILE... | --corpus-list LISTFILE --out report.json [--threads N]\n");
        return 2;
    }
    bool extract = task == "extract";
    utsname un; uname(&un);
    std::string os = std::string(un.sysname) + " " + un.release;
    std::string cpu = cpu_model();
    unsigned cores = std::thread::hardware_concurrency();
    std::string rows;
    // Untimed prefix checks: first records in file order until 100 records or >= 1 MiB of record bytes (SPEC.md).
    Checks pre;
    {
        size_t left = 100, pbytes = 0;
        for (size_t fi = 0; fi < files.size() && left > 0; ++fi) {
            std::ifstream in(files[fi], std::ios::binary);
            if (!in) { std::fprintf(stderr, "cannot open corpus file\n"); return 1; }
            std::stringstream ss; ss << in.rdbuf();
            std::string data = ss.str();
            for (auto& r : split_records(data)) {
                if (left == 0) break;
                process(sv(data.data() + r.first, r.second), extract, pre);
                --left;
                pbytes += r.second;
                if (pbytes >= 1048576) left = 0;
            }
        }
    }
    struct Pass { double secs = 0; std::vector<double> lat; Checks c; size_t msgs = 0, bytes = 0; int T = 1; bool cut = false; };
    // One streaming pass: min(threads, files) workers (spawned once per run, reused by every pass) take files
    // dynamically; each reads (untimed), splits, processes every record (timed), frees, takes the next file.
    const int nW = std::max(1, std::min<int>(threads, (int)files.size()));
    std::atomic<size_t> next{0};
    std::atomic<bool> keep_flag{false}, stop_flag{false}, cut_flag{false}, any_done{false};
    clk::time_point deadline;  // per-pass wall deadline (pass start + budget); set before each pass starts
    auto expired = [&] { return any_done.load(std::memory_order_relaxed) && clk::now() > deadline; };
    std::vector<Pass> wres(nW);
    std::mutex mu; std::condition_variable cv_start, cv_done;
    long gen = 0; int done = 0;
    auto worker = [&](int w) {
        long seen = 0;
        for (;;) {
            { std::unique_lock<std::mutex> lk(mu); cv_start.wait(lk, [&] { return gen != seen; }); seen = gen; }
            if (stop_flag) return;
            bool keep_lat = keep_flag;
            Pass p; Checks c;
            for (size_t fi; !cut_flag && (fi = next.fetch_add(1)) < files.size(); ) {
                if (expired()) { cut_flag = true; break; }
                std::string data;
                {
                    std::ifstream in(files[fi], std::ios::binary);
                    if (!in) { std::fprintf(stderr, "cannot open corpus file\n"); std::exit(1); }
                    std::stringstream ss; ss << in.rdbuf();
                    data = ss.str();
                }
                auto recs = split_records(data);
                if (keep_lat) p.lat.reserve(p.lat.size() + recs.size());
                double dur = 0;
                for (auto& r : recs) {
                    if (cut_flag || expired()) { cut_flag = true; break; }
                    p.bytes += r.second; ++p.msgs;
                    auto t0 = clk::now();
                    process(sv(data.data() + r.first, r.second), extract, c);
                    auto t1 = clk::now();
                    double d = std::chrono::duration<double>(t1 - t0).count();
                    dur += d;
                    if (keep_lat) p.lat.push_back(d * 1e6);
                    if (!any_done.load(std::memory_order_relaxed)) any_done = true;
                }
                p.secs += dur;
            }
            p.c = c;
            wres[w] = std::move(p);
            { std::lock_guard<std::mutex> lk(mu); ++done; }
            cv_done.notify_one();
        }
    };
    std::vector<std::thread> pool;
    for (int w = 0; w < nW; ++w) pool.emplace_back(worker, w);
    auto run_pass = [&](bool keep_lat) {
        next = 0; keep_flag = keep_lat; cut_flag = false; any_done = false;
        {
            auto now = clk::now();
            deadline = budget >= 1e9 ? clk::time_point::max()
                                     : now + std::chrono::duration_cast<clk::duration>(std::chrono::duration<double>(budget));
        }
        { std::lock_guard<std::mutex> lk(mu); done = 0; ++gen; }
        cv_start.notify_all();
        { std::unique_lock<std::mutex> lk(mu); cv_done.wait(lk, [&] { return done == nW; }); }
        Pass p; p.T = nW; p.cut = cut_flag;
        for (auto& w : wres) {
            p.secs = std::max(p.secs, w.secs);
            p.msgs += w.msgs; p.bytes += w.bytes;
            p.c.seg += w.c.seg; p.c.obx += w.c.obx; p.c.val += w.c.val;
            p.lat.insert(p.lat.end(), w.lat.begin(), w.lat.end());
            w.lat = std::vector<double>();
        }
        return p;
    };
    std::string cls = list_path.empty() ? files[0] : list_path;
    cls = cls.substr(cls.find_last_of('/') == std::string::npos ? 0 : cls.find_last_of('/') + 1);
    if (auto p = cls.rfind('.'); p != std::string::npos) cls = cls.substr(0, p);
    run_pass(false);  // warm-up
    std::vector<Pass> passes; double total = 0;
    bool subset = false;
    for (;;) {
        passes.push_back(run_pass(true)); total += passes.back().secs;
        if (passes.back().cut) { subset = true; break; }
        if (total >= budget || (passes.size() >= 3 && total >= 2.0)) break;
    }
    std::vector<size_t> idx(passes.size()); for (size_t i = 0; i < idx.size(); ++i) idx[i] = i;
    std::sort(idx.begin(), idx.end(), [&](size_t a, size_t b) { return passes[a].secs < passes[b].secs; });
    { std::lock_guard<std::mutex> lk(mu); stop_flag = true; ++gen; }
    cv_start.notify_all();
    for (auto& t : pool) t.join();
    Pass& m = passes[idx[idx.size() / 2]];
    std::sort(m.lat.begin(), m.lat.end());
    auto pct = [&](double q) { return m.lat.empty() ? 0.0 : m.lat[std::min(m.lat.size() - 1, (size_t)(q * m.lat.size()))]; };
    char buf[1536];
    std::snprintf(buf, sizeof buf,
        "{\"schema\":\"hl7bench/1\",\"contestant\":\"cpp-split-baseline\",\"version\":\"g++-%d.%d -O2\",\"task\":\"%s\",\"class\":\"%s\","
        "\"messages\":%zu,\"bytes\":%zu,\"passes\":%zu,\"seconds\":%.6f,\"msgs_per_s\":%.2f,\"mb_per_s\":%.2f,"
        "\"p50_us\":%.3f,\"p99_us\":%.3f,\"peak_rss_kb\":%ld,\"threads\":%d,\"errors\":0,"
        "\"checks\":{\"segments\":%ld,\"obx\":%ld,\"values\":%ld},"
        "\"prefix_checks\":{\"segments\":%ld,\"obx\":%ld,\"values\":%ld},"
        "\"machine\":{\"cpu_model\":\"%s\",\"cores\":%u,\"os\":\"%s\"}%s}",
        __GNUC__, __GNUC_MINOR__, task.c_str(), jesc(cls).c_str(), m.msgs, m.bytes, passes.size(), m.secs,
        m.msgs / m.secs, m.bytes / 1e6 / m.secs, pct(0.5), pct(0.99), rss_kb(), m.T, m.c.seg, m.c.obx, m.c.val, pre.seg, pre.obx, pre.val,
        jesc(cpu).c_str(), cores, jesc(os).c_str(), subset ? ",\"msgs_subset\":true" : "");
    rows = buf;
    std::ofstream o(out);
    o << "[\n" << rows << "\n]\n";
    return 0;
}
