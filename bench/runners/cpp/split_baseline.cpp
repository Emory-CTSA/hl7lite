// cpp-split-baseline: plain string_view split reference (NOT an HL7 library). hl7bench/1 runner.
// Build: g++ -O2 -std=c++17 -pthread split_baseline.cpp -o split_baseline
#include <algorithm>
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
                    each_tok(f5, '~', [&](sv rep) {
                        ++c.val;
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

static std::vector<std::pair<size_t, size_t>> split_records(const std::string& d) {
    std::vector<std::pair<size_t, size_t>> v;
    size_t n = d.size(), start = 0, i = 0;
    while (i < n) {
        size_t seplen = 0;
        if (d[i] == '\n' && i + 1 < n && d[i + 1] == '\n') seplen = 2;
        else if (d[i] == '\r' && i + 3 < n + 0 && d[i + 1] == '\n' && d[i + 2] == '\r' && d[i + 3] == '\n') seplen = 4;
        if (seplen) {
            if (i > start) v.emplace_back(start, i - start);
            i += seplen;
            while (i < n && (d[i] == '\n' || d[i] == '\r')) ++i;  // extra blank lines
            start = i;
        } else ++i;
    }
    if (n > start) v.emplace_back(start, n - start);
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
    int threads = (int)std::max(1u, std::thread::hardware_concurrency());
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--task" && i + 1 < argc) task = argv[++i];
        else if (a == "--out" && i + 1 < argc) out = argv[++i];
        else if (a == "--threads" && i + 1 < argc) threads = std::max(1, atoi(argv[++i]));
        else if (a == "--corpus") { while (i + 1 < argc && argv[i + 1][0] != '-') files.push_back(argv[++i]); }
    }
    if ((task != "tokenize" && task != "extract") || out.empty() || files.empty()) {
        std::fprintf(stderr, "usage: --task tokenize|extract --corpus FILE... --out report.json [--threads N]\n");
        return 2;
    }
    bool extract = task == "extract";
    utsname un; uname(&un);
    std::string os = std::string(un.sysname) + " " + un.release;
    std::string cpu = cpu_model();
    unsigned cores = std::thread::hardware_concurrency();
    std::string rows;
    for (auto& fn : files) {
        std::ifstream in(fn, std::ios::binary);
        if (!in) { std::fprintf(stderr, "cannot open corpus file\n"); return 1; }
        std::stringstream ss; ss << in.rdbuf();
        std::string data = ss.str();
        auto recs = split_records(data);
        size_t bytes = 0; for (auto& r : recs) bytes += r.second;
        std::string cls = fn.substr(fn.find_last_of('/') == std::string::npos ? 0 : fn.find_last_of('/') + 1);
        if (auto p = cls.rfind('.'); p != std::string::npos) cls = cls.substr(0, p);
        int T = std::min<int>(threads, (int)std::max<size_t>(1, recs.size()));
        struct Pass { double secs; std::vector<double> lat; Checks c; };
        auto run_pass = [&](bool keep_lat) {
            Pass p; std::vector<std::vector<double>> lats(T); std::vector<Checks> cs(T);
            auto work = [&](int t) {
                size_t lo = recs.size() * t / T, hi = recs.size() * (t + 1) / T;
                if (keep_lat) lats[t].reserve(hi - lo);
                for (size_t k = lo; k < hi; ++k) {
                    auto t0 = clk::now();
                    process(sv(data.data() + recs[k].first, recs[k].second), extract, cs[t]);
                    auto t1 = clk::now();
                    if (keep_lat) lats[t].push_back(std::chrono::duration<double, std::micro>(t1 - t0).count());
                }
            };
            auto s0 = clk::now();
            if (T == 1) work(0);
            else { std::vector<std::thread> th; for (int t = 0; t < T; ++t) th.emplace_back(work, t); for (auto& x : th) x.join(); }
            p.secs = std::chrono::duration<double>(clk::now() - s0).count();
            for (int t = 0; t < T; ++t) { p.c.seg += cs[t].seg; p.c.obx += cs[t].obx; p.c.val += cs[t].val; p.lat.insert(p.lat.end(), lats[t].begin(), lats[t].end()); }
            return p;
        };
        run_pass(false);  // warm-up
        std::vector<Pass> passes; double total = 0;
        while (total < 2.0 || passes.size() < 3) { passes.push_back(run_pass(true)); total += passes.back().secs; }
        std::vector<size_t> idx(passes.size()); for (size_t i = 0; i < idx.size(); ++i) idx[i] = i;
        std::sort(idx.begin(), idx.end(), [&](size_t a, size_t b) { return passes[a].secs < passes[b].secs; });
        Pass& m = passes[idx[idx.size() / 2]];
        std::sort(m.lat.begin(), m.lat.end());
        auto pct = [&](double q) { return m.lat.empty() ? 0.0 : m.lat[std::min(m.lat.size() - 1, (size_t)(q * m.lat.size()))]; };
        char buf[1536];
        std::snprintf(buf, sizeof buf,
            "{\"schema\":\"hl7bench/1\",\"contestant\":\"cpp-split-baseline\",\"version\":\"g++-%d.%d -O2\",\"task\":\"%s\",\"class\":\"%s\","
            "\"messages\":%zu,\"bytes\":%zu,\"passes\":%zu,\"seconds\":%.6f,\"msgs_per_s\":%.2f,\"mb_per_s\":%.2f,"
            "\"p50_us\":%.3f,\"p99_us\":%.3f,\"peak_rss_kb\":%ld,\"threads\":%d,\"errors\":0,"
            "\"checks\":{\"segments\":%ld,\"obx\":%ld,\"values\":%ld},"
            "\"machine\":{\"cpu_model\":\"%s\",\"cores\":%u,\"os\":\"%s\"}}",
            __GNUC__, __GNUC_MINOR__, task.c_str(), jesc(cls).c_str(), recs.size(), bytes, passes.size(), m.secs,
            recs.size() / m.secs, bytes / 1e6 / m.secs, pct(0.5), pct(0.99), rss_kb(), T, m.c.seg, m.c.obx, m.c.val,
            jesc(cpu).c_str(), cores, jesc(os).c_str());
        if (!rows.empty()) rows += ",\n";
        rows += buf;
    }
    std::ofstream o(out);
    o << "[\n" << rows << "\n]\n";
    return 0;
}
