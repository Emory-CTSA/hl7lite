// cpp-split-baseline: plain string_view split reference (NOT an HL7 library). hl7bench/1 runner; the CLI, threading,
// timing and report live in harness.hpp.
// Build: g++ -O2 -std=c++17 -pthread split_baseline.cpp -o split_baseline
#include <algorithm>
#include <charconv>
#include <cstring>
#include <fstream>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

#include "harness.hpp"

using hl7bench::Checks;
using sv = std::string_view;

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
                if (extract && !f5.empty()) {  // `values`: counted after the timer (untimed_counts), as the other runners
                    each_tok(f5, '~', [&](sv rep) {
                        if (f2 == "NM") parse_num(rep, acc);
                        else if (f2 == "NA") each_tok(rep, '^', [&](sv x) { parse_num(x, acc); });
                        else acc += (double)rep.size();
                    });
                }
            }
        }
        i = j + 1;
    }
    g_sink = g_sink + acc;
}

// Canonical split (eval/benches/SPEC.md): separator = run of >=2 line terminators (\n or \r\n); pieces trimmed of \r/\n only.
static void split_records(const std::string& d, std::vector<sv>& v) {
    size_t n = d.size(), start = 0, i = 0;
    auto emit = [&](size_t s, size_t e) {
        while (s < e && (d[s] == '\r' || d[s] == '\n')) ++s;
        while (e > s && (d[e - 1] == '\r' || d[e - 1] == '\n')) --e;
        if (e > s) v.emplace_back(d.data() + s, e - s);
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
}

struct Baseline {
    static const char* name() { return "cpp-split-baseline"; }
    static std::string version() {
        return "g++-" + std::to_string(__GNUC__) + "." + std::to_string(__GNUC_MINOR__) + " -O2";
    }
    struct State {};
    struct File {
        std::string data;
        bool open(const char* path) {
            std::ifstream in(path, std::ios::binary);
            if (!in) return false;
            std::stringstream ss; ss << in.rdbuf();
            data = ss.str();
            return true;
        }
        void records(std::vector<sv>& out) { split_records(data, out); }
    };
    static bool process(State&, sv rec, bool extract, Checks& c) { ::process(rec, extract, c); return true; }
    // lexical `values` of an accepted record, after the timer (the harness calls it untimed; segments/obx are the split's own counts)
    static void untimed_counts(sv rec, Checks& c) {
        Checks lex;
        hl7bench::lexical_checks(rec, lex);
        c.val += lex.val;
    }
};

int main(int argc, char** argv) { return hl7bench::run<Baseline>(argc, argv); }
