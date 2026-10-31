// Shared pieces of the equal-work `records` task for the C++ hl7core runner (ISS-168; definition: bench/records.py docstring and
// bench/SPEC.md). A re-implementation of bench/records.py: epoch routine, number rule and checksum accumulation/format; validated
// against bench/records_golden.json by tests/test_bench_records_runners.py through `hl7core_runner --epoch-ns FILE`.
#pragma once

#include <cerrno>
#include <charconv>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <string_view>

namespace recbench {

// frugal: ISS-168
// HL7 timestamp text -> UTC epoch ns as (secs, frac_ns); false = null. The text is cut at the first '^' or '~' (grammar: records.py).
// The epoch ns value is secs * 10^9 + frac_ns (it can exceed int64 for years > 2262, so callers wrap mod 2^64 or widen).
inline bool epoch_parts(std::string_view t, std::int64_t& secs, std::int64_t& frac) {
    if (auto k = t.find_first_of("^~"); k != std::string_view::npos) t = t.substr(0, k);
    const std::size_t n = t.size();
    auto dig = [&](std::size_t i) { return i < n && t[i] >= '0' && t[i] <= '9'; };
    std::size_t nd = 0;
    while (dig(nd)) ++nd;
    if (nd != 4 && nd != 6 && nd != 8 && nd != 10 && nd != 12 && nd != 14) return false;
    auto two = [&](std::size_t i) { return (t[i] - '0') * 10 + (t[i + 1] - '0'); };
    const int y = (t[0] - '0') * 1000 + (t[1] - '0') * 100 + (t[2] - '0') * 10 + (t[3] - '0');
    const int mo = nd >= 6 ? two(4) : 1, d = nd >= 8 ? two(6) : 1, hh = nd >= 10 ? two(8) : 0, mi = nd >= 12 ? two(10) : 0,
              ss = nd >= 14 ? two(12) : 0;
    std::size_t p = nd;
    std::int64_t ns = 0;
    if (p < n && t[p] == '.') {  // the fraction only follows the 14-digit form
        if (nd != 14) return false;
        std::size_t q = ++p;
        while (dig(q)) ++q;
        const std::size_t k = q - p;
        if (k < 1 || k > 9) return false;
        for (std::size_t j = 0; j < 9; ++j) ns = ns * 10 + (j < k ? t[p + j] - '0' : 0);
        p = q;
    }
    std::int64_t off = 0;
    if (p < n) {
        if ((t[p] != '+' && t[p] != '-') || n - p != 5 || !dig(p + 1) || !dig(p + 2) || !dig(p + 3) || !dig(p + 4)) return false;
        const int oh = two(p + 1), om = two(p + 3);
        if (oh > 23 || om > 59) return false;
        off = (oh * 3600 + om * 60) * (t[p] == '+' ? 1 : -1);
    }
    static const int dim[12] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    const bool leap = y % 4 == 0 && (y % 100 != 0 || y % 400 == 0);
    if (y < 1 || mo < 1 || mo > 12 || hh > 23 || mi > 59 || ss > 59) return false;
    if (d < 1 || d > dim[mo - 1] + (mo == 2 && leap ? 1 : 0)) return false;
    const std::int64_t y2 = y - (mo <= 2 ? 1 : 0);
    const std::int64_t era = y2 / 400, yoe = y2 - 400 * era;
    const std::int64_t doy = (153 * (mo + (mo > 2 ? -3 : 9)) + 2) / 5 + d - 1;
    const std::int64_t days = 146097 * era + 365 * yoe + yoe / 4 - yoe / 100 + doy - 719468;
    secs = days * 86400 + hh * 3600 + mi * 60 + ss - off;
    frac = ns;
    return true;
}

// frugal: ISS-168  the epoch ns modulo 2^64 (what the checksum sums); false = null
inline bool epoch_wrap(std::string_view t, std::uint64_t& v) {
    std::int64_t s, f;
    if (!epoch_parts(t, s, f)) return false;
    v = std::uint64_t(s) * 1000000000ull + std::uint64_t(f);
    return true;
}

// frugal: ISS-168  exact decimal text of the epoch ns (for the golden test), or "null"
inline std::string epoch_text(std::string_view t) {
    std::int64_t s, f;
    if (!epoch_parts(t, s, f)) return "null";
    // value = secs * 10^9 + frac (0 <= frac < 10^9): print the magnitude as `hi` and a 9-digit `lo` (no 128-bit integer needed)
    std::uint64_t hi, lo;
    bool neg = false;
    if (s >= 0) { hi = std::uint64_t(s); lo = std::uint64_t(f); }
    else if (f > 0) { neg = true; hi = std::uint64_t(-(s + 1)); lo = 1000000000ull - std::uint64_t(f); }
    else { neg = true; hi = std::uint64_t(-s); lo = 0; }
    char b[48];
    if (hi) std::snprintf(b, sizeof b, "%s%llu%09llu", neg ? "-" : "", (unsigned long long)hi, (unsigned long long)lo);
    else std::snprintf(b, sizeof b, "%s%llu", neg && lo ? "-" : "", (unsigned long long)lo);
    return b;
}

// frugal: ISS-168
// The number rule: [+-]? (digits+ ("." digits*)? | "." digits+), ASCII digits, correctly rounded IEEE double. false = a string.
inline bool number(std::string_view t, double& out) {
    std::size_t i = 0;
    const std::size_t n = t.size();
    if (i < n && (t[i] == '+' || t[i] == '-')) ++i;
    std::size_t a = 0, b = 0;
    while (i < n && t[i] >= '0' && t[i] <= '9') { ++i; ++a; }
    if (i < n && t[i] == '.') {
        ++i;
        while (i < n && t[i] >= '0' && t[i] <= '9') { ++i; ++b; }
        if (a == 0 && b == 0) return false;
    } else if (a == 0) return false;
    if (i != n) return false;
    const char* f = t.data() + (t[0] == '+' ? 1 : 0);
    auto r = std::from_chars(f, t.data() + n, out);
    if (r.ec == std::errc()) return true;
    // out of range (overflow to inf, or underflow): strtod rounds as Python float() does
    char buf[64];
    std::string big;
    const char* z = buf;
    if (n < sizeof buf) { std::memcpy(buf, t.data(), n); buf[n] = 0; } else { big.assign(t); z = big.c_str(); }
    out = std::strtod(z, nullptr);
    return true;
}

// frugal: ISS-168  the five checksum numbers, accumulated in message order (failed messages add nothing)
struct Checksum {
    std::uint64_t messages = 0, rows = 0, epoch_sum = 0, str_len = 0;
    double num_sum = 0;
    std::string str() const {
        std::uint64_t bits;
        std::memcpy(&bits, &num_sum, 8);
        char b[128];
        std::snprintf(b, sizeof b, "%llu:%llu:%016llx:%llu:%llu", (unsigned long long)messages, (unsigned long long)rows,
                      (unsigned long long)bits, (unsigned long long)epoch_sum, (unsigned long long)str_len);
        return b;
    }
};

}  // namespace recbench
