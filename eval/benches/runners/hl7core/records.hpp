// Shared pieces of the equal-work `records` task for the C++ hl7core runner (ISS-168; definition: eval/benches/records.py docstring and
// eval/benches/SPEC.md). The timestamp is core's TimeParser (ISS-194); the number rule and checksum accumulation/format re-implement eval/benches/records.py.
#pragma once

#include <cerrno>
#include <charconv>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <string_view>

#include "hl7core/parse/parsers/time.hpp"

namespace recbench {

// frugal: ISS-168, ISS-194
// The timestamp of an explicit-offset text by core's TimeParser (a profile without a tz block: UTC for offset-less text, which the
// benchmark data never has); the epoch ns modulo 2^64 (what the checksum sums); false = null.
inline const hl7core::TimeParser& time_parser() {
    static const hl7core::TimeParser tp{hl7core::Profile{}};
    return tp;
}
inline bool epoch_wrap(std::string_view t, std::uint64_t& v) {
    const hl7core::TimeValue r = time_parser().parse(t);
    if (!r.ok()) return false;
    v = std::uint64_t(r.utc_ns);
    return true;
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
