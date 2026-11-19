// number_digest: test/profiling tool (ISS-197), not part of the library or C ABI and not a benchmark.
// One untimed pass over a corpus (--corpus FILE... | --corpus-list LIST) that hashes (FNV-1a, stream order) the bit pattern of every number
// decoded from OBX.5 of OBX segments typed NM or NA: floats by default (decode_numbers(float*)), doubles with --f64 (for_each_number_f64),
// (float)double with --f64 --cast-f32 (the cross-check of the two engines). Prints
// `checksum <hex> values <n> rounded <r> too_wide <w> bad <b>` (the last three: f32 decode counters, 0 for the double engine): the proof
// that two builds, or two engines, decode the same values. -DNUMBER_DIGEST_LEGACY_LIB=1: against a library with only the double API.
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <string>
#include <string_view>
#include <vector>

#include "hl7core/parse/framing/framing.hpp"
#include "hl7core/io/mapped_file.hpp"
#include "hl7core/parse/parsers/message.hpp"
#include "hl7core/parse/parsers/text.hpp"

#ifndef NUMBER_DIGEST_LEGACY_LIB
#define NUMBER_DIGEST_LEGACY_LIB 0
#endif
#if NUMBER_DIGEST_LEGACY_LIB
#define ND_FOR_EACH hl7core::for_each_number
#else
#define ND_FOR_EACH hl7core::for_each_number_f64
#endif

using sv = std::string_view;

int main(int argc, char** argv) {
    bool f64 = NUMBER_DIGEST_LEGACY_LIB, cast_f32 = false;
    std::vector<std::string> files;
    std::string list_path;
    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        if (a == "--f64") f64 = true;
        else if (a == "--cast-f32") cast_f32 = true;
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
    constexpr std::uint32_t kObx = hl7core::segment_tag("OBX");
    std::uint64_t h = 1469598103934665603ull, n = 0;
    const auto mix = [&](std::uint64_t u) {
        h = (h ^ u) * 1099511628211ull;
        ++n;
    };
    hl7core::Message msg;
    std::vector<float> fl;
    hl7core::NumberCounts tc;
    for (const std::string& path : files) {
        hl7core::MappedFile map;
        if (!map.open(path.c_str())) continue;
        hl7core::RecordSplitter sp(map.view());
        sv rec;
        while (sp.next(rec)) {
            if (!hl7core::parse(rec, msg).ok()) continue;
            for (std::size_t i = 0; i < msg.segment_count(); ++i) {
                if (!msg.is_segment(i, kObx)) continue;
                const sv type = msg.field(i, 2), v = msg.field(i, 5);
                if (v.empty() || (type != "NM" && type != "NA")) continue;
#if !NUMBER_DIGEST_LEGACY_LIB
                if (!f64) {
                    fl.resize(v.size() + 1);
                    hl7core::NumberCounts nc;
                    const std::size_t k = hl7core::decode_numbers(v, msg.separators(), fl.data(), fl.size(), nc);
                    for (std::size_t j = 0; j < k; ++j) {
                        std::uint32_t u;
                        std::memcpy(&u, &fl[j], 4);
                        mix(u);
                    }
                    tc.parsed += nc.parsed, tc.rounded += nc.rounded, tc.too_wide += nc.too_wide, tc.bad += nc.bad;
                    continue;
                }
#endif
                ND_FOR_EACH(v, msg.separators(), [&](double d) {
                    if (cast_f32) {
                        const float f = static_cast<float>(d);
                        std::uint32_t u;
                        std::memcpy(&u, &f, 4);
                        mix(u);
                    } else {
                        std::uint64_t u;
                        std::memcpy(&u, &d, 8);
                        mix(u);
                    }
                });
            }
        }
    }
    std::printf("checksum %016llx values %llu rounded %zu too_wide %zu bad %zu\n", static_cast<unsigned long long>(h),
                static_cast<unsigned long long>(n), tc.rounded, tc.too_wide, tc.bad);
    return 0;
}
