// Benchmark scan hooks (ISS-184): the former hl7c_scan_* of c_api.cpp, on the public parse-into-a-reused-Message API only.
#include "hl7core/eval/benches/c/scan_c.h"

#include <cstddef>
#include <cstdint>
#include <new>
#include <string_view>
#include <vector>

#include "hl7core/parse/parsers/message.hpp"
#include "hl7core/parse/parsers/text.hpp"

#if defined(__SSE2__)
#include <emmintrin.h>
#endif

namespace {

inline hl7c_status err(int32_t code, int64_t pos) { return hl7c_status{code, pos}; }

// frugal: ISS-184
// Number of '~' and '^' bytes of v (the lexical value count of eval/benches/SPEC.md): 16-byte blocks where SSE2 exists, scalar tail.
std::int64_t rep_comp_count(std::string_view v) {
  const char* p = v.data();
  const std::size_t n = v.size();
  std::size_t i = 0;
  std::int64_t c = 0;
#if defined(__SSE2__)
  const __m128i r = _mm_set1_epi8('~'), k = _mm_set1_epi8('^');
  for (; i + 16 <= n; i += 16) {
    const __m128i x = _mm_loadu_si128(reinterpret_cast<const __m128i*>(p + i));
    c += __builtin_popcount(static_cast<unsigned>(_mm_movemask_epi8(_mm_or_si128(_mm_cmpeq_epi8(x, r), _mm_cmpeq_epi8(x, k)))));
  }
#endif
  for (; i < n; ++i) c += (p[i] == '~' || p[i] == '^');
  return c;
}

// frugal: ISS-184
// The tokenize / extract walk of the bench C++ runner (eval/benches/runners/hl7core: process, router off, f32 numbers) over one reused
// Message; counts aggregated into c.
struct Scanner {
  static constexpr std::uint32_t kObx = hl7core::segment_tag("OBX"), kPid = hl7core::segment_tag("PID"),
                                 kPv1 = hl7core::segment_tag("PV1"), kObr = hl7core::segment_tag("OBR");
  hl7core::Message m;
  std::vector<float> nums;
  hl7c_scan_counts c{};

  // frugal: ISS-184  pure: parse and count segments only (no walk, no value work), as the bench C++ runner's tokenize
  void add(std::string_view rec, bool extract, bool pure = false) {
    ++c.messages;
    if (!hl7core::parse(rec, m).ok()) {
      ++c.errors;
      return;
    }
    if (pure) {
      c.segments += static_cast<std::int64_t>(m.segment_count());
      return;
    }
    double acc = 0;
    std::int64_t obx = 0, val = 0, num = 0;
    const std::size_t n = m.segment_count();
    for (std::size_t i = 0; i < n; ++i) {
      const std::uint32_t tg = m.tag(i);
      if (tg == kObx && m.is_segment(i, kObx)) {
        ++obx;
        const std::string_view v = m.field(i, 5);
        if (v.empty()) continue;
        const std::int64_t seps = rep_comp_count(v);
        val += 1 + seps;
        if (!extract) continue;
        const std::string_view type = m.field(i, 2);
        if (type == "NM" || type == "NA") {
          // at most seps + 1 tokens with the separators '~' and '^'; any rest is counted, not stored
          if (nums.size() < static_cast<std::size_t>(seps) + 1) nums.resize(static_cast<std::size_t>(seps) + 1);
          hl7core::NumberCounts nc;
          const std::size_t k = hl7core::decode_numbers(v, m.separators(), nums.data(), nums.size(), nc);
          num += static_cast<std::int64_t>(nc.parsed);
          double s0 = 0, s1 = 0, s2 = 0, s3 = 0;  // independent accumulators: no 4-cycle dependent add chain per element
          std::size_t j = 0;
          for (; j + 4 <= k; j += 4) {
            s0 += nums[j];
            s1 += nums[j + 1];
            s2 += nums[j + 2];
            s3 += nums[j + 3];
          }
          for (; j < k; ++j) s0 += nums[j];
          acc += (s0 + s1) + (s2 + s3);
        } else {
          hl7core::for_each_repetition(v, m.separators(), [&](std::string_view rep) { acc += static_cast<double>(rep.size()); });
        }
      } else if (extract && (tg == kPid || tg == kPv1 || tg == kObr) && m.is_segment(i, tg)) {
        m.for_each_field(i, [&](std::size_t, std::string_view f) { acc += static_cast<double>(f.size()); });
      }
    }
    c.segments += static_cast<std::int64_t>(n);
    c.obx += obx;
    c.values += val;
    c.numbers += num;
    c.sink += acc;
  }
};

}  // namespace

extern "C" {

// frugal: ISS-184
hl7c_status hl7c_scan_messages(const char* const* msgs, const int64_t* lens, int64_t n, int32_t mode, hl7c_scan_counts* out) {
  if (n < 0 || (n > 0 && (!msgs || !lens))) return err(HL7C_E_ARG, n < 0 ? 2 : 0);
  if (mode != HL7C_SCAN_TOKENIZE && mode != HL7C_SCAN_EXTRACT && mode != HL7C_SCAN_TOKENIZE_PURE) return err(HL7C_E_RANGE, mode);  // frugal: ISS-180
  if (!out) return err(HL7C_E_ARG, 4);
  for (int64_t i = 0; i < n; ++i)
    if (!msgs[i] || lens[i] < 0) return err(HL7C_E_ARG, i);
  try {
    Scanner sc;
    for (int64_t i = 0; i < n; ++i) sc.add(std::string_view(msgs[i], static_cast<std::size_t>(lens[i])), mode == HL7C_SCAN_EXTRACT, mode == HL7C_SCAN_TOKENIZE_PURE);
    *out = sc.c;
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  return hl7c_status{HL7C_OK, -1};
}

// frugal: ISS-184
hl7c_status hl7c_scan_buffer(const char* buf, int64_t len, int32_t split, int32_t mode, hl7c_scan_counts* out) {
  if ((!buf && len != 0) || len < 0) return err(HL7C_E_ARG, 1);
  if (mode != HL7C_SCAN_TOKENIZE && mode != HL7C_SCAN_EXTRACT && mode != HL7C_SCAN_TOKENIZE_PURE) return err(HL7C_E_RANGE, mode);  // frugal: ISS-180
  if (!out) return err(HL7C_E_ARG, 4);
  try {
    int64_t n = 0;
    hl7c_status st = hl7c_split_buffer(buf, len, split, nullptr, nullptr, 0, &n);
    if (st.code != HL7C_OK) return st;
    std::vector<int64_t> off(static_cast<std::size_t>(n)), ln(static_cast<std::size_t>(n));
    st = hl7c_split_buffer(buf, len, split, off.data(), ln.data(), n, &n);
    if (st.code != HL7C_OK) return st;
    const std::string_view all(buf ? buf : "", static_cast<std::size_t>(len));
    Scanner sc;
    for (int64_t i = 0; i < n; ++i) sc.add(all.substr(static_cast<std::size_t>(off[static_cast<std::size_t>(i)]), static_cast<std::size_t>(ln[static_cast<std::size_t>(i)])), mode == HL7C_SCAN_EXTRACT, mode == HL7C_SCAN_TOKENIZE_PURE);
    *out = sc.c;
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  return hl7c_status{HL7C_OK, -1};
}

}  // extern "C"
