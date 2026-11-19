#include "hl7core/testing/fixtures.hpp"

#include <bit>
#include <cfloat>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>

namespace hl7core {
namespace {

struct Rng {
  std::uint64_t s;
  std::uint64_t next() {  // splitmix64
    std::uint64_t z = (s += 0x9E3779B97F4A7C15ULL);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31);
  }
  std::uint64_t below(std::uint64_t n) { return next() % n; }
};

constexpr std::string_view kStrings[] = {
    "", "A", "ORU^R01", "a|b^c&d~e", "caf\xc3\xa9", "\xe6\x97\xa5\xe6\x9c\xac\xe8\xaa\x9e",
    "\xf0\x9f\x98\x80", "q\"b\\s", "tab\there\nnl", "\x7f\x01", "\xef\xbf\xbf", "\xf4\x8f\xbf\xbf",
};
constexpr std::string_view kSegments[] = {"ZXX", "PV1", "OBX", "ZPI"};

std::int64_t gen_int(Rng& r, hl7c_type t) {
  if (t == HL7C_T_BOOL) return static_cast<std::int64_t>(r.below(2));
  int bits = static_cast<int>(fixed_width(t)) * 8;
  std::uint64_t pick = r.next();
  const bool uns = t == HL7C_T_UINT8 || t == HL7C_T_UINT16 || t == HL7C_T_UINT32;
  std::int64_t lo = uns ? 0 : bits == 64 ? std::numeric_limits<std::int64_t>::min() : -(std::int64_t{1} << (bits - 1));
  std::int64_t hi = uns ? (std::int64_t{1} << bits) - 1
                        : bits == 64 ? std::numeric_limits<std::int64_t>::max() : (std::int64_t{1} << (bits - 1)) - 1;
  if (pick % 2 == 0) {
    const std::int64_t edges[] = {lo, hi, 0, uns ? 2 : -1, 1};
    return edges[(pick >> 8) % 5];
  }
  if (uns) return static_cast<std::int64_t>(r.next() >> (64 - bits));
  std::uint64_t x = r.next() << (64 - bits);  // keep the low `bits` bits, sign-extended
  return static_cast<std::int64_t>(x) >> (64 - bits);
}

double gen_float(Rng& r, bool f32) {
  std::uint64_t pick = r.next();
  if (pick % 2 == 0) {
    const double d_edges[] = {0.0, -0.0, std::numeric_limits<double>::quiet_NaN(),
                              std::numeric_limits<double>::infinity(), -std::numeric_limits<double>::infinity(),
                              std::bit_cast<double>(0x7ff8000000000001ULL), std::bit_cast<double>(0xfff8000000000000ULL),
                              1.5, -2.25e-300, DBL_MAX, std::numeric_limits<double>::denorm_min(), 0.1};
    const double f_edges[] = {0.0, -0.0, std::numeric_limits<double>::quiet_NaN(),
                              std::numeric_limits<double>::infinity(), -std::numeric_limits<double>::infinity(),
                              static_cast<double>(FLT_MAX), static_cast<double>(std::numeric_limits<float>::denorm_min()),
                              static_cast<double>(0.1f), 1.5, -2.5};
    return f32 ? f_edges[(pick >> 8) % 10] : d_edges[(pick >> 8) % 12];
  }
  return static_cast<double>(static_cast<std::int32_t>(r.next() >> 32)) / 65536.0;  // exact in float32 too
}

std::string gen_bytes(Rng& r) {
  std::string s(r.below(9), '\0');
  for (auto& c : s) c = static_cast<char>(r.next() >> 56);
  return s;
}

std::string_view gen_string(Rng& r) { return kStrings[r.below(std::size(kStrings))]; }

void add_scalar(RecordBatch& b, std::size_t ci, Rng& r, hl7c_type t) {
  switch (t) {
    case HL7C_T_FLOAT32: b.append_f32(ci, static_cast<float>(gen_float(r, true))); break;
    case HL7C_T_FLOAT64: b.append_f64(ci, gen_float(r, false)); break;
    case HL7C_T_STRING: b.append_bytes(ci, gen_string(r)); break;
    case HL7C_T_BYTES: b.append_bytes(ci, gen_bytes(r)); break;
    default: b.append_int(ci, gen_int(r, t)); break;
  }
}

void add_item(RecordBatch& b, std::size_t ci, Rng& r, hl7c_type t) {
  switch (t) {
    case HL7C_T_FLOAT32: b.list_push_f32(ci, static_cast<float>(gen_float(r, true))); break;
    case HL7C_T_FLOAT64: b.list_push_f64(ci, gen_float(r, false)); break;
    case HL7C_T_STRING: b.list_push_bytes(ci, gen_string(r)); break;
    case HL7C_T_BYTES: b.list_push_bytes(ci, gen_bytes(r)); break;
    default: b.list_push_int(ci, gen_int(r, t)); break;
  }
}

void fill(RecordBatch& b, std::uint64_t seed, std::int64_t rows) {
  Rng r{seed};
  for (std::int64_t row = 0; row < rows; ++row) {
    for (std::size_t ci = 0; ci < b.column_count(); ++ci) {
      const ColumnDesc d = b.column(ci).desc;
      if (d.nullable && r.below(4) == 0) { b.append_null(ci); continue; }
      if (d.type == HL7C_T_LIST) {
        for (auto n = r.below(6); n; --n) add_item(b, ci, r, d.elem);  // 0 gives an empty list
        b.end_list(ci);
      } else if (d.type == HL7C_T_EXTRAS) {
        for (auto n = r.below(4); n; --n) {
          // Draw in a fixed order (function argument evaluation order is unspecified).
          const std::string_view seg = kSegments[r.below(std::size(kSegments))];
          std::int32_t n5[5];
          for (auto& v : n5) v = static_cast<std::int32_t>(r.below(1000));
          const std::string raw = r.below(2) ? std::string(gen_string(r)) : gen_bytes(r);
          b.list_push_extra(ci, seg, n5[0], n5[1], n5[2], n5[3], n5[4], raw);
        }
        b.end_list(ci);
      } else {
        add_scalar(b, ci, r, d.type);
      }
    }
    b.end_row();
  }
}

}  // namespace

// frugal: REQ-035
// frugal: REQ-022
RecordBatch fixture_batch(std::span<const ColumnDesc> cols, std::uint64_t seed, std::int64_t rows) {
  RecordBatch b(cols, {rows, 8, 3});
  fill(b, seed, rows);
  return b;
}

RecordBatch fixture_batch(int kind, std::uint64_t seed, std::int64_t rows) {
  RecordBatch b(kind, {rows, 8, 3});
  fill(b, seed * 0x9E3779B97F4A7C15ULL + static_cast<std::uint64_t>(kind) + 1, rows);
  return b;
}

}  // namespace hl7core
