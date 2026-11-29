#include "hl7core/parse/records/batch.hpp"

#include <algorithm>
#include <bit>
#include <cassert>
#include <cfloat>
#include <cstring>
#include <iterator>
#include <limits>
#include <stdexcept>
#include <string>

#include "hl7core/parse/parsers/message.hpp"  // HL7CORE_HAVE_SSE2 / HL7CORE_HAVE_AVX2, detail::Scan

#if defined(HL7CORE_HAVE_SSE2) || defined(HL7CORE_HAVE_AVX2)
#include <immintrin.h>
#endif

namespace hl7core {
namespace {

constexpr ColumnDesc kItemTemplate{"item", HL7C_T_BOOL, HL7C_T_BOOL, false};

[[noreturn]] void bad(const char* what, std::size_t c) {
  throw std::logic_error(std::string(what) + " (column " + std::to_string(c) + ")");
}

Column make_column(const ColumnDesc& d, ReserveHint h) {
  Column col;
  col.desc = d;
  const auto rows = static_cast<std::size_t>(h.rows);
  if (d.nullable && rows) col.validity.reserve(rows / 8 + 1);
  if (d.type == HL7C_T_LIST) {
    // frugal: ISS-394  a list element is a fixed-width, string or bytes type: no nested LIST, no EXTRAS, no unknown type
    if (d.elem < HL7C_T_BOOL || d.elem > HL7C_T_UINT32 || d.elem == HL7C_T_LIST || d.elem == HL7C_T_EXTRAS)
      throw std::invalid_argument("invalid list element type");
    col.offsets = {0};
    col.offsets.reserve(rows + 1);
    ColumnDesc item = kItemTemplate;
    item.type = item.elem = d.elem;
    col.children.push_back(make_column(item, {h.rows * h.avg_items, h.avg_bytes, 0}));
  } else if (d.type == HL7C_T_EXTRAS) {
    col.offsets = {0};
    col.offsets.reserve(rows + 1);
    for (const auto& e : schema::extra_columns)
      col.children.push_back(make_column(e, {h.rows * h.avg_items, h.avg_bytes, 0}));
  } else if (is_varlen(d.type)) {
    col.offsets = {0};
    col.offsets.reserve(rows + 1);
    col.data.reserve(rows * static_cast<std::size_t>(h.avg_bytes));
  } else {
    col.data.reserve(rows * fixed_width(d.type));
  }
  return col;
}

inline void push_validity(Column& c, bool valid) {
  if (!c.desc.nullable) return;
  if (c.length % 8 == 0) c.validity.push_back(0);
  if (valid) c.validity.back() = static_cast<std::uint8_t>(c.validity.back() | (1u << (c.length % 8)));
}

// frugal: ISS-236  n bytes at p appended to d: resize + memcpy (a fixed n inlines to a store), not vector::insert's generic
// range path (a memmove call per value)
inline void append_raw(BufVec<std::uint8_t>& d, const void* p, std::size_t n) {
  if (n == 0) return;
  const std::size_t at = d.size();
  d.resize(at + n);
  std::memcpy(d.data() + at, p, n);
}

// frugal: ISS-236
template <class T>
inline void store(Column& c, T v) {
  append_raw(c.data, &v, sizeof(T));
}

// frugal: ISS-236  one value of a non-nullable string/bytes column, no checks (the caller did them)
inline void put_varlen_unchecked(Column& c, std::string_view v) {
  append_raw(c.data, v.data(), v.size());
  c.offsets.push_back(static_cast<std::int64_t>(c.data.size()));
  ++c.length;
}

// frugal: ISS-236  one value of a non-nullable int32 column, no checks
inline void put_i32_unchecked(Column& c, std::int32_t v) {
  append_raw(c.data, &v, sizeof v);
  ++c.length;
}

bool int_fits(hl7c_type t, std::int64_t v) {
  switch (t) {
    case HL7C_T_BOOL: return v == 0 || v == 1;
    case HL7C_T_INT8: return v >= INT8_MIN && v <= INT8_MAX;
    case HL7C_T_INT16: return v >= INT16_MIN && v <= INT16_MAX;
    case HL7C_T_INT32: return v >= INT32_MIN && v <= INT32_MAX;
    case HL7C_T_UINT8: return v >= 0 && v <= UINT8_MAX;
    case HL7C_T_UINT16: return v >= 0 && v <= UINT16_MAX;
    case HL7C_T_UINT32: return v >= 0 && v <= UINT32_MAX;
    case HL7C_T_INT64: case HL7C_T_TIMESTAMP_NS: return true;
    default: return false;
  }
}

#ifndef NDEBUG
// frugal: ISS-273  a column's buffers hold exactly its length (debug: no append to a column with an open run, RecordBatch::open_run)
bool exact_buffers(const Column& c) {
  const auto n = static_cast<std::size_t>(c.length);
  if (c.desc.nullable && c.validity.size() != (n + 7) / 8) return false;
  if (c.desc.type == HL7C_T_LIST || c.desc.type == HL7C_T_EXTRAS) return c.offsets.size() == n + 1;
  if (is_varlen(c.desc.type)) return c.offsets.size() == n + 1 && c.data.size() == static_cast<std::size_t>(c.offsets.back());
  return c.data.size() == n * fixed_width(c.desc.type);
}
#endif

void put_null(Column& c, std::size_t idx) {
  assert(exact_buffers(c));   // frugal: ISS-273
  if (!c.desc.nullable) bad("null in a non-nullable column", idx);
  push_validity(c, false);
  switch (c.desc.type) {
    case HL7C_T_LIST: case HL7C_T_EXTRAS: c.offsets.push_back(c.children[0].length); break;
    case HL7C_T_STRING: case HL7C_T_BYTES: c.offsets.push_back(static_cast<std::int64_t>(c.data.size())); break;
    default: c.data.insert(c.data.end(), fixed_width(c.desc.type), 0); break;
  }
  ++c.length;
}

void put_int(Column& c, std::size_t idx, std::int64_t v) {
  assert(exact_buffers(c));   // frugal: ISS-273
  if (!int_fits(c.desc.type, v)) bad("integer does not fit the column type", idx);
  push_validity(c, true);
  switch (c.desc.type) {
    case HL7C_T_BOOL: store<std::uint8_t>(c, static_cast<std::uint8_t>(v)); break;
    case HL7C_T_INT8: store<std::int8_t>(c, static_cast<std::int8_t>(v)); break;
    case HL7C_T_INT16: store<std::int16_t>(c, static_cast<std::int16_t>(v)); break;
    case HL7C_T_INT32: store<std::int32_t>(c, static_cast<std::int32_t>(v)); break;
    case HL7C_T_UINT8: store<std::uint8_t>(c, static_cast<std::uint8_t>(v)); break;
    case HL7C_T_UINT16: store<std::uint16_t>(c, static_cast<std::uint16_t>(v)); break;
    case HL7C_T_UINT32: store<std::uint32_t>(c, static_cast<std::uint32_t>(v)); break;
    default: store<std::int64_t>(c, v); break;
  }
  ++c.length;
}

void put_f64(Column& c, std::size_t idx, double v) {
  assert(exact_buffers(c));   // frugal: ISS-273
  if (c.desc.type == HL7C_T_FLOAT32) bad("float64 value into a float32 column (use append_f32)", idx);
  if (c.desc.type != HL7C_T_FLOAT64) bad("not a float column", idx);
  push_validity(c, true);
  store<double>(c, v);
  ++c.length;
}

// Typed value straight into the column bytes; the column type must be exactly `want`.
template <class T>
void put_typed(Column& c, std::size_t idx, hl7c_type want, T v) {
  assert(exact_buffers(c));   // frugal: ISS-273
  if (c.desc.type != want) bad("column type does not match the typed appender", idx);
  push_validity(c, true);
  store<T>(c, v);
  ++c.length;
}

void need(const Column& c, std::size_t idx, hl7c_type want) {
  if (c.desc.type != want) bad("column type does not match the composite appender", idx);
}

// frugal: ISS-151  check = false: the caller guarantees valid UTF-8 (append_bytes_trusted)
void put_bytes(Column& c, std::size_t idx, std::string_view v, bool check = true) {
  assert(exact_buffers(c));   // frugal: ISS-273
  if (!is_varlen(c.desc.type)) bad("not a string/bytes column", idx);
  if (check && c.desc.type == HL7C_T_STRING && !valid_utf8(v)) bad("invalid UTF-8", idx);
  assert(check || c.desc.type != HL7C_T_STRING || valid_utf8(v));
  push_validity(c, true);
  append_raw(c.data, v.data(), v.size());  // one bulk copy (ISS-151, ISS-236)
  c.offsets.push_back(static_cast<std::int64_t>(c.data.size()));
  ++c.length;
}

// frugal: ISS-153  validity bits [length, length + n) set to `valid`, whole bytes at a time; bits past length stay 0 and
// validity holds ceil(length / 8) bytes (push_validity's invariant)
void push_validity_n(Column& c, bool valid, std::size_t n) {
  if (!c.desc.nullable || n == 0) return;
  const auto len = static_cast<std::size_t>(c.length);
  const std::size_t end = len + n;
  c.validity.resize((end + 7) / 8, 0);
  if (!valid) return;
  std::size_t i = len;
  for (; i < end && i % 8; ++i) c.validity[i / 8] = static_cast<std::uint8_t>(c.validity[i / 8] | (1u << (i % 8)));
  if (const std::size_t whole = (end - i) / 8) {
    std::memset(c.validity.data() + i / 8, 0xFF, whole);
    i += whole * 8;
  }
  for (; i < end; ++i) c.validity[i / 8] = static_cast<std::uint8_t>(c.validity[i / 8] | (1u << (i % 8)));
}

// n copies of the w bytes at p appended to d
void repeat(BufVec<std::uint8_t>& d, const void* p, std::size_t w, std::size_t n) {
  if (w == 0 || n == 0) return;
  const std::size_t at = d.size();
  d.resize(at + w * n);
  std::uint8_t* o = d.data() + at;
  if (w == 1) { std::memset(o, *static_cast<const std::uint8_t*>(p), n); return; }
  // frugal: ISS-159  doubling: copy the piece once, then the written region onto what follows it, until n copies
  std::memcpy(o, p, w);
  const std::size_t total = w * n;
  std::size_t done = w;
  while (done < total) {
    const std::size_t k = std::min(done, total - done);
    std::memcpy(o + done, o, k);
    done += k;
  }
}

// frugal: ISS-159  offsets[o + k] = first + k * step for k in [0, n): a counted loop the compiler vectorizes
void fill_arith(std::int64_t* out, std::size_t n, std::int64_t first, std::int64_t step) {
  for (std::size_t k = 0; k < n; ++k) out[k] = first + static_cast<std::int64_t>(k) * step;
}

// frugal: ISS-153
void put_null_n(Column& c, std::size_t idx, std::size_t n) {
  assert(exact_buffers(c));   // frugal: ISS-273
  if (!c.desc.nullable) bad("null in a non-nullable column", idx);
  push_validity_n(c, false, n);
  switch (c.desc.type) {
    case HL7C_T_LIST: case HL7C_T_EXTRAS: c.offsets.insert(c.offsets.end(), n, c.children[0].length); break;
    case HL7C_T_STRING: case HL7C_T_BYTES: c.offsets.insert(c.offsets.end(), n, static_cast<std::int64_t>(c.data.size())); break;
    default: c.data.insert(c.data.end(), n * fixed_width(c.desc.type), 0); break;
  }
  c.length += static_cast<std::int64_t>(n);
}

// frugal: ISS-153  the bytes put_int stores, n times
void put_int_n(Column& c, std::size_t idx, std::int64_t v, std::size_t n) {
  assert(exact_buffers(c));   // frugal: ISS-273
  if (!int_fits(c.desc.type, v)) bad("integer does not fit the column type", idx);
  push_validity_n(c, true, n);
  auto rep = [&](auto x) { repeat(c.data, &x, sizeof x, n); };
  switch (c.desc.type) {
    case HL7C_T_BOOL: case HL7C_T_UINT8: rep(static_cast<std::uint8_t>(v)); break;
    case HL7C_T_INT8: rep(static_cast<std::int8_t>(v)); break;
    case HL7C_T_INT16: rep(static_cast<std::int16_t>(v)); break;
    case HL7C_T_INT32: rep(static_cast<std::int32_t>(v)); break;
    case HL7C_T_UINT16: rep(static_cast<std::uint16_t>(v)); break;
    case HL7C_T_UINT32: rep(static_cast<std::uint32_t>(v)); break;
    default: rep(v); break;
  }
  c.length += static_cast<std::int64_t>(n);
}

// frugal: ISS-153  n copies of v: one UTF-8 check, one data resize, offsets computed (at + k * |v|)
void put_bytes_n(Column& c, std::size_t idx, std::string_view v, std::size_t n, bool check) {
  assert(exact_buffers(c));   // frugal: ISS-273
  if (!is_varlen(c.desc.type)) bad("not a string/bytes column", idx);
  if (check && c.desc.type == HL7C_T_STRING && !valid_utf8(v)) bad("invalid UTF-8", idx);
  assert(check || c.desc.type != HL7C_T_STRING || valid_utf8(v));
  push_validity_n(c, true, n);
  const auto at = static_cast<std::int64_t>(c.data.size());
  const auto w = static_cast<std::int64_t>(v.size());
  repeat(c.data, v.data(), v.size(), n);
  const std::size_t o = c.offsets.size();
  c.offsets.resize(o + n);
  fill_arith(c.offsets.data() + o, n, at + w, w);
  c.length += static_cast<std::int64_t>(n);
}

// The byte loop of valid_utf8 from p; V skips whole ASCII blocks (ScalarUtf8: none).
struct ScalarUtf8 {
  static const std::uint8_t* skip_ascii(const std::uint8_t* p, const std::uint8_t*) { return p; }
};
#ifdef HL7CORE_HAVE_SSE2
struct Sse2Utf8 {
  // The first non-ASCII byte at or after p among the whole 16-byte blocks before end, else the end of those blocks.
  static const std::uint8_t* skip_ascii(const std::uint8_t* p, const std::uint8_t* end) {
    while (end - p >= 16) {
      const unsigned m = static_cast<unsigned>(_mm_movemask_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i*>(p))));
      if (m) return p + std::countr_zero(m);
      p += 16;
    }
    return p;
  }
};
#endif
#ifdef HL7CORE_HAVE_AVX2
struct Avx2Utf8 {
  static const std::uint8_t* skip_ascii(const std::uint8_t* p, const std::uint8_t* end) {
    while (end - p >= 32) {
      const auto m = static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(p))));
      if (m) return p + std::countr_zero(m);
      p += 32;
    }
    return Sse2Utf8::skip_ascii(p, end);
  }
};
#endif

template <class V>
bool valid_utf8_impl(std::string_view s) {
  const auto* p = reinterpret_cast<const std::uint8_t*>(s.data());
  const auto* end = p + s.size();
  std::uint32_t cp;
  while (p < end) {
    p = V::skip_ascii(p, end);  // only ASCII bytes are skipped: utf8_decode accepts each of them as one code point
    if (p == end) break;
    const int n = utf8_decode(p, end, cp);
    if (!n) return false;
    p += n;
  }
  return true;
}

}  // namespace

namespace detail {
bool valid_utf8_as(Scan k, std::string_view s) {
  switch (k) {
#ifdef HL7CORE_HAVE_AVX2
    case Scan::avx2: return valid_utf8_impl<Avx2Utf8>(s);
#endif
#ifdef HL7CORE_HAVE_SSE2
    case Scan::sse2: return valid_utf8_impl<Sse2Utf8>(s);
#endif
    default: return valid_utf8_impl<ScalarUtf8>(s);
  }
}
}  // namespace detail

// frugal: ISS-151
bool valid_utf8(std::string_view s) {
#if defined(HL7CORE_HAVE_AVX2)
  return valid_utf8_impl<Avx2Utf8>(s);
#elif defined(HL7CORE_HAVE_SSE2)
  return valid_utf8_impl<Sse2Utf8>(s);
#else
  return valid_utf8_impl<ScalarUtf8>(s);
#endif
}

// frugal: DES-013
// frugal: REQ-022
RecordBatch::RecordBatch(std::span<const ColumnDesc> cols, ReserveHint hint) {
  cols_.reserve(cols.size());
  for (const auto& d : cols) cols_.push_back(make_column(d, hint));
}

RecordBatch::RecordBatch(int kind, ReserveHint hint) : kind_(kind) {
  if (kind < 0 || kind >= HL7C_RECORD_COUNT) throw std::out_of_range("kind " + std::to_string(kind));
  const auto& k = schema::kinds[kind];
  cols_.reserve(k.column_count);
  for (std::size_t i = 0; i < k.column_count; ++i) cols_.push_back(make_column(k.columns[i], hint));
}

void RecordBatch::append_null(std::size_t c) { put_null(cols_.at(c), c); }
void RecordBatch::append_int(std::size_t c, std::int64_t v) { put_int(cols_.at(c), c, v); }
void RecordBatch::append_f64(std::size_t c, double v) { put_f64(cols_.at(c), c, v); }
void RecordBatch::append_bytes(std::size_t c, std::string_view v) { put_bytes(cols_.at(c), c, v); }
// frugal: ISS-151
void RecordBatch::append_bytes_trusted(std::size_t c, std::string_view v) { put_bytes(cols_.at(c), c, v, false); }

void RecordBatch::append_i16(std::size_t c, std::int16_t v) { put_typed(cols_.at(c), c, HL7C_T_INT16, v); }
void RecordBatch::append_u16(std::size_t c, std::uint16_t v) { put_typed(cols_.at(c), c, HL7C_T_UINT16, v); }
void RecordBatch::append_i32(std::size_t c, std::int32_t v) { put_typed(cols_.at(c), c, HL7C_T_INT32, v); }
// frugal: ISS-212
void RecordBatch::append_u32(std::size_t c, std::uint32_t v) { put_typed(cols_.at(c), c, HL7C_T_UINT32, v); }
void RecordBatch::append_f32(std::size_t c, float v) { put_typed(cols_.at(c), c, HL7C_T_FLOAT32, v); }
void RecordBatch::append_u8(std::size_t c, std::uint8_t v) { put_typed(cols_.at(c), c, HL7C_T_UINT8, v); }
// frugal: ISS-097
void RecordBatch::append_i64(std::size_t c, std::int64_t v) { put_typed(cols_.at(c), c, HL7C_T_INT64, v); }

// frugal: ISS-078
void RecordBatch::append_dec(std::size_t c, std::int64_t mantissa, std::int8_t scale) {
  Column& a = cols_.at(c);
  Column& s = cols_.at(c + 1);
  need(a, c, HL7C_T_INT64), need(s, c + 1, HL7C_T_INT8);
  put_typed(a, c, HL7C_T_INT64, mantissa);
  put_typed(s, c + 1, HL7C_T_INT8, scale);
}

// frugal: REQ-062
void RecordBatch::append_dt(std::size_t c, std::int64_t utc_ns, std::uint8_t precision, std::int16_t zone_min) {
  Column& a = cols_.at(c);
  Column& b = cols_.at(c + 1);
  Column& z = cols_.at(c + 2);
  need(a, c, HL7C_T_TIMESTAMP_NS), need(b, c + 1, HL7C_T_UINT8), need(z, c + 2, HL7C_T_INT16);
  if (zone_min < -1440 || zone_min > 1440) bad("zone minutes out of range", c + 2);
  put_typed(a, c, HL7C_T_TIMESTAMP_NS, utc_ns);
  put_typed(b, c + 1, HL7C_T_UINT8, precision);
  put_typed(z, c + 2, HL7C_T_INT16, zone_min);
}

// frugal: REQ-062
void RecordBatch::append_tod(std::size_t c, std::int64_t ns, std::uint8_t precision, std::int16_t zone_min) {
  Column& a = cols_.at(c);
  Column& b = cols_.at(c + 1);
  Column& z = cols_.at(c + 2);
  need(a, c, HL7C_T_INT64), need(b, c + 1, HL7C_T_UINT8), need(z, c + 2, HL7C_T_INT16);
  if (ns < 0 || ns >= 86'400'000'000'000LL) bad("time of day out of range", c);
  if (zone_min < -1440 || zone_min > 1440) bad("zone minutes out of range", c + 2);
  put_typed(a, c, HL7C_T_INT64, ns);
  put_typed(b, c + 1, HL7C_T_UINT8, precision);
  put_typed(z, c + 2, HL7C_T_INT16, zone_min);
}

// frugal: REQ-062
void RecordBatch::append_code(std::size_t c, std::uint32_t index, std::string_view raw) {
  Column& a = cols_.at(c);
  Column& r = cols_.at(c + 1);
  if (a.desc.type != HL7C_T_UINT8 && a.desc.type != HL7C_T_UINT16) bad("code index column is not uint8/uint16", c);
  need(r, c + 1, HL7C_T_STRING);
  if (index > (a.desc.type == HL7C_T_UINT8 ? UINT8_MAX : UINT16_MAX)) bad("code index does not fit the column type", c);
  if (index == 1 && raw.empty() && !r.desc.nullable) bad("code index 1 needs the raw text", c + 1);
  if (index == 1) put_bytes(r, c + 1, raw);
  else if (r.desc.nullable) put_null(r, c + 1);
  else put_bytes(r, c + 1, {});
  put_int(a, c, index);
}

void RecordBatch::append_tri(std::size_t c, std::uint8_t v) {
  if (v > 2) bad("tri-state value above 2", c);
  put_typed(cols_.at(c), c, HL7C_T_UINT8, v);
}

// frugal: REQ-062
// frugal: ISS-232  SN.3 separator column (c + 2) between the numbers
void RecordBatch::append_cmp(std::size_t c, std::uint8_t op, std::optional<float> n1, std::optional<std::uint8_t> sep, std::optional<float> n2) {
  Column& a = cols_.at(c);
  Column& x = cols_.at(c + 1);
  Column& s = cols_.at(c + 2);
  Column& y = cols_.at(c + 3);
  need(a, c, HL7C_T_UINT8), need(x, c + 1, HL7C_T_FLOAT32), need(s, c + 2, HL7C_T_UINT8), need(y, c + 3, HL7C_T_FLOAT32);
  if ((!n1 && !x.desc.nullable) || (!n2 && !y.desc.nullable)) bad("absent number in a non-nullable column", c + 1);
  if (!sep && !s.desc.nullable) bad("absent separator in a non-nullable column", c + 2);
  if (sep && (*sep == 0 || *sep >= kSnSepCount)) bad("separator code outside 1..5", c + 2);
  if (op >= kCmpOpCount) bad("comparator code above 6", c);
  put_typed(a, c, HL7C_T_UINT8, op);
  if (n1) put_typed(x, c + 1, HL7C_T_FLOAT32, *n1); else put_null(x, c + 1);
  if (sep) put_typed(s, c + 2, HL7C_T_UINT8, *sep); else put_null(s, c + 2);
  if (n2) put_typed(y, c + 3, HL7C_T_FLOAT32, *n2); else put_null(y, c + 3);
}

void RecordBatch::list_push_int(std::size_t c, std::int64_t v) {
  Column& col = cols_.at(c);
  if (col.desc.type != HL7C_T_LIST) bad("not a list column", c);
  put_int(col.children[0], c, v);
}
void RecordBatch::list_push_f64(std::size_t c, double v) {
  Column& col = cols_.at(c);
  if (col.desc.type != HL7C_T_LIST) bad("not a list column", c);
  put_f64(col.children[0], c, v);
}
void RecordBatch::list_push_f32(std::size_t c, float v) {
  Column& col = cols_.at(c);
  if (col.desc.type != HL7C_T_LIST) bad("not a list column", c);
  put_typed(col.children[0], c, HL7C_T_FLOAT32, v);
}
// frugal: ISS-152  the item column is never nullable (kItemTemplate), so no validity bits; the bytes are float-aligned (only
// 4-byte items in a heap buffer)
float* RecordBatch::list_grow_f32(std::size_t c, std::size_t n) {
  Column& col = cols_.at(c);
  if (col.desc.type != HL7C_T_LIST) bad("not a list column", c);
  Column& it = col.children[0];
  if (it.desc.type != HL7C_T_FLOAT32) bad("column type does not match the typed appender", c);
  const std::size_t at = it.data.size();
  it.data.resize(at + n * sizeof(float), 0);   // frugal: ISS-236  zeroed items (the documented contract)
  it.length += static_cast<std::int64_t>(n);
  return reinterpret_cast<float*>(it.data.data() + at);
}
void RecordBatch::list_trim_f32(std::size_t c, std::size_t k) {
  Column& col = cols_.at(c);
  if (col.desc.type != HL7C_T_LIST) bad("not a list column", c);
  Column& it = col.children[0];
  if (it.desc.type != HL7C_T_FLOAT32) bad("column type does not match the typed appender", c);
  if (static_cast<std::int64_t>(k) > it.length - col.offsets.back()) bad("trim past the open list", c);
  it.data.resize(it.data.size() - k * sizeof(float));
  it.length -= static_cast<std::int64_t>(k);
}
void RecordBatch::list_push_i32(std::size_t c, std::int32_t v) {
  Column& col = cols_.at(c);
  if (col.desc.type != HL7C_T_LIST) bad("not a list column", c);
  put_typed(col.children[0], c, HL7C_T_INT32, v);
}
void RecordBatch::list_push_bytes(std::size_t c, std::string_view v) {
  Column& col = cols_.at(c);
  if (col.desc.type != HL7C_T_LIST) bad("not a list column", c);
  put_bytes(col.children[0], c, v);
}
namespace {
static_assert(std::size(schema::extra_columns) == 7);
static_assert(schema::extra_columns[0].type == HL7C_T_STRING && !schema::extra_columns[0].nullable);
static_assert(schema::extra_columns[1].type == HL7C_T_INT32 && !schema::extra_columns[1].nullable);
static_assert(schema::extra_columns[2].type == HL7C_T_INT32 && !schema::extra_columns[2].nullable);
static_assert(schema::extra_columns[3].type == HL7C_T_INT32 && !schema::extra_columns[3].nullable);
static_assert(schema::extra_columns[4].type == HL7C_T_INT32 && !schema::extra_columns[4].nullable);
static_assert(schema::extra_columns[5].type == HL7C_T_INT32 && !schema::extra_columns[5].nullable);
static_assert(schema::extra_columns[6].type == HL7C_T_BYTES && !schema::extra_columns[6].nullable);
// frugal: ISS-236  one column check, then the 7 children written directly: their types are fixed by schema::extra_columns (all
// non-nullable, so no validity bits; int32 arguments always fit), as put_bytes / put_int would write them. Inlined into both
// appenders (an out-of-line call re-pushes the 9 arguments).
[[gnu::always_inline]] inline void push_extra(Column& col, std::size_t c, std::string_view segment, std::int32_t set_id,
                                              std::int32_t field, std::int32_t repetition, std::int32_t component,
                                              std::int32_t subcomponent, std::string_view raw, bool check) {
  if (col.desc.type != HL7C_T_EXTRAS) bad("not an extras column", c);
  if (check && !valid_utf8(segment)) bad("invalid UTF-8", c);
  assert(check || valid_utf8(segment));
  Column* ch = col.children.data();
  put_varlen_unchecked(ch[0], segment);
  put_i32_unchecked(ch[1], set_id);
  put_i32_unchecked(ch[2], field);
  put_i32_unchecked(ch[3], repetition);
  put_i32_unchecked(ch[4], component);
  put_i32_unchecked(ch[5], subcomponent);
  put_varlen_unchecked(ch[6], raw);
}
}  // namespace

void RecordBatch::list_push_extra(std::size_t c, std::string_view segment, std::int32_t set_id, std::int32_t field,
                                  std::int32_t repetition, std::int32_t component, std::int32_t subcomponent,
                                  std::string_view raw) {
  push_extra(cols_.at(c), c, segment, set_id, field, repetition, component, subcomponent, raw, true);
}
// frugal: ISS-236
void RecordBatch::list_push_extra_trusted(std::size_t c, std::string_view segment, std::int32_t set_id, std::int32_t field,
                                          std::int32_t repetition, std::int32_t component, std::int32_t subcomponent,
                                          std::string_view raw) {
  push_extra(cols_.at(c), c, segment, set_id, field, repetition, component, subcomponent, raw, false);
}
void RecordBatch::end_list(std::size_t c) {
  Column& col = cols_.at(c);
  if (col.desc.type != HL7C_T_LIST && col.desc.type != HL7C_T_EXTRAS) bad("not a list column", c);
  assert(exact_buffers(col));   // frugal: ISS-273
  push_validity(col, true);
  col.offsets.push_back(col.children[0].length);
  ++col.length;
}

void RecordBatch::end_row() {
  for (std::size_t i = 0; i < cols_.size(); ++i)
    if (cols_[i].length != rows_ + 1) bad("column missing a value or given more than one in this row", i);
  ++rows_;
}

// frugal: ISS-153
void RecordBatch::append_null_repeat(std::size_t c, std::size_t n) { put_null_n(cols_.at(c), c, n); }
void RecordBatch::append_int_repeat(std::size_t c, std::int64_t v, std::size_t n) { put_int_n(cols_.at(c), c, v, n); }
void RecordBatch::append_bytes_repeat(std::size_t c, std::string_view v, std::size_t n) { put_bytes_n(cols_.at(c), c, v, n, true); }
void RecordBatch::append_bytes_repeat_trusted(std::size_t c, std::string_view v, std::size_t n) {
  put_bytes_n(cols_.at(c), c, v, n, false);
}

namespace {
bool valid_at(const Column& c, std::size_t i) { return !c.desc.nullable || ((c.validity[i / 8] >> (i % 8)) & 1); }

// frugal: ISS-230  one more copy of element e (a list item): the child of a list is a fixed-width or string column
// frugal: ISS-236  copy_elem for the range [lo, lo + k) in bulk; all source indices are read after each growth
void copy_elems(Column& ch, std::size_t lo, std::size_t k) {
  if (ch.desc.nullable)
    for (std::size_t i = 0; i < k; ++i) {
      push_validity(ch, valid_at(ch, lo + i));
      ++ch.length;
    }
  else
    ch.length += static_cast<std::int64_t>(k);
  const std::size_t at = ch.data.size();
  if (is_varlen(ch.desc.type)) {
    const auto b0 = static_cast<std::size_t>(ch.offsets[lo]), nb = static_cast<std::size_t>(ch.offsets[lo + k]) - b0;
    ch.data.resize(at + nb);
    if (nb) std::memcpy(ch.data.data() + at, ch.data.data() + b0, nb);
    const std::size_t o = ch.offsets.size();
    ch.offsets.resize(o + k);
    for (std::size_t i = 0; i < k; ++i)
      ch.offsets[o + i] = static_cast<std::int64_t>(at) + (ch.offsets[lo + i + 1] - static_cast<std::int64_t>(b0));
    return;
  }
  const std::size_t w = fixed_width(ch.desc.type);
  ch.data.resize(at + k * w);
  std::memcpy(ch.data.data() + at, ch.data.data() + lo * w, k * w);
}
}  // namespace

// frugal: ISS-230
void RecordBatch::append_last_repeat(std::size_t c, std::size_t n) {
  Column& col = cols_.at(c);
  if (col.desc.type == HL7C_T_EXTRAS) bad("repeat of an extras column", c);
  assert(exact_buffers(col));   // frugal: ISS-273
  if (col.length == 0) bad("repeat of a column with no value", c);
  if (n == 0) return;
  const auto last = static_cast<std::size_t>(col.length - 1);
  if (!valid_at(col, last)) return put_null_n(col, c, n);
  switch (col.desc.type) {
    case HL7C_T_LIST: {
      Column& ch = col.children[0];
      const auto lo = static_cast<std::size_t>(col.offsets[last]), hi = static_cast<std::size_t>(col.offsets[last + 1]);
      for (std::size_t r = 0; r < n; ++r) {
        if (hi > lo) copy_elems(ch, lo, hi - lo);
        push_validity(col, true);
        col.offsets.push_back(ch.length);
        ++col.length;
      }
      return;
    }
    case HL7C_T_STRING: case HL7C_T_BYTES: {
      // frugal: ISS-236  copy in place from offsets[last] (below at, no overlap); re-read the pointer after the resize
      const auto w = col.offsets[last + 1] - col.offsets[last];
      const auto ws = static_cast<std::size_t>(w);
      const auto src = static_cast<std::size_t>(col.offsets[last]);
      const std::size_t at = col.data.size();
      push_validity_n(col, true, n);
      if (ws) {
        col.data.resize(at + ws * n);
        std::uint8_t* d = col.data.data();
        std::memcpy(d + at, d + src, ws);
        for (std::size_t done = ws, total = ws * n; done < total;) {
          const std::size_t k = std::min(done, total - done);
          std::memcpy(d + at + done, d + at, k);
          done += k;
        }
      }
      const std::size_t o = col.offsets.size();
      col.offsets.resize(o + n);
      fill_arith(col.offsets.data() + o, n, static_cast<std::int64_t>(at) + w, w);
      col.length += static_cast<std::int64_t>(n);
      return;
    }
    default: {
      const std::size_t w = fixed_width(col.desc.type);
      std::uint8_t tmp[8];
      std::memcpy(tmp, col.data.data() + last * w, w);
      push_validity_n(col, true, n);
      repeat(col.data, tmp, w, n);
      col.length += static_cast<std::int64_t>(n);
    }
  }
}

// frugal: ISS-234
void RecordBatch::append_copy_last(std::size_t dst, std::size_t src, std::size_t n) {
  Column& s = cols_.at(src);
  Column& d = cols_.at(dst);
  const hl7c_type t = s.desc.type;
  if (t != d.desc.type || is_varlen(t) || t == HL7C_T_LIST || t == HL7C_T_EXTRAS) bad("copy between columns of another or variable-width type", dst);
  if (s.length == 0) bad("copy from a column with no value", src);
  assert(exact_buffers(d));   // frugal: ISS-273
  if (n == 0) return;
  const auto last = static_cast<std::size_t>(s.length - 1);
  if (!valid_at(s, last)) return put_null_n(d, dst, n);
  const std::size_t w = fixed_width(t);
  std::uint8_t tmp[8];
  std::memcpy(tmp, s.data.data() + last * w, w);
  push_validity_n(d, true, n);
  repeat(d.data, tmp, w, n);
  d.length += static_cast<std::int64_t>(n);
}

void RecordBatch::check_rows(std::size_t n, std::span<const std::uint8_t> skip) const {
  const std::int64_t want = rows_ + static_cast<std::int64_t>(n);
  for (std::size_t i = 0; i < cols_.size(); ++i)
    if ((i >= skip.size() || !skip[i]) && cols_[i].length != want) bad("column missing a value or given more than one in these rows", i);
}

// frugal: ISS-161
void RunCol::grow(std::size_t need) {
  cap = std::max(pos + need, start + 2 * (cap - start));
  col->data.resize(cap);
  data = col->data.data();
}

// frugal: ISS-161  validity to ceil((length + n) / 8) bytes (new bits 0, push_validity's invariant), fixed-width data to
// (length + n) zeroed slots, string offsets to length + n + 1 and data to its size + bytes
RunCol RecordBatch::run_open(std::size_t c, std::size_t n, std::size_t bytes) {
  Column& col = cols_.at(c);
  const hl7c_type t = col.desc.type;
  if (t == HL7C_T_LIST || t == HL7C_T_EXTRAS) bad("run write into a list column", c);
  RunCol r;
  r.col = &col;
  r.index = c;
  r.base = static_cast<std::size_t>(col.length);
  r.rows = n;
  r.nullable = col.desc.nullable;
  r.utf8 = t == HL7C_T_STRING;
  if (col.desc.nullable) {
    col.validity.resize((r.base + n + 7) / 8, 0);
    r.valid = col.validity.data();
  }
  if (is_varlen(t)) {
    col.offsets.resize(r.base + 1 + n);
    r.off = col.offsets.data() + r.base + 1;
    r.pos = r.start = col.data.size();
    r.cap = r.pos + bytes;
    col.data.resize(r.cap);
  } else {
    col.data.resize((r.base + n) * fixed_width(t), 0);
  }
  r.data = col.data.data();
  if (!is_varlen(t)) r.data += r.base * fixed_width(t);
  return r;
}

// frugal: ISS-161
void RecordBatch::run_close(RunCol& r) {
  Column& col = *r.col;
  if (is_varlen(col.desc.type)) {
    for (; r.next < r.rows; ++r.next) r.off[r.next] = static_cast<std::int64_t>(r.pos);
    col.data.resize(r.pos);
  }
  if (r.count > r.rows || (!col.desc.nullable && r.count != r.rows)) bad("column missing a value or given more than one in a run", r.index);
  col.length += static_cast<std::int64_t>(r.rows);
}

void RecordBatch::end_rows(std::size_t n) {
  check_rows(n);
  rows_ += static_cast<std::int64_t>(n);
}

namespace {
// frugal: ISS-565  data cut back to its first n bytes, the cut bytes zeroed first: resize keeps them in the buffer's capacity,
// where a reused region could expose them (ISS-397 S6; the pool's scrub zeroes only [0, size()))
void cut_data(BufVec<std::uint8_t>& d, std::size_t n) noexcept {
  if (d.size() <= n) return;
  std::memset(d.data() + n, 0, d.size() - n);
  d.resize(n);
}

// frugal: ISS-270  c cut back to its first n values: length, validity (bits past n cleared), fixed data, offsets, varlen data,
// and the children of a list/extras column down to the item count n values end at
void truncate_column(Column& c, std::int64_t n) {
  const auto un = static_cast<std::size_t>(n);
  if (c.length > n) c.length = n;
  if (c.desc.nullable && c.validity.size() > (un + 7) / 8) c.validity.resize((un + 7) / 8);
  if (c.desc.nullable && un % 8 && !c.validity.empty())
    c.validity.back() = static_cast<std::uint8_t>(c.validity.back() & ((1u << (un % 8)) - 1));
  if (c.desc.type == HL7C_T_LIST || c.desc.type == HL7C_T_EXTRAS) {
    if (c.offsets.size() > un + 1) c.offsets.resize(un + 1);
    for (auto& ch : c.children) truncate_column(ch, c.offsets.back());
  } else if (is_varlen(c.desc.type)) {
    if (c.offsets.size() > un + 1) c.offsets.resize(un + 1);
    cut_data(c.data, static_cast<std::size_t>(c.offsets.back()));
  } else {
    cut_data(c.data, un * fixed_width(c.desc.type));
  }
}
}  // namespace

// frugal: ISS-270
void RecordBatch::discard_open_rows() noexcept {
  for (auto& c : cols_) truncate_column(c, rows_);
}

}  // namespace hl7core
