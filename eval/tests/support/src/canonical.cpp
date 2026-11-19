// frugal: ISS-207
#include "hl7core/canonical.hpp"

#include <cstring>

namespace hl7core {
namespace {

constexpr char kHex[] = "0123456789abcdef";

void hex_u64(std::string& o, std::uint64_t v) {
  for (int s = 60; s >= 0; s -= 4) o += kHex[(v >> s) & 0xF];
}
void u_escape(std::string& o, unsigned u) {
  o += "\\u";
  for (int s = 12; s >= 0; s -= 4) o += kHex[(u >> s) & 0xF];
}

void write_string(std::string& o, const std::uint8_t* p, const std::uint8_t* end) {
  o += '"';
  std::uint32_t cp;
  while (p < end) {
    const int n = utf8_decode(p, end, cp);  // validated at append; n == 0 cannot occur
    if (!n) { u_escape(o, 0xFFFD); ++p; continue; }
    p += n;
    if (cp == '"' || cp == '\\') { o += '\\'; o += static_cast<char>(cp); }
    else if (cp >= 0x20 && cp <= 0x7e) o += static_cast<char>(cp);
    else if (cp < 0x10000) u_escape(o, cp);
    else { cp -= 0x10000; u_escape(o, 0xD800 + (cp >> 10)); u_escape(o, 0xDC00 + (cp & 0x3FF)); }
  }
  o += '"';
}

void write_hex_bytes(std::string& o, const std::uint8_t* p, const std::uint8_t* end) {
  o += '"';
  for (; p < end; ++p) { o += kHex[*p >> 4]; o += kHex[*p & 0xF]; }
  o += '"';
}

template <class T>
T load(const Column& c, std::int64_t i) {
  T v;
  std::memcpy(&v, c.data.data() + static_cast<std::size_t>(i) * sizeof(T), sizeof(T));
  return v;
}

// Write item i of a non-null value of a scalar column (top-level scalar or a list/extras child).
void write_scalar(std::string& o, const Column& c, std::int64_t i) {
  switch (c.desc.type) {
    case HL7C_T_BOOL: o += load<std::uint8_t>(c, i) ? "true" : "false"; break;
    case HL7C_T_INT8: o += std::to_string(load<std::int8_t>(c, i)); break;
    case HL7C_T_INT16: o += std::to_string(load<std::int16_t>(c, i)); break;
    case HL7C_T_UINT8: o += std::to_string(load<std::uint8_t>(c, i)); break;
    case HL7C_T_UINT16: o += std::to_string(load<std::uint16_t>(c, i)); break;
    case HL7C_T_INT32: o += std::to_string(load<std::int32_t>(c, i)); break;
    case HL7C_T_UINT32: o += std::to_string(load<std::uint32_t>(c, i)); break;
    case HL7C_T_INT64: case HL7C_T_TIMESTAMP_NS: o += std::to_string(load<std::int64_t>(c, i)); break;
    case HL7C_T_FLOAT32: case HL7C_T_FLOAT64: {
      double d = c.desc.type == HL7C_T_FLOAT32 ? static_cast<double>(load<float>(c, i)) : load<double>(c, i);
      std::uint64_t bits;
      if (d != d) bits = 0x7ff8000000000000ULL;
      else std::memcpy(&bits, &d, sizeof bits);
      o += '"';
      hex_u64(o, bits);
      o += '"';
      break;
    }
    default: {  // string / bytes
      const auto* base = c.data.data();
      const auto* b = base + c.offsets[static_cast<std::size_t>(i)];
      const auto* e = base + c.offsets[static_cast<std::size_t>(i) + 1];
      if (c.desc.type == HL7C_T_STRING) write_string(o, b, e);
      else write_hex_bytes(o, b, e);
    }
  }
}

}  // namespace

// frugal: DES-012
// frugal: REQ-035
void write_canonical(const RecordBatch& b, std::string& o) {
  for (std::int64_t r = 0; r < b.rows(); ++r) {
    o += '{';
    for (std::size_t ci = 0; ci < b.column_count(); ++ci) {
      const Column& c = b.column(ci);
      if (ci) o += ',';
      o += '"';
      o += c.desc.name;
      o += "\":";
      if (c.desc.nullable && !((c.validity[static_cast<std::size_t>(r) / 8] >> (r % 8)) & 1)) {
        o += "null";
      } else if (c.desc.type == HL7C_T_LIST) {
        o += '[';
        for (auto i = c.offsets[static_cast<std::size_t>(r)]; i < c.offsets[static_cast<std::size_t>(r) + 1]; ++i) {
          if (i != c.offsets[static_cast<std::size_t>(r)]) o += ',';
          write_scalar(o, c.children[0], i);
        }
        o += ']';
      } else if (c.desc.type == HL7C_T_EXTRAS) {
        o += '[';
        for (auto i = c.offsets[static_cast<std::size_t>(r)]; i < c.offsets[static_cast<std::size_t>(r) + 1]; ++i) {
          if (i != c.offsets[static_cast<std::size_t>(r)]) o += ',';
          o += '{';
          for (std::size_t k = 0; k < c.children.size(); ++k) {
            if (k) o += ',';
            o += '"';
            o += c.children[k].desc.name;
            o += "\":";
            write_scalar(o, c.children[k], i);
          }
          o += '}';
        }
        o += ']';
      } else {
        write_scalar(o, c, r);
      }
    }
    o += "}\n";
  }
}

std::uint64_t fnv1a64(std::string_view text) {
  std::uint64_t h = 0xcbf29ce484222325ULL;
  for (unsigned char ch : text) {
    h ^= ch;
    h *= 0x100000001b3ULL;
  }
  return h;
}

std::string digest_hex(std::uint64_t d) {
  std::string s;
  hex_u64(s, d);
  return s;
}

}  // namespace hl7core
