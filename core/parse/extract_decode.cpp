// ParsePlanExtractor: decode_time and decode_number (one field's value through the plan, for the callers that want the value, not a column). Split from extract.cpp (ISS-290).
#include "extract_internal.hpp"

namespace hl7core {

// frugal: ISS-234
// frugal: REQ-055
std::optional<TimeValue> ParsePlanExtractor::decode_time(const Message& m, std::size_t seg, unsigned field, std::string_view text, BatchReport& rep) {
  if (!ctx_.time || text.empty() || hl7_null(text)) return std::nullopt;
  const ParsePlanRef& p = plan(m, seg, field);
  unsigned k = 0;
  while (k < p.n && supported(p.e[k]) != t_dt) ++k;
  if (k == p.n) return std::nullopt;
  // as put() decodes a dt entry: its slices in order until one gives a value
  const Separators& seps = m.separators();
  ValueCount c;
  TimeValue v;
  std::uint8_t dg = 0;
  bool have = false;
  // frugal: ISS-236  one dt entry whose slice is the whole text (put_fast's shape: a stream entry, or component 1 of a text with no
  // repetition or component separator; no escapes): dt_text directly, no slicer
  const ParsePlanEntry& e = p.e[k];
  bool whole = p.n == 1 && !m.has_escape() && (e.comp == 0 || (e.comp == 1 && e.sub == 0));
  if (whole && e.comp == 1)
    for (const char ch : text)
      if (ch == seps.rep || ch == seps.comp) {
        whole = false;
        break;
      }
  if (whole) {
    have = dt_text(text, seps, v, dg, c, rep);
  } else {
    slice_field(text, p, seps, m.has_escape(), [&](std::uint32_t, std::uint8_t entry, std::string_view t) {
      if (entry == k && !have) have = dt_text(t, seps, v, dg, c, rep);
      return true;
    });
  }
  if (!time_apart_) rep.values.add(c);
  // frugal: ISS-269  own stream: only for the message a store call has counted (never before its end check)
  if (counted_ && own_tres_ && tres_ == &*own_tres_ && tres_->mark().epoch == counted_epoch_) tres_->take_counts(rep.time, record_);
  if (!have) return std::nullopt;
  return v;
}

// frugal: ISS-353
std::optional<double> ParsePlanExtractor::decode_number(const Message& m, std::size_t seg, unsigned field, std::string_view text, ValueCount& c) {
  c = ValueCount{};
  const ParsePlanRef& p = plan(m, seg, field);
  for (unsigned k = 0; k < p.n; ++k) {
    const EngineId id = static_cast<EngineId>(p.e[k].engine);
    switch (id) {
      case EngineId::i16: case EngineId::i32: case EngineId::i64: case EngineId::u16: case EngineId::u32:
      case EngineId::f32: case EngineId::f64: case EngineId::dec: break;
      default: continue;
    }
    if (buf_.size() < 2) buf_.resize(2);
    void* out = buf_.data();
    c = engine_ops(id)->decode(set_.erased(id), text, m.separators(), out, 1);
    if (c.parsed != 1) return std::nullopt;
    switch (id) {
      case EngineId::i16: { std::int16_t v; std::memcpy(&v, out, 2); return v; }
      case EngineId::u16: { std::uint16_t v; std::memcpy(&v, out, 2); return v; }
      case EngineId::i32: { std::int32_t v; std::memcpy(&v, out, 4); return v; }
      case EngineId::u32: { std::uint32_t v; std::memcpy(&v, out, 4); return v; }
      case EngineId::i64: { std::int64_t v; std::memcpy(&v, out, 8); return static_cast<double>(v); }
      case EngineId::f32: { float v; std::memcpy(&v, out, 4); return v; }
      case EngineId::f64: { double v; std::memcpy(&v, out, 8); return v; }
      default: { DecValue v; std::memcpy(&v, out, sizeof v); return static_cast<double>(v.mantissa) * std::pow(10.0, -v.scale); }
    }
  }
  return std::nullopt;
}

}  // namespace hl7core
