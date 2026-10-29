#include "hl7core/hl7core_c.h"

#include <algorithm>
#include <cstring>
#include <deque>
#include <iterator>
#include <map>
#include <utility>
#include <memory>
#include <new>
#include <stdexcept>
#include <string>
#include <vector>

#include "hl7core/batch.hpp"
#include "hl7core/bed_rows.hpp"
#include "hl7core/corpus.hpp"
#include "hl7core/extract.hpp"
#include "hl7core/fixtures.hpp"
#include "hl7core/legacy_rows.hpp"
#include "hl7core/message.hpp"
#include "hl7core/profile.hpp"
#include "hl7core/text.hpp"

#if defined(__SSE2__)
#include <emmintrin.h>
#endif

// frugal: DES-013
struct hl7c_batch {
  hl7core::RecordBatch b;
  std::deque<std::string> names;   // column names of a custom batch (ColumnDesc holds pointers)
};

// frugal: REQ-067
struct hl7c_extractor {
  std::shared_ptr<const hl7core::Profile> prof;
  std::unique_ptr<hl7core::TimeParser> tp;
  hl7core::EngineContext ctx;
  std::unique_ptr<hl7core::PlanExtractor> ex;
  hl7core::PlanExtractor::StoreBinding sb;
  bool have_extras = false;
  hl7core::Message msg;
  hl7core::BatchReport rep;
  std::int64_t records = 0, rows = 0, typed = 0, extras = 0;
};

// frugal: REQ-068
struct hl7c_rows {
  hl7core::LegacyRowBuilder rb;
};

// Immutable once loaded; sessions hold their own reference. frugal: ISS-132, REQ-033
struct hl7c_profile {
  std::shared_ptr<const hl7core::Profile> p;
};

// One builder per session (one thread at a time). frugal: ISS-132, REQ-068
struct hl7c_session {
  explicit hl7c_session(std::shared_ptr<const hl7core::Profile> p, hl7core::BedOptions o) : rb(std::move(p), std::move(o)) {}
  hl7core::BedRowBuilder rb;
  hl7core::BedRowBuilder::Outcome last;  // backs hl7c_outcome's pointers until the next add
  mutable std::map<std::string, std::uint64_t> p2b;  // HL7C_COUNTERS_PATIENT_TO_BED view (fixed keys: names stay valid)
};

namespace {

using hl7core::Column;

hl7c_status ok() { return {HL7C_OK, -1}; }
hl7c_status err(int32_t code, std::int64_t pos) { return {code, pos}; }

hl7c_status create(int32_t kind, hl7c_batch** out, bool fixture, std::uint64_t seed) {
  if (!out) return err(HL7C_E_ARG, 1);
  *out = nullptr;
  if (kind < 0 || kind >= HL7C_KIND_COUNT) return err(HL7C_E_RANGE, kind);
  try {
    *out = new hl7c_batch{fixture ? hl7core::fixture_batch(kind, seed) : hl7core::RecordBatch(kind), {}};
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  return ok();
}

// Resolve (col, child) to a column; child == -1 is the column itself.
hl7c_status resolve(const hl7c_batch* b, int32_t col, int32_t child, const Column*& c) {
  if (!b) return err(HL7C_E_ARG, 0);
  if (col < 0 || static_cast<std::size_t>(col) >= b->b.column_count()) return err(HL7C_E_RANGE, col);
  c = &b->b.column(static_cast<std::size_t>(col));
  if (child != -1) {
    if (child < 0 || static_cast<std::size_t>(child) >= c->children.size()) return err(HL7C_E_RANGE, child);
    c = &c->children[static_cast<std::size_t>(child)];
  }
  return ok();
}

// frugal: REQ-067
hl7c_status make_extractor(const char* json, std::int64_t len, hl7c_extractor** out) {
  if (!out) return err(HL7C_E_ARG, 2);
  *out = nullptr;
  static const char kUtc[] = R"({"profile_format":1,"name":"c","tz":{"zone":"UTC"}})";
  try {
    const std::string_view js = json ? (len < 0 ? std::string_view(json) : std::string_view(json, static_cast<std::size_t>(len)))
                                     : std::string_view(kUtc);
    const hl7core::LoadResult lr = hl7core::load_profile(js);
    if (!lr.ok()) return err(HL7C_E_PROFILE, -1);
    auto e = std::make_unique<hl7c_extractor>();
    e->prof = lr.profile;
    e->tp = std::make_unique<hl7core::TimeParser>(*e->prof);
    e->ctx = hl7core::EngineContext(*e->tp);
    e->ex = std::make_unique<hl7core::PlanExtractor>(e->ctx);
    *out = e.release();
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  return ok();
}

bool pack_tag(const char* s, std::uint32_t& tag) {
  if (!s) return false;
  const std::size_t n = std::strlen(s);
  if (n < 1 || n > 4) return false;
  tag = 0;
  for (std::size_t i = 0; i < n; ++i) tag |= static_cast<std::uint32_t>(static_cast<unsigned char>(s[i])) << (8 * i);
  return true;
}

// Every column covered by exactly one binding or the extras column.
hl7c_status check_bindings(const hl7c_extractor* e, const hl7c_batch* b) {
  const std::size_t n = b->b.column_count();
  if (!e->have_extras) return err(HL7C_E_BINDING, -1);
  std::vector<unsigned char> seen(n, 0);
  auto mark = [&](std::size_t c) { if (c >= n || seen[c]) return false; seen[c] = 1; return true; };
  if (!mark(e->sb.extras_col) || b->b.column(e->sb.extras_col).desc.type != HL7C_T_EXTRAS)
    return err(HL7C_E_BINDING, static_cast<std::int64_t>(e->sb.extras_col));
  for (const auto& it : e->sb.items)
    for (std::size_t c = it.col; c < it.col + it.ncols; ++c)
      if (!mark(c)) return err(HL7C_E_BINDING, static_cast<std::int64_t>(c));
  for (std::size_t c = 0; c < n; ++c)
    if (!seen[c]) return err(HL7C_E_BINDING, static_cast<std::int64_t>(c));
  return ok();
}

hl7c_status store(hl7c_extractor* e, hl7c_batch* b, const char* msg, std::int64_t len, const char* row_segment) {
  if (!e) return err(HL7C_E_ARG, 0);
  if (!b) return err(HL7C_E_ARG, 1);
  if (!msg || len < 0) return err(HL7C_E_ARG, 2);
  std::uint32_t row_tag = 0;
  if (row_segment && !pack_tag(row_segment, row_tag)) return err(HL7C_E_ARG, 4);
  if (auto s = check_bindings(e, b); s.code) return s;
  try {
    const hl7core::Status ps = hl7core::parse(std::string_view(msg, static_cast<std::size_t>(len)), e->msg);
    if (!ps.ok()) return err(HL7C_E_PARSE, ps.pos);
    e->ex->begin(e->msg);
    const std::int64_t row0 = b->b.rows();
    hl7core::PlanExtractor::StoreResult r;
    if (row_segment) {
      r = e->ex->store_rows(e->msg, b->b, e->sb, row_tag, e->rep, static_cast<std::size_t>(row0));
    } else {
      r = e->ex->store_message(e->msg, b->b, e->sb, e->rep, static_cast<std::size_t>(row0));
      b->b.end_row();
    }
    e->records += 1;
    e->rows += b->b.rows() - row0;
    e->typed += static_cast<std::int64_t>(r.typed);
    e->extras += static_cast<std::int64_t>(r.extras);
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  return ok();
}

// Message spans (offset, length) of a whole-file buffer (hl7c_split_buffer). false: unknown mode.
// frugal: ISS-132
bool split_spans(std::string_view buf, int32_t mode, std::vector<std::pair<std::int64_t, std::int64_t>>& out) {
  // leading whitespace and trailing blank lines trimmed (spaces before the last terminator stay); blank pieces dropped
  auto push = [&](std::size_t b, std::size_t e) {
    while (b < e && (buf[b] == '\r' || buf[b] == '\n' || buf[b] == ' ' || buf[b] == '\t')) ++b;
    for (std::size_t k = e; k > b; --k) {
      const char c = buf[k - 1];
      if (c == '\r' || c == '\n') e = k - 1;
      else if (c != ' ' && c != '\t') break;
    }
    std::size_t k = b;
    while (k < e && (buf[k] == ' ' || buf[k] == '\t')) ++k;
    if (k < e) out.emplace_back(static_cast<std::int64_t>(b), static_cast<std::int64_t>(e - b));
  };
  if (mode == HL7C_SPLIT_AUTO) mode = buf.find('\x0b') != std::string_view::npos ? HL7C_SPLIT_MLLP : HL7C_SPLIT_MSH;
  switch (mode) {
    case HL7C_SPLIT_BLANK: {
      hl7core::RecordSplitter sp(buf);
      std::string_view r;
      while (sp.next(r)) out.emplace_back(r.data() - buf.data(), static_cast<std::int64_t>(r.size()));
      return true;
    }
    case HL7C_SPLIT_MLLP: {
      std::size_t p = 0;
      while ((p = buf.find('\x0b', p)) != std::string_view::npos) {
        const std::size_t b = p + 1;
        std::size_t e = buf.find('\x1c', b);
        if (e == std::string_view::npos) e = buf.size();
        push(b, e);
        p = e;
      }
      return true;
    }
    case HL7C_SPLIT_MSH: {
      std::size_t start = 0;
      for (std::size_t i = 0; i + 3 <= buf.size(); ++i) {
        if ((i == 0 || buf[i - 1] == '\r' || buf[i - 1] == '\n') && buf.compare(i, 3, "MSH") == 0) {
          push(start, i);
          start = i;
        }
      }
      push(start, buf.size());
      return true;
    }
    default: return false;
  }
}

const std::map<std::string, std::uint64_t>* counters(const hl7c_session* s, int32_t group) {
  if (!s) return nullptr;
  const hl7core::BedReport& r = s->rb.report();
  switch (group) {
    case HL7C_COUNTERS_ROWS: return &r.rows;
    case HL7C_COUNTERS_ERRORS: return &r.errors;
    case HL7C_COUNTERS_TIME: return &r.time;
    case HL7C_COUNTERS_PATIENT_TO_BED: {  // frugal: ISS-145: a name view of BedReport::P2b, rebuilt per call
      auto& m = s->p2b;
      m["obs"] = r.patient_to_bed.obs;
      m["null_pid"] = r.patient_to_bed.null_pid;
      m["null_time"] = r.patient_to_bed.null_time;
      m["dropped_no_pid"] = r.patient_to_bed.dropped_no_pid;
      m["pid_conflict"] = r.patient_to_bed.pid_conflict;
      return &m;
    }
    default: return nullptr;
  }
}

// frugal: ISS-157
// Number of '~' and '^' bytes of v (the lexical value count of bench/SPEC.md): 16-byte blocks where SSE2 exists, scalar tail.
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

// frugal: ISS-157
// The tokenize / extract walk of the bench C++ runner (bench/runners/hl7core: process, router off, f32 numbers) over one reused
// Message; counts aggregated into c.
struct Scanner {
  static constexpr std::uint32_t kObx = hl7core::segment_tag("OBX"), kPid = hl7core::segment_tag("PID"),
                                 kPv1 = hl7core::segment_tag("PV1"), kObr = hl7core::segment_tag("OBR");
  hl7core::Message m;
  std::vector<float> nums;
  hl7c_scan_counts c{};

  void add(std::string_view rec, bool extract) {
    ++c.messages;
    if (!hl7core::parse(rec, m).ok()) {
      ++c.errors;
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
          hl7core::NumberCount nc;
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

// frugal: REQ-027
int32_t hl7c_abi_version(void) { return HL7C_ABI_VERSION; }

const char* hl7c_schema_json(int64_t* len) {
  if (len) *len = static_cast<int64_t>(sizeof hl7core::schema::schema_json - 1);
  return hl7core::schema::schema_json;
}

int32_t hl7c_kind_count(void) { return HL7C_KIND_COUNT; }

const char* hl7c_kind_name(int32_t kind) {
  return kind < 0 || kind >= HL7C_KIND_COUNT ? nullptr : hl7core::schema::kinds[kind].name;
}

hl7c_status hl7c_batch_create(int32_t kind, hl7c_batch** out) { return create(kind, out, false, 0); }
hl7c_status hl7c_fixture_batch(int32_t kind, uint64_t seed, hl7c_batch** out) { return create(kind, out, true, seed); }
void hl7c_batch_free(hl7c_batch* b) { delete b; }

int64_t hl7c_batch_rows(const hl7c_batch* b) { return b ? b->b.rows() : 0; }
int32_t hl7c_batch_column_count(const hl7c_batch* b) { return b ? static_cast<int32_t>(b->b.column_count()) : 0; }

hl7c_status hl7c_column_info(const hl7c_batch* b, int32_t col, int32_t child, hl7c_column_desc* out) {
  if (!out) return err(HL7C_E_ARG, 3);
  const Column* c;
  if (auto s = resolve(b, col, child, c); s.code) return s;
  out->name = c->desc.name;
  out->type = c->desc.type;
  out->elem_type = c->desc.elem;
  out->nullable = c->desc.nullable;
  out->is_list = c->desc.type == HL7C_T_LIST || c->desc.type == HL7C_T_EXTRAS;
  out->child_count = static_cast<int32_t>(c->children.size());
  out->elem_width = static_cast<int32_t>(hl7core::fixed_width(c->desc.type));
  return ok();
}

hl7c_status hl7c_column_validity(const hl7c_batch* b, int32_t col, hl7c_span* out) {
  if (!out) return err(HL7C_E_ARG, 2);
  const Column* c;
  if (auto s = resolve(b, col, -1, c); s.code) return s;
  const bool has = c->desc.nullable;
  *out = {has ? c->validity.data() : nullptr, has ? static_cast<int64_t>(c->validity.size()) : 0, 1};
  return ok();
}

hl7c_status hl7c_column_data(const hl7c_batch* b, int32_t col, int32_t child, hl7c_span* out) {
  if (!out) return err(HL7C_E_ARG, 3);
  const Column* c;
  if (auto s = resolve(b, col, child, c); s.code) return s;
  const hl7c_type t = c->desc.type;
  if (t == HL7C_T_LIST || t == HL7C_T_EXTRAS) *out = {nullptr, 0, 0};
  else if (hl7core::is_varlen(t)) *out = {c->data.data(), static_cast<int64_t>(c->data.size()), 1};
  else *out = {c->data.data(), c->length, static_cast<int32_t>(hl7core::fixed_width(t))};
  return ok();
}

hl7c_status hl7c_column_offsets(const hl7c_batch* b, int32_t col, int32_t child, hl7c_span* out) {
  if (!out) return err(HL7C_E_ARG, 3);
  const Column* c;
  if (auto s = resolve(b, col, child, c); s.code) return s;
  *out = {c->offsets.data(), static_cast<int64_t>(c->offsets.size()), 8};
  return ok();
}

// frugal: REQ-067
hl7c_status hl7c_batch_create_columns(const hl7c_column_spec* cols, int32_t n, hl7c_batch** out) {
  if (!out) return err(HL7C_E_ARG, 2);
  *out = nullptr;
  if (!cols || n <= 0) return err(HL7C_E_ARG, 0);
  try {
    auto b = std::make_unique<hl7c_batch>(hl7c_batch{hl7core::RecordBatch(0), {}});
    std::vector<hl7core::schema::ColumnDesc> d;
    for (int32_t i = 0; i < n; ++i) {
      if (!cols[i].name) return err(HL7C_E_ARG, i);
      if (cols[i].type < 0 || cols[i].type > HL7C_T_UINT16) return err(HL7C_E_RANGE, i);
      b->names.emplace_back(cols[i].name);
      d.push_back({b->names.back().c_str(), static_cast<hl7c_type>(cols[i].type),
                   static_cast<hl7c_type>(cols[i].type == HL7C_T_LIST ? cols[i].elem_type : cols[i].type), cols[i].nullable != 0});
    }
    b->b = hl7core::RecordBatch(std::span<const hl7core::schema::ColumnDesc>(d));
    *out = b.release();
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  return ok();
}

// frugal: REQ-067
hl7c_status hl7c_extractor_create(const char* profile_json, int64_t len, hl7c_extractor** out) {
  return make_extractor(profile_json, len, out);
}
void hl7c_extractor_free(hl7c_extractor* e) { delete e; }

hl7c_status hl7c_extractor_bind(hl7c_extractor* e, const char* segment, int32_t field, int32_t col, int32_t ncols) {
  if (!e) return err(HL7C_E_ARG, 0);
  std::uint32_t tag;
  if (!pack_tag(segment, tag)) return err(HL7C_E_ARG, 1);
  if (field < 1) return err(HL7C_E_RANGE, field);
  if (col < 0 || ncols < 1) return err(HL7C_E_RANGE, col);
  try {
    e->sb.items.push_back({tag, static_cast<unsigned>(field), static_cast<std::size_t>(col), static_cast<std::size_t>(ncols)});
  } catch (...) {
    return err(HL7C_E_NOMEM, -1);
  }
  return ok();
}

// frugal: REQ-067
hl7c_status hl7c_extractor_bind_kind(hl7c_extractor* e, int32_t kind, int32_t col, int32_t ncols) {
  if (!e) return err(HL7C_E_ARG, 0);
  if (kind < HL7C_ITEM_DICT_OBX3 || kind > HL7C_ITEM_PARTITION_KEY) return err(HL7C_E_RANGE, kind);
  if (col < 0) return err(HL7C_E_RANGE, col);
  if (ncols != (kind == HL7C_ITEM_PARTITION_KEY ? 4 : 1)) return err(HL7C_E_RANGE, ncols);
  try {
    e->sb.items.push_back({0, 0, static_cast<std::size_t>(col), static_cast<std::size_t>(ncols), static_cast<std::uint8_t>(kind)});
  } catch (...) {
    return err(HL7C_E_NOMEM, -1);
  }
  return ok();
}

// frugal: REQ-067
hl7c_status hl7c_extractor_set_dictionaries(hl7c_extractor* e, int32_t flags) {
  if (!e) return err(HL7C_E_ARG, 0);
  if (flags < 0 || flags > 15) return err(HL7C_E_RANGE, flags);
  e->ex->set_dictionaries({(flags & 1) != 0, (flags & 2) != 0, (flags & 4) != 0, (flags & 8) != 0});
  return ok();
}

void hl7c_extractor_clear_dictionaries(hl7c_extractor* e) {
  if (e) e->ex->clear_dictionaries();
}

hl7c_status hl7c_extractor_dictionary_text(hl7c_extractor* e, int32_t kind, uint32_t index, const char** text, int64_t* len) {
  if (!e) return err(HL7C_E_ARG, 0);
  if (kind < HL7C_ITEM_DICT_OBX3 || kind > HL7C_ITEM_DICT_MSH4) return err(HL7C_E_RANGE, kind);
  if (!text || !len) return err(HL7C_E_ARG, 3);
  const std::string_view t = e->ex->dictionary(static_cast<hl7core::PlanExtractor::StoreBinding::Kind>(kind)).text(index);
  *text = t.data();
  *len = static_cast<int64_t>(t.size());
  return ok();
}

hl7c_status hl7c_extractor_set_extras(hl7c_extractor* e, int32_t col) {
  if (!e) return err(HL7C_E_ARG, 0);
  if (col < 0) return err(HL7C_E_RANGE, col);
  e->sb.extras_col = static_cast<std::size_t>(col);
  e->have_extras = true;
  return ok();
}

hl7c_status hl7c_extractor_store_message(hl7c_extractor* e, hl7c_batch* b, const char* msg, int64_t len) {
  return store(e, b, msg, len, nullptr);
}
hl7c_status hl7c_extractor_store_rows(hl7c_extractor* e, hl7c_batch* b, const char* msg, int64_t len, const char* row_segment) {
  if (!row_segment) return err(HL7C_E_ARG, 4);
  return store(e, b, msg, len, row_segment);
}

hl7c_status hl7c_extractor_report(const hl7c_extractor* e, hl7c_report* out) {
  if (!e) return err(HL7C_E_ARG, 0);
  if (!out) return err(HL7C_E_ARG, 1);
  const auto& r = e->rep;
  *out = {e->records, e->rows, e->typed, e->extras, static_cast<int64_t>(r.rounded), static_cast<int64_t>(r.too_wide),
          static_cast<int64_t>(r.bad), static_cast<int64_t>(r.undecoded), static_cast<int64_t>(r.escaped_names), r.error ? 1 : 0,
          r.first_too_wide_index == hl7core::BatchReport::kNoIndex ? -1 : static_cast<int64_t>(r.first_too_wide_index),
          r.error ? static_cast<int64_t>(r.first_too_wide_pos) : -1};
  return ok();
}

void hl7c_extractor_reset_report(hl7c_extractor* e) {
  if (!e) return;
  e->rep = hl7core::BatchReport{};
  e->records = e->rows = e->typed = e->extras = 0;
}

// frugal: REQ-068
hl7c_status hl7c_rows_create(const char* profile_json, int64_t len, hl7c_rows** out) {
  if (!out) return err(HL7C_E_ARG, 2);
  *out = nullptr;
  if (!profile_json) return err(HL7C_E_ARG, 0);
  try {
    const std::string_view js = len < 0 ? std::string_view(profile_json) : std::string_view(profile_json, static_cast<std::size_t>(len));
    const hl7core::LoadResult lr = hl7core::load_profile(js);
    if (!lr.ok()) return err(HL7C_E_PROFILE, -1);
    *out = new hl7c_rows{hl7core::LegacyRowBuilder(lr.profile)};
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  return ok();
}
void hl7c_rows_free(hl7c_rows* r) { delete r; }

hl7c_status hl7c_rows_option(hl7c_rows* r, int32_t option, const char* key, const char* value) {
  if (!r) return err(HL7C_E_ARG, 0);
  if (!key) return err(HL7C_E_ARG, 2);
  try {
    hl7core::LegacyOptions& o = r->rb.options();
    switch (option) {
      case HL7C_ROWS_OPT_SIGNAL_TYPE: o.signal_types.emplace_back(key); break;
      case HL7C_ROWS_OPT_CHANNEL_TYPE:
        if (!value) return err(HL7C_E_ARG, 3);
        o.channel_type[key] = value;
        break;
      case HL7C_ROWS_OPT_ORU_DEFAULT_TYPE: o.oru_default_type = key; break;
      case HL7C_ROWS_OPT_WAVEFORM_DEFAULT_TYPE: o.waveform_default_type = key; break;
      case HL7C_ROWS_OPT_SAMPLE_PERIOD_MARKER: o.sample_period_marker = key; break;
      case HL7C_ROWS_OPT_WAVEFORM_VALUE_TYPE: o.waveform_value_type = key; break;
      default: return err(HL7C_E_RANGE, option);
    }
  } catch (...) {
    return err(HL7C_E_NOMEM, -1);
  }
  return ok();
}

const char* hl7c_rows_kind_name(int32_t kind) { return hl7core::legacy_kind_name(kind); }

const char* hl7c_rows_error_name(int32_t error) {
  if (error < 0 || error > static_cast<int32_t>(hl7core::LegacyErr::profile_field)) return nullptr;
  return hl7core::legacy_err_name(static_cast<hl7core::LegacyErr>(error));
}

hl7c_status hl7c_rows_batch_create(int32_t kind, hl7c_batch** out) {
  if (!out) return err(HL7C_E_ARG, 1);
  *out = nullptr;
  if (kind < 0 || kind >= HL7C_ROWS_BATCH_COUNT) return err(HL7C_E_RANGE, kind);
  try {
    *out = new hl7c_batch{hl7core::RecordBatch(hl7core::legacy_columns(kind)), {}};
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  return ok();
}

// frugal: REQ-068
hl7c_status hl7c_extract_message(hl7c_rows* r, hl7c_batch* const* batches, const char* msg, int64_t len, int32_t* kind,
                                 int32_t* error, int64_t* rows) {
  if (!r) return err(HL7C_E_ARG, 0);
  if (!batches) return err(HL7C_E_ARG, 1);
  if (!msg || len < 0) return err(HL7C_E_ARG, 2);
  if (!kind || !error || !rows) return err(HL7C_E_ARG, 4);
  static_assert(HL7C_ROWS_PAT == hl7core::kLegacyPat && HL7C_ROWS_KIND_COUNT == hl7core::kLegacyKinds);
  hl7core::RecordBatch* bs[HL7C_ROWS_BATCH_COUNT];
  for (int32_t k = 0; k < HL7C_ROWS_BATCH_COUNT; ++k) {
    bs[k] = nullptr;
    if (!batches[k]) {
      if (k == HL7C_ROWS_PAT) continue;
      return err(HL7C_E_ARG, 1);
    }
    const auto cols = hl7core::legacy_columns(k);
    const hl7core::RecordBatch& b = batches[k]->b;
    if (b.column_count() != cols.size() || b.column(0).desc.name != cols[0].name) return err(HL7C_E_BINDING, k);
    bs[k] = &batches[k]->b;
  }
  try {
    const auto o = r->rb.add(std::string_view(msg, static_cast<std::size_t>(len)), bs);
    *kind = o.kind;
    *error = static_cast<int32_t>(o.err);
    *rows = static_cast<int64_t>(o.rows);
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  return ok();
}

// ---- ABI 5: bed-centric sessions ----

// frugal: ISS-132
hl7c_status hl7c_profile_load(const char* json, int64_t len, hl7c_profile** out, hl7c_profile_error* error) {
  if (error) {
    error->code = 0;
    error->name = hl7core::profile_err_name(hl7core::ProfileErr::ok);
    error->offset = 0;
    error->path[0] = '\0';
  }
  if (!out) return err(HL7C_E_ARG, 2);
  *out = nullptr;
  if (!json) return err(HL7C_E_ARG, 0);
  try {
    const std::string_view js = len < 0 ? std::string_view(json) : std::string_view(json, static_cast<std::size_t>(len));
    const hl7core::LoadResult lr = hl7core::load_profile(js);
    hl7core::ProfileError pe = lr.ok() ? hl7core::BedRowBuilder::check(*lr.profile) : lr.error;
    if (!pe.ok()) {
      if (error) {
        error->code = static_cast<int32_t>(pe.code);
        error->name = hl7core::profile_err_name(pe.code);
        error->offset = static_cast<int64_t>(pe.offset);
        const std::size_t n = std::min(pe.path.size(), sizeof(error->path) - 1);
        std::memcpy(error->path, pe.path.data(), n);
        error->path[n] = '\0';
      }
      return err(HL7C_E_PROFILE, -1);
    }
    *out = new hl7c_profile{lr.profile};
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  return ok();
}
void hl7c_profile_free(hl7c_profile* p) { delete p; }
const char* hl7c_profile_name(const hl7c_profile* p) { return p ? p->p->name.c_str() : ""; }
const char* hl7c_profile_zone(const hl7c_profile* p) { return p && !p->p->tz.fixed ? p->p->tz.zone.c_str() : ""; }
int32_t hl7c_profile_kind_count(const hl7c_profile* p) { return p ? static_cast<int32_t>(p->p->kinds.size()) : 0; }

hl7c_status hl7c_profile_kind(const hl7c_profile* p, int32_t i, hl7c_kind_info* out) {
  if (!p) return err(HL7C_E_ARG, 0);
  if (!out) return err(HL7C_E_ARG, 2);
  if (i < 0 || static_cast<std::size_t>(i) >= p->p->kinds.size()) return err(HL7C_E_RANGE, i);
  const hl7core::KindSpec& k = p->p->kinds[static_cast<std::size_t>(i)];
  out->name = k.name.c_str();
  out->output = k.output.c_str();
  out->family = k.family == hl7core::KindSpec::Family::bed   ? HL7C_FAMILY_BED
                : k.family == hl7core::KindSpec::Family::adt ? HL7C_FAMILY_ADT
                                                             : HL7C_FAMILY_PATIENT;
  out->schema_kind = k.family == hl7core::KindSpec::Family::patient ? -1 : hl7core::bed_schema_kind(k.output);
  return ok();
}

// frugal: ISS-132
hl7c_status hl7c_session_create(const hl7c_profile* p, const char* const* kinds, int32_t nkinds, int32_t flags,
                                hl7c_session** out) {
  if (!out) return err(HL7C_E_ARG, 4);
  *out = nullptr;
  if (!p) return err(HL7C_E_ARG, 0);
  if (nkinds < 0 || (nkinds > 0 && !kinds)) return err(HL7C_E_ARG, 1);
  try {
    hl7core::BedOptions o;
    for (int32_t i = 0; i < nkinds; ++i) {
      if (!kinds[i]) return err(HL7C_E_ARG, 1);
      const hl7core::KindSpec* k = p->p->kind(kinds[i]);
      if (!k || k->family != hl7core::KindSpec::Family::bed) return err(HL7C_E_RANGE, i);
      o.kinds.emplace_back(kinds[i]);
    }
    o.patient_to_bed = (flags & HL7C_SESSION_NO_PATIENT_TO_BED) == 0;
    o.adt = (flags & HL7C_SESSION_NO_ADT) == 0;
    *out = new hl7c_session(p->p, std::move(o));
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  return ok();
}
void hl7c_session_free(hl7c_session* s) { delete s; }
int32_t hl7c_session_bed_count(const hl7c_session* s) {
  return s ? static_cast<int32_t>(s->rb.outputs().bed_kinds.size()) : 0;
}
const char* hl7c_session_bed_kind(const hl7c_session* s, int32_t i) {
  if (!s || i < 0 || i >= hl7c_session_bed_count(s)) return nullptr;
  return s->rb.outputs().bed_kinds[static_cast<std::size_t>(i)].c_str();
}

int32_t hl7c_bed_error_count(void) { return hl7core::kBedErrCount; }
const char* hl7c_bed_error_name(int32_t error) {
  if (error < 0 || error >= hl7core::kBedErrCount) return nullptr;
  return hl7core::bed_err_name(static_cast<hl7core::BedErr>(error));
}

// frugal: ISS-132
hl7c_status hl7c_session_add(hl7c_session* s, const char* msg, int64_t len, int64_t source_offset, hl7c_outcome* out) {
  if (!s) return err(HL7C_E_ARG, 0);
  if (!msg || len < 0) return err(HL7C_E_ARG, 1);
  try {
    s->last = s->rb.add(std::string_view(msg, static_cast<std::size_t>(len)), source_offset);
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  if (out) {
    out->kind = s->last.kind.data();
    out->kind_len = static_cast<int64_t>(s->last.kind.size());
    out->control_id = s->last.control_id.data();
    out->control_id_len = static_cast<int64_t>(s->last.control_id.size());
    out->error = static_cast<int32_t>(s->last.err);
    out->rows = static_cast<int64_t>(s->last.rows);
  }
  return ok();
}

// frugal: ISS-132
hl7c_status hl7c_split_buffer(const char* buf, int64_t len, int32_t split, int64_t* offsets, int64_t* lengths, int64_t cap,
                              int64_t* n) {
  if (!buf && len != 0) return err(HL7C_E_ARG, 0);
  if (len < 0) return err(HL7C_E_ARG, 1);
  if (cap < 0 || (cap > 0 && (!offsets || !lengths))) return err(HL7C_E_ARG, 3);
  if (!n) return err(HL7C_E_ARG, 6);
  try {
    std::vector<std::pair<std::int64_t, std::int64_t>> sp;
    if (!split_spans(std::string_view(buf ? buf : "", static_cast<std::size_t>(len)), split, sp)) return err(HL7C_E_RANGE, split);
    for (std::size_t i = 0; i < sp.size() && static_cast<std::int64_t>(i) < cap; ++i) {
      offsets[i] = sp[i].first;
      lengths[i] = sp[i].second;
    }
    *n = static_cast<int64_t>(sp.size());
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  }
  return ok();
}

// frugal: ISS-132
hl7c_status hl7c_session_add_buffer(hl7c_session* s, const char* buf, int64_t len, int32_t split, int64_t* messages) {
  if (!s) return err(HL7C_E_ARG, 0);
  if ((!buf && len != 0) || len < 0) return err(HL7C_E_ARG, 1);
  try {
    std::vector<std::pair<std::int64_t, std::int64_t>> sp;
    const std::string_view all(buf ? buf : "", static_cast<std::size_t>(len));
    if (!split_spans(all, split, sp)) return err(HL7C_E_RANGE, split);
    for (const auto& [o, l] : sp) s->last = s->rb.add(all.substr(static_cast<std::size_t>(o), static_cast<std::size_t>(l)), o);
    if (messages) *messages = static_cast<int64_t>(sp.size());
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  return ok();
}

void hl7c_session_reset_stream(hl7c_session* s) {
  if (s) s->rb.reset_stream();
}

// frugal: ISS-132
hl7c_status hl7c_session_take(hl7c_session* s, hl7c_batch** out, int32_t n) {
  if (!s) return err(HL7C_E_ARG, 0);
  if (!out) return err(HL7C_E_ARG, 1);
  const int32_t nb = hl7c_session_bed_count(s);
  if (n != nb + 2 && n != nb + 2 + HL7C_SESSION_TAKE_MESSAGES) return err(HL7C_E_RANGE, n);  // frugal: ISS-146
  std::vector<std::unique_ptr<hl7c_batch>> hold;
  try {
    hold.reserve(static_cast<std::size_t>(n));
    hl7core::BedOutputs o = s->rb.take();
    for (int32_t i = 0; i < nb; ++i)
      hold.push_back(std::unique_ptr<hl7c_batch>(new hl7c_batch{std::move(o.bed[static_cast<std::size_t>(i)]), {}}));
    hold.push_back(std::unique_ptr<hl7c_batch>(new hl7c_batch{std::move(o.adt_events), {}}));
    hold.push_back(std::unique_ptr<hl7c_batch>(new hl7c_batch{std::move(o.patient_to_bed), {}}));
    if (n > nb + 2) {
      hold.push_back(std::unique_ptr<hl7c_batch>(new hl7c_batch{std::move(o.message_unrouted), {}}));
      hold.push_back(std::unique_ptr<hl7c_batch>(new hl7c_batch{std::move(o.message_error), {}}));
    }
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  for (int32_t i = 0; i < n; ++i) out[i] = hold[static_cast<std::size_t>(i)].release();
  return ok();
}

hl7c_status hl7c_session_get_report(const hl7c_session* s, hl7c_session_report* out) {
  if (!s) return err(HL7C_E_ARG, 0);
  if (!out) return err(HL7C_E_ARG, 1);
  const hl7core::BedReport& r = s->rb.report();
  out->messages = static_cast<int64_t>(r.messages);
  out->rounded = static_cast<int64_t>(r.numbers.rounded);
  out->too_wide = static_cast<int64_t>(r.numbers.too_wide);
  out->bad = static_cast<int64_t>(r.numbers.bad);
  out->empty = static_cast<int64_t>(r.numbers.empty);
  out->p2b_obs = static_cast<int64_t>(r.patient_to_bed.obs);
  out->p2b_null_pid = static_cast<int64_t>(r.patient_to_bed.null_pid);
  out->p2b_null_time = static_cast<int64_t>(r.patient_to_bed.null_time);
  return ok();
}

int32_t hl7c_session_counter_count(const hl7c_session* s, int32_t group) {
  const auto* m = counters(s, group);
  return m ? static_cast<int32_t>(m->size()) : 0;
}

hl7c_status hl7c_session_counter(const hl7c_session* s, int32_t group, int32_t i, const char** name, int64_t* value) {
  if (!s) return err(HL7C_E_ARG, 0);
  if (!name || !value) return err(HL7C_E_ARG, 3);
  const auto* m = counters(s, group);
  if (!m) return err(HL7C_E_RANGE, group);
  if (i < 0 || static_cast<std::size_t>(i) >= m->size()) return err(HL7C_E_RANGE, i);
  auto it = m->begin();
  std::advance(it, i);
  *name = it->first.c_str();
  *value = static_cast<int64_t>(it->second);
  return ok();
}

void hl7c_session_reset_report(hl7c_session* s) {
  if (s) s->rb.reset_report();
}

// frugal: ISS-157
hl7c_status hl7c_scan_messages(const char* const* msgs, const int64_t* lens, int64_t n, int32_t mode, hl7c_scan_counts* out) {
  if (n < 0 || (n > 0 && (!msgs || !lens))) return err(HL7C_E_ARG, n < 0 ? 2 : 0);
  if (mode != HL7C_SCAN_TOKENIZE && mode != HL7C_SCAN_EXTRACT) return err(HL7C_E_RANGE, mode);
  if (!out) return err(HL7C_E_ARG, 4);
  for (int64_t i = 0; i < n; ++i)
    if (!msgs[i] || lens[i] < 0) return err(HL7C_E_ARG, i);
  try {
    Scanner sc;
    for (int64_t i = 0; i < n; ++i) sc.add(std::string_view(msgs[i], static_cast<std::size_t>(lens[i])), mode == HL7C_SCAN_EXTRACT);
    *out = sc.c;
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  return ok();
}

// frugal: ISS-157
hl7c_status hl7c_scan_buffer(const char* buf, int64_t len, int32_t split, int32_t mode, hl7c_scan_counts* out) {
  if ((!buf && len != 0) || len < 0) return err(HL7C_E_ARG, 1);
  if (mode != HL7C_SCAN_TOKENIZE && mode != HL7C_SCAN_EXTRACT) return err(HL7C_E_RANGE, mode);
  if (!out) return err(HL7C_E_ARG, 4);
  try {
    std::vector<std::pair<std::int64_t, std::int64_t>> sp;
    const std::string_view all(buf ? buf : "", static_cast<std::size_t>(len));
    if (!split_spans(all, split, sp)) return err(HL7C_E_RANGE, split);
    Scanner sc;
    for (const auto& [o, l] : sp) sc.add(all.substr(static_cast<std::size_t>(o), static_cast<std::size_t>(l)), mode == HL7C_SCAN_EXTRACT);
    *out = sc.c;
  } catch (const std::bad_alloc&) {
    return err(HL7C_E_NOMEM, -1);
  } catch (...) {
    return err(HL7C_E_INTERNAL, -1);
  }
  return ok();
}

}  // extern "C"
