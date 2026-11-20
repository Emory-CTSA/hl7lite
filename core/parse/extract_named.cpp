// The named-outputs form of the site extractor (ISS-358, ISS-370): ParsePlanExtractor::open_site(profile, names), site_outputs and
// store_named_outputs. Its own translation unit, not extract_site.cpp or session.cpp: the Session's hot path is unchanged code.
#include <algorithm>
#include <array>
#include <cstddef>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "hl7core/parse/extract.hpp"
#include "hl7core/parse/session.hpp"

namespace hl7core {

// frugal: ISS-358  the named-outputs form of the site facade, over the Session form (open_site with options + store_outputs of every
// slot): the requested outputs, each one's slot (a bed index of site_bed_names(), or nbeds + its SessionOutputs::fixed() index), the
// batch of every slot per call (null: not written: the site never writes an output its options turned off), and a kept scratch batch
// for a message_unrouted / message_error no output names (its row is still made, so the counters, e.g. bad_utf8, are the Session's),
// replaced once it holds kScratchRows rows: no allocation per message.
struct ParsePlanExtractor::SiteNamed {
  std::vector<SiteOutput> req;
  std::vector<std::size_t> slot;
  std::vector<RecordBatch*> slots;
  std::array<std::unique_ptr<RecordBatch>, 2> scratch;   // [0] message_unrouted, [1] message_error
  static constexpr std::int64_t kScratchRows = 256;
};
void ParsePlanExtractor::SiteNamedDelete::operator()(SiteNamed* s) const noexcept { delete s; }

void ParsePlanExtractor::open_site(std::shared_ptr<const Site> profile, std::span<const std::string> outputs) {
  const auto& fixed = SessionOutputs::fixed();
  auto fixed_index = [&](const std::string& n) {
    std::size_t k = 0;
    for (; k < fixed.size(); ++k)
      if (n == fixed[k].name) break;
    return k;
  };
  enum : std::size_t { kAdt = 0, kP2b = 1, kUnrouted = 2 };   // SessionOutputs::fixed() order
  SessionOptions o;
  if (!outputs.empty()) {
    bool adt = false, p2b = false;
    for (std::size_t i = 0; i < outputs.size(); ++i) {
      const std::string& n = outputs[i];
      const KindSpec* k = profile->kind(n);
      const bool bed = k && k->family == KindSpec::Family::bed;
      const std::size_t f = fixed_index(n);
      bool again = false;
      for (std::size_t j = 0; j < i; ++j) again = again || outputs[j] == n;
      if ((!bed && f == fixed.size()) || again) throw SiteOutputError(i);
      if (bed) o.kinds.push_back(n);
      adt = adt || f == kAdt;
      p2b = p2b || f == kP2b;
    }
    o.no_bed = o.kinds.empty();
    o.adt = adt;
    o.patient_to_bed = p2b;
  }
  open_site(std::move(profile), std::move(o));
  auto s = std::make_unique<SiteNamed>();
  const std::vector<std::string>& beds = site_bed_names();
  const std::size_t nb = beds.size();
  std::vector<std::string> all;
  if (outputs.empty()) {   // every output in take() order
    all = beds;
    for (const SessionFixedOutput& f : fixed) all.emplace_back(f.name);
    outputs = all;
  }
  const SessionOutputs layout;   // the records of the fixed outputs
  for (const std::string& n : outputs) {
    std::size_t slot = 0;
    for (; slot < nb; ++slot)
      if (beds[slot] == n) break;
    if (slot == nb) slot += fixed_index(n);
    s->slot.push_back(slot);
    s->req.push_back({n, slot < nb ? record_id_for_name(site_bed_specs()[slot]->record) : (layout.*fixed[slot - nb].batch).kind()});
  }
  s->slots.assign(nb + fixed.size(), nullptr);
  for (std::size_t k = 0; k < s->scratch.size(); ++k) {
    bool named = false;
    for (const std::size_t sl : s->slot) named = named || sl == nb + kUnrouted + k;
    if (!named) s->scratch[k] = std::make_unique<RecordBatch>((layout.*fixed[kUnrouted + k].batch).kind());
  }
  named_.reset(s.release());
}

const std::vector<ParsePlanExtractor::SiteOutput>& ParsePlanExtractor::site_outputs() const { return named_->req; }

const Session::Outcome& ParsePlanExtractor::store_named_outputs(std::string_view msg, std::int64_t source_offset, std::span<RecordBatch* const> outputs) {
  SiteNamed& s = *named_;
  if (outputs.size() != s.req.size()) throw std::invalid_argument("site: wrong output batch count");
  for (std::size_t i = 0; i < outputs.size(); ++i)
    if (!outputs[i] || outputs[i]->kind() != s.req[i].record) throw std::invalid_argument("site: a batch of another record");
  std::fill(s.slots.begin(), s.slots.end(), nullptr);
  for (std::size_t i = 0; i < outputs.size(); ++i) s.slots[s.slot[i]] = outputs[i];
  for (std::size_t k = 0; k < s.scratch.size(); ++k) {
    std::unique_ptr<RecordBatch>& sc = s.scratch[k];
    if (!sc) continue;
    if (sc->rows() >= SiteNamed::kScratchRows) sc = std::make_unique<RecordBatch>(sc->kind());
    s.slots[site_bed_names().size() + 2 + k] = sc.get();
  }
  return store_outputs(msg, source_offset, s.slots);
}

}  // namespace hl7core
