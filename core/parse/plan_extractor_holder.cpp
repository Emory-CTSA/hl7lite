// frugal: ISS-554  see hl7core/parse/plan_extractor_holder.hpp
#include "hl7core/parse/plan_extractor_holder.hpp"

#include <utility>

namespace hl7core {

// frugal: ISS-554
std::unique_ptr<PlanExtractorHolder> PlanExtractorHolder::plan(std::optional<std::string_view> site_json) {
  static constexpr std::string_view kUtc = R"({"profile_format":1,"name":"c","tz":{"zone":"UTC"}})";
  const LoadResult lr = load_site(site_json ? *site_json : kUtc);
  if (!lr.ok()) return nullptr;
  std::unique_ptr<PlanExtractorHolder> h(new PlanExtractorHolder());
  h->site_ = lr.site;
  h->tp_ = std::make_unique<TimeParser>(h->site_->tz);
  h->ctx_ = EngineContext(*h->tp_);
  h->ex_ = std::make_unique<ParsePlanExtractor>(h->ctx_);
  h->ex_->set_value_rules(h->site_);   // value_rules route plans (REQ-055); no rules: unchanged
  return h;
}

// frugal: ISS-554
std::unique_ptr<PlanExtractorHolder> PlanExtractorHolder::site(std::shared_ptr<const Site> site, std::span<const std::string> outputs) {
  std::unique_ptr<PlanExtractorHolder> h(new PlanExtractorHolder());
  h->ex_ = std::make_unique<ParsePlanExtractor>(h->ctx_);
  h->ex_->open_site(std::move(site), outputs);
  return h;
}

}  // namespace hl7core
