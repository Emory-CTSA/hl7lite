// A ParsePlanExtractor together with the objects it borrows, built in one call (ISS-554; owner review 2026-11-28): the C ABI's
// parse-plan-extractor handle (cabi/src/c_api.cpp) forwards to it instead of wiring the graph itself, as Session does for its own.
//   plan mode (plan()): the site from JSON (none: a UTC site), the TimeParser of its zone, the EngineContext over it, the extractor
//   with the site's value rules.
//   site mode (site()): an extractor opened on a loaded site for the named outputs (open_site).
// Members are destroyed in reverse order: the extractor before the context, parser and site it points at.
// frugal: ISS-554
#pragma once

#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>

#include "hl7core/parse/extract.hpp"
#include "hl7core/parse/parsers/time.hpp"
#include "hl7core/parse/sites/site.hpp"

namespace hl7core {

class PlanExtractorHolder {
 public:
  // site_json: the site (std::nullopt: {"profile_format":1,"name":"c","tz":{"zone":"UTC"}}); nullptr when the JSON is rejected
  // (load_site). Exceptions: std::bad_alloc.
  static std::unique_ptr<PlanExtractorHolder> plan(std::optional<std::string_view> site_json);
  // open_site(site, outputs); ParsePlanExtractor::SiteOutputError for an unknown or repeated output name
  static std::unique_ptr<PlanExtractorHolder> site(std::shared_ptr<const Site> site, std::span<const std::string> outputs);

  ParsePlanExtractor& extractor() { return *ex_; }
  const ParsePlanExtractor& extractor() const { return *ex_; }
  const std::shared_ptr<const Site>& site_ptr() const { return site_; }   // plan mode: the loaded site; site mode: null

 private:
  PlanExtractorHolder() = default;
  std::shared_ptr<const Site> site_;
  std::unique_ptr<TimeParser> tp_;
  EngineContext ctx_;
  std::unique_ptr<ParsePlanExtractor> ex_;
};

}  // namespace hl7core
