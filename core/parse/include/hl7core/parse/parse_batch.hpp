// parse_batch: the public batch driver (ISS-204, docs/HL7CORE_PY.md 4b). Layer: extract. frugal: ISS-402
#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <type_traits>

#include "hl7core/parse/batch_report.hpp"
#include "hl7core/parse/parsers/message.hpp"

namespace hl7core {

// Parses every record; on_ok(index, const Message&) per good one, on_error(const Quarantine&) per bad one. A bad
// record never stops the batch. `base` is only used to compute Quarantine::offset. on_ok may take a third
// BatchReport& parameter to report decoded-value counters (REQ-066); the report is returned. Public API (ISS-204, docs/HL7CORE_PY.md 4b): `m` is
// reused and valid only inside on_ok; callbacks run in record order on the calling thread; `base` may be empty (every offset is then kNoOffset).
// frugal: REQ-015
// frugal: REQ-066
template <class OnOk, class OnError>
BatchReport parse_batch(std::string_view base, std::span<const std::string_view> records, Message& m, OnOk&& on_ok,
                        OnError&& on_error, ParseOptions opts = {}) {
  BatchReport rep;
  rep.records = records.size();
  const auto b = reinterpret_cast<std::uintptr_t>(base.data());
  for (std::size_t i = 0; i < records.size(); ++i) {
    const Status s = parse(records[i], m, opts);
    if (s.ok()) {
      ++rep.parsed;
      if constexpr (std::is_invocable_v<OnOk&, std::size_t, const Message&, BatchReport&>)
        on_ok(i, static_cast<const Message&>(m), rep);
      else
        on_ok(i, static_cast<const Message&>(m));
      continue;
    }
    ++rep.quarantined;
    const auto r = reinterpret_cast<std::uintptr_t>(records[i].data());
    const bool inside = r >= b && r - b <= base.size();
    on_error(Quarantine{i, inside ? static_cast<std::size_t>(r - b) : kNoOffset, records[i].size(), s});
  }
  return rep;
}

}  // namespace hl7core
