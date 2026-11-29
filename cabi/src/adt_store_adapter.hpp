// The ADT store adapter of the C ABI (REQ-084, DES-059; ABI 10): hl7core::AdtStore over the caller's hl7c_adt_store table, and the
// session / site-extractor halves of the hl7c_*_attach_adt_store, _adt_load and _adt_position entries (cabi/src/c_api.cpp keeps the
// thin entries; owner review 2026-11-28). Internal to the C ABI libraries (hidden visibility), not installed.
// frugal: REQ-084
// frugal: DES-059
#pragma once

#include <cstdint>
#include <exception>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "hl7core/cabi/hl7core_c.h"
#include "hl7core/parse/adt_snapshot.hpp"

namespace hl7core {
class Session;
class ParsePlanExtractor;
}  // namespace hl7core

namespace hl7c_detail {

// frugal: REQ-084  a store callback's nonzero code, or HL7C_E_ARG for a store that broke the callback protocol; thrown out of the
// adapter through core (which rethrows it, session.hpp) to the C entry: HL7C_E_STORE, position = code (guard in c_api.cpp)
struct StoreFailure : std::exception {
  explicit StoreFailure(std::int32_t c) : code(c) {}
  const char* what() const noexcept override { return "hl7c_adt_store: a callback failed"; }
  std::int32_t code;
};

// frugal: REQ-084
// frugal: DES-059  hl7core::AdtStore over the caller's hl7c_adt_store table (copied at attach): records cross as hl7c_* structs
// whose texts point into the snapshot (valid during the call); a nonzero callback code becomes StoreFailure, which core passes to
// the caller with the message state session.hpp documents (find_group: rolled back; put_merge / save after the commit: committed)
class CAdtStore final : public hl7core::AdtStore {
 public:
  explicit CAdtStore(const hl7c_adt_store& v) : v_(v) {}
  void save(std::string_view feed, const hl7core::AdtSnapshot& s, std::int64_t closed_before_ns) override;
  bool load(std::string_view feed, hl7core::AdtSnapshot& s) override;
  bool find_group(hl7core::AdtSnapshot::Kind kind, std::string_view text, hl7core::AdtSnapshot::Group& g) override;
  void put_merge(std::string_view feed, std::uint64_t seq, hl7core::AdtSnapshot::Kind kind, std::string_view surviving,
                 const std::vector<std::string>& aliases) override;
  void put_closed(std::string_view feed, const hl7core::AdtClosedStay& c) override;   // frugal: REQ-084
  bool find_closed(std::string_view feed, bool placeholder, std::string_view key, hl7core::AdtClosedStay& c) override;
  void rollback_closed(std::string_view feed, std::uint64_t after_seq) override;
  void rollback_groups(std::string_view feed, std::uint64_t after_seq) override;   // frugal: ISS-552

 private:
  hl7c_adt_group group_of(std::uint8_t kind, std::string_view surviving, const std::vector<std::string>& aliases);
  hl7c_adt_store v_;
  std::vector<hl7c_text> texts_;   // group_of's alias texts (valid until the next call)
};

// frugal: REQ-084  the entries' work on a Session or a site extractor (the same calls):
//   adt_attach: argument checks (HL7C_E_ARG 1 store, 2 feed, 4 role), a new adapter replaces `slot` once core points at it; NULL
//   store detaches. adt_load: no store attached -> HL7C_E_ARG 0; a checkpoint core rejects on import -> HL7C_E_STORE, -1.
//   adt_position: adt_export's position into *out (HL7C_E_ARG 1 for NULL out); the control ID kept in `keep`.
hl7c_status adt_attach(hl7core::Session& x, std::unique_ptr<CAdtStore>& slot, const hl7c_adt_store* store, const char* feed,
                       int64_t feed_len, int32_t role, uint64_t checkpoint_every);
hl7c_status adt_attach(hl7core::ParsePlanExtractor& x, std::unique_ptr<CAdtStore>& slot, const hl7c_adt_store* store, const char* feed,
                       int64_t feed_len, int32_t role, uint64_t checkpoint_every);
hl7c_status adt_load(hl7core::Session& x, bool attached, int32_t* loaded);
hl7c_status adt_load(hl7core::ParsePlanExtractor& x, bool attached, int32_t* loaded);
hl7c_status adt_position(const hl7core::Session& x, std::string& keep, hl7c_adt_position* out);
hl7c_status adt_position(const hl7core::ParsePlanExtractor& x, std::string& keep, hl7c_adt_position* out);

}  // namespace hl7c_detail
