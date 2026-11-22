// The ADT state of a site layer (REQ-079, REQ-080; plan .frugal/plans/adt-mrg.md section 3): the current patient-to-bed map, its
// bed index and the alias maps of merged identifiers, kept across messages (one per Session: one ordered stream). Owned by
// ParsePlanExtractor::SiteLayer (extract_site.cpp); Session only forwards reset_adt_state. Internal header.
// frugal: ISS-476
#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "hl7core/parse/site_types.hpp"

namespace hl7core::detail {

struct SvHash {   // heterogeneous lookup: a string_view probe allocates nothing
  using is_transparent = void;
  std::size_t operator()(std::string_view s) const noexcept { return std::hash<std::string_view>{}(s); }
};
template <class V>
using StrMap = std::unordered_map<std::string, V, SvHash, std::equal_to<>>;

// frugal: REQ-079
// frugal: ISS-476
class AdtState {
 public:
  using Counts = SessionReport::P2b;
  struct Bed {
    std::string key, raw, hospital, unit, id;   // key: the compared value (recipe triple, else the raw PV1-3 text)
  };
  struct Entry {
    Bed bed;
    std::string account, visit;   // surviving values (aliases applied)
    std::optional<std::int64_t> time;
    std::uint8_t source = 0;
  };
  enum class Change : std::uint8_t { start = 0, move = 1, end = 2, merge = 3 };
  // One patient_to_bed row to store. own_bed: its bed columns come from `bed` (the state), not the message; no_pid: no PID / PV1
  // text of the message (a displaced occupant). account / visit: surviving values.
  struct Row {
    Change change = Change::start;
    std::string patient, prior_patient, prior_bed_raw, account, visit;
    bool has_prior_patient = false, has_prior_bed = false, own_bed = false, no_pid = false;
    Bed bed;
  };
  struct BedView {
    std::string_view key, raw, hospital, unit, id;   // key empty: no bed (unknown is not a change)
  };
  struct Obs {
    std::string_view patient;          // as sent: aliases are applied here
    BedView bed;
    std::string_view account, visit;   // as sent (PID-18 recipe, PV1-19.1)
    std::optional<std::int64_t> time;
    std::uint8_t source = 0;
  };

  // A patient seen in a bed: a start or move row when the bed differs from the current one (a different occupant of that bed gets an
  // end row first: displaced); none when it is the same (unchanged), unknown (unchanged) or older than the entry from the same source
  // (stale). The rows are valid until the next call. displace false: no displacement, the bed index names the latest patient (A17:
  // the two patients trade beds, reindexed after both; a bed message's OBX-code id next to its PID id: two ids of one patient, so
  // they do not end each other's stay message after message)
  std::span<const Row> observe(const Obs& o, Counts& c, bool displace = true);
  // A03 / A11: the patient's entry ends (an end row); no entry: unchanged.
  std::span<const Row> end(const Obs& o, Counts& c);
  void reindex(std::string_view patient);

  // frugal: ISS-477  merges (REQ-080): prior -> survivor. merge_patient moves the prior's entry (a merge row; when the survivor has
  // an entry of its own it keeps its bed: merge_conflict); merge_account / merge_visit rename the number in the entries;
  // move_account moves the prior patient's entry when its account is `account` (a merge row, no patient alias).
  std::span<const Row> merge_patient(std::string_view prior, std::string_view survivor, Counts& c);
  void merge_account(std::string_view prior, std::string_view survivor);
  void merge_visit(std::string_view prior, std::string_view survivor);
  std::span<const Row> move_account(std::string_view prior_patient, std::string_view account, std::string_view survivor,
                                    std::string_view new_account, Counts& c);

  // the surviving identifier of an id (the id itself when it was never merged)
  std::string_view patient(std::string_view id) const { return root(palias_, id); }
  std::string_view account(std::string_view id) const { return root(aalias_, id); }
  std::string_view visit(std::string_view id) const { return root(valias_, id); }

  // frugal: ISS-465  the undo log of the message in hand: mark() at its start, roll_back() when it throws
  void mark() { n_undo_ = 0; }
  void roll_back() noexcept;
  void clear();   // reset_adt_state
  std::size_t patients() const { return cur_.size(); }
  std::size_t aliases() const { return palias_.size() + aalias_.size() + valias_.size(); }

 private:
  enum class Map : std::uint8_t { cur, beds, palias, aalias, valias };
  struct Undo {
    Map map;
    std::string key;
    bool had = false;
    Entry entry;   // Map::cur
    std::string value;   // the others
  };
  StrMap<Entry> cur_;
  StrMap<std::string> beds_, palias_, aalias_, valias_;
  std::vector<Undo> undo_;   // [0, n_undo_): the message's log; the rest kept for their string capacity
  std::size_t n_undo_ = 0;
  std::vector<StrMap<Entry>::node_type> free_cur_;         // erased nodes, reused by the next insert
  std::vector<StrMap<std::string>::node_type> free_str_;   // (any string map: same node type)
  std::vector<Row> rows_;
  std::size_t nrows_ = 0;
  std::string pid_, occ_, prior_raw_;   // scratch: the surviving patient id of the call, a displaced occupant, the bed left

  static std::string_view root(const StrMap<std::string>& m, std::string_view id);
  StrMap<std::string>& smap(Map m);
  Row& next();
  std::span<const Row> rows() const { return {rows_.data(), nrows_}; }
  Undo& push_undo(Map m, std::string_view k);
  void save_cur(std::string_view k);
  void save(Map m, std::string_view k);
  Entry& upsert_cur(std::string_view k);   // logged; the entry of k, a recycled or new node when absent
  void set_cur(std::string_view k, const Entry& e);
  void erase_cur(std::string_view k);
  void set(Map m, std::string_view k, std::string_view v);
  void erase(Map m, std::string_view k);
  void unindex(std::string_view bed, std::string_view patient);
  void displace(std::string_view bed, std::string_view patient, Counts& c);
  void alias(Map m, std::string_view prior, std::string_view survivor);
};

}  // namespace hl7core::detail
