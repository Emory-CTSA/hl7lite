// The fold stream's state as plain data (ISS-551, REQ-084): what a TimeResolver (time.hpp, DES-049) needs so that a stream restored
// after a process restart resolves the DST fold window as the uninterrupted stream does. TimeResolver::export_state fills it,
// import_state rebuilds the resolver from it; the ADT checkpoint carries it (AdtSnapshot::time). Strings, integers, optionals and
// vectors only.
//   senders: one record per sender (raw MSH-3 + MSH-4): rule 3's last anchor P, its sticky fold window, the learned delay and gap
//   (decaying maxima; -1: not learned) and rule 5's content flag. Everything else in a TimeResolver is per message (rebuilt by the
//   next begin_message) or a cache of the zone (TimeParser).
//   last: the message begun last, when it was not rolled back (begin_message is idempotent: a resend of it right after the restore
//   is the no-op it is uninterrupted): its sender, MSH-7 and MSH-10 texts, its outcome (TimeResolver::Anchor), its anchor and the
//   sender's rule 5 content flag before it (a rescan decides from that).
// frugal: ISS-551
// frugal: REQ-084
#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace hl7core {

struct TimeStreamState {
  struct Sender {
    std::string msh3, msh4;          // the sender as sent (raw)
    bool anchored = false;           // MSH-7 history: last_ns, delay and gap are meaningful
    bool sticky = false;             // sticky in the fold window sticky_s (rule 3: the clock walked back)
    bool content_second = false;     // rule 5: the last scanned message ended on the second occurrence
    std::int64_t last_ns = 0;        // P, UTC ns
    std::int64_t sticky_s = 0;       // the fold window (transition, UTC s)
    std::int64_t delay_ns = -1, delay_at_ns = 0;   // learned delay at the MSH-7 time delay_at_ns (-1: none)
    std::int64_t gap_ns = -1, gap_at_ns = 0;       // learned in-order gap (-1: none)
    std::int64_t content_ns = 0, content_s = 0;    // rule 5: P_c and its fold window (0: none)
  };
  std::vector<Sender> senders;   // sorted by (msh3, msh4) on export; import takes any order, a sender once

  struct Last {
    std::string msh3, msh4, msh7, msh10;   // MSH-7 component 1 and MSH-10 as begun
    std::uint8_t outcome = 0;              // TimeResolver::Anchor (0..9)
    bool have = false, near = false, fold = false;   // the anchor: MSH-7 parsed; near a fold window; an offset-less fold time
    std::int32_t fold_seconds = 0;
    std::int64_t a_ns = 0, first_ns = 0;   // A; MSH-7's first occurrence (fold)
    bool pre_have = false, pre_second = false;   // rule 5: the sender's content flag before the message (pre_have: taken)
    std::int64_t pre_ns = 0, pre_s = 0;
  };
  std::optional<Last> last;
};

}  // namespace hl7core
