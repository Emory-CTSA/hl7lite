# ADT state: pruning rule for the name tables (design note, 2026-11-23)

Design only; no code. Serves REQ-079, REQ-080; input to ISS-496 (rebuild) and ISS-497 (canonical IDs, LRU); answers finding F3 of the
prototype report (name tables grow without bound). Code cited: the prototype, `.claude/worktrees/agent-a4fb60c65e4e5ca57/core/parse/`
(`hpp` = `adt_state.hpp`, `cpp` = `adt_state.cpp`), and its `build/agent-report.md` (`report`).

Terms: **name** = one ID text in `names_`; **entity** = one key in `keys_` with its names; **single entity** = an entity with exactly
one name, whose key is the hash of that name and whose current ID is that name; **group** = an entity with two or more names (made by
a merge or an ID change); **pinned** = referenced by an open placement; **sweep** = one pruning pass.

## 1. What can be dropped

The whole rule rests on one property (hash keys, `HL7CORE_ADT_SEQ 0`): `intern` gives a new name the key `hash(kind, text)` and makes
it its own current ID (`cpp:49-63`). So a single entity that is not pinned holds nothing that its text does not already say: dropping
it and interning it again later gives the same key, the same current ID and no placement. A name in a group does not have this
property: its key is another name's hash, and only the table knows that (`remap`, `cpp:100-125`).

| Table entry | Drop when | A dropped ID shows up again |
|---|---|---|
| single entity (name + its `keys_` entry): patient, visit, account | not pinned: patient `n_open == 0`; visit has no `place_` entry; account is no placement's `Entry::account` (`hpp:251-258`) | interned again with the same key; rows are the same as if it had never been dropped (below) |
| name in a group (alias names and the surviving name) | never by the sweep. Dropping one makes later rows carry the old ID (breaks REQ-080; `adt-mrg.md:137`) | - (section 3: eviction from memory only with a persisted copy to reload) |
| key -> current ID (`Key::cur`) | only together with all names of its entity; never alone | - |
| emptied key left by a merge (`remap` stores `Key{}` under `from`, `cpp:122-123`) | at once (next sweep): no name maps to it | nothing can reach it |
| raw-location name (`KeyKind::raw`, `cpp:351`) | no placement's `Entry::raw` points to it | interned again; it has no key |
| bed tables `beds_`, `bmemo_` (`cpp:130-180`) | not pruned: `beds_` is bounded by the site's beds (6-7 in every corpus, `report:107-114`); `bmemo_` by beds x input spellings x separators | - (if a gauge shows `bmemo_` growing: clearing it whole is lossless, `beds_` finds the bed again by its compared text) |
| placeholder visit | hash keys: nothing to drop (the id is computed, `cpp:189`; its placement ends like any other). Sequence ids: one `ph_` slot and one key slot per patient ever (`report:101,116`), not reclaimable | - |

Why rows do not change (a dropped single entity X, not pinned):
- New message for X: `observe` interns X (`cpp:301,305`); there is no placement, so a `start` row. Same as with X kept: a kept entity
  without a placement also has `n_open == 0`.
- Late merge naming X as the prior ID, or an A47 from X: `merge_*` interns both names first (`cpp:423-424, 462-463, 484-485`), X comes
  back with its own key, then joins the group. Same result.
- Message for a visit closed long ago: the visit's tie to its patient lived only in the placement (`Entry::patient`), which the end
  already removed (`close`, `cpp:200-205`). An A03 finds no name and counts `unchanged` (`cpp:373-386`); with the name kept it finds
  no placement and counts `unchanged` too. A bed message opens a new placement either way.
- Late message naming a prior ID of a group: the group was never dropped, so it resolves to the surviving ID as today.

Result: after a sweep, memory holds the open placements' entities, the groups, and whatever arrived since.

## 2. Trigger and threshold

Proposed: a **sweep when `names_` has doubled since the last sweep**. `sweep_at_` starts at 1; when `names_.size() >= sweep_at_` at a
message's start, sweep, then `sweep_at_ = 2 * names_.size()` (minimum 1).
- No tuned number: the threshold follows what the sweep could not drop (the site's open placements plus its groups). The factor 2 is
  the same time-for-space trade as a growing vector; it is the only constant (Q5).
- Default: on, no option. Rows are identical, so there is nothing to choose.
- Why not "at discharge": it needs a hook on every path that closes a placement (end, displace, merge conflict, re-patient) and still
  misses names interned without a placement (`move_account`, `cpp:522`; names interned by a message that then rolled back, `cpp:2-3`).
  A patient reported back and forth between two feeds' beds would be dropped and re-interned on every message.
- Why not "age since last seen": it needs a clock or a stamp written on every lookup, and a horizon that is a fact about the site
  (Q2). It is only needed for groups (section 3).
- Offered, not built: a size limit from configuration (`SessionOptions::adt_state_max_aliases`, 0 = no limit, already offered in
  `adt-mrg.md:139`).

## 3. Interactions

- **Undo copy.** The sweep runs only between messages: in `mark()`, after the `commit()` it already does (`cpp:543-548`). No undo
  record is live then, so nothing has to roll back. It must not run inside a message: merge undo records hold `Name*` (`hpp:350-354`),
  and rows are views into name texts until the next call (`hpp:264-265`). The sweep needs an erase that is not logged (`UndoTab` has
  only the logged `del` and the unlogged `raw_insert`, `hpp:77-88`).
- **Persistence (ISS-496).** The sweep never deletes persisted rows. Consequence worth a decision: single entities need not be
  persisted at all (they are re-derived); the persisted ID tables need only the groups, plus the open placements for the rebuild.
- **Groups still grow** (one name per merge, about 100 B). Bounding them is the ISS-497 LRU, not this rule: evict a whole group from
  memory, keep its persisted rows, reload on a miss. Cost to weigh: every miss then asks the persisted table, and on a feed of new
  patients every message is a miss. A clock-free form exists (a "touched since the last sweep" bit per group; evict a group untouched
  across two sweeps). Recommendation: do not build until real merge rates are known (Q2).
- **Shared tables, many feeds.** The state is one per Session (`hpp:1-2`); each feed sweeps its own in-memory copy against its own
  placements. No feed deletes shared persisted rows. Open: how a feed learns of a merge another feed made after it loaded (Q3); with
  pruning, "not in memory" means "single entity" only if that is solved.

## 4. Cost

- Memory: `names_.size() <= 2 x (pinned names + group names) + the names of one message`. Pinned names: at most patient, visit,
  account and raw text per open placement; open placements are about one per bed. Synthetic set today: 49,405 names, 5.0 MB + 4.0 MB
  keys (`report:107`); after the rule: 6 placements' worth, a few KB.
- Time per message: one integer compare in `mark()`. A sweep is one pass over `place_` (to mark pinned accounts and raw names) and
  one over `names_`; doubling makes it constant per interned name on average.
- To measure (prototype, quiet machine): (a) instr/msg with the rule on and off on the three sets (synthetic is the worst case:
  every message interns); (b) the longest single sweep; (c) table sizes after each corpus; (d) rows byte-identical on the 9 corpus
  files, also with a sweep forced before every message (test hook); (e) the fault-injection test with sweeps on (0 allocations in
  revert must still hold). On real data (owner, command line, counts only): merges per day, group count over time, how often a
  dropped ID is interned again, `bmemo_` and raw-name counts.

## 5. Findings (surface now)

| # | Finding | Impact | Fix (files: `core/parse/adt_state.{hpp,cpp}`) |
|---|---|---|---|
| P1 | The prototype default is sequence ids (`HL7CORE_ADT_SEQ 1`, `hpp:25-27`): a dropped ID gets a new id, and `UndoVec` slots, `place_` slots and `ph_` are never reused (`report:99-101`) | the rule frees names but not the vectors; ids are not stable for persistence | hash keys with `keys_` and `place_` as hash maps (NU-hash+SC; +1.7% on synthetic, within noise on the other sets, `report:66-73`); `occ_` may stay a vector |
| P2 | Collision chains in `names_` have no tombstone (`find_name` stops at the first empty slot, `cpp:36-44`) | erasing a name can hide a later name of its chain | the sweep skips a name whose slot is not its own hash or whose next slot is taken |
| P3 | `remap` leaves `Key{}` under the merged-away key (`cpp:122-123`) | about 80 B per merge, never freed; if alias names are ever evicted, a re-interned name finds this empty key (`raw_insert` does not overwrite, `hpp:85-88`) and rows get an empty patient | erase it in the sweep; regression test: merge A->B, force a sweep, check `keys_` size and the rows of a later message for A |
| P4 | Names interned by a message that rolled back stay (`cpp:2-3`) | small leak today | none needed: the sweep drops them |

## 6. Open questions for the owner

| # | Question | Recommendation |
|---|---|---|
| Q1 | Hash keys or sequence ids for the final design (P1)? | hash keys; the rule and persistence both rely on re-derivable keys |
| Q2 | Groups: how many merges per day on real feeds, and how long after a merge can a message still name the prior ID? | measure first; keep all groups in memory until the numbers say otherwise |
| Q3 | How does a feed see a merge another feed made after start-up (reload on a miss, a notice, one writer)? | settle in ISS-497; this rule does not depend on the choice while groups stay in memory |
| Q4 | Persist single entities or only groups and open placements (section 3)? | only groups and open placements |
| Q5 | Is the factor 2 acceptable as a fixed constant, or should it be an option? | fixed; offer an option only if (b) shows long sweeps |
| Q6 | Is a size limit from configuration wanted as well? | no, until Q2 is answered |

## Owner decisions (2026-11-23)

- Q1: hash keys (128-bit) for the final design.
- Q2: open; measure merges per day and the delay after which a prior ID is still named, on the real feed (owner, counts only).
- Q3: open; settle in ISS-497.
- Q4: persist only merge groups and open placements.
- Q5: the doubling factor is fixed (2), no option.
- Q6: no configured size limit.

## Trace map

- OBJ-001 > CAP-003 > REQ-079 (changes), REQ-080 (merges). ISS-489 (prototype), ISS-496, ISS-497.
- Proposed item (to register with `frugal-capture` after the owner's review): issue "ADT state: sweep of unpinned single entities,
  emptied keys and raw-location names", part_of REQ-079. P1-P3 are decided inside it or filed with it.
- Edit scope when built: `core/parse/adt_state.hpp`, `core/parse/adt_state.cpp`, `eval/tests/core/session_test.cpp`.
