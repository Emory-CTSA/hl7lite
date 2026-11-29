# ADT identifiers under merges (ISS-497)

How hl7core names patients, accounts and visits when MRG merges make one entity carry several IDs, and how a database that
collects the rows resolves them. Exploration record for ISS-497 (owner decisions 2026-11-23, 2026-11-24 and 2026-11-28);
the design notes are `.frugal/plans/adt-state-redesign.md` (section 4), `.frugal/plans/adt-prune.md` and
`.frugal/plans/concurrent-humming-giraffe.md` (persistence, ISS-496).

## The problem
An MRG event (A34/A35/A36/A40/A41/A42/A44/A47/A50, REQ-080) says that two IDs name one patient, account or visit. After it,
an entity has several IDs, and which one is current can change with each later merge. Two consumers feel this:
- the parser, which must apply later messages to the right stay whichever ID they name;
- any database that stores the emitted rows, whose earlier rows carry an ID that a later merge retired.

## What hl7core does
- **Identity.** An entity's identity is the 128-bit hash (MurmurHash3 x64-128, a per-kind seed) of its first ID text
  (`core/parse/hash128.hpp`). Only the ID text is hashed (CX.1); the assigning authority (CX.4) and facility (CX.6) are not.
  **A deployment assumes one assigning authority**: all feeds share one MRN, account and visit numbering. Feeds from separate
  ID spaces need separate deployments (separate state and store). The ID text is kept beside each identity and compared on
  lookup, so a crafted hash collision is detected (ISS-523). The rule is frozen once identities are persisted.
- **Name tables, not alias chains.** Per kind, a name table maps every ID text to the entity's key, and the key holds its
  current surviving ID (`AdtState`, `core/parse/adt_state.hpp`; ISS-501). A lookup is one hash probe whatever the merge history; there
  is no chain to walk (the earlier `root()` per lookup is gone).
- **Rows carry the surviving ID.** `visit_to_bed.patient_id` and `visit_id` are the surviving IDs at the time the row is
  written. `adt_event` is the faithful log (REQ-078): its IDs are as sent, and its `mrg_*` columns hold the MRG segment.
- **Merge rows link the history.** A merge writes a `visit_to_bed` row with `change = 3` whose `prior_patient_id` /
  `prior_visit_id` name the ID that the stay's earlier rows carried. Every stay that ends has exactly one closing row, which
  carries its start row's `visit_id` read through the merges (REQ-079).

## How a consumer database resolves old rows
- **Authority.** hl7core's state decides which ID survives, at the moment each row is written. The database does not need
  its own merge logic; it follows the merge rows.
- **Resolving.** Keep an alias table built from the merge rows: for each `change = 3` row, map `prior_patient_id` to
  `patient_id` and `prior_visit_id` to `visit_id`, then flatten (a later merge of the survivor re-points the earlier aliases).
  Join old rows through it, or rewrite them in place when the merge row arrives. Account merges without a visit rename appear in
  `adt_event` only (`mrg_account`).
- **Later merges.** A merge never edits rows already emitted. A row written before the merge keeps the ID that was current
  then; the alias table maps it forward.

## Several feeds (with ISS-496 persistence)
Merge groups are shared by all feeds of a deployment through the ADT store (ISS-496, REQ-084, DES-059; implemented 2026-11-29). It is
not known whether every feed receives every MRG message, so (owner 2026-11-28):
- **One writer.** One session is configured as the merge writer; it alone writes merge groups to the store, at the commit of
  the message that made them. Other sessions never write groups, so two feeds cannot record opposite merge directions.
- **Readers reload on a miss.** When a reader meets an ID text that is not in memory, it asks the store once before treating
  the ID as new; a hit installs the whole group. A negative memo avoids asking again for the same new ID.
- **Store choice.** Feeds in one process share a DuckDB store; feeds in separate processes share a SQLite store (WAL mode).
  See `docs/HL7CORE_PY.md` (visit_to_bed join key).
- **Known gap.** A reader that already holds an ID in memory does not see a merge of that ID made later by the writer until
  it reloads; while every feed receives the MRG messages this does not arise.

## Memory: what stays and what is dropped
- Single entities (an ID never merged) are dropped by the sweep between messages (ISS-515) and re-derived from the next
  message that names them; persisting them is unnecessary.
- Merge groups are never dropped by the sweep: dropping one would make later rows carry a retired ID (breaks REQ-080).
- **Open: eviction of merge groups (ISS-552).** Groups grow with the number of merges. An LRU eviction backed by the store
  (a reader reload brings an evicted group back) is the planned answer, built only after the real-feed counts exist: merges per
  day and how long after a merge a message can still name the prior ID (owner, counts only, `adt-prune.md` Q2).

## Decisions
| Point | Decision | Item |
|---|---|---|
| Canonical ID in rows | the surviving ID at write time; `prior_*` columns on merge rows | REQ-080, ISS-503, ISS-510 |
| Lookup structure | per-kind name tables (ID text to key, key to surviving ID) | ISS-501 |
| Identity | hash of the ID text only; one assigning authority per deployment | ISS-496 (owner 2026-11-28) |
| Cross-feed merges | one writer; readers reload on a miss | ISS-496, DES-059 |
| Group eviction | after real-feed counts | ISS-552 |
