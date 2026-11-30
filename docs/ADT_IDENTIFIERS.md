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
  the ID as new; a hit installs the whole group. A negative memo avoids asking again for the same new ID. With a merge-group cap
  (below) the writer does the same, to reload the groups it evicted.
- **Store choice.** Feeds in one process share a DuckDB store; feeds in separate processes share a SQLite store (WAL mode).
  See `docs/HL7CORE_PY.md` (visit_to_bed join key).
- **Known gap.** A reader that already holds an ID in memory does not see a merge of that ID made later by the writer until
  it reloads; while every feed receives the MRG messages this does not arise.
- **Real-feed counts (owner, 2026-11-30, ISS-558).** The real ADT feed (3.4 million messages over 173 days) carries no merge
  events at all (A34..A50: 0). Merges made in the source system therefore never reach hl7core through that feed: its rows keep
  the pre-merge IDs, and a consumer that needs merged identities must resolve them from the source system's merge records or a
  feed that carries MRG messages. On that feed `adt_max_groups` stays 0 (nothing to evict). A13 corrections: 269 of 272 with an
  earlier A03 came within 24 h (none in 1-3 d), so `adt_closed_window_ns` stays 24 h.

## Memory: what stays and what is dropped
- Single entities (an ID never merged) are dropped by the sweep between messages (ISS-515) and re-derived from the next
  message that names them; persisting them is unnecessary.
- Merge groups are never dropped by the sweep: dropping one would make later rows carry a retired ID (breaks REQ-080).
- **Eviction of merge groups (ISS-552).** Groups grow with the number of merges, so a session option caps the groups held in
  memory: `adt_max_groups` (C++ `SessionOptions::adt_max_groups` / `Session::set_adt_max_groups`, C
  `hl7c_session_set_adt_max_groups` and the site-extractor form, Python `Session(..., adt_max_groups=N)`). Default 0: no limit
  (today's behaviour); the owner's real-feed counts (merges per day, how long after a merge a prior ID is still named; ISS-558)
  set a default later. A negative cap is an argument error.
  - *Only with a store attached* (either role). With no store nothing is evicted: dropping a group would make later rows carry
    a retired ID.
  - *What may go:* a group the store holds as it is in memory. A writer's group qualifies once its `put_merge` (after the
    commit) has returned; a group whose `put_merge` failed stays. A reader's own merges never reach the store (only the writer
    writes groups), so a group a reader's merge changed stays; a group a reader installed from the store qualifies while no
    merge of its own changes it, unless the install kept two placed entities apart. Groups loaded from a checkpoint
    (`adt_load` / `adt_import`) are not known to be the store's and stay until a merge sends them again.
  - *What stays:* a group whose entity an open placement holds (the sweep's pins), and a group with a name outside its own
    hash slot (a collision chain).
  - *When:* between messages, after the sweep (never inside a message, so a rollback is unaffected). Once the groups may exceed
    the cap by more than an eighth of it (a cap under 8: by one group), the groups are counted (a scan of the entity slots) and the least recently
    used ones that may go are evicted, oldest first, down to the cap. Least recently used: the message ordinal of the last
    lookup or merge of the entity, stamped on a hit (no list is moved).
  - *Reload:* an evicted group's names leave the name tables and the negative memo, so a message naming any of its IDs misses
    and reloads the whole group from the store (`find_group`). With a cap, the writer looks up on a miss too, so a writer
    calls `find_group` once per ID it does not hold (as a reader does). The rows equal those without a cap (tested on the corpus
    and a merge-heavy synthetic stream with caps 1 to 16).
  - *Counters:* `adt_state.evictions` (groups evicted) and `adt_state.reloads` (groups `find_group` gave), gauges of the state
    since it was made, reset or imported.
  - *Restart with a cap:* a merge committed after the checkpoint and before the crash is already in the store, and a capped
    writer looks names up, so a re-fed message naming a not-held ID of that group before the re-fed merge would reload the later
    group. So the store versions merge groups by commit seq, as closed stays (owner 2026-11-29, fixed in phase E): `put_merge`
    carries the writer's feed and the message's commit seq, and the store keeps what each name it changes pointed to before
    (hl7store: `adt_group_undo`, by feed and seq; the group table itself always holds the newest version, which `find_group`
    gives). A writer's `adt_load` rolls the feed's changes after the checkpoint's seq back (`rollback_groups`, newest first,
    re-pointing included) after rolling back the closed stays; readers never roll groups back. The re-fed merges write them again,
    so a capped writer restored on the store as the stopped run left it stores the uninterrupted rows and leaves the same groups
    (tested on both engines, and on a merge-heavy stream restored at sampled checkpoints, slow ctest `core:adt_eviction_restore`).
    A checkpoint drops the feed's history at or below its seq (no load rolls back further). One writer per store is assumed, and
    a writer resumes through `adt_load` (its seq carries on from the checkpoint).

## Decisions
| Point | Decision | Item |
|---|---|---|
| Canonical ID in rows | the surviving ID at write time; `prior_*` columns on merge rows | REQ-080, ISS-503, ISS-510 |
| Lookup structure | per-kind name tables (ID text to key, key to surviving ID) | ISS-501 |
| Identity | hash of the ID text only; one assigning authority per deployment | ISS-496 (owner 2026-11-28) |
| Cross-feed merges | one writer; readers reload on a miss | ISS-496, DES-059 |
| Group eviction | LRU down to `adt_max_groups` (default 0: none) with a store attached; only groups the store holds as they are; reload on a miss in either role | ISS-552 |
| Groups on restart | versioned by (writer feed, commit seq); a writer's `adt_load` rolls back the changes after the checkpoint | ISS-552, REQ-084 |
