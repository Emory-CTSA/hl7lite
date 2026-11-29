# ISS-496: persist and reload the ADT state (with ISS-497 close-out)

## Context
The ADT state (`core/parse/adt_state.hpp`: open placements, merge groups, beds) lives only in memory. After a process restart,
the first message for an already occupied bed emits a second `visit_to_bed` start and merges are forgotten. Owner decisions
(ISS-496 body, 2026-11-23/24/28):
- Identity: the hash of the ID text only. One assigning authority per deployment (documented in cbcf37c).
- Persist: open placements, merge groups, the ID text beside each identity, the resume position, and stays closed in the last
  24 h (message time). Closed stays are kept so that a corrected ADT (A13 cancel discharge) can reopen a stay, across a restart too.
- Store: a shared store behind an adapter. The C ABI gets a store vtable; a new optional library ships both a DuckDB and a SQLite
  adapter (owner 2026-11-28): feeds in one process use DuckDB (one process may read and write a DuckDB file; feeds share it
  across threads); feeds in separate processes use SQLite in WAL mode (one writer and concurrent readers across processes).
  PostgreSQL, a TSDB etc. can be added later as adapters.
- Saving: a checkpoint (snapshot plus resume position) on request or every N messages. After a restart: load the checkpoint,
  then the caller re-feeds messages after the position.
- Merge groups: one writer (one session writes groups to the store); readers reread the store on a miss.
- The TimeResolver (time-fold) state is a separate follow-up item.
- ISS-497 closes on the exploration write-up plus the name-table design; LRU eviction becomes a follow-up item.

Acceptance (ISS-496): a session restored from a checkpoint at message k, then fed messages k+1.., emits the same rows as an
uninterrupted session, for every k sampled on the corpus files.

## Design

### 1. Core snapshot (no new dependencies)
- New public header `core/include/hl7core/adt_snapshot.hpp`: plain `AdtSnapshot` struct (strings and integers only):
  - `format_version`, `hash_rule` (the seed constant from `hash128.hpp`), `visit_id_sources`
  - `position`: `source_offset`, `control_id` (MSH-10), `msh_time_ns` of the last committed message
  - `groups`: per kind (patient/visit/account) `{surviving text, alias texts[]}`; only keys with 2+ names (single entities
    are re-derived)
  - `placements`: visit text (or null plus patient for a placeholder), patient and account surviving texts, bed hospital,
    unit, id, raw text, `time_ns?`, source, placeholder
  - `closed`: the same fields plus `start_time_ns`, `end_time_ns`; pruned to 24 h before the newest message time
  - `tops`: the stale-rule times per source (`top_`), so a restored state confirms placements as the uninterrupted one does
- `AdtState::export_snapshot(AdtSnapshot&) const` walks `keys_`, `place_`, `names_` (using the existing `UndoTab::each` and
  `UndoVec::each`). `AdtState::import_snapshot(const AdtSnapshot&)`: `clear()`, intern names (`intern_h`; ID text is compared on
  collision as ISS-523 requires), rebuild groups (as `remap`), placements, `occ_`, `n_open`/`xo`, beds, then
  synthetic message ordinals consistent with `tops`. Slots, `bmemo_`, `ph_` and bed ids are rebuilt, never stored.
- Closed stays: a small time-pruned table in `AdtState` filled by `close()` (and the inferred ends), pruned in the sweep.
  Reopen: an A13 for a visit whose stay closed within the window restores that placement with its original `start_time`, so
  the later end row carries the stay's real start. The row emitted for the A13 stays as today (start row, event A13), so the
  ISS-517 consumer rule is unchanged. The A12 case keeps today's behaviour.
- Owner 2026-11-29: closed stays moved to the store. Memory keeps none (the sweep is back to its pre-ISS-496 rules) and
  `AdtSnapshot::closed` is gone. With a store attached every session (any merge role) sends each stay it closes after the commit
  (`AdtStore::put_closed`, one row per feed and visit / placeholder patient text); an A13 whose visit has no open placement asks
  `find_closed` once and reopens a stay within the window (same surviving patient, bed, placeholder flag), then puts a tombstone
  after the commit; each save drops the feed's rows older than the window (`save(feed, s, closed_before_ns)`). Exact restarts: a
  per-feed commit sequence (`Position::seq`, in the checkpoint) versions the rows (key (feed, placeholder, key, seq); find gives
  the highest seq, a tombstone none), and `adt_load` rolls the feed's rows back to the checkpoint's seq (`rollback_closed`). The window is a
  session option, `SessionOptions::adt_closed_window_ns` (default 24 h of message time). No store: an A13 starts a new stay.
- Forwarders beside the existing `reset_adt_state` at every layer: `ParsePlanExtractor` (`extract_site.cpp:1736`),
  `Session` (`session.cpp:126`).

### 2. Store hooks in core (abstract, no dependencies)
- `hl7core::AdtStore` interface (same header): `save(feed, const AdtSnapshot&)`, `load(feed, AdtSnapshot&)`,
  `find_group(kind, text, Group&)` (reader on a miss), `put_merge(kind, surviving, aliases)` (writer).
- `Session::attach_adt_store(AdtStore*, feed, role)` with `role` = writer or reader.
  - Reader: when an ID text is not in `names_`, call `find_group` once; on a hit, install the group before applying the
    message. A negative memo (cleared by the sweep) avoids repeat lookups for the same new ID.
  - Writer: merges are buffered during the message and sent with `put_merge` at `commit()`; a rolled-back message sends nothing.
  - No store attached: one predictable branch, no other change on the parse path.
- `checkpoint_every` (messages) option: the session calls `save` after the commit that reaches it; explicit
  `Session::adt_checkpoint()` too.

### 3. C ABI 10
- `hl7c_adt_store` vtable: `save_begin/put_group/put_placement/put_closed/put_top/save_end`, `load` (pushes the same records
  through a sink), `find_group`, `put_merge`, plus a `ctx` pointer. Any language can implement it.
- Functions: `hl7c_session_adt_save`, `hl7c_session_adt_load`, `hl7c_session_attach_adt_store(s, store, ctx, feed, role)`,
  `hl7c_session_adt_position` (read the resume position). Parse-plan-extractor variants as for `reset_adt_state`.
- Bump to ABI 10: `abi_surface_update`, `docs/ABI_CHANGES.md` entry, pin `eval/tests/core/compat/abi10/`.

### 4. Optional library `hl7store` (`tools/store/`, option `HL7CORE_BUILD_STORE`, OFF by default)
- One DDL for both engines: `adt_meta(feed PK, format_version, hash_rule, saved_at, source_offset, control_id, msh_time_ns)`,
  `adt_group_name(kind, text, surviving, PK(kind, text))` (shared by all feeds), `adt_placement(feed, ...)`,
  `adt_closed_stay(feed, ..., end_time_ns)`, `adt_stale_top(feed, source, t1, t2)`. A save replaces the feed's rows in one
  transaction; groups are upserted by the writer only.
- `DuckDbAdtStore` (DuckDB C API; feeds in one process, one connection shared by their sessions) and `SqliteAdtStore`
  (sqlite3 C API, WAL mode, busy timeout; feeds in separate processes), each implementing the C vtable and the C++
  interface. Found with `find_package`/`pkg_check_modules` inside `tools/store/CMakeLists.txt` only.
- `tools/migrate_setup.sh --store`: apt `libsqlite3-dev`; DuckDB `libduckdb` from the pinned GitHub release zip into
  `~/.local` (no Ubuntu package).

### 5. Python
- `hl7core.store.DuckDBStore(path)`, `SQLiteStore(path)` (nanobind, `_store` module built under `HL7CORE_BUILD_STORE`).
- `Session.attach_adt_store(store, feed, writer=False, checkpoint_every=None)`, `Session.adt_checkpoint()`,
  `Session.adt_load()`, `Session.adt_position`. `pyproject.toml` extra `store`.

### 6. ISS-497 write-up
- `docs/ADT_IDENTIFIERS.md`: surviving IDs in rows (name tables), how a consumer resolves old rows (`prior_*` columns), one
  writer plus reload on a miss, single authority, what is left open (LRU eviction until real-feed counts exist).
  Close ISS-497; new issue for eviction.

## Items (frugal-capture, confirmed before any code)
- DES: ADT snapshot and store adapter (ISS-496 design). ISS-496 stays the implementing issue.
- ISS: TimeResolver state lost on restart (follow-up, phase F).
- ISS: merge-group LRU eviction after real-feed counts (follow-up, from ISS-497).
- Add the new items to the "ADT log" stage row of `api-review-stages.md`.

## Sequence (agents in worktrees where disjoint; lead merges and commits by pathspec)
1. Items.
2. Core snapshot and closed stays, with tests (lead or one agent: `adt_state.*`, `adt_snapshot.hpp`, `extract_site.cpp`,
   `session.*`).
3. Core store hooks (reader on miss, writer at commit, checkpoint_every).
4. In parallel after 3: C ABI 10 (`cabi/`, abi surface, compat) | `hl7store` + migrate_setup (`tools/store/`) | ISS-497 doc.
5. Python bindings and tests.
6. Docs (`docs/HL7CORE_PY.md` section, `docs/ABI_CHANGES.md`, glossary), stage-end `test_matrix.sh stage`, slow ctests.
7. Speed: instruction screen on the adt and mixed corpora with no store attached (parse path must not regress); the gate run
   waits for the quiet-machine timing batch with the other phase E timing work.

## Outcome (2026-11-29)
- Steps 1-7 done: 8a29d4d, 02ec614, 0ac4e5f (C ABI 10), cfdb9a9 (hl7store, both adapters, `tools/migrate_setup.sh --store`),
  a222f1a and 98b1cce (Python, store wheel), 8f50acb (docs, matrix), 4d57bab and 63183b6 (cost cuts), 8aed698 (owner 2026-11-29:
  closed stays in the store only, `adt_closed_window_ns` option), 0126fe4 (closed-stay rows versioned by commit seq; `adt_load`
  rolls the feed's rows back to the checkpoint).
- Instruction screen vs 59725174, no store attached: every Session row at or below base (adt g100 0.9987); extractor rows 1.000.
  The cycle flags pstat raised (mixed, hl7-2-large store) wait for gate.py timed pairs in the quiet-machine batch.
- Audit lines "DuckDbAdtStore ... SqliteAdtStore" and "`tools/migrate_setup.sh --store`" are done in cfdb9a9 (part of ISS-496).
- ISS-551 (owner 2026-11-29: phase E): the checkpoint carries the fold stream (`AdtSnapshot::time`: per-sender fold history and the message begun last; C `hl7c_adt_time`, `put_time`, `hl7c_adt_meta.time_last`; hl7store schema 4); restores inside a DST fold equal the uninterrupted rows.

## Verification
- New ctest `core:adt_restore`: for each of the 9 corpus files (as `[adt_replay]`, `eval/tests/core/session_test.cpp:5052`),
  checkpoint at sampled k (every 97th message, first and last), restore into a fresh session, feed the rest: rows equal the
  uninterrupted run byte for byte; `dump()` of the two states equal.
- Unit tests: groups survive restore (aliases resolve to the survivor); collision text checked on import; closed-stay window
  pruning; A13 reopen within and after 24 h; reader miss installs a writer's group; rollback sends no merge.
- Store tests (when `HL7CORE_BUILD_STORE`): DuckDB and SQLite round trip; DuckDB: writer and reader sessions on two threads of one
  process; SQLite: writer and reader in two processes on one file;
  save atomicity (failed save leaves the previous checkpoint).
- C ABI: abi_surface, compat baselines, a C client test through the vtable. Python: restart round trip, store extras.
- `frugal test --changed` per stage, full suite before commit, `eval/perf/test_matrix.sh stage`; all runs on cores 0-3.

## Trace map
- CAP-003 > REQ-079, REQ-080 (existing); REQ-084 (new: restart through checkpoint and store adapter) > DES-059 (design).
- ISS-496 implements REQ-084 (part_of REQ-079). ISS-497 (part_of REQ-080) closes on the section 6 write-up.
- Follow-ups in the phase F queue: ISS-551 (TimeResolver state on restart), ISS-552 (merge-group LRU eviction, part_of REQ-080).
