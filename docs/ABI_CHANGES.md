# C ABI change log (hl7core_c.h)

Stability is not yet declared (owner decision 2026-10-30; ABI 6 does not declare it either): the current ABI may still change
without a version bump. Once declared, any removal or layout change needs a bump, and additive items are recorded here (see
ISS-185 surface snapshot, ISS-186 compatibility test).

## C++ header layers (ISS-402; the C ABI and `abi_surface.txt` are unchanged)
C++ source changes only: `report.hpp` moved to `hl7core/parse/parsers/report.hpp`; `Quarantine`/`kNoOffset`/`BatchReport` to
`hl7core/parse/batch_report.hpp` and `parse_batch` to `hl7core/parse/parse_batch.hpp` (out of `parsers/message.hpp`);
`Session`'s shared types (`SessionOptions`, `SessionReport`, `SessionOutputs`, `Outcome` as `SessionOutcome`, ...) to
`hl7core/parse/site_types.hpp` (`Session::Outcome` is an alias); `TzSpec`/`RepairRule` to `parsers/time_zone.hpp`;
`TimeParser(const TzSpec&)` replaces `TimeParser(const Site&)` (pass `site.tz`); `TimeResolver(tp, roles)` takes the role
span (`PlanRoutingTable::builtin().time_roles()`); `TimeRole`/`TimeRoleKind` moved to `parsers/time.hpp`.

## Surface lock (ISS-185)
`eval/tests/core/abi_surface.txt` records the surface of `hl7core_c.h` (and the `hl7c_type`/`hl7c_record` enums of `hl7core_schema.h`):
function signatures, struct fields/sizes/offsets, enumerators, `#define` values, `HL7C_ABI_VERSION`; ctest `abi_surface` also
checks the library's exported `hl7c_*` symbols (nm). Any difference fails and says ADDITIVE, BREAKING (removed/changed item, no
version bump) or VERSION CHANGED. Intended change: `cmake --build <dir> --target abi_surface_update`, review the diff of
`abi_surface.txt`, and add an entry here. Breaking changes need a version bump first (or, while stability is undeclared,
`--target abi_surface_update_breaking`). `abi_surface_detects_drift` is the in-process negative test.
ctest `abi_surface_shared` runs the same check on the shared libhl7core-c (ISS-312) and also fails if its dynamic symbol table exports
anything other than `hl7c_*`; `abi_surface_detects_foreign_export` proves that check fails (a stub nm adds one non-`hl7c_*` symbol).

## Compatibility test (ISS-186)
Proves that additive ABI changes do not break existing clients, and that a new client can cope with an older library.
Baseline (at ABI 10: `compat/abi10/`, with `compat/abi9/` and `compat/abi8/` skipped as written): `eval/tests/core/compat/abi8/` holds the frozen `hl7core_c.h` / `hl7core/generated/records/hl7core_schema.h` of ABI 8 and
its own old client and stand-ins (README there); `compat/abi7/`, `compat/abi6/` and `compat/abi5/` (headers, client, stand-ins as
written for those ABIs) are skipped from ABI 8, 7 and 6 on. The entries below are named for ABI 6 as they were written; at ABI 8
read `abi8`, and the detection test runs `abi8/older_lib_shim.c` (an ABI 7 library, refused; the ABI 8 shape; a non-hl7core module).
ctest entries (for the baseline whose `HL7C_ABI_VERSION` equals the live one):
- `abi_compat_abi6`: `compat_client` (C11, include path = the pinned dir only; a `__has_include` guard fails the build if the live
  dir is visible; linked `LINK_ONLY` to the current `hl7core_c`) runs the old-client flows on `eval/tests/fixtures` (identity and enum
  names, error codes, empty batch, profile load/free, session create/add/add_many/take/counters/resets, batch
  info/data/offsets/validity, split_buffer, extractor bind/store/counter/dictionaries) and asserts the same
  values as the live `c abi` tests. It does not use `hl7core_testing` or `hl7core_bench_c`.
- `abi_compat_abi6_surface`: `abi_surface_test compat` compares the pinned header (functions, structs, enumerators, defines, and
  struct sizes/offsets compiled into the client) with the live header and library exports. New items are ADDITIVE (pass, listed);
  a removed or changed item, a grown or moved struct, or a version change is a COMPAT BREAK (fail). `abi_compat_abi6_detects_break`
  is its in-process negative test.
- `abi_compat_older_library_detection`: a client on the live header against stand-in older libraries (`abi6/older_lib_shim.c`: ABI 5;
  ABI 6 without `hl7c_session_add_many` and the `HL7C_ENUM_BED_ERROR` group; ABI 6 current; and a non-hl7core module). Detection
  order: (1) `hl7c_abi_version` missing or too low -> refuse/fall back; (2) an item added without a bump -> `dlsym` presence before
  use (no `hl7c_session_add_many` -> one `hl7c_session_add` per message); (3) a behavior added to an existing call -> its documented
  return value, then the old form (an `hl7c_enum_name` group the library does not know -> NULL).
- The skip rule had a bug until ABI 6 (ISS-208): the CMake check read the first digits of the `#define HL7C_ABI_VERSION` line, the 7
  of `HL7C`, so every baseline looked current; it now reads the number after the name (core/tests/CMakeLists.txt).
- Python: `eval/tests/bindings/python/test_abi.py` (older library refused by `abi_version`; eval/benches/testing extensions optional) and
  `eval/benches/tests/test_bench_tokenize_pure.py` (bench harness on an install without `SCAN_MODES` or `hl7core_bench`).
When to pin: at each ABI bump, add `compat/abi<N+1>/` as its README says. A baseline of another ABI version is skipped, since a bump
may break. Inside one ABI the baseline stays untouched: if `abi_compat_*` fails, the change is not additive; revert it or bump.

## ABI 10 (current; `HL7C_ABI_VERSION` 10; REQ-084, DES-059, ISS-496; plan `.frugal/plans/concurrent-humming-giraffe.md` design 3)
The ADT store: a session's ADT state and resume position kept in a store the caller implements as a table of C callbacks, so a
restarted process continues the stream (checkpoint per feed; merge groups shared by the feeds of a store, one writer). Additions
only; the version is bumped so a client can tell a library with the store from one without (owner plan). Snapshot
`eval/tests/core/abi_surface.txt` regenerated (`abi_surface_update`: the version line plus the added items); SOVERSION 10 follows
the header; compat baseline `eval/tests/core/compat/abi10/` pinned (ctest `abi_compat_abi10`, `_surface`, `_detects_break`,
`abi_compat_older_library_detection` refusing an ABI 9 stand-in); `compat/abi9/` stays as written and is skipped from ABI 10 on.
`abi_surface_test` now parses function-pointer struct fields (name, then the type as `int32_t (*)(void*, ...)`).
- Added, `HL7C_E_STORE = 8` (`hl7c_result`): the attached store failed; position = the nonzero code its callback returned, or -1
  when the library rejected the checkpoint it loaded (another `format_version`, `hash_rule` or `visit_id_sources`, an
  inconsistent one, or a crafted hash chain). A store that breaks the callback protocol (a found checkpoint without its meta, a
  found group not pushed) gives position `HL7C_E_ARG`.
- Added, records (the fields of `hl7core::AdtSnapshot`): `hl7c_text` (pointer plus length), `hl7c_adt_position` (committed,
  source offset, MSH-7, MSH-10, `seq`: the commit sequence), `hl7c_adt_meta` (format version, hash rule, visit ID sources, position), `hl7c_adt_group`,
  `hl7c_adt_bed`, `hl7c_adt_placement`, `hl7c_adt_closed`, `hl7c_adt_top`; defines `HL7C_ADT_PATIENT/VISIT/ACCOUNT` (1..3),
  `HL7C_ADT_WRITER` (0), `HL7C_ADT_READER` (1).
- Added, `hl7c_adt_store`: `size` (versions the table: the library reads only the callbacks `size` covers), `ctx`, and
  `save_begin(feed, meta, closed_before_ns)`, `put_group`, `put_placement`, `put_top`, `save_end(commit)` (commit 0 after a failed
  put: the store discards the partial save; a committed save also drops the feed's closed stays that ended before
  `closed_before_ns`, INT64_MIN: none), `load(feed, sink, &found)`, `find_group(kind, text, sink, &found)`,
  `put_merge(kind, surviving, aliases, n)`, `put_closed(feed, closed)`, `find_closed(feed, placeholder, key, sink, &found)`,
  `rollback_closed(feed, after_seq)`; `hl7c_adt_sink` (the library's callbacks a store pushes a checkpoint, a group or a
  closed stay through; `closed` serves find_closed only). Texts cross as pointer plus length, valid during the call. Callbacks
  return `HL7C_OK` or a nonzero code.
- Changed before ABI 10 shipped (owner 2026-11-29, ISS-496: closed stays live in the store only; the table stays versioned by
  `size`): the checkpoint no longer holds closed stays (`AdtSnapshot::closed` and the save-time `put_closed` / load-time
  `sink->closed` records removed); every session, whatever its merge role, sends each stay it closes with `put_closed` after the
  commit (one row per feed and key: the visit text, or a placeholder stay's patient text); an A13 whose visit has no open
  placement asks `find_closed` once and, for a stay within the closed window (same surviving patient, same bed, same placeholder
  flag), reopens it with its original start; `save_begin` takes the prune bound (the newest message time minus the window). With
  no store attached an A13 starts a new stay (the rows before ISS-496).
- Changed again before ABI 10 shipped (ISS-496 restart fix, lead 2026-11-29: a restored session must store the uninterrupted rows
  when an A13 falls in the re-fed tail): a per-feed commit sequence (committed messages counted; `hl7c_adt_position.seq`, so also
  in `hl7c_adt_meta` and the checkpoint; `AdtSnapshot::Position::seq`). Closed-stay rows are versioned, not overwritten:
  `hl7c_adt_closed` gains `tombstone` (in place of `reserved`) and `seq`; `put_closed` writes the row of (feed, placeholder, key,
  seq); a reopen puts a tombstone (carrying the reopened stay's end time, so the prune drops the pair together) instead of a
  removal; `find_closed` gives the key's highest-seq row, none for a tombstone. `remove_closed` is replaced by
  `rollback_closed(feed, after_seq)`, called by `hl7c_session_adt_load` (and the site-extractor form) after the import: the feed's
  rows above the checkpoint's seq go (with no checkpoint: above the session's own seq, 0 for a fresh session), and the re-fed
  messages write them again. A reader's lookup on a miss never rolls back. Table order: `save_begin, put_group, put_placement,
  put_top, save_end, load, find_group, put_merge, put_closed, find_closed, rollback_closed` (size 104 on LP64;
  `hl7c_adt_closed` 152, `hl7c_adt_position` 48, `hl7c_adt_meta` 72). `abi_surface.txt` regenerated with
  `abi_surface_update_breaking` (ABI 10 unreleased) and `compat/abi10/` re-pinned (the live header copied, `compat_client.c`
  following the new table); hl7store schema version 3. Python `AdtPosition.seq`.
- Changed again before ABI 10 shipped (ISS-551, owner 2026-11-29: the fold stream in the checkpoint, so a session restored inside
  a DST fold resolves fold times as the uninterrupted one): `hl7c_adt_time` (one per fold-stream sender: MSH-3, MSH-4, flags
  `HL7C_ADT_TIME_ANCHORED/STICKY/CONTENT_SECOND` (1, 2, 4), last anchor, sticky fold window, learned delay and gap with their
  times (-1: none), rule 5 content flag; size 104), `hl7c_adt_time_last` (the message begun last: present, outcome, flags
  `HL7C_ADT_LAST_HAVE/NEAR/FOLD/PRE_HAVE/PRE_SECOND` (1, 2, 4, 8, 16), fold seconds, MSH-3/4/7/10 texts, anchor, MSH-7's first
  occurrence, the content flag before the message; size 112) appended to `hl7c_adt_meta` as `time_last` (size 184);
  `put_time(ctx, t)` appended to `hl7c_adt_store` (one call per sender after the tops; size 112, required) and `time(lib, t)` to
  `hl7c_adt_sink` (load; size 56). A load naming a sender twice, or an outcome above 9, is rejected (`HL7C_E_STORE`, -1; above
  255 the sink refuses it, `HL7C_E_ARG`). `abi_surface.txt` regenerated with `abi_surface_update_breaking`, `compat/abi10/`
  re-pinned (live header copied; `compat_client.c` puts and checks the time records). C++ `AdtSnapshot::time`
  (`hl7core::TimeStreamState`, `hl7core/parse/parsers/time_state.hpp`), `TimeResolver::export_state` / `import_state`; hl7store
  schema version 4 (`adt_time_sender`, `adt_meta.tl_*`). Python: no new API (the checkpoint carries it).
- Added, the closed window (owner 2026-11-29: a session option, default 24 h of message time):
  `hl7c_session_set_adt_closed_window(s, window_ns)` and `hl7c_parse_plan_extractor_set_adt_closed_window(e, window_ns)`
  (`HL7C_E_ARG` position 1 for a negative window, 0 for NULL or a plan extractor); C++ `SessionOptions::adt_closed_window_ns`,
  `Session::set_adt_closed_window`; Python `Session(..., adt_closed_window_ns=N)`.
- Added before ABI 10 shipped, the merge-group cap (ISS-552, REQ-080; owner 2026-11-29): `hl7c_session_set_adt_max_groups(s,
  max_groups)` and `hl7c_parse_plan_extractor_set_adt_max_groups(e, max_groups)` (`HL7C_E_ARG` position 1 for a negative cap, 0
  for NULL or a plan extractor; 0, the default: no limit). With a store attached (either role) the least recently used merge
  groups the store holds are evicted between messages down to the cap and reloaded with `find_group` when a message names one
  of their IDs (a writer with a cap now calls `find_group` on a miss); the rows equal those without a cap. Two counters in the
  `adt_state` group, always enumerated: `adt_state.evictions`, `adt_state.reloads` (the group's keys now aliases, beds,
  evictions, placements, reloads). The store table is unchanged. C++ `SessionOptions::adt_max_groups`,
  `Session::set_adt_max_groups`, `SessionReport::adt_evictions` / `adt_reloads`; Python `Session(..., adt_max_groups=N)`,
  `report()["adt_state"]["evictions"]` / `["reloads"]`. `abi_surface.txt` regenerated with `abi_surface_update_breaking`,
  `compat/abi10/` re-pinned (the live header copied).
- Changed again before ABI 10 shipped (ISS-552 restart, REQ-084; owner 2026-11-29: fix it in phase E): a capped writer restored
  on the store as the stopped run left it looked names up in groups that merges after the checkpoint had already changed. Merge
  groups are now versioned by commit seq and rolled back on load, as closed stays are: `put_merge(ctx, feed, feed_len, seq, kind,
  surviving, surviving_len, aliases, alias_count)` carries the writer's feed and the message's commit seq (the store keeps what
  each name it changes pointed to before, by (feed, seq); `find_group` gives the newest version), and `rollback_groups(ctx, feed,
  feed_len, after_seq)` is appended to `hl7c_adt_store` (required; size 120 on LP64): `hl7c_session_adt_load` (and the
  site-extractor form) of a writer calls it after `rollback_closed`, with the same seq, and the store undoes the feed's changes
  above it newest first (re-pointing included); readers never call it. A failed `rollback_groups` is `HL7C_E_STORE` with the
  state loaded (a second load repeats both rollbacks). C++ `AdtStore::put_merge(feed, seq, kind, surviving, aliases)` and
  `AdtStore::rollback_groups(feed, after_seq)`; hl7store schema version 5 (`adt_group_undo`; a save drops the feed's history at
  or below its checkpoint's seq), `hl7store_last_callback` may name `"rollback_groups"`. `abi_surface.txt` regenerated with
  `abi_surface_update_breaking`, `compat/abi10/` re-pinned (the live header copied; `compat_client.c` follows the new table and
  checks the seq and that only a writer rolls the groups back). Python: no new API (`adt_load` does it).
- Added, functions: `hl7c_session_attach_adt_store(s, store, feed, feed_len, role, checkpoint_every)` (NULL store detaches),
  `hl7c_session_adt_save` (a checkpoint), `hl7c_session_adt_load(s, &loaded)`, `hl7c_session_adt_position(s, &pos)`, and the
  site-extractor forms `hl7c_parse_plan_extractor_attach_adt_store`, `_adt_save`, `_adt_load`, `_adt_position` (`HL7C_E_ARG` for a
  plan extractor, as `_reset_adt_state`). The adapter (`cabi/src/adt_store_adapter.cpp`, `CAdtStore`; owner review 2026-11-28: beside
  `batch_internal.hpp`, so `c_api.cpp` keeps the thin entries) implements `hl7core::AdtStore` over the table.
- Added, time formatting (ISS-556, owner review 2026-11-28): `hl7c_format_time(site, ns, n, style, zone, buf, cap, offsets)` with
  `HL7C_TIME_ISO` / `HL7C_TIME_HL7`, `HL7C_TIME_ZONE_SITE` / `HL7C_TIME_ZONE_UTC` and `HL7C_TIME_TEXT_MAX` (40): epoch ns
  (INT64_MIN = null, an empty text) to text with the zone rules parsing uses (core `TimeFormatter`, `TimeParser::utc_offset_seconds`:
  the site's tzdb spans or fixed offset), into the caller's buffer and n + 1 offsets; `HL7C_E_RANGE` at the first value that does
  not fit. Output as Python `format_time` gave it (trimmed fraction; iso `Z` for UTC, a site with no zone or a fixed offset of 0,
  else `+hh:mm`; hl7 `+hhmm`). Python `hl7core.format_time` is now a thin call through it (was zoneinfo, ISS-244, ISS-245).
- Core moves with no C signature change (CON-010, owner review 2026-11-28): the plan extractor's object graph (site JSON or the
  default UTC site, TimeParser, EngineContext, extractor, value rules) is built by core `PlanExtractorHolder` (ISS-554); the
  store-binding version rule (ISS-416: a versioned binding passed with another batch is a new version) is applied by core
  `store_record` (`StoreBinding::last_batch_id`, ISS-555) instead of `hl7c_parse_plan_extractor_store`.
- Behaviour of existing calls with a store attached (session.hpp): `hl7c_session_add` and `hl7c_parse_plan_extractor_store_outputs`
  return `HL7C_E_STORE` (position = the code; `*out` not written) when find_group or find_closed failed (the message rolled back)
  or when put_merge, put_closed or a `checkpoint_every` save failed (the message committed); `hl7c_session_add_many` stops there with `HL7C_E_STORE`,
  position = the message index. With no store attached nothing changes.
- Changed before ABI 10 shipped (ISS-570, REQ-015; owner 2026-11-30): an OBX whose OBX-2 is ED (encapsulated data, base64) or RP
  (reference pointer) is counted, since hl7core does not decode it; the value is stored as before (as any value with no plan).
  Session error codes `ed_value` = 19 and `rp_value` = 20 (counted, not rejects; `HL7C_SESSION_ED_VALUE` /
  `HL7C_SESSION_RP_VALUE`; counters `errors.ed_value` / `errors.rp_value`, per OBX stored); `HL7C_WARN_COUNT` 5 -> 7 with
  `HL7C_ENUM_WARN` 5 "ed_value", 6 "rp_value", so `hl7c_outcome` grows by 16 bytes (`warn[7]`: a layout change); the plan
  extractor's counters end with `ed_value`, `rp_value` (after time.*; per OBX with a bound OBX-5). C++ `SessionErr::ed_value` /
  `rp_value`, `WarnKind::ed_value` / `rp_value`, `BatchReport::undecoded_type[2]` (`kUndecodedTypes`, `kUndecodedTypeNames`).
  Python: `Outcome.warnings` is a 7-tuple, `Outcomes.warnings` (n, 7); the one Hl7CoreWarning per call names `ed_value=N`,
  `rp_value=N`. `abi_surface.txt` regenerated with `abi_surface_update_breaking`, `compat/abi10/` re-pinned (the live header
  copied).

## ABI 9 (frozen; `HL7C_ABI_VERSION` 9; ISS-506, ISS-507; plan `.frugal/plans/adt-state-redesign.md` stage 2, X2)
One ABI step for the visit-to-bed rows (owner 2026-11-24, `adt-end-row.md` Q9). Snapshot `eval/tests/core/abi_surface.txt`
regenerated once with `--allow-breaking` (5 lines: the version, the flag, the record enumerator, the outcome field and its offset);
SOVERSION 9 follows the header; compat baseline `eval/tests/core/compat/abi9/` pinned (ctest `abi_compat_abi9`, `_surface`,
`_detects_break`, `abi_compat_older_library_detection` refusing an ABI 8 stand-in); `compat/abi8/` stays as written and is skipped
from ABI 9 on.
- Renamed (ISS-506, X2: everywhere, the C API included): record `patient_to_bed` -> `visit_to_bed` (`HL7C_RECORD_VISIT_TO_BED`, id
  4 unchanged), its take output and counter group (`visit_to_bed.*`), `HL7C_SESSION_NO_PATIENT_TO_BED` -> `HL7C_SESSION_NO_VISIT_TO_BED`
  (value 1), `hl7c_outcome.patient_to_bed` -> `hl7c_outcome.visit_to_bed` (same offset and type); Python `Outputs.visit_to_bed`,
  `MessageRecords.visit_to_bed()`, `Outcomes.visit_to_bed`, `Session(..., visit_to_bed=True)`; DDL table `visit_to_bed`.
- `visit_to_bed` record_version 3 -> 4 (27 columns): appended `start_time_ns` (timestamp_ns, nullable: a closing row's stay start,
  ISS-508) and `prior_visit_id` (string, nullable: a merge row's renamed visit, ISS-510); `change` gains 4 = end, inferred
  (displacement, a visit seen under another patient, a merge conflict; ISS-508, ISS-509).
- Counters (additive keys in the renamed group): `visit_to_bed.end_by_bed` (ISS-512) and `visit_to_bed.unit_displaced` (ISS-508),
  sorted into the group, so `bad_utf8` moves 2 positions (it stays after the group).
- `visit_id` follows the site's `options.visit_id_sources` in every record that has it (ISS-507, plan X3 a): `adt_event`
  record_version 4 -> 5 (layout unchanged: PV1-19 now comes first by default, where PID-18 did), `visit_to_bed` (already so since
  ISS-502). The bed records (`numeric_sample`, `alarm`, `waveform_segment`) have no `visit_id` column: no change, no bump.
- Behaviour changes in the same step (rows, not layout): a merge conflict writes an end row then the merge row with
  `prior_bed_raw` null (ISS-509); a placeholder re-keyed or a D15 rename writes a merge row (ISS-510); a displacing observation older
  than the occupant's placement from the same source is stale (ISS-511); an A03/A11 for a visit with no placement ends the
  patient's placement in the PV1-3 bed (ISS-512); a PID id and an OBX id of one bed message are one placement (ISS-513).
- Added inside ABI 9 (not released; additive, `abi_surface.txt` gains one line; ISS-532, review 2026-11-24 F-I11):
  `hl7c_parse_plan_extractor_reset_adt_state(e)` clears a site extractor's ADT state as `hl7c_session_reset_adt_state` does
  (`HL7C_E_ARG`: NULL or a plan extractor); Python `ParsePlanExtractor.reset_adt_state()`.
- Rows and gauges, same step (phase E final review, ISS-525..531): `adt_state.aliases` is the number of alias names (names that are
  not their entity's surviving name; was the number of name relinks); an A03/A11 with a visit ID ends that visit whatever its PID-3;
  an account merge aliases the PID-18 visit names only when PID-18 is a visit ID source; a patient merge that changes the
  survivor's surviving name writes a merge row per survivor stay; an A17 that leaves a bed's occupant out of the bed index ends it
  (change 4, `displaced`).
- Added inside ABI 9 (not released; additive; ISS-523, ISS-524, ISS-531, review 2026-11-24 F-S2, F-S3, F-I10): `SessionErr`
  `adt_chain_limit` = 18, appended (`HL7C_SESSION_ADT_CHAIN_LIMIT`; `abi_surface.txt` gains one line; counter
  `errors.adt_chain_limit`): a reject, an ID or bed text whose ADT-state hash chain passes the probe bound (crafted collisions) rolls
  the message back and writes one message_error row (was an exception out of add). Gauges: `adt_state.beds` added (beds known);
  `adt_state.patients` renamed `adt_state.placements` (it counts open placements); the group is now aliases, beds, placements, so
  `bad_utf8` moves one position further from the end. C++ `SessionReport::adt_beds` added; `adt_patients` renamed `adt_placements`.
- Rows, same step (ISS-521, review F-I1): the stale test uses a placement's time only once it is confirmed (another message of the
  same source has reached it); a future-dated message never blocks its bed.

## ABI 8 (frozen; `HL7C_ABI_VERSION` 8; ISS-409, ISS-405, ISS-403, REQ-077, ISS-432, REQ-076, DES-058; plan `.frugal/plans/abi8-nanobind.md`)
The C ABI breaks once, here. Snapshot `eval/tests/core/abi_surface.txt` regenerated once with `--allow-breaking`; SOVERSION 8 follows
the header; compat baseline `eval/tests/core/compat/abi8/` pinned after validation (ctest `abi_compat_abi8`, `_surface`,
`_detects_break`, `abi_compat_older_library_detection` refusing an ABI 7 stand-in); `compat/abi7/` stays as written and is
skipped from ABI 8 on.
- Removed (ISS-409): `hl7c_split_buffer`, `HL7C_SPLIT_AUTO/BLANK/MLLP/MSH`, `HL7C_ENUM_SPLIT`, and the frozen private copy
  `cabi/src/split_abi7.cpp` (the CON-010 exception ends). Buffer splitting is `hl7io_split_buffer` (`hl7core/io/split.h`, tools/io,
  not installed); the benchmark glue (`eval/benches/glue`) links `libhl7core_split.a` and exports `hl7io_*` beside `hl7c_*`.
- Enum group 5 is retired, not reused: `hl7c_enum_name(5, i)` returns NULL. `HL7C_DEPRECATED` stays for later deprecations.
- Added, `HL7C_ENUM_PARSE_ERROR = 13`: the codes of `hl7c_message_error` (0 "ok", "empty", "not_msh", "msh_too_short",
  "bad_separators", "too_large").
- Site error names (ISS-403): `coding_missing`, `coding_hash_mismatch`, `coding_version_mismatch` left `HL7C_ENUM_SITE_ERROR`
  (23 -> 20 names; no other value moves). They were never returned by `hl7c_site_load`; the profile tool reports them as its own
  codes (`PinError`, `tools/codegen/profile/coding_compile.hpp`), with unchanged output text.
- D5, no extras column (ISS-405): `hl7c_parse_plan_extractor_set_extras(e, HL7C_NO_EXTRAS)` (-1). Every batch column must then be
  an item's (else `HL7C_E_BINDING`, position = the column); undecoded parts and unbound fields are counted, not stored. Another
  negative column: `HL7C_E_RANGE`. `set_extras` never called: store returns `HL7C_E_BINDING`, position -1, as before. Core:
  `ParsePlanExtractor::store_record` accepts `StoreBinding::kNoExtras`.
- Added, the message handle (REQ-077, ISS-432): `hl7c_message_create`, `_free`, `_parse(m, buf, len, flags)` (re-parse reuses the
  index; `HL7C_MESSAGE_NO_ESCAPE_SCAN`; `HL7C_E_PARSE`, position = byte offset, code by `_error`), `_error`, `_segment_count`,
  `_body`, `_segment_name`, `_find_segment(m, name, from, &index)` (-1 none), `_field_count`, and
  `_get(m, seg, field, rep, comp, sub, &span)`: raw text spans into the caller's buffer by 1-based HL7 positions, 0 = whole at that
  level, absent = NULL pointer, present-empty = non-NULL with len 0; MSH-1/MSH-2 never split. The logic is core
  `hl7core::field_part` / `nth_split` (`parsers/text.hpp`, `kernels/split.hpp`).
- Added, validation (REQ-076, DES-058; additive within ABI 8): `hl7c_validate_create`, `_free`, `_severity(code)`
  (`HL7C_VALIDATE_ERROR` / `_WARNING`, -1 unknown) and `hl7c_validate_message(v, m, counts, ncounts, issues, cap, &kept)` on a
  parsed `hl7c_message` (the parse stays outside the call): counts per code, up to `cap` issues in message order
  (`hl7c_validate_issue` = core `ValidationIssue`, 12 bytes, offsets into `hl7c_message_body`), truncated when the counts sum
  exceeds `kept`; never allocates. `HL7C_ENUM_VALIDATE = 12` names the codes (0 "unknown_version" .. 14 "bad_cq"). A
  corrupted built-in field-rule table aborts in the core (`FieldRuleTable::builtin`), so `_create` fails only on the ISA check.
- Added, session error codes (ISS-439; additive within ABI 8, appended: no earlier code moves): 17 `duplicate_segment`, 18
  `mrg_ignored` (`hl7c_enum_name(HL7C_ENUM_SESSION_ERROR, i)`, counters `errors.<name>`). Behavior: an ADT^A17 gives an adt_event
  and a patient_to_bed row (seq 0, 1) per PID/PV1 pair.
- Added, adt_event column (ISS-445; additive within ABI 8, appended: no earlier column moves; `abi_surface.txt` unchanged, the
  columns are described at run time by `hl7c_column_info`): `kind` (string, non-null), the site message kind of the row, so a
  site with several adt-family kinds labels each row with its own. Record `adt_event` record_version 2 -> 3; DDL regenerated.
  Python: `Outputs.adt_events.kind` is the record name `adt_event` (was the site's first adt kind), rows carry `kind`.
- Added, session message size limit (ISS-450; additive within ABI 8; `abi_surface.txt` gains one line):
  `hl7c_session_create_limited(p, kinds, nkinds, flags, max_message_bytes, &out)`, as `hl7c_session_create` (now a wrapper with
  0) plus `SessionOptions::max_message_bytes`: a longer message is `errors.too_large` with one message_error row; 0: the site's
  `options.max_message_bytes` (new, PROFILES.md), absent: no limit. Python: `Session(..., max_message_bytes=N)`.
- Added, numeric_sample column (ISS-442; additive within ABI 8, appended: no earlier column moves; `abi_surface.txt` unchanged):
  `notes` (string, nullable), the NTE-3 of the NTE segments right after the row's OBX, joined by a newline. Record `numeric_sample`
  record_version 2 -> 3; DDL regenerated. Behavior (no ABI change): a store with row segment OBX puts each OBX's following NTE
  segments in that OBX's row (their extras in its extras; an NTE item of default scope is row-level, typed from the first NTE).
- ADT log, patient-to-bed changes, merges (ISS-474..479, REQ-078..082; plan `.frugal/plans/adt-mrg.md`; additive within ABI 8,
  `abi_surface.txt` gains one line). Added: `hl7c_session_reset_adt_state(s)` (clears the ADT state; take, reset_stream and
  reset_report keep it); adt_event columns appended after `kind` (`mrg_patient_id`, `mrg_patient_id_raw`, `mrg_account`,
  `mrg_visit`, `mrg_alt_visit`, `mrg_alt_patient_id`, `mrg_ext_patient_id`, `mrg_name`, `alt_visit_id`, `evn_seq`; record_version
  3 -> 4); patient_to_bed columns appended (`change`, `prior_patient_id`, `prior_bed_raw`; record_version 2 -> 3); counters
  `patient_to_bed.{displaced,merge_conflict,rows,stale,unchanged}` (sorted into their group, so `bad_utf8` moves 5 places) and
  `adt_state.{aliases,patients}` (last). DDL regenerated. Behavior changes inside ABI 8 (as ISS-439): patient_to_bed holds one row
  per change of the patient-to-bed mapping, not one per observation, so far fewer rows; `hl7c_outcome.patient_to_bed` counts
  those rows (`patient_to_bed.rows`), no longer the observations (`patient_to_bed.obs`; the compat client `compat/abi8` now checks
  `rows`); an ADT message's repeated PID/PV1/EVN are pairs or events of their own (adt_event rows), not `duplicate_segment`, which
  keeps a repeated MSH and a pair's second MRG; `mrg_ignored` counts only an MRG that no merge applies (A39, A51, other events).
  Python: `Session.reset_adt_state()`, the columns and counters through the generated schema and the report dict.
  Accepted by the owner 2026-11-22: (1) `hl7c_outcome.patient_to_bed` / `Outcome.patient_to_bed` count the rows stored, so the
  sum over messages equals the patient_to_bed batch rows (was: observations, now counter `patient_to_bed.obs`); (2) counter
  order: the five new `patient_to_bed.*` keys are sorted into their group, so `bad_utf8` is no longer last (its index moves by 5;
  look counters up by name), then `adt_state.*`; (3) within one bed message the OBX-code patient id never displaces the PID id
  (two ids of one patient: `pid_conflict` counts it, no end row). `missing_segment` (owner 2026-11-22): a missing PV1 counts only
  for an event whose structure has one (none: A30, A34-A36, A43, A44, A46-A49).
- Python: `_core.split_buffer`, `split_names` and `Session.add_buffer` are removed (use `hl7core_testing`); `Message`, `Validator`,
  `set_extras(None)` and the BufferError rule on live views follow in the binding (docs/HL7CORE_PY.md).

## ABI 7 (frozen; `HL7C_ABI_VERSION` 7; ISS-358, ISS-368, ISS-369, ISS-384; docs/EXTRACT_WIRING.md)
43 -> 48 functions (the C ABI breaks once, here: names and the site extractor). Snapshot `core/tests/abi_surface.txt` regenerated with
`--allow-breaking`; compat baseline `core/tests/compat/abi7/` pinned (`compat/abi6/` stays as written and is skipped at ABI 7);
SOVERSION 7 follows the header. C++ and Python names are not renamed here (ISS-361, ISS-362).
- Renamed, the site handle (ISS-368): every `hl7c_profile*` -> `hl7c_site*` (`hl7c_site`, `hl7c_site_error`, `hl7c_site_load`,
  `_free`, `_name`, `_zone`, `_fixed_offset`, `_kind_count`, `_kind`); `HL7C_E_PROFILE` -> `HL7C_E_SITE`;
  `HL7C_ENUM_PROFILE_ERROR` -> `HL7C_ENUM_SITE_ERROR`; the wording of `hl7c_extractor_create` (`site_json`). Values and layouts
  are unchanged.
- Renamed, the plan extractor (ISS-368): every `hl7c_extractor_*` -> `hl7c_parse_plan_extractor_*` (the handle type too).
- Added, the site (multi-output) extractor (ISS-358): `hl7c_parse_plan_extractor_open(site, outputs, n, &e)` (outputs: the site's
  bed kinds and `adt_event`, `patient_to_bed`, `message_unrouted`, `message_error`; NULL / 0 = all in `hl7c_session_take` order; an
  unknown or repeated name: `HL7C_E_RANGE`, position = its index), `_output_count`, `_output_name`,
  `_store_outputs(e, msg, len, source_offset, batches, &outcome)` (caller-provided batches, one per output, each of the output's
  record, none twice, else `HL7C_E_ARG` position 4; rejects and the outcome as `hl7c_session_add`), `_reset_stream`.
  `_free`, `_counter` (the keys of `hl7c_session_counter`), `_reset_report`, `_set_debug_log` serve both extractors; a plan-mode
  call on a site extractor and a site call on a plan extractor return `HL7C_E_ARG`, position 0. Python: `Extractor.open(site,
  outputs=None)`, `.outputs()`, `.store_outputs(message, batches, source_offset=0)`, `.reset_stream()`, `new_batch("<record>")`.
- Include path (ISS-384): `hl7core_c.h` includes `"hl7core/hl7core_schema.h"`, so a consumer needs only `-I<prefix>/include`
  (the build tree gets a copy of the generated header at that path); eval/tests/python/packaging compiles a consumer that way.
- Compat: `abi_compat_abi7`, `_surface`, `_detects_break`; `abi_compat_older_library_detection` refuses an ABI 6 stand-in library
  (every call of the old names is gone from an ABI 7 library).
- C++ headers only, the C ABI unchanged (ISS-392, owner 2026-11-19: a changelog note, not part of an ABI bump): the installed
  `hl7core/parse/sites/site.hpp` and `recipe.hpp` no longer include `<regex>`. `Matcher::re` and `Step::re` (`std::regex`) became
  `rx` (an index into the new `Site::regexes`, compiled patterns of the library's own matcher, an opaque `rx::Prog`), and `Step`
  gained `fmt` (the parsed replacement); `Resolver`'s private frame lost its `std::cmatch`. `regex_in_subset()` keeps its signature
  and now applies the full grammar of docs/PROFILES.md (Regular expressions). Code that used those members, or relied on these
  headers to pull in `<regex>` (or `<map>`, `<locale>` through it), must change; see docs/MIGRATION.md.
- Deprecated, removed in ABI 8 (ISS-409, owner 2026-11-19; the surface is unchanged, the declaration gains
  `HL7C_DEPRECATED("...")`, a function-like macro before `HL7C_API`: `[[deprecated]]` in C++, `__attribute__((deprecated))` in
  GNU C, `__declspec(deprecated)` in MSVC): `hl7c_split_buffer` and the `HL7C_SPLIT_*` defines (`HL7C_ENUM_SPLIT`, Python
  `_core.split_buffer`, `_core.split_names`, `Session.add_buffer` follow at ABI 8). Buffer splitting and MLLP framing left libhl7core:
  they are test, tool and benchmark support in `tools/io` (`hl7core_split`; C++ `hl7core::split_buffer`, C `hl7io_split_buffer`
  in `hl7core/io/split.h`, not installed, not exported). `hl7c_split_buffer` keeps its ABI 7 results through a frozen private copy,
  `cabi/src/split_abi7.cpp` (CON-010 exception until ABI 8). The tools/io splitter differs in MLLP (a frame also ends at the next
  0x0B; `ignored_bytes` and `unterminated_frames` counters) and in auto mode (MLLP only when the first non-whitespace byte is 0x0B).
  Python tests use `hl7core_testing.split_buffer` / `add_buffer`.

## ABI 6 (frozen at 5f; `HL7C_ABI_VERSION` 6; ISS-208, docs/API_REVIEW.md 5.2 R3, R9, R18, R19, R22)
53 -> 41 functions. Snapshot `core/tests/abi_surface.txt` re-pinned; compat baseline `core/tests/compat/abi6/` added.
- Removed, legacy rows (R3): `hl7c_rows` and `hl7c_rows_create`, `hl7c_rows_free`, `hl7c_rows_option`, `hl7c_rows_kind_name`,
  `hl7c_rows_error_name`, `hl7c_rows_batch_create`, `hl7c_extract_message`; `HL7C_ROWS_KIND_COUNT`, `HL7C_ROWS_PAT`,
  `HL7C_ROWS_BATCH_COUNT`, `HL7C_ROWS_OPT_*` (6). C++: `LegacyRowBuilder` and `hl7core/legacy_rows.hpp` deleted. Python:
  `hl7core.Rows` / `_core.Rows` removed; `hl7core.testing.compat` moved to the test tree as `eval/tests/python/hl7core_py/compat.py` (R19).
- Removed, the five legacy records (R18): ids 0..4 `adt_event`, `alarm`, `lab_result`, `numeric_sample`, `waveform_segment` (the
  `common` column group with `extras`; schema/*.yaml deleted). 12 -> 7 records.
- Renamed records (R18), renumbered from 0 by column group then name: `patient_adt_event` -> `adt_event` (0), `bed_alarm` ->
  `alarm` (1), `bed_numeric_sample` -> `numeric_sample` (2), `bed_waveform_segment` -> `waveform_segment` (3); `patient_to_bed` (4),
  `message_error` (5), `message_unrouted` (6) keep their names (ids were 9, 10, 11). Fixture digests (core/tests/digests.txt) and
  the conformance label `# take adt_event` changed accordingly.
- Renamed, records vs message kinds (R22): enum `hl7c_kind` -> `hl7c_record`, `HL7C_KIND_*` -> `HL7C_RECORD_*`,
  `HL7C_KIND_COUNT` -> `HL7C_RECORD_COUNT` (generated, `hl7core_schema.h`); `hl7c_kind_info.output` -> `.record`,
  `.schema_kind` -> `.record_id` (same layout; the struct keeps its name: it describes a profile message kind); profile YAML/JSON
  key `kinds.<k>.output` -> `kinds.<k>.record` (an `output` key is now `unknown_key`; profiles/vendor/ihe_pcd.yaml and the
  compiled profiles/site/emory.profile.json updated). Python: `kind_names` -> `record_names`, `KindBatch` -> `Records`
  (`KindBatch` kept as a deprecated alias for one release), `Records.schema_kind` -> `.record` and `KindInfo.output` -> `.record`
  (old names kept as deprecated properties). The profile's `kinds:`, `KindSpec` and `hl7c_profile_kind*` keep "kind".
- Renamed: `hl7c_code` -> `hl7c_result` (the `HL7C_OK` / `HL7C_E_*` enumerators are unchanged).
- One name enumeration (R9): `hl7c_kind_count`, `hl7c_kind_name`, `hl7c_bed_error_count`, `hl7c_bed_error_name` removed; added
  `const char* hl7c_enum_name(hl7c_enum_group group, uint32_t index)` with `hl7c_enum_group` {`HL7C_ENUM_RECORD`,
  `HL7C_ENUM_BED_ERROR`}: index 0.. until NULL; NULL for an unknown group or an index out of range. It is a plain value-return
  getter like the other name getters (`hl7c_profile_name`, ...): value-return getters are exempt from the one-status-style rule.
- One counter enumeration (R9): `hl7c_session_get_report`, `hl7c_session_report`, `hl7c_session_counter_count` and
  `HL7C_COUNTERS_*` (4) removed; `hl7c_session_counter(s, i, &name, &value)` enumerates every counter as "group.key" (`messages`,
  `numbers.*`, `rows.*`, `errors.*`, `time.*`, `patient_to_bed.*`) until `HL7C_E_RANGE`.
- One error style (R9): `hl7c_session_bed_kind` returns `hl7c_status` with the name in an out-parameter (was a NULL-returning
  `const char*`); every fallible call returns `hl7c_status`; `hl7c_session_add` / `hl7c_session_add_many` report a message's own
  problems in `hl7c_outcome`. The plain getters (`hl7c_batch_row_count`, `hl7c_batch_column_count`, `hl7c_profile_name`, `_zone`,
  `_kind_count`, `hl7c_session_bed_count`, `hl7c_enum_name`) keep their value returns (NULL / 0 for a bad handle or index):
  value-return getters are exempt from the one-status-style rule.
- One `take()` form (R9): `n` must be `bed_count + HL7C_SESSION_TAKE_FIXED` (4: adt_event, patient_to_bed, message_unrouted,
  message_error); the ABI 5 `bed_count + 2` form and `HL7C_SESSION_TAKE_MESSAGES` are gone.
- Framing (R17): `hl7c_session_add_buffer` removed (`hl7c_split_buffer` stays; Python `Session.add_buffer` = split + add).
- Added: `hl7c_session_add_many(s, msgs, lens, offsets, n, out)` (message i gets source_offset `offsets[i]`, as `hl7c_session_add`;
  `offsets` NULL: source_offset i; the glue bench, ISS-219, showed cffi needs a batch add; pybind `Session.add_list` now makes one
  add_many call with its real offsets); `hl7c_outcome.patient_to_bed` (observations stored by the message; replaces the per-message report read of
  `add_list`; `hl7c_outcome` grows 48 -> 56 bytes).
- Added, additive in ABI 6 without a bump (step 4, R4/R5, ISS-222..227; `abi_surface.txt` regenerated, `abi_compat_abi6*` unchanged):
  - `hl7c_extractor_counter(e, i, &name, &value)`: the plan extractor's named-counter enumeration (shape of `hl7c_session_counter`):
    `records`, `rows`, `typed`, `extras`, `undecoded`, `escaped_names`, `dict_full` (text-dictionary overflows, ISS-099), `numbers.{bad,first_too_wide_index,first_too_wide_pos,
    rounded,too_wide}`. `hl7c_report` and `hl7c_extractor_report` were removed by ISS-287 (see the end of this section).
  - `hl7c_profile_fixed_offset(p, &minutes)` (ISS-245; `abi_surface.txt` regenerated, pinned abi6 header unchanged): returns 1 and sets
    `*minutes` (east of UTC) for a fixed-offset profile zone, which `hl7c_profile_zone` reports as `""`; returns 0 (`*minutes` = 0) for a
    named zone, no zone, or NULL `p` / `minutes`. Python: `Profile.fixed_offset` (minutes or None); `format_time(zone="profile")` uses it.
  - `hl7c_enum_group` gains `HL7C_ENUM_PROFILE_ERROR` (2), `_TYPE` (3), `_ITEM_KIND` (4), `_SPLIT` (5), `_TAKE` (6: adt_event,
    patient_to_bed, message_unrouted, message_error) and `_TIME` (7: TimeErr 0..9, retired slots 7 and 8 return NULL: the one
    group with a gap).
  - Session counters gain `numbers.first_too_wide_index` / `numbers.first_too_wide_pos` (ISS-223; -1 when none; index = message
    ordinal since `reset_report`, pos = byte offset of the OBX-5 field in that message). Old clients ignore unknown names.
  - C++ only (outside the C snapshot): `BatchReport` holds `NumberCounts values` + `FirstTooWide first_too_wide` (was `rounded`,
    `too_wide`, `bad`, `first_too_wide_index`, `first_too_wide_pos`); `ValueCount`, `SnCount` derive from `NumberCounts`
    (`NumberCount` is an alias; new `hl7core/report.hpp`); `BedReport` counters are enum-indexed arrays (`errors`, `time`) and vectors
    (`rows`, by profile kind index), read through `for_each_counter(report, profile, fn)`; `BedErr`/`ProfileErr`/`TimeErr` come
    from X-macros; `BedOutputs::fixed()`.
- Behaviour only, no signature change (step 5a, ISS-229): `hl7c_extractor_bind` on a single nullable string column is now a whole-field
  text item (all repetitions; `""`, empty and absent -> null; UTF-8 validated; no plan lookup); before it was always null with the field
  in extras. A non-nullable string column or `ncols > 1` behaves as before. C++: `StoreBinding::Item` kind `text` (`first_rep`, `comp`) and
  `PlanExtractor::set_trusted_text`.
- Behaviour only, no signature change (step 5c, ISS-231): a second `hl7c_extractor_bind` on the same (segment, field) now forms a sibling
  group with the first: the field is decoded once, the plan's target picks the binding whose columns fit (else the first), the other binding
  gets null. Before, the second binding took the field's second occurrence (store_message) and the first its first. A single binding per
  field is unchanged. No caller in core/tests, core/tests/c, core/tests/compat, bindings/python, bench or tests/ binds a field twice.
  C++: `StoreBinding::Item::when` (`inexact`: raw-text sibling), widening into float columns inside sibling groups.
- Behaviour only, no signature change (step 5d, ISS-232; R25 rules in the extractor, `hl7c_extractor_*`; `hl7c_session_*` unchanged
  until 5e):
  - `""` (HL7 null) -> null for a typed binding at every level (whole field, repetition, component, list token; ISS-211): no longer
    counted `bad` and no longer in extras; counted `numbers.empty`, a counter added to the `hl7c_extractor_counter` enumeration (12
    counters, was 11; after `numbers.bad`). A `""` field no column takes stays text in extras, as before.
  - list<float32> bindings keep every token position (ISS-233): a bad, empty or `""` token is NaN (bad counted `bad`, its text in extras
    as before; empty / `""` counted `empty`). Before, bad tokens were dropped (later positions shifted) and empty ones skipped.
  - A numeric scalar (SI, NM-as-integer, double) bound to one float32/float64 column converts (Q3; inexact counts `rounded`) for every
    binding, not only sibling groups; before it was null + extras.
  - Escapes stay raw everywhere (Q1; no change). The C++ `decode_sn` / `SnValue` / `SnCount` helpers (cmp.hpp, not in the C header)
    were removed (ISS-215); SN goes through the `sn_cmp` plan.
  - SN.3 column and SN code tables (ISS-232, owner 2026-11-08; additive within unreleased ABI 6, no C signature change). The cmp target
    group is four columns: uint8 comparator, float32 SN.2, uint8 SN.3 separator (1 `-`, 2 `+`, 3 `/`, 4 `.`, 5 `:`; empty -> null, any
    other text -> null + `bad`, text kept in extras / the raw sibling), float32 SN.4; a three-column cmp group no longer fits (SN then
    falls back as with no group). New plan target `sn_sep` (index 16, a lone uint8 column). `hl7c_enum_group` gains
    `HL7C_ENUM_SN_COMPARATOR = 8` and `HL7C_ENUM_SN_SEPARATOR = 9` (the text by code, 0 = ""; out of range -> NULL); abi_surface.txt
    regenerated, and the pinned `core/tests/compat/abi6/hl7core_c.h` re-pinned from the live header (owner decision 2026-11-07
    exception: ABI 6 unreleased). Python: `_core.sn_comparator_names()`, `_core.sn_separator_names()`. C++ only:
    `RecordBatch::append_cmp` takes the separator (`std::optional<uint8_t>`) between the numbers.
  - Column type `HL7C_T_UINT32 = 14` (ISS-212, owner 2026-11-08; additive within unreleased ABI 6, no C signature change): appended to
    `hl7c_type` (schemagen; `hl7c_enum_name(HL7C_ENUM_TYPE, 14)` = "uint32", 4-byte values, `hl7c_batch_create_columns` accepts it).
    The integer NM field overrides are unsigned: 41 fields (spec length <= 4: counts, sequence numbers, sub-IDs, days, minutes, refills;
    plan `nm_u16`) store uint16 (were int16), ARQ-3, SCH-3, SPM-13 (plan `nm_u32`) store uint32 (were int32); a negative or out-of-range
    value is null + `bad`, its text kept in extras / the raw sibling. New plan target `uint32` (index 17) and engine `u32` (id 9, built
    again; it was dropped earlier in step 5d, never released). abi_surface.txt regenerated; the pinned
    `core/tests/compat/abi6/hl7core_schema.h` re-pinned (same exception). Python: numpy `uint32` columns. C++ only:
    `RecordBatch::append_u32`.
- Per-message warning counts (ISS-242, owner 2026-11-09 design, Q1-Q4 2026-11-13; additive within unreleased ABI 6): `hl7c_outcome` gains
  `int64_t warn[HL7C_WARN_COUNT]` (`HL7C_WARN_COUNT` 5) at the end: this message's `dropped_no_pid`, `pid_conflict`, `no_period`,
  `unknown` (unknown_kind) and `errors` (rejects) counts, names by `hl7c_enum_name(HL7C_ENUM_WARN = 10, i)`. `hl7c_enum_group` also
  gains `HL7C_ENUM_FAMILY = 11` ("bed", "adt", "patient": `hl7c_kind_info.family`). Filled by `hl7c_session_add` / `add_many`; no getter;
  `take` counts nothing. Core: `BedRowBuilder::Outcome` (and so `Session::Outcome`) holds `warn` and `patient_to_bed` (deltas of the
  report counters around each add, both engines); the wrapper only copies them. The reject set is a flag in the `BedErr` X-macro.
  abi_surface.txt regenerated; the pinned `core/tests/compat/abi6/hl7core_c.h` re-pinned (exception: ABI 6 unreleased). Python:
  `Outcome.warnings` (5-tuple) and `Outcomes.warnings` ((n, 5) int64 array), names from `_core.warn_names()`; `Session.add`,
  `add_many`, `add_list`, `add_buffer` warn (`Hl7CoreWarning`) once per call with that call's counts; `take` no longer warns.
- Behaviour only, no C signature change (ISS-267, DES-049; owner Q10 2026-11-12): offset-less times in a DST fold resolve from the MSH-7
  anchor per sender (raw MSH-3 + MSH-4), not from the visit order of one stream: `hl7c_session_*` and `hl7c_extractor_*` can give the
  other occurrence of a fold-hour time than before (canon fixtures unchanged: off every fold). New profile keys `tz.max_message_delay_minutes`,
  `tz.fold_anchor_window_minutes`, `tz.ambiguous_default`, `tz.sender_stats_half_life_hours` (docs/PROFILES.md). abi_surface.txt unchanged.
  C++ only: `TimeResolver` semantics replaced. It holds the message's anchor and a per-sender entry; the owner of a stream must call
  `begin_message(m)` once per message before its cells (idempotent: same MSH-7 + MSH-3/4 + MSH-10 is a no-op), and Session,
  BedRowBuilder and `PlanExtractor::begin(m)` (own stream; every store call) do. `resolve_inplace` is const and returns the deciding
  `Rule`; `begin_message` returns an `Anchor` outcome; `sticky()` is removed; `mark()`/`rollback()` replace copying the resolver to
  undo a message (reject, throw); `parse_text()` reuses the MSH-7 parse; `sender_stats()` reads a sender's learned delay and gap.
  `TimeParser` gains `fold_keys(L)`, `max_message_delay_minutes()`, `fold_anchor_window_minutes()`, `ambiguous_default_second()`,
  `sender_stats_half_life_hours()`.
- Behaviour only, no C signature change (ISS-268, DES-049 rule 5): a fold time with no usable MSH-7 anchor resolves from the
  message's OBR-7/OBR-8/OBX-14 content and the sender's content flag instead of always `ambiguous_default`; canon fixtures
  unchanged. abi_surface.txt unchanged. C++ API additions: `TimeResolver::resolve_cell(TimeValue&, std::string_view)` (non-const;
  rule 4, 5, 6; the engines call it instead of `resolve_inplace`); `Rule::content` (new enumerator before `unresolved`, which
  shifts from 3 to 4); `RoutingTable::time_roles()` with `TimeRole`/`TimeRoleKind` (start, end) and `RoutingSpec::roles`;
  `begin_message(const Message&)` now keeps the `Message` pointer, which must outlive the message's cells. File format: H7FE2 gains
  a role block (8-byte records after the blocks, before the SHA trailer; header u16@14 count, u32@44 offset); an older file reads
  as no roles. New profile keys: none.
- Added, additive in ABI 6 without a bump (ISS-269, DES-049; owner Q1-Q6 2026-11-13): `hl7c_session_set_debug_log` and
  `hl7c_extractor_set_debug_log` (a sink `void (*fn)(void* user, const char* line)` and `user`; `nullptr` off; `hl7c_status`, a NULL handle is
  `HL7C_E_ARG` position 0; one line per counted
  fold anomaly, no time value; format in docs/DESIGN.md). Five counters appended to `TimeCounter`: `fold_out_of_order`,
  `fold_ambiguous`, `fold_delay_not_learned`, `fold_end_before_start`, `fold_unresolved`; `hl7c_session_counter` reports them as
  `time.<name>`. Fix: `hl7c_extractor_counter` now reports `time.<name>` for every nonzero `TimeCounter`, appended last, sorted by name (before, `for_each_counter(BatchReport)`
  left out `BatchReport::time`, so an extractor never reported any `time.*` counter, `gap_shifted` and `fold_second` included).
  abi_surface.txt regenerated. C++ only: `TimeResolver::take_counts(std::uint64_t* time, std::size_t message_index)`
  and `set_debug_log` (also on Session, BedRowBuilder, PlanExtractor); `time_counter_name` is declared in `report.hpp`.
- Added, additive in ABI 6 without a bump (ISS-283, S3b; owner Q1-Q6 2026-11-14): the row-metadata item kinds of the extractor,
  `HL7C_ITEM_ROW_ORDINAL` 8, `HL7C_ITEM_ROW_SEGMENT` 9, `HL7C_ITEM_RECORD_OFFSET` 10, `HL7C_ITEM_RECORD_LENGTH` 11 (=
  `PlanExtractor::StoreBinding::Kind`, ISS-275): `hl7c_extractor_bind_kind` accepts them with ncols 1; columns int32 (row_ordinal 0..
  per store call, row_segment = the row's segment index or -1, record_length = len) and int64 (record_offset); another type is
  `HL7C_E_BINDING` at the column. `HL7C_ENUM_ITEM_KIND` names 0..11 (12, was 6): 6 "text" and 7 "fill" are named but not bindable
  (`HL7C_E_RANGE`, position = kind). New `hl7c_extractor_store(e, b, msg, len, row_segment, source_offset)`: row_segment NULL = one row
  per message, else per segment; source_offset goes to record_offset; `hl7c_extractor_store_message` /
  `_store_rows` were removed by ISS-287. len > INT32_MAX with a record_length binding: `HL7C_E_RANGE` position 3. The C++
  names record_offset / record_length are Session's source_offset / source_length. Python: `Extractor.store_message(batch, message,
  source_offset=0)`, `store_rows(batch, message, row_segment="OBX", source_offset=0)`; `_core.item_kind_names()` has 12 names.
  abi_surface.txt regenerated; `core/tests/compat/abi6` unchanged.
- Fix, no C signature change (ISS-284): Session (`hl7c_session_*`) stored source_length as an unchecked int32 cast of the message
  length (wrapped above 2 GiB). A length above INT32_MAX is now stored as INT32_MAX (clamped) and counted in `numbers.too_wide`
  (`numbers.first_too_wide_*`: that message, position 0). BedRowBuilder source_length (bed, ADT and message_error/unrouted rows) is clamped and counted the same way (`clamp_source_length`).
- ISS-241 (R11): no C ABI change. `Batch.extras_table` and `hl7core.HAS_EXTRAS_TABLE` left `hl7core._core` / `hl7core` (removed); the
  same pivot is the benchmark wrapper `hl7core_bench.segment_field_table(batch, col, segment, fields=None, row=-1)`, flag
  `hl7core_bench.HAS_SEGMENT_FIELD_TABLE`. Supersedes D3 (keep in the binding, renamed).
- ISS-240 (R11): no C ABI change. `_core.split_buffer` and `Session.add_buffer` scan the buffer once (was twice).
- ISS-243 (R12): no C ABI change. Python only: `Records` uses one Arrow path (`copy=True` casts to string/binary), `KindBatch` and
  the other R22 aliases are removed, `Outputs.patient_to_segment` is removed (was always empty); `hl7core` is split into
  `records.py`, `profile.py`, `session.py`.
- ISS-244 (R12): no C ABI change. Python only: `format_time` is vectorized (per-hour zone offsets), same values.
- Removed before the ABI 6 freeze (ISS-287, owner Q1/Q3 2026-11-14, API_REVIEW_2026-11-14 N5, N6; exception: ABI 6 unreleased;
  `abi_surface.txt` regenerated, `compat/abi6` re-pinned): `hl7c_extractor_report` and `struct hl7c_report` (use
  `hl7c_extractor_counter`), `hl7c_extractor_store_message` and `hl7c_extractor_store_rows` (use `hl7c_extractor_store`, row_segment
  NULL or e.g. "OBX", source_offset 0). `hl7c_batch_rows` renamed `hl7c_batch_row_count`. 46 -> 43 functions. Python is unchanged.
- Added, additive in ABI 6 without a bump (ISS-321, owner 2026-11-16; no C signature change): `hl7c_session_counter` gains
  `bad_utf8` (no group, appended last: earlier indexes unchanged): text cells with invalid UTF-8 stored as null (a derived channel
  name, header or Row text, ISS-306/322; plus the extractor's own `bad_utf8`). C++ `BedReport::bad_utf8`; Python `Report.bad_utf8`.
  Counted by `Session` only; `BedRowBuilder` (until 5f, ISS-235) reports 0.
- Behaviour only, no signature change (step 5 A, ISS-234, owner 2026-11-16): `hl7c_session_*` (and Python `Session`) run on the
  Session on PlanExtractor (`hl7core/session.hpp`), not `BedRowBuilder`. OBX-5 is typed by OBX-2 (the R25 rules of step 5d, now on
  the Session too): a type with no float target (DTM/TS/DT/DR/TM, CWE/CE, MO, SN, NA/NR/MA in a numeric row, ...) gives `value` null
  with OBX-5 in `value_text`; a `""` token is no value (`""~73` -> 73) and a `""` waveform sample is NaN with no `samples_text`;
  SI is uint16 (out of range: `value` null, raw text kept); `numbers.*` count only numeric types, every token. Each difference is a
  rule in core/tests/session_diff_test.cpp; `session.canon` regenerated (eval/tests/fixtures/conformance/README.md history).
- Renamed before the freeze (5f, ISS-235, owner Q10/B1; exception: ABI 6 unreleased; `abi_surface.txt` regenerated, `compat/abi6`
  re-pinned, same values): `HL7C_BED_OK`, `_UTF8`, `_PARSE`, `_MULTIPLE_MSH`, `_UNKNOWN_KIND`, `_MISSING_PID` -> `HL7C_SESSION_OK`,
  `HL7C_SESSION_UTF8`, `HL7C_SESSION_PARSE`, `HL7C_SESSION_MULTIPLE_MSH`, `HL7C_SESSION_UNKNOWN_KIND`, `HL7C_SESSION_MISSING_PID`;
  enum group `HL7C_ENUM_BED_ERROR` -> `HL7C_ENUM_SESSION_ERROR` (value 1). Python: `_core.bed_error_names` ->
  `_core.session_error_names` (the public `hl7core.Session` API is unchanged). C++: `BedRowBuilder` and `hl7core/bed_rows.hpp`
  deleted (Session is the one engine; its shared types are in `hl7core/session.hpp`); `BedOptions`, `BedOutputs`, `BedReport`,
  `BedErr`, `BedFixedOutput`, `kBedFixedOutputs`, `kBedErrCount`, `bed_err_name`, `bed_err_is_reject` -> `SessionOptions`,
  `SessionOutputs`, `SessionReport`, `SessionErr`, `SessionFixedOutput`, `kSessionFixedOutputs`, `kSessionErrCount`,
  `session_err_name`, `session_err_is_reject`; `Session::Outcome` is Session's own; `SessionOutputs::find` removed; the
  `NumberCount` alias removed (use `NumberCounts`, ISS-087); `time_counter_name` defined in time.cpp.
- **ABI 6 frozen** (5f, ISS-235, owner A2 2026-11-15): from here on a removal or change needs an `HL7C_ABI_VERSION` bump; additive
  items only, recorded here (compat/abi6/README.md: no further exception).
- **`HL7C_API` export macro** (ISS-312 follow-up, no ABI change): on Windows `__declspec(dllexport)` while building libhl7core-c
  (`HL7C_BUILDING_SHARED`), `__declspec(dllimport)` for consumers of `hl7core::hl7core_c_shared` (`HL7C_SHARED`), empty for the static
  library; macOS hides non-`_hl7c_*` symbols with an exported-symbols list. Linux unchanged. macOS/Windows untested.

## ABI 5 (`HL7C_ABI_VERSION` 5)
- Added (ABI 4 -> 5): bed-centric sessions `hl7c_session_*`, `hl7c_profile_*`, `hl7c_bed_error_*` (ISS-132, REQ-068).
- Added, additive items kept in ABI 5 without a bump: `patient_to_bed` and counters (ISS-145), unrouted/error outputs (ISS-146),
  scan calls `hl7c_scan_messages`/`hl7c_scan_buffer` (ISS-157) and the pure tokenize mode `HL7C_SCAN_TOKENIZE_PURE` (ISS-180).
- Removed, no version bump (ABI 5 not declared stable):
  - `hl7c_fixture_batch` (ISS-182): test support, now `hl7core_testing` (`hl7core/testing/fixtures_c.h`), Python `hl7core_testing.fixture_batch`.
  - `hl7c_scan_messages`, `hl7c_scan_buffer`, the `HL7C_SCAN_*` modes and the counts struct (ISS-184): benchmark component
    `hl7core_bench_c` (`hl7core/bench/scan_c.h`), Python `hl7core_bench`; same names and behavior, only the header and library moved.

- ISS-201 (run C step 1): no signature or struct change; `hl7c_extractor_create(profile_json)` now also routes plans by the profile's
  `value_rules` (none: behavior unchanged). Behavior-only, additive; `HL7C_ABI_VERSION` not bumped (owner decision 2026-10-31).
- ISS-181: no C ABI change. `Batch.extras_table` / `Batch.extras_numbers` / `Batch.extras_epoch_ns` are pybind-only (bulk selection / numeric decode over the existing
  `hl7c_column_*` accessors of an extras column); surface snapshot unchanged, no version bump.
- ISS-193 / ISS-194: no C ABI change. `Batch.extras_numbers`, `Batch.extras_epoch_ns` and `HAS_EXTRAS_EPOCH` left `hl7core._core` / `hl7core` (removed; the
  benchmark number rule `decimal_token` and epoch rule `epoch_token` are deleted); the benchmark wrappers are `hl7core_bench.extras_numbers` (core
  `decode_numbers_f64`) and `hl7core_bench.extras_epoch_ns` (core `TimeParser`), with `HAS_EXTRAS_NUMBERS` / `HAS_EXTRAS_EPOCH` there; `hl7core.HAS_EXTRAS_TABLE` now covers `extras_table` only (both
  removed by ISS-241, ABI 6).

## ABI 4
- Legacy rows `hl7c_rows_*` (ISS-107, REQ-068).
