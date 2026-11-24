# ADT state redesign: implementation plan (2026-11-24; owner decisions of 2026-11-24 applied)

Plan only; no code. Turns the settled, prototyped design into ordered items. Serves REQ-079 (changes), REQ-080 (merges).
Sources: `.frugal/plans/adt-mrg.md` (`mrg`), `.frugal/plans/adt-prune.md` (`prune`), `.frugal/plans/adt-end-row.md` (`endrow`), the
prototype report `.claude/worktrees/agent-a4fb60c65e4e5ca57/build/agent-report.md` (`r5`; round-4 table in its appendix), the
prototype tree in that worktree (`proto`; `build/meas/adt-proto2/variants/e0.patch` = round-4 NU-hyb+SC, `e2.patch` = final).
Items file: `.frugal/plans/adt-state-redesign-items.json` (18 items).

Terms (one per concept): **entity** = a patient, visit or account; **identity** = an entity's 128-bit key; **slot** = its 32-bit
internal index; **name** = one ID text; **group** = an entity with two or more names; **placement** = the state's record of an open
stay (one visit, one bed); **closing row** = a row with change 2 or 4; **sweep** = one pruning pass; **pin** = a stored hash or count
a test compares with; **E0 / E2** = the prototype variants (E0: the state core with today's rows; E2: the final rows);
**visit ID rule** = the first source of the site's `options.visit_id_sources` that the message sends.

## 0. Resolved decisions (owner 2026-11-24, unless marked)

| # | Point | Decision | Where in the plan |
|---|---|---|---|
| X1 | The state core cannot give byte-identical rows on all 9 corpus files (visit keys change the 3 `synth_visits` files: HEAD -> E0 rows 187 -> 193, 756 -> 721, 187 -> 142) | accepted: the 6 `synth` / `synth_stays` files identical to HEAD; the 3 `synth_visits` files equal to the prototype E0 dump; the lead reviews that diff | stage 1 gate |
| X2 | Extent of the rename | everywhere, C API included: `HL7C_SESSION_NO_VISIT_TO_BED`, `hl7c_outcome.visit_to_bed`, Python, docs, DDL. `HL7C_ABI_VERSION` 8 -> 9 with a `compat/abi9` baseline, in the same ABI step as the record change | `$rowschema` |
| X3 | `visit_id` would mean two things | option (a): every record's `visit_id` (`adt_event`, the bed records, `visit_to_bed`) follows the visit ID rule, default PV1-19 then PID-18. In the stage 2 ABI step, one re-pin | new item `$visitid`; section 1, "What `$visitid` changes" |
| X4 | D17 / D18 are named in `r5:121` only | carried forward as written there: "Round-4 decisions (hybrid keys, `visit_id_sources`, D16 removed, D17/D18)", defined by `r4-*.patch`. Stage 1 ports E0, which contains them; equality with the E0 dump is their check | stage 1 gate |
| X5 | Patches, dumps and the driver exist only in the prototype worktree's untracked `build/` | worktree `agent-a4fb60c65e4e5ca57` is kept until stage 2 is committed. Before it is removed the lead copies `build/meas/adt-proto2/mstat.py` to the main checkout's `build/meas/adt-proto2/` (untracked; stage 4 uses it) | section 6 |
| X6 | `prune` assumed hash-map keys; round 4 chose slots | plan: the sweep also frees slots, the placeholder visit's slot and the placeholder memo | `$prune` |
| X7 | Seed rule | frozen as prototyped (`proto` `core/parse/hash128.hpp:38-82`): identity = MurmurHash3_x64_128(the bytes of the ID text, seed) with seed = `0x686c37636f726531` ("hl7core1") + kind, used for both h1 and h2; kind: patient 1, visit 2, account 3, bed 4, raw location 5, placeholder 6; 8-byte blocks read little-endian on every platform; the key is (lo = h1, hi = h2). The ID text is the one the state interns (PID-3 after recipe `pid_3`, PID-18 after `pid_18`, PV1-19.1). Changing any of this changes every persisted identity | `$keys` (test vector) |
| X8 | A44 selects placements by account | kept as prototyped; A35 / A41 never touch placements | `$merges` |
| X9 | Placements: a hash map keyed by visit slot (prototype), not a slot vector | plan: follow the prototype (measured) | `$visits` |
| X10 | `mrg` 3.1 / 3.2 are superseded | plan: a note at the top of `mrg` | `$a13doc` |
| X11 | ISS-489 is a cost task | plan: umbrella for the state core and `$pin` only; row, pruning and bug items under REQ-079 / REQ-080 | section 3 |
| X12 | Stages 1 and 2 are one rewrite / one re-pin | plan: one commit per stage; items are separately testable, not separately landable | section 1 |
| X13 | Own decisions | accepted: counters `visit_to_bed.unit_displaced` and `visit_to_bed.end_by_bed`; command file `eval/perf/adt_corpus.cmd` | `$end4`, `$a03`, `$pin` |
| X14 | REQ-079 / ISS-496 said `patient_to_bed` | resolved: the lead updated REQ-079 (title and body) and ISS-496 / ISS-497 (decision notes) | - |
| X15 | Two prototype files were appended by shell redirect | plan: port by Edit/Write, never apply the patch blindly | stages 1, 2 |

New points found while applying X3 (not owner-decided; the plan's default is taken without a stop, see section 7):

| # | What / where | Impact | Default |
|---|---|---|---|
| N1 | The decision cites `common.yaml:63` (PID-18 else PV1-19), which is `patient_common` (`visit_to_bed` only). The bed records' `visit_id` is `common.yaml:20`: PV1-19 only. `adt_event.visit_id` is PID-18 else PV1-19 (`adt_event.yaml:10`, `extract_site.cpp:944`) | under the default rule a bed row with an empty PV1-19 gains PID-18 (new value where it was null); an `adt_event` row that sends both flips from PID-18 to PV1-19 | apply the rule to all three as decided; values change, row counts do not |
| N2 | Same rule is not the same value after a merge: `visit_to_bed.visit_id` is the surviving ID; `adt_event` (faithful log, REQ-078) and the bed records carry the ID as sent | a join on `visit_id` still needs the merge rows (`prior_visit_id`) once a visit was merged or renamed | as sent on `adt_event` and bed records (a state lookup per bed row is not built); documented in `$a13doc`. Offered: surviving ID on bed rows |
| N3 | The legacy baseline (hl7lite) uses PID-18 else PV1-19 (differential tests, `eval/tests/python/hl7core_py/compat.py`) | differential expectations change under the default rule | the differential harness sets `visit_id_sources: ["PID-18","PV1-19"]` in the site it builds where it checks parity; where it uses a shipped site, a divergence entry in `docs/HL7LITE_HL7CORE_DIVERGENCES.md`. `profiles/sites/emory.yaml` is not changed (it takes the default) |
| N4 | `$visitid` changes the meaning of `visit_id` with no layout change | consumers cannot see it from the columns | bump `record_version`: `adt_event` 4 -> 5, `numeric_sample` 3 -> 4, `alarm` 2 -> 3, `waveform_segment` 2 -> 3 (same ABI step) |
| N5 | The Stop hook runs `frugal test --changed`; between the rename and the re-pin the pin tests fail | a stage-2 agent that stops in between is blocked | one agent does stage 2 end to end (section 1) |
| N6 | Re-pinning uses an environment prefix (`HL7CORE_UPDATE_HASHES=1 ...`), which the command rules do not let an agent run | a prompt nobody answers | `$pin` adds build target `adt_pins_update` (as `abi_surface_update`); section 7 |

## 1. Stages

Order: pin -> state core -> row/ABI step -> pruning and consumer items -> gates. "Agents" = code agents in flight (limit 4).

| Stage | Items (in order) | Commit | Agents | Parallel with |
|---|---|---|---|---|
| 0 pin | `$pin` | 1 | 1 (cheap) | registering the items |
| 1 state core | `$keys`, `$visits`, `$merges`, `$undo`, `$shortcut` | 1 (X12) | 1 (strong or mid) | nothing: all in `core/parse/adt_state.*` |
| 2 row/ABI step | `$rowschema`, `$visitid`, `$end4`, `$conflict`, `$mergerows`, `$stale`, `$a03`, `$twoids`, `$invariant` | 1 (X12) | 1 (mid), end to end (N5) | nothing: the rename touches every file the others need |
| 3 after the rows | `$prune`; `$join`; `$a13doc` | 3 | 3, own worktrees, disjoint files | each other. `.frugal/impact.json` lines are reported to the lead, not edited |
| 4 gates | none (closes ISS-489) | results file | lead | nothing (timing is exclusive) |

### Stage 0: `$pin`
Lands the corpus row pin at HEAD, before any state change, so stage 1 has a baseline in the suite: test `[adt_corpus]` (hash of the
`patient_to_bed` rows, the `adt_event` rows and the counters over the 9 corpus files), the row dump `[adt_dump]`, ctest
`core:adt_corpus_rows` (label slow), the command file `eval/perf/adt_corpus.cmd`, and the build target `adt_pins_update` (N6).
Port from `proto` `perf_hash_test.cpp:145-232`.

### Stage 1: state core behind today's rows
Record `patient_to_bed`, record_version 3, 25 columns, change codes 0-3: unchanged. Port E0 (it holds the round-4 decisions,
X4) with the build switches removed (`HL7CORE_ADT_SEQ`, `HL7CORE_ADT_HYB`, `HL7CORE_ADT_SC`: only hybrid keys + shortcut remain)
and the prototype-only members removed (`AdtState::last`, `sizes()`, `prune_patient`, `patient_slot`, `patient_ident`,
`unit_only_beds`; `Stats` becomes test access).

| Item | Content | Decisions covered |
|---|---|---|
| `$keys` | identity per X7; slot per entity, slot-indexed vectors, free list per kind; name tables per kind (ID text -> key, key -> current surviving ID) replacing the alias chains and `root()`; bed cache (recipe input + separators -> bed key); a unit-only location is default bed "0" and displaces like any bed | keys; name tables; beds; X7 |
| `$visits` | placements visit -> Entry and the bed -> visit index; one visit, one bed; account tracked; `options.visit_id_sources` (default `["PV1-19","PID-18"]`), in this stage for the state only; a visit-less message uses the patient's placement in that bed, else its only open placement, else a placeholder | placements; visit ID; placeholders; X9 |
| `$merges` | merges follow the MRG direction: patient merge with both in beds (survivor keeps its bed, `merge_conflict`), only the prior in a bed (its visits move), visit merge (survivor keeps its bed), account merge never touches placements, D15 (a PID-18 visit follows the surviving account's names), placeholder dropped or moved at merges, rows carry the surviving ID; A44 as prototyped | merges; D15; X8 |
| `$undo` | undo copy of the entries a message touches; rollback allocates nothing and cannot throw | rollback |
| `$shortcut` | a message that changes nothing skips the name-table lookups; never hides a merge, an ID change or a new visit | no-change shortcut |

Stage gate (X1): `[adt_corpus]` pins of the 6 `synth` / `synth_stays` files unchanged from `$pin`; the 3 `synth_visits` row dumps
byte-equal to `proto` `dump/E0`, then re-pinned (the lead reviews the diff to HEAD against `rowdiff-visits-r3.txt`);
`[bed_rows]` green including fault injection and the 0-allocation revert; instruction screen (section 2).

### Stage 2: the row/ABI step (one ABI version, one regeneration, one re-pin)
`patient_to_bed` v3 -> `visit_to_bed` v4, 27 columns (`start_time_ns` and `prior_visit_id` appended, both nullable);
`HL7C_ABI_VERSION` 8 -> 9; `visit_id` by the visit ID rule in every record. One agent, in item order, in one worktree; it stops
only after `$invariant` (N5). The single committed pin change is made by `$invariant`.

| Item | Content | Finding / decision |
|---|---|---|
| `$rowschema` | the rename everywhere (X2; `frugal rename` where it applies); record_version 4; columns `start_time_ns`, `prior_visit_id`; `change` doc gains 4; ABI 9 and the `compat/abi9` baseline; regenerated schema, DDL, `abi_surface.txt`; `docs/ABI_CHANGES.md` entry | rename; one ABI step; Q9; X2 |
| `$visitid` | `visit_id` of `adt_event`, `numeric_sample`, `alarm`, `waveform_segment` and `visit_to_bed` follows the visit ID rule; record_version bumps (N4); differential harness (N3) | X3 (a); N1-N4 |
| `$end4` | change 4 = end, inferred: displacement, a visit seen under another patient, merge conflicts; A03/A11 stay 2; `start_time_ns` on closing rows (2 and 4) from the placement's time; counter `unit_displaced` | G3; Q1; Q3 (E2); Q7; X13 |
| `$conflict` | each merge conflict (patient merge, visit merge, A44 placeholder conflict) writes the end row first (change 4, the IDs its start row carried, its own stored bed), then the merge row with `prior_bed_raw` null | G1; Q2 |
| `$mergerows` | `prior_visit_id` on visit-merge rows; G11: a placeholder re-keyed to a real visit writes a merge row; G12: the D15 rename writes a merge row | G11; G12; G1 remainder |
| `$stale` | a displacing observation older than the occupant's placement, from the same source, is stale: no row, no state change, counted `stale` | G4; Q4 |
| `$a03` | an A03/A11 whose visit has no placement ends the patient's placement in the PV1-3 bed (change 2), counted `end_by_bed` | G7; Q6; X13 |
| `$twoids` | a bed message whose PID ID and OBX ID differ makes one placement (two names), not two | G9; Q8 |
| `$invariant` | test `[adt_replay]`: replaying the emitted rows gives exactly the state's open placements on all 9 corpus files, with 0 fallbacks (no implicit re-key, no implicit rename, no match by bed text); each closing row's `start_time_ns` equals its start/move row's `time_ns`. Then the one re-pin | the row rule; acceptance check |

The rule the stage establishes: every stay that ends gets exactly one closing row carrying its start row's `visit_id`.

What `$visitid` changes (values only; no row is added or removed, so every row count stays):
- Golden files: `eval/tests/core/digests.txt` (lines of `adt_event`, `numeric_sample`, `alarm`, `waveform_segment`; the
  `patient_to_bed` line is replaced by `visit_to_bed` anyway), `eval/tests/core/perf_hashes.txt` (the same kinds, where a slice has
  an empty PV1-19 with PID-18, or both sent on an ADT message), `eval/tests/core/adt_corpus_hashes.txt` (the 9 `adt_event` lines;
  the `visit_to_bed` lines change through the other items), `eval/tests/fixtures/conformance/expected/session.canon`.
- Expectations in tests: `eval/tests/core/session_test.cpp` (ADT cases that send PID-18 and PV1-19),
  `eval/tests/python/hl7core_py/test_session.py`, `eval/tests/python/differential/test_baseline_dv.py`,
  `eval/tests/python/differential/test_app_parity.py` (through the harness, N3).
- Generated: the schema header, `records.hpp`, `schema.json`, DDL column comments (`postgres.sql`, `cql.cql`).
- Benchmark and gate counts: none. `visit_to_bed` row counts change through `$conflict` (+9 on `synth_visits` adt, +4 on mixed)
  and `$mergerows`, not through `$visitid`. Equivalence checks of `run_bench.py` compare record counts and lexical counts, not
  `visit_id` text. If a ledger test pins a content hash of hl7core rows, `$invariant` re-pins it in the same pass and reports it.

Stage gate: `[adt_replay]` passes; row diff to `proto` `dump/E2` explained mechanically (every differing message has a merge row
with `prior_visit_id`, or one of the counters `stale`, `end_by_bed`, `pid_conflict` counted it; anything else stops the run);
precheck and `frugal test --changed` green; packaging test (`frugal test --cmd-file eval/perf/packaging_test.cmd`); instruction
screen (section 2).

### Stage 3: pruning and the consumer items (parallel, disjoint files)

| Item | Content | Files only this agent edits |
|---|---|---|
| `$prune` | sweep between messages (in `mark()`, after `commit()`): drops single entities with no open placement, emptied keys, unpinned raw names; never a group; trigger: the name table has doubled (factor 2, fixed), no size limit; frees slots and the placeholder memo (X6); P2 (collision chain without tombstone), P3 (emptied key left by `remap`) | `core/parse/adt_state.hpp`, `core/parse/adt_state.cpp`, `eval/tests/core/session_test.cpp` |
| `$join` | `join.py` honours move rows (a moved visit leaves the old bed) and change 4 | `eval/tests/support/python/hl7core_testing/join.py`, `eval/tests/python/hl7core_py/test_testing.py` |
| `$a13doc` | the consumer rule on `event_code` for A13 / A12 (documented only), the `visit_id` note (N2), the superseded note in `mrg` (X10) | `docs/HL7CORE_PY.md`, `docs/GLOSSARY.md`, `.frugal/plans/adt-mrg.md` |

Persistence itself is ISS-496, not this plan; `$prune` only fixes what must be persisted (merge groups and open placements).

## 2. Measurement gates

Driver and rows as round 4 (`mstat.py`, X5; 3 sets x {vitals20, mixed} x {new g100, new g1} = 12 rows; Release, calibration
off). Profile before building anything for speed.

| When | Gate | Pass |
|---|---|---|
| after stage 1 | instruction screen: one `perf stat -e instructions:u` pass, 12 rows, against the NU-hyb+SC column (`r5:106-119`, e.g. synth vitals20 new g100 39,027; stays 27,437; visits 28,087) | every row within +0.2% of NU-hyb+SC; synth rows below HEAD (41,764 on that row) |
| after stage 2 | instruction screen against the E2 column (`r5:60-73`, e.g. 39,338 / 27,436 / 28,094) | every row within +0.2% of E2. `$visitid` adds one select per message header on bed rows; if a row fails, profile before any change |
| after `$prune` | instruction screen against the stage-2 numbers; plus `prune` section 4: longest single sweep, table sizes after each corpus | within +0.2%; name-table size bounded by 2 x (pinned + group names) |
| once, after stage 3 | stage-end ASan: `eval/perf/test_matrix.sh stage` and the slow ctests (`frugal test --cmd-file eval/perf/slow_ctest.cmd`, which include `core:adt_corpus_rows` and `core:adt_replay`) | clean |
| once, at the end | Fable-model review of the code base (phase rule), saved under `docs/reviews/`; then the quiet-machine timing block: 9-run cycles, exclusive, the same 12 rows, HEAD-before vs final; results file as for round t3 | cycles within spread of E2 or better; recorded for ISS-489 |

The cycle gate runs only if an instruction screen fails its threshold in the wrong direction. Real feed (owner, command line,
counts only; not waited for): `displaced`, `unit_displaced`, `merge_conflict`, `stale`, `end_by_bed`, null-time closing rows,
merges per day.

## 3. Trace map

OBJ-001 > CAP-003 (typed records) > REQ-079 (changes), REQ-080 (merges). Each item has one parent.

| Ref | Title (short) | part_of | Stage |
|---|---|---|---|
| `$pin` | corpus row pin at HEAD | ISS-489 | 0 |
| `$keys` | identities, slots, name tables, bed cache | ISS-489 | 1 |
| `$visits` | visit-keyed placements, `visit_id_sources`, placeholders | ISS-489 | 1 |
| `$merges` | merges on the name tables, D15 | REQ-080 | 1 |
| `$undo` | undo copy, rollback without allocation | ISS-489 | 1 |
| `$shortcut` | no-change shortcut | ISS-489 | 1 |
| `$rowschema` | `visit_to_bed` v4: rename, two columns, ABI 9 | REQ-079 | 2 |
| `$visitid` | every record's `visit_id` follows `visit_id_sources` | REQ-079 | 2 |
| `$end4` | change 4 and `start_time_ns` | REQ-079 | 2 |
| `$conflict` | merge conflict: end row, then merge row | REQ-080 | 2 |
| `$mergerows` | `prior_visit_id`; merge rows for G11, G12 | REQ-080 | 2 |
| `$stale` | G4 stale displacing message | REQ-079 | 2 |
| `$a03` | G7 A03 fallback to the PV1-3 bed | REQ-079 | 2 |
| `$twoids` | G9 one placement for two IDs | REQ-079 | 2 |
| `$invariant` | replay invariant test; the one re-pin | REQ-079 | 2 |
| `$prune` | sweep, P2, P3 | REQ-079 | 3 |
| `$join` | G2 `join.py` move rows and code 4 | REQ-079 | 3 |
| `$a13doc` | G6 / A13 consumer rule on `event_code`, documentation only | REQ-079 | 3 |

Constraints, not parents: ISS-465 (rollback rule), ISS-499 (time debug sink inside the rollback), ISS-476 / ISS-477 (the code being
replaced), REQ-078 (`adt_event` stays a faithful log: N2). Not in this plan: ISS-496 (persistence, rebuild), ISS-497 (canonical
IDs, group eviction), G8 (null-time closing rows: counted only), G10 (restart: ISS-496). Markers: `frugal: REQ-079` / `REQ-080`
stay on `AdtState`, `observe`, `merge_patient`, `put_p2b` (renamed), each new item ID on its symbol, `frugal: verifies <ID>` on
each test case.

## 4. Notes for ISS-496 / ISS-497 (follow-ups; not items here)

- **Source identity.** The identity (X7) hashes the ID text under the kind's seed. It does not include the assigning authority
  or the feed: two sites that reuse an ID text share an identity. Decide what joins the hashed text (CX authority, site name)
  before any identity is persisted; after that the rule is frozen.
- **Two load methods and the resume position.** (a) Replay from rows: open placements = `visit_to_bed` rows not yet closed, which
  is exact only because of `$invariant`; groups come from the merge rows (`prior_patient_id`, `prior_visit_id`) and `adt_event`
  MRG columns. (b) Snapshot: the merge groups and the open placements only (owner Q4, `prune`). Either needs the position of the
  last applied message (`source_offset` / `control_id`) stored with it, so the stream resumes after it and not before; the
  stale rule covers a replayed tail only within one source.
- **Shared ID tables.** Single entities are never persisted; a feed prunes only its in-memory copy and never deletes shared rows.
  "Not in memory" means "single entity" only while every group is in memory (`prune` section 3, Q3).
- **Cross-feed merge ordering.** A merge made by one feed after another feed loaded is unseen by that feed (reload on a miss, a
  notice, or one writer: open, `prune` Q3). Two feeds merging in opposite directions need an order (by message time or by one
  writer) before the tables are shared.
- Open measurements (owner, real feed): merges per day and how long after a merge a prior ID is still named (`prune` Q2).

## 5. Edit scope

Stage 0 (`$pin`): `eval/tests/core/perf_hash_test.cpp`, `eval/tests/core/CMakeLists.txt`, `eval/tests/core/adt_corpus_hashes.txt`
(new), `eval/perf/adt_corpus.cmd` (new), `.frugal/impact.json`.

Stage 1: `core/parse/adt_state.hpp`, `core/parse/adt_state.cpp`, `core/parse/hash128.hpp` (new), `core/parse/extract_site.cpp`,
`core/parse/sites/include/hl7core/parse/sites/site.hpp`, `core/parse/sites/site.cpp`, `docs/PROFILES.md`,
`eval/tests/core/session_test.cpp`, `eval/tests/python/differential/test_baseline_dv.py`, `eval/tests/core/adt_corpus_hashes.txt`,
`eval/tests/core/perf_hashes.txt`, `.frugal/impact.json`.

Stage 2, behaviour: `core/parse/adt_state.hpp`, `core/parse/adt_state.cpp`, `core/parse/extract_site.cpp`,
`core/parse/include/hl7core/parse/site_types.hpp`, `eval/tests/core/session_test.cpp`, `eval/tests/core/perf_hash_test.cpp`,
`eval/tests/core/CMakeLists.txt`, `eval/tests/core/capi_test.cpp`, `eval/tests/python/hl7core_py/test_session.py`,
`eval/tests/python/differential/test_baseline_dv.py`, `eval/tests/python/differential/_harness.py`.

Stage 2, `$visitid` (beyond the files above): `profiles/records/common.yaml`, `profiles/records/adt_event.yaml`,
`profiles/records/numeric_sample.yaml`, `profiles/records/alarm.yaml`, `profiles/records/waveform_segment.yaml`,
`core/parse/sites/include/hl7core/parse/sites/site.hpp`, `docs/PROFILES.md`, `docs/HL7CORE_PY.md`,
`docs/HL7LITE_HL7CORE_DIVERGENCES.md`, `docs/MIGRATION.md`, `docs/ABI_CHANGES.md`,
`eval/tests/python/differential/test_app_parity.py`, `eval/tests/python/differential/_ref_runner.py`,
`eval/tests/python/hl7core_py/compat.py`.

Stage 2, rename and schema (X2): `profiles/records/patient_to_bed.yaml` (moved with `git mv` to
`profiles/records/visit_to_bed.yaml`), `profiles/records/common.yaml`,
`core/generated/records/include/hl7core/generated/records/hl7core_schema.h`,
`core/generated/records/include/hl7core/generated/records/records.hpp`,
`core/generated/records/include/hl7core/generated/records/schema.json`, `tools/pipeline/ddl/postgres.sql`,
`tools/pipeline/ddl/cql.cql`, `cabi/include/hl7core/cabi/hl7core_c.h`, `cabi/src/c_api.cpp`,
`core/parse/include/hl7core/parse/extract.hpp`, `core/parse/include/hl7core/parse/session.hpp`, `core/parse/session.cpp`,
`core/parse/session_cold.cpp`, `core/parse/extract_named.cpp`, `bindings/python/src/bindings.cpp`,
`bindings/python/hl7core/session.py`, `eval/tests/core/abi_surface.txt`, `eval/tests/core/abi_surface_test.cpp`,
`eval/tests/core/batch_test.cpp`, `eval/tests/core/extract_test.cpp`, `eval/tests/core/c/conformance_client.c`,
`eval/tests/core/conformance/conformance_test.cpp`, `eval/tests/core/digests.txt`,
`eval/tests/fixtures/conformance/expected/session.canon`, `eval/tests/fixtures/conformance/README.md`,
`eval/tests/bindings/python/test_abi.py`, `eval/tests/bindings/python/test_conformance.py`,
`eval/tests/python/differential/test_app_parity.py`, `eval/tests/python/hl7core_py/compat.py`,
`eval/tests/python/hl7core_py/test_testing.py`, `eval/tests/python/hl7core_py/test_threading.py`,
`eval/tests/support/python/hl7core_testing/files.py`, `eval/tests/support/python/hl7core_testing/join.py`,
`eval/tests/support/python/hl7core_testing/parquet.py`, `eval/benches/run_bench.py`, `eval/benches/glue/c_ref.c`,
`eval/benches/glue/cffi_glue.py`, `eval/benches/runners/hl7core/hl7core_runner.cpp`, `eval/benches/tests/test_bench_group.py`,
`eval/benches/tests/test_bench_ledger_run.py`, `docs/ABI_CHANGES.md`, `docs/HL7CORE_PY.md`, `docs/GLOSSARY.md`, `docs/PROFILES.md`,
`docs/MIGRATION.md`, `docs/EXTRACT_WIRING.md`, `docs/HL7LITE_HL7CORE_DIVERGENCES.md`, `.frugal/impact.json`;
`eval/tests/core/compat/abi9/README.md`, `eval/tests/core/compat/abi9/compat_client.c`, `eval/tests/core/compat/abi9/detect_client.c`,
`eval/tests/core/compat/abi9/older_lib_shim.c`, `eval/tests/core/compat/abi9/stand_ins.cmake`,
`eval/tests/core/compat/abi9/hl7core_c.h`, `eval/tests/core/compat/abi9/hl7core/generated/records/hl7core_schema.h` (all new).
Not renamed: the frozen `eval/tests/core/compat/abi5` .. `abi8`, `docs/API_REVIEW.md`, `docs/API_REVIEW_2026-11-14.md`,
`docs/HL7CORE_REVIEW.md`, `docs/history/`, `docs/reviews/`, older `.frugal/plans/`, `.frugal/items/` (history).

Stage 3: `$prune`: `core/parse/adt_state.hpp`, `core/parse/adt_state.cpp`, `eval/tests/core/session_test.cpp`. `$join`:
`eval/tests/support/python/hl7core_testing/join.py`, `eval/tests/python/hl7core_py/test_testing.py`. `$a13doc`: `docs/HL7CORE_PY.md`,
`docs/GLOSSARY.md`, `.frugal/plans/adt-mrg.md`.

Stage 4: `docs/reviews/` (the review file, new) and the timing results file; no source file.

## 6. Build sequence

1. Items registered with `frugal-capture` (`frugal items apply` dry run, confirm, `--apply`) and approved (section 7, U1).
2. Stage 0: `$pin`; commit.
3. Stage 1 in one worktree; stage gate; instruction screen; one commit.
4. Stage 2, one agent, `$rowschema` .. `$invariant`; stage gate; instruction screen; packaging test; one commit. Then the lead
   copies `mstat.py` (X5) and the prototype worktree may be removed.
5. Stage 3: three agents in parallel; the lead merges, adds the `.frugal/impact.json` lines, commits each.
6. Stage 4: instruction screen for `$prune`, stage-end ASan and slow ctests, the review, the timing block; `frugal usage collect`.

Every step: `frugal test --cmd-file eval/perf/precheck.cmd`, then `frugal test --changed`; agent prompts start from
`docs/AGENT_PROMPT.md`. Not built (offered): a configured size limit for the name tables, group eviction (ISS-497), gauges for the
bed cache, an option for the sweep factor, a second slim end-row output, the surviving visit ID on bed rows (N2).

## 7. Unattended run

Each point where the run would otherwise stop for the owner, and how it does not. "Pre-approval" = needed once, before the start.

| # | Stop point | How the plan avoids it / what it needs |
|---|---|---|
| U1 | Items: `frugal items apply --apply` needs the owner's confirmation; `frugal issue approve` is the owner's prompt | Pre-approval: the owner confirms and approves the 18 items before the run starts. Without it the run cannot start (a batch never approves its own items) |
| U2 | An edit outside the plan's backticked paths asks | Section 5 lists every file, including generated ones. An agent that needs another file stops that item and reports the path; the lead continues with the other items. Pre-approval asked: the lead may run `frugal plan reconcile --apply` for generated files and test files of the same directory |
| U3 | X1 / stage-2 diff "reviewed by the lead" | Both checks are mechanical: stage 1 = byte-equal to `dump/E0`; stage 2 = every differing message explained by a merge row with `prior_visit_id` or by a counter (`stale`, `end_by_bed`, `pid_conflict`). Only an unexplained difference stops the run |
| U4 | New points N1-N4 (meaning of `visit_id` per record, as-sent vs surviving, legacy parity, record_version bumps) | The defaults in section 0 are taken and listed in the final report as own decisions; none changes a file layout the owner has not already decided (X3) |
| U5 | The breaking ABI update (`abi_surface_update_breaking`, version 9, new `compat/abi9`) | Decided (X2); the agent runs the existing build target. No prompt |
| U6 | Re-pin commands with an environment prefix (N6) | `$pin` adds the build target `adt_pins_update` (`cmake --build <WT>/build --target adt_pins_update`), which sets the variable itself for `[adt_corpus]` and `[perf_hash]`; `digests.txt` and `session.canon` use their existing update targets. If one of them has no target, pre-approval asked for that one command |
| U7 | Stop hook between the rename and the re-pin (N5) | One agent runs stage 2 end to end and stops only when `frugal test --changed` is green |
| U8 | File moves and deletions | Only `git mv` of the record YAML (no `rm`). Removing the three stage-3 worktrees after merge is pre-approved (standing rule); the prototype worktree only after the stage-2 commit and the `mstat.py` copy (X5) |
| U9 | Commits | On branch `phase-e`, by pathspec, after green tests (standing rule: commit on my own after tests pass). Never push, tag or merge to `main` |
| U10 | A failed gate (instruction screen over +0.2%, `[adt_replay]` failing, ASan finding) | Not an owner question first: profile or debug, fix inside the item's scope, rerun once. Still failing: the run stops that stage, reports the numbers, and continues only with items that do not depend on it (stage 3 `$a13doc`) |
| U11 | The timing block needs a quiet machine | Runs last (overnight); the driver checks idle before and after and retries later instead of asking. `perf` access as in round 4 |
| U12 | Real-feed counts (PHI: owner, command line only) | Not waited for; listed in the final report as the owner's to run |
| U13 | Phase rule: review findings are walked through with the owner and filed before the phase closes; `set-status implemented` and closing ISS-489 are the owner's | The run ends before these: it saves the review under `docs/reviews/`, lists the findings and the item IDs to set, and stops |
| U14 | A major decision not covered above | Stop that item only, report what / where / impact / fix; never route around a hook or a denied command |

## 8. Owner decisions for the unattended run (2026-11-24)

All as recommended: items ISS-500..517 registered; N1-N4 defaults accepted; `[permit] agent_status_branches` includes `phase-e`
for ISS-495 and ISS-500..517 only; `frugal plan reconcile --apply` pre-approved for generated and same-directory test files, plus
one env-prefixed update command if `digests.txt` / `session.canon` lack a target; failed gate = fix in scope, rerun once, then stop
that stage; the run stops at the phase review walk-through (ASan, timing, close-out after it); timing overnight, driver waits for
idle; source identity (CX authority / site in the hashed text) deferred to ISS-496.

## 9. Stage 2 follow-ups (owner 2026-11-24)

Stage 2 committed (c2e1753). G4 (stale) empties `synth/` (random times per bed): owner chose a new synthetic set with per-stream
increasing times; constant-displacement gate/bench rows move to it, `synth/` stays frozen (ISS-518). vitals20 screen (+0.4-0.8%,
replay artefact): shift each copy's times so the corpus reads as one continuous feed (ISS-519). `test_app_parity` fails at HEAD
(compat reads change rows as observations): fix now (ISS-520). Stage 3 adds ISS-518..520 to its agents.
