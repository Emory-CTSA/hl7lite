# Phase E final code review (Fable, 2026-11-24; HEAD e942591, branch phase-e; read-only)

Read-only; nothing built or run. C = code path read and confirmed; S = suspected (effect inferred). Weighted to the changes since
`2026-11-22-phase-e-code-review.md` (`cae9265..HEAD`): the ADT state redesign, `visit_to_bed` / ABI 9, the gate and benchmark tools.
Design checked against `.frugal/plans/adt-state-redesign.md` (`plan`), `adt-end-row.md` (`endrow`), `adt-prune.md` (`prune`).
Open items checked before filing: only ISS-489, ISS-496, ISS-497 touch this area; none covers a finding below (cited where related).
Short names: `cpp` = `core/parse/adt_state.cpp`, `hpp` = `core/parse/adt_state.hpp`, `site` = `core/parse/extract_site.cpp`.

Checked sound:
- Undo copy: `UndoTab` (spare nodes, `fit`, `reserve_spare`) and `UndoVec` keep the no-allocation, no-throw `revert` invariant on every
  put / del order (del then put of another key, put then del, del then put of the same key); `roll_back` restores links, keys,
  placements, bed index, counters and rows; memo entries (names, slots, beds, placeholder slots) are safe to keep.
- Message frame (`site:1464-1509`): `mark` (commit, sweep) before the try, `commit` as the last step inside it, `roll_back` in the
  catch; every reject returns before a state edit; rows are consumed before the next state call (`merge`, `put_v2b`).
- Sweep: runs only between messages with no undo record live; pins cover place_ keys, occ_ values, accounts, raw names, a
  patient's placed placeholder; no double free between the name loop, the placeholder loop and the P3 loop; P2 rule (own slot and
  next slot free) keeps every chain reachable; allocations come first, a failed one skips the sweep.
- X7: `hash128.hpp` matches the frozen rule (seed + kind for h1 and h2, little-endian block reads, tail, finalizer); the test vector
  is pinned (`session_test.cpp:1800-1804`).
- Owner decisions found as decided: Q1 one code 4; Q2 end row first, merge row with `prior_bed_raw` null (patient merge, visit
  merge, A44 placeholder conflict); `start_time_ns` on change 2 and 4; `prior_visit_id` for G11, G12 and visit merges; Q6
  `end_by_bed`; X8 (only A44 selects by account); factor-2 sweep trigger with no option and no size limit; sweep in `mark()`.
- Rename (X2): no `patient_to_bed` left in `cabi/`, `bindings/`, `core/`, `tools/`, `profiles/`, the runner or the glue outside
  history notes; `abi_surface.txt`, `hl7c_outcome`, the counter names and the Python `Outputs` / `Outcomes` / `Report` agree.

## Security (hostile input)
| id | sev | where | finding | scenario | fix | st |
|---|---|---|---|---|---|---|
| F-S1 | med | `hpp:123-132` (`UndoTab::log`), `hpp:218-224` (`UndoVec::log`), `cpp:78-86` (`set_link`), `cpp:106-131` (`remap`), `cpp:526-535` | the undo log finds an earlier record by a linear scan, so a message that touches n keys costs n^2; `remap` relinks every name of the moved entity on each merge | (a) one ADT message with n PID/PV1 pairs (no default `max_message_bytes`): n^2 record compares; (b) chained merges A1->A2, A2->A3, ...: merge k moves k names, each `set_link` scans the log: n^3 in total (10^4 merges, about 1 MB of input: ~3x10^11 steps); (c) an account merge re-points every placement of the account, n^2 | replace the scans by a per-message stamp (an epoch on `Name` for links, an epoch array beside `has_` in `UndoVec`, the same for `UndoTab` records); in `remap` move the smaller name list (the surviving name is independent of the slot) | C path, S time |
| F-S2 | med | `cpp:35-46` (`find_name`), `cpp:142-147, 163-171`; `hash128.hpp:88-91` | the hash is MurmurHash3 with a public fixed seed (X7, frozen): a second 16-byte block that gives any wanted state is solvable, so any number of ID texts with one 128-bit hash can be made; the chain is probed by `++h.lo` with no bound, and chain names are never swept (P2 rule) | n crafted patient IDs: lookup n costs n table probes, interning all costs n^2; the names stay for the life of the state. For ISS-496: two different IDs then share one persisted identity | bound the probe (honest chains have length 1): past the bound the message fails as a counted error and is rolled back; ISS-496: store the ID text beside a persisted identity and compare it | C path, S exploit |
| F-S3 | med | `cpp:136-180`; `hpp:347-353` | `beds_`, `bmemo_` and `occ_` are never pruned and bed ids are never reused; `prune` assumes "bounded by the site's beds" | every distinct PV1-3 text is a new `bmemo_` entry (recipe input + separators) and, when the recipe gives no components, a new bed (`"r"` + raw); a free-text PV1-3 component or a hostile sender grows three tables without bound; no gauge is reported (`bed_cache_size()` is test-only) | in the sweep: clear `bmemo_` when it has doubled (lossless), drop `beds_` entries with no `occ_` entry and no placement, reuse their ids from a free list; report gauge `adt_state.beds` | C path, S growth on real feeds |
| F-S4 | low | `hpp:169-176` (`push`), `cpp:68-76`, `cpp:174`, `hpp:150,154` | no check that a slot stays below 2^30: slot 2^30 sets the kind bits; `occ_` masks bed ids with `kSeqMask`, so bed ids 2^30 apart share an entry; `nbeds_ + 1` wraps to 0 ("no id") at 2^32 | needs about 10^9 live entities or beds (over 100 GB of state): not reachable today, silent corruption if it ever is | throw `std::length_error` in `new_slot` and `bed_lookup` at the limit (the message is rolled back) | C |

## Implementation (rows and state)
| id | sev | where | finding | scenario | fix | st |
|---|---|---|---|---|---|---|
| F-I1 | high | `cpp:326-335, 349-358, 385-388, 442-445` | the stale rule compares with the placement's stored time and nothing bounds that time: one message dated in the future makes every later same-source message for that bed, and every later move or end of that visit from that source, stale. No future-time check exists in `core/parse` | a bed message (source 1) with MSH-7 in 2099 places visit V in bed B: every later source-1 observation of another patient in B is dropped as `stale`, V cannot move or end through source 1, until `reset_adt_state` or a message of another source; counted only in `visit_to_bed.stale` | owner decision. Simplest: keep per source the newest message time seen before this message; a placement time ahead of it by more than the stream has ever jumped is stored as null (arrival order then applies). Or: after k consecutive stale verdicts against one placement, take arrival order | C |
| F-I2 | med | `cpp:420-440` (`end`) | an A03 / A11 resolves the visit only when its PID-3 is in the name table (`pn`); the sweep drops unplaced single patients, so the same message ends the stay or not depending on sweep timing. `prune` section 1 and ISS-515 state the rows are the same in every sweep mode | P1 seen earlier and discharged; visit V open under P2; A03 with PID-3 = P1, visit V: before a sweep `pn` is found and V's stay ends (change 2); after a sweep `pn` is null: no row, `unchanged`. Without the sweep the rule is "ends only if that PID-3 was ever seen" | look the visit up by `sel` first, independent of `pn`; `pn` is needed only for the visit-less and by-bed paths; decide once whether a PID-3 that is not the stay's patient may end it | C |
| F-I3 | med | `cpp:537-558` (D15 in `merge_account_rows`) | the visit names are merged only when `find_name(visit, prior)` finds the prior text; an unplaced single visit is swept, so the alias exists or not depending on sweep timing | visit ACC1 (from PID-18) discharged; account merge ACC1 -> ACC2; patient back in a bed as ACC2; a late message still sends ACC1: with the alias `unchanged`; after a sweep ACC1 is a new visit: an inferred end (4) and a start row | when PID-18 is one of `visit_id_sources`, intern both visit names and merge them always (as `merge_visit` does); else never | C |
| F-I4 | med | `cpp:483-508` (`merge_patient`) | when the surviving entity has stays and the merge changes its surviving name, its stays get no merge row: later rows carry another `patient_id` with nothing naming the old one (`merge_visit` handles the same case at `cpp:591-592`). In the conflict path only the survivor's first placement gets merge rows | X merged into Y earlier (Y in a bed); then MRG Z -> X: branch `cpp:505`, `visits_of(k0)` is empty, `remap` sets the surviving name to X: the open stay's next rows say X, no row links Y to X. `$invariant` asks for 0 implicit renames; the corpus has no such merge | keep the survivor's old surviving name; when it changes, write a merge row for each of the survivor's placements with `prior_patient_id` = the old name (both paths) | C |
| F-I5 | low | `cpp:373-379` | the "visit seen under another patient" end has no stale test: it runs before the same-source time test, and the displacing test at `cpp:349-358` skips it when the visit is the bed's occupant | visit V under P1 in bed B since t=100; a late message (same source, t=50) names V under P2 in B: P1's stay ends with `time_ns` 50 < `start_time_ns` 100 (ISS-511 acceptance: no such row) | apply the same-source time test to `cur` before the re-patient end: older is `stale` | C |
| F-I6 | low | `cpp:232-243` (`visits_of`), `cpp:484-495, 507, 527-535` | for a patient with two or more stays the visit list comes from `unordered_map` iteration: the order of merge rows, and which survivor bed a conflict's merge row carries (`scratch_.front()`), depend on the standard library and on node order, which a rolled-back message changes (nodes are reinserted) | the same input gives rows in another order with libc++ or after a message that threw; the corpus pins and ISS-465 ("as at its start") do not hold exactly | sort `scratch_` by (visit ID text, bed key) when it has more than one entry | C path, S effect |
| F-I7 | low | `site:1079-1082`; `cpp:393, 407, 460-466` | an A17 pair is observed without displacement and only the swapped patients are reindexed: when the second pair is missing or names another bed, the earlier occupant keeps a placement that is not in the bed index | A17 with one pair P1 -> bed B (P2's): P1 and P2 both hold B; a third patient in B ends only P1's stay; P2's stay stays open until P2 is seen elsewhere | after the pairs: for each bed taken, end (change 4) any other placement of that bed whose patient was not in the swap | C |
| F-I8 | low | `site:1643-1653`; `docs/HL7CORE_PY.md:336-337`; ISS-513 | ISS-513 and the doc say "one placement under two names", but the OBX id is not made a name of the patient: it is only dropped when a PID id is present | a feed that alternates bed messages with PID-3 and messages with only the OBX id: each change is an inferred end plus a start for the same person | owner decision: make the OBX id a second name of the patient entity (a group), or correct the doc and ISS-513 text | C path, S feed |
| F-I9 | low | `cpp:359-370` vs `cpp:385-388` | the placeholder re-key and its merge row are written before the same-visit stale test: a message counted `stale` still changes the state and stores a row | patient under a placeholder in X (t=100); a late message (same source, t=50) with a real visit ID in bed Y: merge row stored, `stale` counted | run the same-visit stale test on the placeholder placement before the re-key | C |
| F-I10 | low | `cpp:119`, `hpp:331-332`, `site:1510-1513`; `docs/HL7CORE_PY.md:353-354` | `adt_state.aliases` is the number of name relinks ever done (each `remap` counts every moved name again), not a gauge of alias entries; `adt_state.patients` is the number of open placements | 100 chained merges report about 5,000 aliases for 100 names | count names that are in groups (add when a name joins one), or rename both gauges | C |
| F-I11 | low | `cabi/include/hl7core/cabi/hl7core_c.h:310-363`; `bindings/python/src/bindings.cpp:521,739` | a site extractor (`hl7c_parse_plan_extractor_open`, Python `ParsePlanExtractor`) writes `visit_to_bed` from an ADT state but has only `reset_stream`: no way to clear the state; Session has `reset_adt_state` | a caller of `store_outputs` that starts a new stream keeps the old placements | additive `hl7c_parse_plan_extractor_reset_adt_state` and the Python method (no ABI step) | C |

## Speed
| id | sev | where | finding | scenario | fix | st |
|---|---|---|---|---|---|---|
| F-P1 | low | `cpp:341-346` | `placeholder_of` allocates a visit slot and a `ph_` entry for every patient observed without a visit ID (and for a placed patient with a new visit ID), also when the placeholder is not used | a vitals feed without PV1-19: one extra key slot per patient until the sweep | read `ph_` without allocating; allocate only when the placeholder becomes the visit | C path, S gain |

## Benchmark and gate tools
| id | sev | where | finding | scenario | fix | st |
|---|---|---|---|---|---|---|
| F-T1 | med | `eval/benches/runners/cpp/harness.hpp:319-321, 446-452`; `eval/benches/runners/hl7core/hl7core_runner.cpp:646-660`; `eval/benches/run_bench.py:828`; `eval/perf/pstat.py:381` | a worker's `State` (its Session and ADT state) lives across the warm-up and every measured pass. From pass 2 on the corpus is replayed against the end state of the pass before: under the stale rule every displacing message is older than the occupant, so those passes take the stale path and store no rows. ISS-519 fixed this for copies inside one file, not for passes | `pstat.stat` divides by `messages x (passes + 1)`: half of each `full-take` figure on `synth_churn` is the stale path, so the constant-displacement cost (ISS-489, ISS-518) weighs half. `run_bench` `full` rows (3+ passes) report mostly the stale path. With more than one thread and one file, the worker that gets the file changes per pass, so the mix is not repeatable | an optional harness hook `R::begin_pass(State&)` called untimed at each pass start: `reset_adt_state()` and `reset_stream()`; the same in the Python contestant; ISS-518 acceptance (stale 0, about one displacement per message) then holds for every pass | C path, S size |
| F-T2 | low | `eval/perf/pstat.py:286-312` | `shift_times` moves only whole fields of the form `YYYYMMDDHHMMSS+ZZZZ`; another time shape in the corpus is left as is, with no check | a regenerated corpus with fractional seconds or no offset: copies 2..20 are stale again and the screen reads low | count the fields shifted per copy and fail when a message has no shifted MSH-7 | C path, S |

## Proposed regression tests
- F-S1: `session_test.cpp`: a test counter of undo-log scans; an ADT message with n and 2n pairs, and n and 2n chained A40 merges: the count grows linearly.
- F-S2: `session_test.cpp` (with `AdtStateTest::plant`): a chain longer than the bound gives one counted error, no state change, the next message stores normally.
- F-S3: `session_test.cpp`: 10,000 distinct PV1-3 texts with one open placement: `beds_` and `bmemo_` stay bounded; rows equal with sweep off / doubled / always.
- F-S4: unit test with a test hook that sets the next slot number to the limit: `intern` throws, the message is rolled back.
- F-I1: `session_test.cpp`: one bed message dated 2099, then normal messages of the same source: another patient displaces, the visit can move and end.
- F-I2, F-I3: the two scenarios under `SweepHook(off)` and `SweepHook(always)`: identical rows and counters; add both sequences to the `[adt_corpus]` sweep-mode test input.
- F-I4: X -> Y with Y in a bed, then Z -> X: a merge row with `prior_patient_id` = Y; a replay case in `[iss514]` with 0 implicit renames.
- F-I5: the late same-source message naming V under P2: no row, `stale` + 1.
- F-I6: a patient with three stays merged after a rolled-back message: the rows equal those of a run without the throwing message.
- F-I7: A17 with one pair into an occupied bed, then a third patient: the first occupant's stay has a closing row; one open placement per bed.
- F-I8: PID id + OBX id in bed X, then a message with only the OBX id: no rows (if "two names" is chosen).
- F-I9: placeholder in X, late real-visit message for Y: no row, state dump unchanged.
- F-I10: `capi_test.cpp`: after two chained merges `adt_state.aliases` equals the number of alias names.
- F-I11: `capi_test.cpp` and `test_extract.py`: reset on a site extractor, the next observation is a start row.
- F-P1: `session_test.cpp`: visit slots after 1,000 visit-less patients with one stay each equal the open placements.
- F-T1: `test_bench_runtime.py`: runner `full` on a `synth_churn` slice with 3 passes: all-pass `visit_to_bed` rows = passes x first-pass rows. `test_tools_pstat.py`: per-message count independent of the pass count.
- F-T2: `test_tools_pstat.py`: a corpus with an unshifted time shape fails with one line.

## Design notes (no item proposed unless the owner asks)
- Stale rule across sources: `source` is the row's source kind (0 ADT, 1 PID of a bed message, 2 OBX codes), not the sending
  system. Two gateways of one kind with different clocks are compared by time (the one behind is stale for the length of the skew);
  an ADT system and a monitor are never compared, as decided (Q4). The compared time is the placement's start or last move, not the
  last observation: a late message newer than the start but older than the occupant's last observation still displaces.
- X7 / ISS-496: `KeyKind::placeholder` (6) is in the frozen rule but unused; a placeholder visit has no identity. A group's
  identity is the identity of whichever slot `remap` kept, which depends on who was in a bed at merge time (`cpp:500-506`), so two
  feeds can give one group two identities. The hashed text is the raw bytes (no unescape, no trim, no case rule). Settle with the
  source-identity question of `plan` section 4 before anything is persisted (ISS-496, ISS-497).
- D15 cannot tell a visit named by PID-18 from one named by PV1-19 with the same text; an account merge renames both.
- A44 selects by the account stored when the stay started or last moved: a later message with another PID-18 for the same visit
  and bed is `unchanged` and does not update it (also hidden by the shortcut).
- `end()` (`cpp:452`): an end row carries the bed of the message's PV1-3 when sent, which may differ from the stored bed
  (`prior_bed_raw` has the stored one); decided in ISS-476, worth one line in the consumer rule.
- `visits_of` and the account re-point scan every open placement per merge of a patient with two or more stays: fine at ward
  scale; a per-patient list if real merge rates are high (`prune` Q2).
- Test hooks `adt_shortcut_default` / `adt_sweep_default` are plain globals read at state construction: not thread-safe if a test
  ever changes them while another thread builds a Session.
- `AdtState::clear()` does not reset `collisions_`; `names_` buckets and the slot vectors never shrink (bounded by the peak).
- One term per concept: `docs/GLOSSARY.md:17` still lists `patient_to_bed` as an unchanged record name.

## Not reviewed
Read in part only: `extract.cpp`, `extract_put.cpp`, `records/batch_runs.cpp`, `bindings.cpp` beyond the Session surface, `matcher.cpp`
and `recipe.cpp` changes, `gen_synth_corpus.py`, `gate_ab.py`, `join.py`. Not read: the generated HL7 message structures
(`profiles/hl7/hl7_messages/`), `gen_hl7_messages.py`, `compat/abi9` clients, the DDL files, the tests other than the ADT hooks,
packaging changes. No `phi_*` file was opened.

## Summary
| sev | count | ids |
|---|---|---|
| high | 1 | F-I1 |
| med | 7 | F-S1, F-S2, F-S3, F-I2, F-I3, F-I4, F-T1 |
| low | 10 | F-S4, F-I5, F-I6, F-I7, F-I8, F-I9, F-I10, F-I11, F-P1, F-T2 |
| total | 18 | affected files: `core/parse/adt_state.{hpp,cpp}` (all F-S, F-I1..F-I6, F-I9, F-I10, F-P1), `core/parse/extract_site.cpp` (F-I7, F-I8, F-I10), `cabi/` + `bindings/python/` (F-I11), `eval/benches/runners/`, `eval/benches/run_bench.py`, `eval/perf/pstat.py` (F-T1, F-T2) |
