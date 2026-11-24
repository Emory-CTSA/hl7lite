# ADT log, patient-to-bed changes, MRG merges (ISS-470)

Design only; no code yet. Serves REQ-078..082 (owner 2026-11-22). Terms used throughout: **pair** = one PID with its PV1 and
MRG; **ADT state** = the current patient-to-bed map plus the alias maps; **change row** = one patient_to_bed row.
Confidence marks: **[sure]** = known from the standard and consistent with the repo tables; **[check]** = from memory, verify
against the spec text (chapter 3) before the fixture is written.

## 0. Findings (surface now)

| # | Finding | Impact | Fix |
|---|---|---|---|
| F1 | REQ-078 names "MRG-3 prior patient number ... MRG-6 prior account". The standard: MRG-3 = prior patient **account** number, MRG-5 = prior visit number, MRG-6 = prior **alternate visit** ID, MRG-4 = prior patient ID (external) | wrong columns if followed literally | amend the REQ-078 text (owner); this plan uses the standard's meaning |
| F2 | The repo has no message structures. `profiles/hl7/hl7_structures/v*.yaml` holds segments and data types only (types, reps, lengths; no field names, no groups) | pairing cannot be read from generated data today | section 1.4 |
| F3 | `visit_id` = PID-18 else PV1-19 mixes account (PID-18) and visit (PV1-19) | A41/A35/A44 act on the account, A42/A50 on the visit | state keeps both; the candidate columns `visit_id_pid18` / `visit_id_pv119` already separate them |
| F4 | `reset_stream()` means "new file" (time fold stream). ADT state must outlive a file | clearing it there gives a false start row per patient per file | separate reset call (3.4) |
| F5 | A site's default rejects a second MSH (`multiple_msh`, DES-056); REQ-082 says "counted duplicate_segment" | both exist today (count only when the site drops the reject) | keep as is; Q7 |
| F6 | The ISS-357 rule "a field empty in the first PID is taken from a later PID" contradicts REQ-082 for ADT | ADT rows change | ADT: every pair reads only its own segments; bed messages keep ISS-357 |
| F7 | Differential tests compare patient_to_bed with the legacy baseline (one row per observation, DV-12) | they fail after REQ-079 | collapse the baseline in the harness the same way, or record a divergence (Q6) |
| F8 | Change detection needs one Session per ordered stream; shards or threads with their own Session each detect changes alone | false start rows per shard | document; snapshot (3.5) covers restarts, not shards |

## 1. HL7 facts (2.3 to 2.8)

### 1.1 Structures of the non-merge events
All have exactly one EVN, one PID, one PV1 (2.5+ adds `[SFT]` after MSH, 2.6+ `[UAC]`, 2.7+ `[ARV]`; none changes pairing). **[sure]**

| Event | Structure | Segments (required in bold) |
|---|---|---|
| A01 admit, A04 register, A08 update, A13 cancel discharge | ADT_A01 | **MSH EVN PID** [PD1] [ROL] [NK1] **PV1** [PV2] ... [OBX] [AL1] [DG1] ... |
| A02 transfer | ADT_A02 | **MSH EVN PID** [PD1] **PV1** [PV2] [DB1] [OBX] |
| A03 discharge | ADT_A03 | **MSH EVN PID** [PD1] **PV1** [PV2] [DB1] [DG1] ... [OBX] |
| A11 cancel admit | ADT_A09 | **MSH EVN PID** [PD1] **PV1** [PV2] [DB1] [OBX] [DG1] |
| A12 cancel transfer | ADT_A12 (2.4+); ADT_A09 before **[check]** | same shape as A09 |
| A17 swap | ADT_A17 | **MSH EVN PID** [PD1] **PV1** [PV2] [DB1] [OBX] **PID** [PD1] **PV1** [PV2] [DB1] [OBX] (two patients, by position, no group) |

- EVN never repeats in any ADT structure. **[sure]** A repeated EVN is a vendor form (REQ-082).
- PV1-3 meaning: A02 = new location, PV1-6 = old. A03 = location discharged from. A12 = location before the cancelled transfer.
  A13 = location after the cancel (may differ from before the discharge). A11 = the admit location. **[check: A12, A13 wording]**

### 1.2 MRG fields
Types and repeats are in the repo tables (v23..v281); names are from the standard.

| Field | Name | Counterpart | Versions |
|---|---|---|---|
| MRG-1 | prior patient identifier list (CX, repeats, required) | PID-3 | all **[sure]** |
| MRG-2 | prior alternate patient ID | PID-4 | withdrawn 2.7+ (repo: `NULLDT`) **[sure]** |
| MRG-3 | prior patient account number | PID-18 | all **[sure]** |
| MRG-4 | prior patient ID (external) | PID-2 | withdrawn 2.7+ (repo: `NULLDT`) **[sure]** |
| MRG-5 | prior visit number | PV1-19 | 2.3+ **[sure]** |
| MRG-6 | prior alternate visit ID | PV1-50 | 2.3+; repeats in 2.8 (repo) **[sure]** |
| MRG-7 | prior patient name | PID-5 | 2.3+; repeats from 2.3.1 (repo) **[sure]** |

### 1.3 Merge events

| Event | Meaning | Structure | What moves |
|---|---|---|---|
| A34 | merge patient info, patient ID only (old form) | ADT_A30: MSH EVN PID [PD1] MRG | MRG-1 -> PID-3 **[sure]** |
| A35 | merge, account number only (old form) | ADT_A30 | MRG-3 -> PID-18 **[sure]** |
| A36 | merge, patient ID and account (old form) | ADT_A30 | MRG-1 -> PID-3 and MRG-3 -> PID-18 **[sure]** |
| A39 | merge person (old form) | ADT_A39: MSH EVN { PID [PD1] MRG [PV1] } | MRG-4 -> PID-2 (external ID) **[check]** |
| A40 | merge patient, identifier list | ADT_A39 | MRG-1 -> PID-3; accounts and visits of the prior ID follow **[sure]** |
| A41 | merge account | ADT_A39 | MRG-3 -> PID-18; its visits follow; patient unchanged **[sure]** |
| A42 | merge visit | ADT_A39 | MRG-5 -> PV1-19 **[sure]** |
| A44 | move account to another patient | ADT_A43: MSH EVN { PID [PD1] MRG } (2.3: single, **[check]**) | account MRG-3 leaves patient MRG-1 and joins patient PID-3 (number may change to PID-18); both patients survive **[sure]** |
| A47 | change patient identifier list | ADT_A30 | MRG-1 -> PID-3 (a rename, the new ID is not an existing patient) **[sure]** |
| A50 | change visit number | ADT_A50: MSH EVN PID [PD1] MRG PV1 | MRG-5 -> PV1-19 **[sure]** |
| A51 | change alternate visit ID | ADT_A50 | MRG-6 -> PV1-50 **[sure]** |

- In ADT_A39 and ADT_A43 the PID/MRG/PV1 group repeats; one MRG per PID. **[sure]**
- Not in the owner's list: A18, A30 (old merges), A43, A45 (moves), A46, A48, A49 (changes). Their MRG is logged, not applied (Q5).
- 2.3 vs later: which of A34/A35/A36/A39 are marked "backward compatibility only", and the 2.3 structure names of A44/A47. **[check]**

### 1.4 Grounding in the repo; ISS-460
- For every event above the position rule gives the same pairs as the structure: a PID opens a pair, the MRG and the PV1 after
  it (before the next PID) belong to it. So pairing needs no generated structure at run time.
- What moves (1.3) is prose in chapter 3; no structure table holds it. It is a small hand table (event -> action) in the site layer.
- ISS-460 start: `tools/codegen/gen_hl7_structures.py` reads HAPI segment classes; HAPI also has message and group classes and
  an event map. Recommendation: this work adds only a first slice of ISS-460, a `messages:` block for the ADT structures plus
  the event -> structure map, used by one test that checks the hand table (group repeat, one MRG per group). No run-time use.
  Full ISS-460 (NTE owners, all messages) stays a later phase. Not a blocker: skip the slice if no HAPI checkout is at hand (Q8).

## 2. Where it lives

| Part | Now | Change |
|---|---|---|
| segment scan, `add_impl` (`core/parse/extract_site.cpp` ~1296-1325) | first PID/PV1/EVN, `pid2`, `extra` | ADT only: a reused pair list `{evn, pid, mrg, pv1}`; bed messages unchanged |
| A17 pairing (ISS-439/453, ~1367-1410) | special case on `swap` | the general pair loop; A17 is the two-pair case |
| `Header`, `header_pair`, `store_fixed` | PID/PV1/EVN per pair | add `mrg`; `store_fixed` supplies MRG fields; ADT always per pair (`dup` off, F6) |
| `adt_rows` | one adt_event + one observation | one adt_event row per pair per EVN; MRG cells; then the ADT state step |
| `put_p2b` | a row per observation | asks the ADT state first; a row only on a change |
| ADT state | none | new `core/parse/adt_state.hpp/.cpp`, a member of `SiteLayer` (PlanExtractor side) |
| `Session` | thin wrapper | forwards three calls (reset, save, load); no logic |
| `mark()` / `roll_back()` (ISS-465) | batches and counters | plus an undo log of ADT state edits, so a throwing message leaves the state as before |

Pair rules (REQ-081, REQ-082), ADT messages only:
- PID opens a pair. MRG and PV1 join the open pair. A PV1 before any PID joins the first pair (today's behavior).
- A second PV1 in one pair opens a new pair with the same PID (Q4). A second MRG in one pair: `duplicate_segment`.
- EVN: each EVN opens an event block; a pair belongs to the EVN before it (pairs before any EVN: the first EVN). One adt_event
  row per pair; an EVN with no pair gives one row with null patient. So a normal message gives one row per pair, as A17 does today.
- `duplicate_segment` on ADT: only a repeated MSH (when not rejected) and a second MRG in a pair. A pair without PV1: `missing_segment`.
- Bed messages: no change (repeats stay `duplicate_segment`, ISS-357 rule stays).

## 3. ADT state

> Superseded (X10, ISS-517): 3.1 and 3.2 are replaced by `.frugal/plans/adt-state-redesign.md` (hash identities, slots, name
> tables, one visit in one bed; stages 1-2, committed). Read them as history; the code and docs/HL7CORE_PY.md 3.7 hold the rules.

### 3.1 Content and key
| Map | Key | Value |
|---|---|---|
| current | patient ID (PID-3 through the site recipe `pid_3`, after alias) | bed (hospital, unit, bed; else `bed_raw`), account (PID-18), visit (PV1-19), time, source |
| bed index | bed | patient ID (who is there now) |
| patient alias | prior patient ID (MRG-1 through `pid_3`) | surviving patient ID |
| account alias, visit alias | prior number (MRG-3.1, MRG-5.1) | surviving number |

- Compared value for "same mapping": the bed only. The derived triple when the recipe gave one, else the raw text. A null bed in a
  message never differs (unknown is not a change). Name, class, visit alone: no change row (adt_event shows them).
- One map for all three sources (ADT, PID of a bed message, OBX codes); the row's `source` says who reported the change (Q2).
- Alias: the surviving ID is always a root; lookups follow the chain and shorten it; a merge back (B -> A after A -> B) re-roots, no cycle.
- Keys are owned copies (the message buffer is gone after `add`). `std::unordered_map` with `string_view` lookup; no allocation on a hit.

### 3.2 Actions per event (hand table, section 1.3)
| Class | Events | State step |
|---|---|---|
| observe | A01 A02 A04 A08 A12 A13, bed messages, any other ADT with a bed | bed differs from current -> set, change row (`start` or `move`) |
| end | A03, A11 | entry exists -> remove, change row `end` (bed = PV1-3, else the stored bed) |
| planned | A05 A14 A15 A16 and their cancels A38 A27 A25 A26 | no state step (planned beds, not real ones); adt_event only (Q3) |
| swap | A17 | observe per pair; both applied before the bed index is checked, so neither displaces the other |
| rename patient | A34 A36 A40 A47 | alias; move the entry; change row `merge` with `prior_patient_id` |
| rename account | A35 A36 A41 | account alias; entry's account updated; no change row |
| rename visit | A42 A50 | visit alias; entry's visit updated; no change row |
| move account | A44 | prior patient's entry has account MRG-3 -> entry moves to the PID-3 patient, change row `merge`; no patient alias |
| log only | A39 (PID-2 not a key here), A51 (PV1-50 not a key), MRG in any other event | `mrg_ignored` counted (the code keeps its ABI slot; meaning: logged, not applied) |

Later rows: patient_to_bed `patient_id`, `visit_id` carry the surviving value; `patient_id_pid` / `patient_id_raw` keep what was
sent. adt_event always keeps what was sent (faithful log, REQ-078).

### 3.3 Bounds and memory
- current map: at most one entry per bed. A patient mapped to an occupied bed displaces the occupant (Q2: with an `end` row),
  and A03/A11 remove entries. The bound is the site's bed count, a property of the data, not a constant.
- Alias maps grow by one entry per merge and are never dropped by themselves (dropping one breaks REQ-080). Roughly 100 bytes
  per merge. No literal cap. The report gains gauges `adt_state.patients` and `adt_state.aliases` so an application can watch
  it. Offered, not built: `SessionOptions::adt_state_max_aliases` (0 = no limit, as `max_message_bytes`).

### 3.4 Reset and take
- `take()`: state untouched (a batch boundary is not a stream boundary).
- `reset_stream()`: state untouched (F4). `reset_report()`: counters only.
- New `reset_adt_state()`: clears all maps. A new Session starts empty.
- A throwing message: state restored by the undo log (ISS-465 rule).

### 3.5 Sessions, restarts, order
- State is per Session. After a restart the first observation of each patient gives a `start` row that is not a real change.
- Snapshot: the maps are plain strings, so `adt_state_save() -> bytes` / `adt_state_load(bytes)` are simple (versioned header,
  length-prefixed strings, rejects a foreign version). Recommendation: build it in this phase only if the owner's pipeline
  restarts or re-creates the Session between files (Q1); else leave the format note here and file an item.
- Out of order: the state follows arrival order. A late older message would give a false `move` and a second one back. Rule
  proposed: within one source, an observation whose time is older than the entry's time changes nothing, gives no change row and
  is counted `patient_to_bed.stale`; adt_event still logs it. Across sources no time test (clocks differ). Null time: arrival
  order. A replayed message has an equal time and an equal bed: no row either way (REQ-079 acceptance: replay).

## 4. Schema and API

### 4.1 adt_event (record_version 3 -> 4; columns appended)
MRG as columns, not a separate record: one MRG per pair matches the row grain, and a fifth fixed output would change
`SessionOutputs::fixed()`, the take count and the Python outputs.

| Column | Source | Note |
|---|---|---|
| `mrg_patient_id` | MRG-1 through recipe `pid_3` | the key the merge used |
| `mrg_patient_id_raw` | MRG-1 W | |
| `mrg_account` | MRG-3 W | |
| `mrg_visit` | MRG-5 W | |
| `mrg_alt_visit` | MRG-6 W | |
| `mrg_alt_patient_id`, `mrg_ext_patient_id` | MRG-2 W, MRG-4 W | old forms (A39); "nothing lost" |
| `mrg_name` | MRG-7 W | patient name: see Q5 |
| `alt_visit_id` | PV1-50 W | A51's target, not stored today |
| `evn_seq` | derived | ordinal of the row's EVN in the message (0 when one EVN) |

`seq` stays the row ordinal in the message (today always 0 on adt_event rows, even the A17 second row: set it to the pair ordinal).

### 4.2 patient_to_bed (record_version 2 -> 3; columns appended)
One row per change, not an interval: the end of a stay arrives in a later message, often in a later batch.

| Column | Type | Meaning |
|---|---|---|
| `change` | uint8 | 0 start, 1 move, 2 end, 3 merge |
| `prior_patient_id` | string, null | `merge` rows: the ID the mapping came from |
| `prior_bed_raw` | string, null | `move` and `end` rows: the bed left (from the state), so a reader needs no state of its own |

File doc line changes from "one row per patient/bed observation, nothing merged" to "one row per change".

### 4.3 C ABI 8 and Python
- Additive only: columns appended (precedent: adt_event `kind`, ISS-445), new counters reached by name through
  `hl7c_session_counter`, new functions `hl7c_session_reset_adt_state` (and `_adt_state_save` / `_load` if Q1 says yes).
  `eval/tests/core/abi_surface.txt` only gains lines. No error code is removed or renumbered.
- New counters: `patient_to_bed.unchanged`, `.stale`, `.displaced`, `.merge_conflict`; gauges of 3.3. `patient_to_bed.obs` keeps
  counting observations seen; rows stored are in `rows`.
- Behavior change inside ABI 8 (as ISS-439 was): fewer patient_to_bed rows; ADT repeats give rows instead of `duplicate_segment`.
  Entry in `docs/ABI_CHANGES.md`.
- Python: columns appear through the generated schema; `Session.reset_adt_state()`; report dict gains keys; `docs/HL7CORE_PY.md` 3.6, 3.7.

## 5. Edge cases

| Case | adt_event | patient_to_bed |
|---|---|---|
| A01 bed X, then A08 same bed | 2 rows | 1 row (`start`) |
| A08 with a new bed | row | `move` (data decides, not the event code) |
| A02 to bed Y | row | `move`, `prior_bed_raw` = X |
| A03 | row | `end`; a second A03 or an A03 for an unknown patient: no row, `unchanged` |
| A11 cancel admit | row | `end`. Cancels never delete earlier rows (already taken); they add the compensating change |
| A12 cancel transfer | row | `move` back (PV1-3 is the old bed) |
| A13 cancel discharge | row | `start` (the entry was removed by the A03) |
| merge A40 after stays exist, only the prior ID in a bed | row with MRG cells | `merge`: surviving ID, the prior ID's bed, `prior_patient_id` |
| merge, both IDs in beds | row | surviving ID keeps its bed; the prior entry is removed; one `merge` row; `merge_conflict` counted |
| merge, neither in a bed | row | none; alias kept for later rows |
| A01 with two PID/PV1 | 2 rows | each pair observed on its own; no `duplicate_segment` |
| replay of a message | rows again (log) | none |
| ADT pair without PV1 or with empty PV1-3 | row, null bed | none (`unchanged`); not an end |
| bed message without PID from an occupied bed | - | none (absence is not evidence; `dropped_no_pid` as today; Q2) |

## 6. Tests, fixtures, speed

- Synthetic only, built in the test from segment strings (the `msh()/kPid/kPv1` helpers of `eval/tests/core/session_test.cpp`).
- C++ (`session_test.cpp`): one case per REQ acceptance line: A17; each of the 11 merge events (sequence: A01 old ID, merge, bed
  message with the old ID -> rows follow the surviving ID); two EVN; A01 with two pairs; two MSH; A01/A08/A02/A03/replay; cancels
  A11/A12/A13; displacement; stale; throw mid-message restores the state (ISS-465 hook used by the existing test); reset calls.
  The existing ISS-439 case changes: the "not an A17: second PID and PV1 ignored" and `mrg_ignored == 2` checks invert.
- Python (`test_session.py`): columns present, `reset_adt_state`, counters. C (`capi_test.cpp`): the new function, counters by name.
- Regenerate: `eval/tests/core/digests.txt`, `perf_hashes.txt`, conformance goldens, `profiles/sites/emory.profile.json` only if
  its schema hash is embedded. Differential tests: F7.
- Speed, estimates to confirm with a profile before any gate run (nothing was measured for this plan):
  - per observation: one alias probe (skipped while the alias maps are empty) and one hash lookup on a short ID plus a bed
    compare; the map has at most one entry per bed, so it stays in cache. Order of tens of ns.
  - an unchanged observation skips its patient_to_bed row, which costs far more than the lookup. Bed messages (95% of the mixed
    corpus) send the same patient and bed every time, so the mixed rows should get faster, and patient_to_bed row counts drop sharply.
  - ADT messages (5%): the pair list replaces three scalars in a loop that exists; MRG cells are null stores on A01/A02/A03/A08.
  - Re-run the mixed gate rows after it lands (owner 2026-11-22); row counts in the equivalence files change.

## 7. Open questions (each with a recommendation)

| # | Question | Recommendation |
|---|---|---|
| Q1 | Does the pipeline keep one Session over a whole ordered stream, or one per file or shard? Build save/load now? Apply the stale rule? | one Session per stream; build save/load now only if Sessions are re-created per file; stale rule yes, within one source |
| Q2 | One map for ADT and bed-message sources? A displaced occupant gets an `end` row? A PID-less bed message ends the stay? | one map; displacement gives an `end` row; PID-less message changes nothing |
| Q3 | Planned events (A05, A14, A15, A16 and cancels): keep out of the map? | yes: logged only |
| Q4 | `PID PV1 PV1`: a new pair with the same PID, or `duplicate_segment`? | new pair (matches "a repeat is intended") |
| Q5 | Store MRG-7 (a name) and MRG-2/MRG-4 in adt_event? Apply A18/A30/A43/A45/A46/A48/A49 too? | store all (faithful log; patient_to_bed already holds names); the extra events: log now, apply in a later item |
| Q6 | Differential tests against the legacy baseline (F7) | collapse the baseline rows in the harness with the same rule; note it in `docs/HL7LITE_HL7CORE_DIVERGENCES.md` |
| Q7 | A second MSH: keep the default reject (`multiple_msh`), count `duplicate_segment` only where the site drops the reject? | yes, unchanged |
| Q8 | Start ISS-460 here with the ADT `messages:` slice (1.4)? | yes if a HAPI checkout is available; test-only use |

## Trace map

- OBJ-001 > CAP-003 (typed records) > REQ-078 (log), REQ-079 (changes), REQ-080 (merges), REQ-081 (pairing), REQ-082 (repeats).
- ISS-470 (this design) part_of REQ-078. Replaces the "no merge semantics" decision of ISS-439; generalizes ISS-453 (position rule).
- ISS-460 (generated message structures): first slice only, section 1.4. ISS-465 (rollback) and ISS-357 (fixed rows) constrain the code.
- Proposed items (to register with `frugal-capture` after the owner's review; one parent each):

| Ref | Type | Title | part_of |
|---|---|---|---|
| $pairs | issue | ADT pair list: pairing, EVN blocks, repeat counting | REQ-081 |
| $mrgcols | issue | adt_event MRG columns, `alt_visit_id`, `evn_seq`; record_version 4 | REQ-078 |
| $state | issue | ADT state: current map, undo log, change rows, counters; patient_to_bed record_version 3 | REQ-079 |
| $merge | issue | Merge and move actions per event; alias maps | REQ-080 |
| $repeat | issue | ADT repeats: new pairs, MRG and MSH counting, tests | REQ-082 |
| $abi | issue | `reset_adt_state` (and save/load per Q1) in C, Python, docs | REQ-079 |
| $struct | issue | ADT message structures from HAPI structure jars and hl7apy, cross-checked; YAML kept for comparison with the hl7 spec YAML (stage 12); hand-table check | ISS-460 |

- Markers: `frugal: REQ-078..082` on the pair loop, `adt_rows`, the state class; `frugal: verifies REQ-07x` on each test case.

## Files to change

- `core/parse/extract_site.cpp` (pair list, `Header.mrg`, `adt_rows`, `put_p2b`, `mark`/`roll_back`, `Fill` values, facade calls)
- `core/parse/adt_state.hpp`, `core/parse/adt_state.cpp` (new), `core/parse/CMakeLists.txt`
- `core/parse/include/hl7core/parse/site_types.hpp` (P2b counters, `mrg_ignored` comment), `core/parse/include/hl7core/parse/extract.hpp`,
  `core/parse/include/hl7core/parse/session.hpp`, `core/parse/session.cpp` (forwarders only)
- `profiles/records/adt_event.yaml`, `profiles/records/patient_to_bed.yaml`, `profiles/records/common.yaml` (source grammar note: MRG)
- `core/generated/records/include/hl7core/generated/records/hl7core_schema.h` (regenerated)
- `cabi/include/hl7core/cabi/hl7core_c.h`, `cabi/src/c_api.cpp`, `eval/tests/core/abi_surface.txt`, `eval/tests/core/compat/abi8/hl7core_c.h` (only if it is the live ABI 8 snapshot; not checked)
- `bindings/python/src/bindings.cpp`, `bindings/python/hl7core/session.py`
- `eval/tests/core/session_test.cpp`, `eval/tests/core/capi_test.cpp`, `eval/tests/python/hl7core_py/test_session.py`,
  `eval/tests/core/digests.txt`, `eval/tests/core/perf_hashes.txt`, `eval/tests/python/differential/_harness.py`
- `docs/HL7CORE_PY.md`, `docs/ABI_CHANGES.md`, `docs/HL7LITE_HL7CORE_DIVERGENCES.md`, `docs/GLOSSARY.md`
- Slice of ISS-460 (Q8, HAPI + hl7apy): `tools/codegen/gen_hl7_messages.py` (new), `profiles/hl7/hl7_messages/hapi/v*.yaml`, `profiles/hl7/hl7_messages/hl7apy/v*.yaml` (new), `eval/tests/python/unit/test_hl7_messages.py` (new), `.frugal/impact.json`

## Build sequence

1. Owner review done 2026-11-22 (Q1-Q7 as recommended, Q8 HAPI + hl7apy cross-checked); REQ-078 corrected (F1); items registered.
2. Check the **[check]** facts against the spec text (or the ISS-460 slice, step 8); fix the hand table.
3. `$pairs` + `$repeat`: pair list and EVN blocks; A17 through the general loop; counters. Tests. No schema change yet.
4. `$mrgcols`: schema, MRG binding in `store_fixed`, record_version 4, regenerated header and digests.
5. `$state`: ADT state class with its own unit cases, undo log, change rows and columns, record_version 3. Bed-message sources included.
6. `$merge`: alias maps and the per-event actions; the 11 merge fixtures.
7. `$abi`: C and Python calls, counters, docs, `abi_surface.txt`, ABI_CHANGES entry.
8. `$struct` (owner 2026-11-22: Q8 = HAPI structure jars (download) and hl7apy (`.venv`), cross-checked): generate per-version message-structure YAML (event map, groups, segment order, repeats) from each source into `profiles/hl7/hl7_messages/hapi/` and `profiles/hl7/hl7_messages/hl7apy/`, a cross-check test listing every difference, kept for comparison with the hl7 spec YAML later (stage 12, R15); the hand-table check test reads them.
9. Differential harness (Q6). Then precheck, `frugal test --changed` per step; one commit per step on the branch.
10. Profile the mixed corpus path, then re-run the mixed gate rows (exclusive, quiet machine); stage-end ASan as usual.
