# ADT log: how a bed stay ends ("the end row") — design review, 2026-11-23

Design only; no code. For the owner to decide before the ADT state redesign is built. Serves REQ-079, REQ-080; input to ISS-489
(redesign), ISS-496 (rebuild), ISS-497 (canonical IDs). Code cited: HEAD (branch phase-e) `core/parse/adt_state.cpp` (`cpp`),
`core/parse/extract_site.cpp` (`site`); the prototype `.claude/worktrees/agent-a4fb60c65e4e5ca57/core/parse/adt_state.cpp` (`proto`).
Measurements: `build/agent-report-iss489.md` (`prof`), `.claude/worktrees/agent-a0631b04f8800e26c/build/agent-report.md` (`r1`),
`.claude/worktrees/agent-a4fb60c65e4e5ca57/build/agent-report.md` (`r4`).

Terms: **stay** = one visit (HEAD: one patient) in one bed from a start time to an end time; **placement** = the state's record of
an open stay; **end row** = a row with change 2; **closing row** = any row from which a consumer learns that a stay ended (today: an
end row, a move row, or a merge row with `prior_bed_raw`); **inferred end** = an end no message states (the state deduces it).

Row today (format b, `patient_to_bed`, record_version 3, 25 columns; `profiles/records/patient_to_bed.yaml:5-21`,
`docs/HL7CORE_PY.md:314-335`, DDL `tools/pipeline/ddl/postgres.sql:160-187` with primary key `(control_id, seq)`): the 10
patient_common columns (`patient_id`, `patient_id_raw`, `visit_id`, `visit_id_pid18`, `visit_id_pv119`, `patient_name`, `given_name`,
`family_name`, `middle_initial`, `patient_class`), then `hospital`, `bed_unit`, `bed_id`, `bed_raw`, `time_ns`, `source`,
`control_id`, `seq`, `source_offset`, `event_code`, `patient_id_pid`, `patient_id_obx`, `change` (0 start, 1 move, 2 end, 3 merge),
`prior_patient_id`, `prior_bed_raw`. The C ABI and Python expose it only as a generic batch and through the generated schema
(`cabi/include/hl7core/cabi/hl7core_c.h:257` is the one named symbol; `bindings/python/hl7core/session.py:245`).

## 1. Every way a stay ends

"Rows alone" = can a consumer that holds only the stored rows find the stay's end time, and how.

| # | Case | HEAD rows | Redesign rows (prototype) | End time from rows alone? |
|---|---|---|---|---|
| 1 | Discharge A03, cancel admit A11 | one end row, message time, bed of PV1-3 else the stored one (`cpp:203-228`, `site:178`) | same, keyed by visit (`proto:394-426`) | yes: the patient's (visit's) next row. A11 means "never admitted"; only `event_code` says so |
| 2 | Transfer A02 (also A08 etc. with another bed) | one move row on the new bed; the bed left only as `prior_bed_raw` text (`cpp:191-195`) | same (`proto:384-389`) | by patient/visit: yes (next row). By bed: **gap G2**, the old bed has no row of its own |
| 3 | Displacement (another patient arrives, no leaving message) | end row for the occupant (stored bed, no PID text, time of the arriving message) + start/move row (`cpp:135-154`) | same, per visit; unit-only beds (id "0") included (`proto:287-299`) | yes, but the end is inferred and looks like a discharge: **G3**. Time is an upper bound; see G4 |
| 4 | Same patient, new visit, same bed (readmission, no A03) | **no row**: same patient and bed is "unchanged", the new visit is not even stored (`cpp:168-171`): **G5** | end row for the old visit + start row for the new (displacement, `proto:369`) | HEAD: no. Redesign: yes (inferred) |
| 5 | A visit ID seen under another patient | not applicable (keyed by patient) | end row for the old patient's placement, then start (`proto:349-355`) | yes (inferred) |
| 6 | Patient merge, both in beds | ONE merge row: survivor's bed, `prior_patient_id`, `prior_bed_raw`; **no end row** for the prior's stay (`cpp:294-301`) | same rule, one merge row per prior placement (`proto:450-466`) | **gap G1**: only by a special rule (merge row with `prior_bed_raw` set = the prior's stay in that bed text ended) |
| 7 | Visit merge, both in beds | no row at all (visits are renamed in place, `cpp:264-272`) | one merge row, survivor's bed, `prior_bed_raw`; no end row; **the prior visit ID is not on the row** (`proto:531-539`) | **gap G1**: the ended stay can be found only by matching bed text |
| 8 | A44 account move onto a patient that keeps its own stay | merge row with `prior_bed_raw`, no end row (`cpp:294-301` via `move_account`) | same for the placeholder-visit conflict (`proto:573-579`) | **gap G1** |
| 9 | Patient merge, only the prior in a bed | merge row; the stay continues under the surviving ID (`cpp:303-307`) | same (`proto:468-477`) | not an end. The consumer must rename its open stay, or later rows will not match |
| 10 | Cancel discharge A13 | treated as an observation (`site:156,186`): a new start row. The earlier end row stays | same | **gap G6**: one real stay shows as two, with a false end at the A03 time |
| 11 | Cancel transfer A12 | an observation: a move row back to the bed in PV1-3 | same | stay in the first bed shows as two stays (G6) |
| 12 | A17 swap | two move rows, no displacement (`site:1079-1081`) | same | yes |
| 13 | A03 that names no known entry (after a restart, after a displacement, or a visit ID that differs from the placement's, `r4:42`) | no row (`cpp:207-210`) | no row (`proto:406-410`) | **gap G7** when the stay is in fact open under another visit ID: it stays open until displaced |
| 14 | A03 / arrival without PID-3 | observation dropped, counted `dropped_no_pid` (`site:956-957`): no end, no displacement | same | no: the stay stays open (counted, not flagged per stay) |
| 15 | End or displacing message with no MSH-7 | the row is stored with `time_ns` null (`site:891`) | same | **gap G8**: the stay is closed but has no end time |
| 16 | Bed message whose PID ID and OBX ID differ | both get a placement in the bed; the index keeps the later one (`site:1640`, `cpp:183,198`) | to check in the prototype | **gap G9**: a displacement ends only the indexed ID; the other placement never ends |
| 17 | Pruning (`adt-prune.md`) | - | never ends a stay: an open placement pins its names | not an end |
| 18 | Restart, `reset_adt_state` (ISS-496) | state cleared, no rows; open stays get no closing row, the next message for the same patient gives a second start row | same until ISS-496 is built | **gap G10** |
| 19 | Stay never ended by any message (no A03, bed not used again) | open forever; no time limit | same | open, correctly unknown |
| 20 | A message that throws | rows and state rolled back (`cpp:106-120`) | same | not an end |

Findings (root cause, fix, files; "read" = found by reading code, not run):

| ID | What / impact | Root cause | Fix | Files |
|---|---|---|---|---|
| G1 | Merge conflict ends a stay with no end row; on a visit merge the ended visit is not named | the conflict is folded into the merge row (`cpp:294-301`, `proto:460-463, 536-539, 576-579`) | emit an end row for the prior's stay before the merge row, with the IDs its start row carried (option 4) | `adt_state.{hpp,cpp}` |
| G2 | A consumer keyed by bed keeps a moved patient in the old bed (`join.py:65-69`; `r1:189-194`, verified there) | a move row is keyed on the new bed only | consumer side: key stays by visit and close on any later row of the visit (section 3), and fix `join.py`; no new columns needed | `eval/tests/support/python/hl7core_testing/join.py` |
| G3 | An inferred end cannot be told from a discharge | both use change 2 | change code 4 (option 3) | yaml, docs, `join.py:68` |
| G4 | A late message for another patient displaces the occupant with a time before the occupant's start: end < start (read) | `displace` has no time check; the stale check covers only the same patient (`cpp:172` vs `cpp:135-154`) | owner decision Q4; simplest: a displacing observation older than the occupant's placement from the same source counts `stale` and changes nothing | `adt_state.cpp` |
| G5 | HEAD: readmission to the same bed without an A03 gives no row | placements keyed by patient | fixed by the redesign (visit keys) | - |
| G6 | A13 / A12 leave a false end in the log | cancels are observations (`site:156`) | owner decision Q5; rows alone can repair it only with a consumer rule on `event_code` | `site`, docs |
| G7 | A03 with another visit ID leaves the stay open | `end` looks the visit up by ID only (`proto:399-410`) | owner decision Q6: fall back to the patient's placement in the bed of PV1-3 | `adt_state.cpp` |
| G8 | Closing row with null time | null time is kept (Q34) | none proposed; count it (a counter exists: `null_time`) and list it per corpus | - |
| G9 | Two IDs of one patient leave a placement that never ends; the patient's later return to that bed gives no start row (read) | the second observation skips displacement and takes over the bed index (`cpp:183,198`) | one placement with two IDs, or `displace` ends every placement of the bed | `adt_state.{hpp,cpp}` |
| G10 | Restart loses open stays | state in memory only | ISS-496; section 3 says what rows must hold | - |

Regression tests proposed (owner decides), all in `eval/tests/core/session_test.cpp`: G1 both merge kinds expect an end row then a
merge row; G4 the late displacing message; G9 PID ID + OBX ID in bed X, then a third patient; G6/G7 once decided. Plus one
invariant test over the 9 corpus files: **every start or move row is closed by exactly one later row of the same `visit_id`, or its
placement is still open in the state at the end** (replay the rows, compare with the state dump).

## 2. Options

| # | Option | Rows and columns |
|---|---|---|
| 1 | Keep b as is | section 1; gaps G1 and G3 stay |
| 2 | b, slim end row | needed to close a stay: `visit_id`, `patient_id`, `hospital`, `bed_unit`, `bed_id`, `bed_raw`, `time_ns`, `change`, `source`, `event_code`, `control_id`, `seq`, `source_offset` (13). Not needed (12): `patient_id_raw`, `visit_id_pid18`, `visit_id_pv119`, the 4 name columns, `patient_class`, `patient_id_pid`, `patient_id_obx`, `prior_patient_id`, `prior_bed_raw`. In one table "slim" means nulls, and an inferred end row already has them null (`site:904,910`; `r1:13-16`). A real saving needs a second, 13-column output |
| 3 | b + change 4 "end, inferred" | the same row; change 4 for cases 3, 4, 5 (and 6-8 with option 4). No column |
| 4 | End rows also for merge conflicts | an end row for the prior's stay (IDs as on its start row, stored bed, time of the merge message), then the merge row without `prior_bed_raw` |
| 5 | Format a: one row per stay, written when it ends | `visit_id`, `patient_id`, bed columns, `start_time_ns`, `end_time_ns`, end cause, the end message's `control_id`/`seq`/`source_offset`. 5a: nothing at start. 5b: also an open row at start, which is b whose closing rows carry one more column, `start_time_ns` |
| 6 | No end row on displacement (old variant C) | the arriving row names the displaced occupant in `prior_patient_id`; with visit keys it also needs a new `prior_visit_id` |

Is option 6 format c? Its displacement row is exactly a per-bed transition (bed X: old occupant -> new occupant), which is what
format c is; its other rows stay paired events. So it is c for one case and b for the rest. It carries what made c unsuitable on
that row: an end hidden inside an arrival, and `prior_patient_id` meaning two things (merge source, displaced occupant; `r1:177-178`).

## 3. Costs

DB operations (I = insert, U = update of one row found by index, L = one index lookup). **Log** = rows stored as emitted, stays
derived at query time. **Stay table** = the application keeps one row per stay (`visit_id`, bed, start, end) next to the log.

| Option | Admit | Discharge | Displace | Stay (start, end), log | Who is in bed X at T, log | Stay table upkeep |
|---|---|---|---|---|---|---|
| 1, 3 | 1 I | 1 I | 2 I | 1 L by (`visit_id`, time): the start row and the visit's next row. Merge conflict: + 1 L by bed text (G1) | 2 L: latest row on X at or before T, then that visit's latest row at or before T (it may have moved away) | admit 1 I; discharge 1 U; displace 1 U + 1 I; merge conflict needs the special rule |
| 2 (second output) | 1 I | 1 I | 2 I, one of them narrow | as 1, over two tables (2 L) | as 1, two tables | as 1 |
| 4 (with 3) | 1 I | 1 I | 2 I | 1 L, every case | 2 L, every case | as 1, no special rule; merge conflict 1 U |
| 5a | 0 | 1 I | 1 I (+ 0) | 1 L, 1 row; an open stay is not visible | 1 range L on (bed, start, end); the current occupant is not visible | the log is the stay table |
| 5b | 1 I | 1 I | 2 I | 1 L, 1 row (the closing row holds start and end); open stay: its start row | closed stays 1 range L; open stays + 1 L | none needed, or as 1 |
| 6 | 1 I | 1 I | 1 I | normal 1 L; a visit with no next row needs + 1 L by bed to tell "open" from "displaced" | 2 L | same as 1: 1 U + 1 I, read from one row |

Parser cost. One `patient_to_bed` row costs about 4.0-4.5K instructions (`prof:28`: +4,460 for the second row and three columns;
`r1:51`: U 39,108 vs C 35,139 = 3,969 on vitals20 new g100). It matters only where displacement is constant: the synthetic set
(2.0 rows/msg, `prof:22-23`). On `synth_stays` all variants are within 0.6% (27,493-27,649, `r1:69`) and option 6 removes 4 rows of
16 in vitals and none in adt or mixed (`r1:74-75`). Estimates, not measured:

| Option | Instructions | ABI / schema / tests |
|---|---|---|
| 1 | 0 | none |
| 2 | nulls: done, about 50 instr/msg (`r1:13-16`). Second output: at most 1-1.5K of the 4K per inferred end; one more batch per take | a new record kind: take order, kind IDs, DDL, Python `Outputs`, docs; the consumer reads two tables |
| 3 | 0 | no column. `patient_to_bed.yaml:19`, `docs/HL7CORE_PY.md:321`, `docs/ABI_CHANGES.md`, `join.py:68` (must accept 4), `session_test.cpp:1252-1263`, `test_session.py:296`, `test_baseline_dv.py:627`, corpus pins |
| 4 | about +4K per merge conflict; conflicts are rare (count them on `synth_visits`) | row counts in `session_test.cpp:1382-1390`, corpus pins; `prior_bed_raw` doc |
| 5a | fewer rows than b (one per stay, not two) | new record (two time columns), record_version, every golden file, `join.py`, bench and gate row counts; ISS-496 cannot rebuild from rows |
| 5b | + 1 column: one cell per row, and per-take cost per column on g1 rows (about 0.3-0.5K per take, from `prof:48-50`) | one appended column, record_version 3 -> 4, DDL, `session.canon:94-96`, docs |
| 6 | -4K per displacement (synthetic: -10%); 0 on realistic sets | + `prior_visit_id` column; displacement tests (`r1:152-154`), corpus pins (synthetic 19,994 -> 10,000 rows), docs, `join.py` rule |

Any change that is accepted should ride on the planned `patient_to_bed` -> `visit_to_bed` ABI change: one record_version step,
one regeneration (`records.hpp`, `schema.json`, DDL through the precheck), one re-pin of golden files and benchmark row counts.

Interactions:
- **Undo copy.** No option adds a kind of state edit. An extra row is one more row to truncate on roll back. `start_time_ns` (5b)
  is already in the placement: `Entry::time` is set only when a start or move row is written (`cpp:189`, `proto:375`).
- **ISS-496 rebuild.** An open placement needs: visit ID (and whether it is a placeholder), patient ID, account, bed key and raw
  text, time, source. Start and move rows hold these. The open placements are then "rows not yet closed", which is right only if
  every stay end has a closing row: true for 4, false for 1 and 3 (G1), needs the displacement rule in the rebuild for 6, not
  possible for 5a (an open stay has no row; a saved state is required). The invariant test above is the rebuild's acceptance check.
  To check: how a placeholder visit shows in `visit_id` (`proto:264-273`).
- **ISS-497 canonical IDs.** A closing row must carry an ID the consumer can match to its open stay. Today an end row carries the
  surviving ID, so the consumer must apply each merge row to its open stays first (1 U per merge). With option 4 the conflict's
  end row is written before the merge row and carries the old IDs: it matches without any alias lookup.

## 4. Recommendation

**b + option 3 + option 4**, and the rule they establish: every stay that ends gets exactly one closing row with the `visit_id` of
its start row; an inferred end has change 4. Cost: no column, no measurable instructions on any set. Offered, not included: 5b's
`start_time_ns` on closing rows. It answers "start and end of a stay" from one row, for one column; decide after measuring.
Not recommended: 2 (the null form exists; a second output is not worth a new record), 5a (hides open stays, blocks the rebuild),
6 (saves only on the synthetic set, is format c for that row, needs a column).

Prototype and measure (prototype worktree, NU-hyb+SC, quiet machine, same driver as `r4:91-93`):
- Variants: E0 as is; E1 = change 4 + conflict end rows; E2 = E1 + `start_time_ns`.
- On synth, synth_stays, synth_visits x vitals/adt/mixed, new g100 and g1: instructions (best of 9), cycles (median of 9).
  Expect E1 = E0 within noise; E2 shows the per-column cost on g1.
- Rows per corpus by change code (not done before, `r1:201`), and the counters `displaced`, `unit_displaced`, `merge_conflict`,
  null-time closing rows.
- The invariant test on all 9 corpus files, for E0 (expected to fail on merge conflicts in synth_visits) and E1 (must pass).
- Real feed (owner, command line, counts only): displaced, unit_displaced, merge_conflict and null-time closing rows per message.

Open questions for the owner:

| # | Question | Recommendation |
|---|---|---|
| Q1 | One code 4 for every inferred end (displacement, visit under another patient, merge conflict), cause read from `event_code`? | yes, one code |
| Q2 | Merge conflict: end row first, then the merge row with `prior_bed_raw` null? | yes |
| Q3 | `start_time_ns` on closing rows (5b)? | measure E2, then decide |
| Q4 | G4: a displacing message older than the occupant's start: ignore as stale, or keep the row? | stale, when from the same source |
| Q5 | G6: should A13 reopen the stay (a new change code, or a consumer rule on `event_code`)? | consumer rule now; revisit with real A13 counts |
| Q6 | G7: A03 whose visit ID has no placement: end the patient's placement in the bed of PV1-3? | yes, counted |
| Q7 | Unit-only beds (id "0") take part in displacement: each arrival ends the previous patient of the unit. Are those ends wanted in the log as change 4, or should such units not displace? | keep the decision; watch `unit_displaced` on the real feed |
| Q8 | G9: one placement with two IDs, or end every placement of the bed? | one placement |
| Q9 | Do these changes ship with the `visit_to_bed` rename (one ABI step)? | yes |

## Owner decisions (2026-11-24)

All as recommended: b + option 3 + option 4; measure E0/E1/E2. Q1 one code 4. Q2 end row first, merge row with `prior_bed_raw`
null. Q3 decide after E2. Q4 stale when same source. Q5 consumer rule now. Q6 yes, counted. Q7 keep; watch `unit_displaced`.
Q8 one placement. Q9 ship with the `visit_to_bed` rename.

Measured (prototype E0/E1/E2, 2026-11-24; `agent-a4fb60c65e4e5ca57/build/agent-report.md`): E1 = E0 within noise; E2 +0.5-0.8%
instr on synth, <= 0.15% elsewhere, cycles within spread. Replay invariant: E0 fails on synth_visits adt/mixed, E1/E2 pass.
Owner (2026-11-24): keep `start_time_ns` (E2). Fix G11 (placeholder re-keyed to a real visit: write a merge row) and G12 (D15
account-merge rename of a PID-18 visit: write a merge row). Visit-merge rows name the prior visit in a new `prior_visit_id` column.

## Trace map

- OBJ-001 > CAP-003 > REQ-079 (changes), REQ-080 (merges). ISS-489 (redesign prototype), ISS-496, ISS-497.
- Proposed items (register with `frugal-capture` after the owner's review; each part_of one parent): issue "inferred end: change
  code 4" (REQ-079); issue "merge conflict writes an end row" (REQ-080); issue "displacement by an older message" (REQ-079, G4);
  issue "two IDs of one patient leave an open placement" (REQ-079, G9); issue "bed join ignores move rows" (REQ-079, G2);
  A13 and A03 fallback once Q5, Q6 are answered.
- Edit scope when built: `core/parse/adt_state.hpp`, `core/parse/adt_state.cpp`, `core/parse/extract_site.cpp`,
  `profiles/records/patient_to_bed.yaml`, `docs/HL7CORE_PY.md`, `docs/ABI_CHANGES.md`,
  `eval/tests/support/python/hl7core_testing/join.py`, `eval/tests/core/session_test.cpp`,
  `eval/tests/python/hl7core_py/test_session.py`, `eval/tests/python/differential/test_baseline_dv.py`.
