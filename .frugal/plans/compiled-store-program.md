# Closing the new/old Session gap: the row program (draft for owner review)

Planner draft 2026-11-16 at 8f9f4f7 (read-only). Context: the post-round gate failed (new/old median mixed 0.942/0.928, vitals
0.917/0.903, waveform 0.970/0.932 for g100/g1; .frugal/plans/step5-refactor.md). Recommendation: S1 + S2 + S3 with the phase-2 gate
after S2 and S3; if it still fails after S3, take alternative A (switch now, optimize after B). Estimated chance all six rows reach
0.95: about 35%.

## What the code shows
- Low rows per message (vitals ~2.5): the ~1.4k cycles/msg store-path gap is per-call and per-row bookkeeping, not per-cell writes.
- A field program exists (`build_program`/`store_program`, `core/src/extract.cpp` ~1352-1605) but each row still pays two done_ reset
  loops, find_tag, the store_segment prologue (FieldCursor, std::string esc, lambdas), a noinline call, per-item done_/mask/shape/irun_
  checks, a post-loop calling none_item, and fill callbacks.
- Fill columns are never run columns: every Session fill is a std::function call (sfill_) plus a checked append (per row channel,
  channel_type, period; per call msg_time, msg_tz, hospital, bed_unit, bed_id).
- At g1 every run optimization is off (`set_view(b.rows() != 0)`, ~1942): hence ISS-300.
- History: F4/F6/F7/G3 cut instructions without moving cycles; a per-row fill callback did not pay (G3); run open/close per group ~2.0k
  (R1a); ISS-300 attempt 1 zeroing to capacity +2-3.5%.

## (1) Design: the row program
Built in `prepare_runs` per tag with row-scope items: a flat array of ~16-byte row steps (field, op, comp/part, run column, item index),
ops = text run, op_sib pair, plan run (f32/dt); `TagIdx` gets rp_first/rp_count. For a row segment, `row()` runs one executor instead of
the done_ resets, store_segment, store_program and the post-loop: read the field, skip empty (null = unwritten run row), call a shared
leaf helper. No done_/mask (a row segment is visited once; RunCol::mark asserts in debug). Covered items leave by_scope_/rscope_.
Equality: op_text/op_sib/op_plan bodies become always_inline helpers shared by both paths (text_cell_run, put_fit/put, OBX-5 cache,
plan_at with value_rules). Coverage: kNoExtras, runs view, every row item a run item, no field >= 64, no op_general, no empty_from, no
dict/partition kinds; anything else falls back per tag, per prepare. Message and parent scopes keep the field program.
Fills (S3): `Item::given` with a per-call value table passed to store_rows (message 1, parent per group, row per row); fill columns
become run columns; Session fills the table in group() and drops fill()/sfill_. Time: dt steps in segment order (fold order unchanged).
Extras: not involved.
Tests: shared helpers + a differential test with the same binding plus an extras column as oracle (pattern at extract_test.cpp ~1255,
~3418) + a variant binding forcing the fallback (three-way equality); a synthetic corpus at g1/g100 (OBX-2 mix, "", components,
repetitions, escapes, invalid UTF-8 untrusted, DST-fold OBX-14); canons byte-identical; session_diff, bed_rows_test (both engines),
perf_hash_test unchanged. No hardware literals.

## (2) Expected gain
Needed: vitals g100 ~-3.5% (~-0.5k, aim -0.7k), mixed g100 ~-0.9%, waveform g100 passes; vitals g1 ~-5%, mixed g1 ~-2.4%, waveform
g1 ~-1.9%. S1 -0.25..-0.45k realised (bookkeeping -0.35..-0.6k at 50-70% conversion); S3 -0.2..-0.35k; together vitals g100 ~0.945-0.97.
S2 carries S1/S3 to g1 and removes the append-view extra minus run opening: net -1..-2.5k on g1, uncertain.
Probability: vitals g100 >= 0.95 ~60%, vitals g1 ~45%, mixed g100 ~80%, all six ~35%. Noise is the size of the margin (old Session
alone moved up to 4.5% between runs).

## (3) Stages (each kept only under G-keep; phase2.py after S2 and S3; stop when all six rows >= 0.95)
S1 row program (g100): `core/include/hl7core/extract.hpp`, `core/src/extract.cpp`, `core/tests/extract_test.cpp`, `docs/DESIGN.md`;
~200 core + ~150 test lines; stop and return to the owner if under -1% on vitals g100.
S2 ISS-300 retry, runs sized to this call's rows (g1): `core/include/hl7core/batch.hpp`, `core/src/batch_runs.cpp`, extract.hpp/.cpp,
`core/tests/batch_test.cpp`, extract_test, `core/tests/capi_test.cpp`; changes the ISS-273 open-run contract; base
tmp/iss300-attempt1.patch; ~40 + ~80 lines; fallback: an append-sink instance of the row program.
S3 given fills as run cells: extract.hpp/.cpp, `core/src/session.cpp`, extract_test, `core/tests/bed_rows_test.cpp`; ~100 core,
~-50 Session, ~100 test lines; supersedes ISS-282 (G3).
S4 (optional) ISS-303 retry, a shared per-row cursor: only if the gate misses by <= 1% after S3.
Risks: a second store path in a 2,100-line file (offset by B's ~-3,600 lines); S2's contract change; value_rules profiles untuned.

## (4) Owner decisions [planner's recommendation]
D1 a second store path kept equal by shared helpers + the extras-binding oracle [yes]. D2 row scope only [yes]. D3 Item::given + per-call
value table, Session drops fill()/sfill_ (Session keeps a reused per-call value vector: thin-wrapper rule?) [yes]. D4 g1 via the ISS-300
retry, append sink as fallback [yes]. D5 no runtime/test toggle; the extras binding is the oracle [yes]. D6 ISS-303 deferred unless the
miss is <= 1% [yes]. D7 which statistic decides the gate: best or median of 9? (the post-round result was read on medians).

Owner 2026-11-16: row program now, before the switch (S1, S2, S3; S4 per D6). D1-D6 as recommended; D7 median of 9 interleaved
decides the 0.95 gate; the invalid-UTF-8 fill fix and its regression test go in S3.

## (5) Alternatives
A switch now at ~0.90-0.94 (A, B, D), then S1-S3 against Session alone after B (no second engine to keep equal); C ABI/Python g1 pass
G-reg, C++ full-take g100 and nanobind g512 would fail it. B lower the gate to 0.92 on g100, g1 via G-reg only. C S1 alone, then decide.

## Possible bug (unconfirmed)
Session's fill text() passes a channel name that is not valid UTF-8 to the checked append_bytes, which throws; add() rethrows and the
message is lost (`core/src/session.cpp` ~930/952; bed_rows.cpp ~764 has the same logic, so session_diff does not see it). Conflicts with
ISS-271 (a bad cell is counted and stored as null). Unchecked: whether a recipe-derived name can carry raw input bytes. Fix: given text
values follow text_cell_run's rule (count, store null), in S3. Regression test: an untrusted message whose OBX-3 name is invalid UTF-8
stores every other cell and counts bad_utf8.

## Trace map
OBJ-001 > CAP-001 > REQ-068 > ISS-202 > ISS-234. Proposed (not filed): design "Row program" (part_of REQ-068); S1 task, S3 task
(part_of ISS-234); ISS-300 back to accepted with the S2 addendum; ISS-282 superseded by S3; ISS-303 stays deferred.

## Results 2026-11-16
S1 (ISS-304) kept, e6329a1: vitals new g100 cycles -2.0%, instructions -3.8% (pstat best of 9). S2 (ISS-300) failed: new g1 +2.9..3.7%
(per-call run open/trim ~12k instr/msg); reverted, deferred. S3 (ISS-305) failed on an idle host: vitals g100 -0.4%, new g1 +0.9..1.2%;
reverted, deferred; its ISS-306 fix lands alone. Owner then chose alternative A: switch at the measured ratios.
