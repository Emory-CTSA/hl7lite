# Step 5: Session / extract-bed speed (ISS-234; extract-bed items ISS-236)

Trace: OBJ-001 > A.1.1 (TODO.md) > ISS-234 (Session on PlanExtractor + optimizations), ISS-236 (extract-bed gate).
Gates: phase-2 new Session >= old Session (median - spread); extract-bed g100 u0 / Session >= 0.95.
Sources: Fable profile and review 1 (2026-11-10, profile before F1), Fable review 2 (2026-11-11, profile at ddbd30e; scratchpad
`fable/review2.md`, summarized below). Durable record of kept and reverted changes: docs/DESIGN.md, "Session store path speed".

## Owner answers (2026-11-11)

- Commits: each kept fix committed (pre-approved) after green `frugal test --changed`, canon checks and the measurement.
- Keep rule: cycles/msg -1% or better on the target engine, no > 1% regression elsewhere; borderline: keep and flag.
- Invariant failure: revert that fix with Edit (no git state commands), record it, continue.
- F10: try both designs, keep the faster.

## Round 1 results: F1-F10

perf stat -r5 (F4 re-check -r9) instructions and cycles per message, core 7, one thread, each fix against the previous kept build.
"new" = new Session full-take g100; "bed" = extract-bed g100 u0.

| Fix | What | Result | new instr / cycles | bed instr / cycles |
|---|---|---|---|---|
| F1 | prepare key, segment skip, tag map | kept 066e22f | -2.8..-3.3% / -2.2..-3.5% | -0.3..-0.9% / -1..-3% |
| F2 | one dt separator scan, cached fit | kept 066e22f | -0.7..-3.5% / -1.8..-4.0% | +0.1..+0.5% / flat |
| F3 | op_sib (OBX-5 value/raw pair), no resolver copy | kept 066e22f | -1.1..-3.7% / 0..-3.6% | +0.2% / flat |
| F4 | inline unchecked text/null appender | reverted (twice) | -0.1..-1.0% / +-0.7% | -0.1% / +-0.4% |
| F5 | per-segment FieldCursor | kept 9d91033 | -0.4..-1.8% / -0.2..-0.6% | -1.0..-1.9% / -0.3..-1.7% |
| F6 | store_rows_impl templated on the fill callable | reverted | flat / +0.2..+1.0% | flat / +0.5..+1.0% |
| F7 | row items split fill/other + generation-stamped done_ | reverted | +0.1..+0.3% / +0.1..+0.7% (one +8%) | +0.2..+0.5% / +0.5..+1.6% |
| F8 | ObxRow field array unzeroed, field(n) bounded by nf | kept 0116a80 (borderline) | +0.4..+0.6% / about -1% (2 runs) | flat |
| F9 | extras-path message/parent text written once with the count | kept ddbd30e (borderline) | flat | -0.4..-0.7% / -0.5..-1.7% |
| F10 | TextMemo probe: hash in slot; inline 16-byte prefix | reverted (both) | +0.1% / +-1% | flat |

Cumulative, pre-F1 -> ddbd30e, instructions/msg: new g100 vitals -11.3%, mixed -6.1%, waveform -4.9%; bed vitals -2.7%,
mixed -1.5%, waveform -1.3%. Gates at ddbd30e (best of 9, load < 2): extract-bed g100 u0 / Session 0.97 / 0.93 / 0.98
(mixed / vitals / waveform; vitals fails); phase-2 new/old full-take g100 0.889 / 0.814 / 0.937, full 0.900 / 0.807 / 0.905 (fails).

Why the reverted ones failed (review 2): F4 removed ~6 predicted checks, but the per-cell cost is the validity RMW and the
data/offsets growth stores; F6's cost is fill()'s body, not the std::function thunk, and the template grew code; F7 moved a cheap
vectorized done_ reset onto every done_ read; F10 sped memo hits while the cost is memo misses (resolver map + string copies).
Lesson: per-call micro-fixes shaved instructions off a path whose shape (per-row item scan, per-cell growing appends, explicit
nulls, per-cell report plumbing) stayed; the gain is in changing that shape.

## Where the gap is (review 2, vitals g100; full is the same picture)

new 89.6k instr / 35.3k cycles vs old 73.7k / 29.6k (IPC 2.54 vs 2.49; same LLC misses): an instruction-count gap of 5.7k cycles.
1. Row machinery +43%: per-row done_ loops, store_segment setup, store_program bookkeeping (~25 instr per text cell before the
   appender), 4 ScopeFill calls per row, plan() for OBX-5 per row. BedRowBuilder: constant column positions, inlined RunCol writes.
2. Typed decode +34%: dt_one copies TimeValue three times, per-cell counters, accepted_digits scan with no digits column, hl7_null
   twice, put_fit tail; OBX-5 one float through engine_ops()->decode into buf_.
3. Cells +19%: explicit null per absent field (none_item -> null_item -> put_null) and three growing vectors per text cell, versus
   pre-sized runs where an unwritten row is null for free.
mixed / waveform: per-call store_rows_impl overhead and F32::decode_marked (list path, new only) dominate.

## Round 2 plan: merged optimizations (ranked)

Each keeps per-column write order and the fold stream order (OBR-7, OBR-8, then OBX-14 in row order), so both canon files stay
byte-identical. All change generic kNoExtras / shared paths; none is benchmark-specific.

| # | Change | Merges | Expected, vitals g100 | Risk | Size |
|---|---|---|---|---|---|
| P1 | Column-wise per-group row pass over pre-sized runs | F4+F6+F7+F9 (+F5/F8 cursor, F1 per-group decisions) | -2.9..-3.8k of 5.7k cycles/msg | medium-high | ~450 lines |
| P2 | OBX-5 plan memo + direct one-float decode | extends F3 | -0.6..-0.8k | low | ~50 |
| P3 | dt_one / put_fit slimming | reshapes F2 | -0.3..-0.5k | low | ~40 |
| P4 | hrecipe miss path (arena memo, ring eviction, one cache per miss) | replaces F10 | -0.8..-1.2k in both engines (ratio flat) | low | ~80 |
| P5 | decode_marked clean-list fast path (annotate first) | new | ~25% of the mixed gap | low-medium | 30-60 |
| P6 | store_rows_impl per-call overhead (Session passes a trusted row list + tags) | reshapes F1 | -0.2..-0.4k, most on waveform | low | ~60 |

- P1 (extract.cpp, batch.hpp/cpp, session.cpp): for a kNoExtras binding with no RowFill and only text / fill / op_plan-with-cached
  shape / op_sib / dt row items (otherwise today's path), store each parent group as: the parent segment as today, then per row item
  all rows of the group into a run opened with RecordBatch::run_open(c, n, bytes) (exists) and closed with run_close; an absent field
  writes nothing (null for free); rows read from a caller-supplied row field table (Session's ObxRow fields: no cursor per row);
  ScopeFill gains a row-span form (item, first_row, n); no done_ for row items; list columns keep per-row list appenders. Must
  reproduce the tshape_ null rule, empty_from copy, op_sib raw-sibling rule, first_too_wide position and time counters.
- P2: a 4-entry memo (OBX-2 first-rep -> PlanRef, keyed with gen_/shape_key_) in the op; put_fit's clean fast_f32 calls the F32
  single-token decode directly (no buf_, no null_tokens scan).
- P3: resolve TimeValue in place, skip accepted_digits without a digits column, one hl7_null test, put_fit specialised for
  ncols == group width, counters accumulated locally and added once per call.
- P4 (session.cpp TextMemo/hrecipe; bed_rows.cpp too if the reference stays comparable): arena-backed entries, ring eviction instead
  of clear-all at 4096, Resolver::exec directly so one cache is probed per miss.
- Pairs alone (F4+F6, F5+F8, F7+F9 on today's appenders) are <= 0.3k each: fold into P1, don't do separately.
- Order: P2, P3 (low risk, quick, measurable alone), then P1 (one fix, own A/B, extensive differential tests), then P6, P5, P4.
  P1+P2+P3 projected: vitals new/old ~0.95-1.0, at or just under the phase-2 gate.

## Round 2 revised: Session stays a thin wrapper (owner, 2026-11-11)

Owner constraint: Session wraps the Extractor; minimize Session logic. Review 2's P1 (Session-supplied row field table, Session
span fills), P4 (Session memo) and P6 (Session-built trusted row list) each grow Session. Revised: shared per-message state and the
row path live in PlanExtractor; Session reads from it and shrinks. Today Session holds its own OBX field pass (walk -> ObxRow),
OBX-3 channel cache and vendor lookup, the waveform period rule (ISS-143), row selection/grouping, header recipes with TextMemo, and
fill() for 12 cell kinds through ScopeFill.

Reviewed by Fable review 3 (2026-11-11, scratchpad `fable/review3.md`); the table below is the corrected version.

| # | Change (extractor-owned) | Merges | Expected (vitals g100 cycles/msg) | Session effect |
|---|---|---|---|---|
| R0 | Lazy per-message segment index in PlanExtractor, keyed on m.generation(): exact tag, the binding's TagIdx, row/parent roles and groups, extras set ids, optionally the cursor. Replaces set_ids/role_/find_tag per call (else extract-bed regresses). Limited to tags + TagIdx for store_message with a narrow binding. NOT held: a component split per field (a second body pass to save ~120 samples; 21 of 23 bound vitals fields have one item, so generalised F3 is not real), dt scan results (F2 already scans once at use), per-OBX field tables (Message already indexes every token: a field read is 2 loads) | F1+F5 (F3 generalisation and F2 dropped) | -0.3..-0.5k | walk can read OBX fields through Message cursors instead of copying them into ObxRow |
| R1 | P1 column-wise per-group row pass over pre-sized runs, rows read through R0/Message cursors; preconditions listed per item kind; fills as extractor kinds (Q1-a/b) or ScopeFill row-span | F4+F6+F7+F9 on R0 | -2.6..-3.6k (P1's gain survives without a Session table; run_open byte pass ~0.2k) | no row field table in Session; F6 disappears with Q1 |
| R1x | R1 for the extras path (row-wise by construction today) | F9 | the only way R1 helps extract-bed | none |
| R2 | P2 OBX-5 plan memo + direct one-float decode; also on the extras path (plan() is 4.2% of extract-bed) | F3 | -0.6..-0.8k; helps bed most | none |
| R3 | P3 at dt_token level (reaches put_general too); independent of R0 | F2 | -0.3..-0.5k | none |
| R4 | Rebuild the existing Resolver memo (replace its unordered_map, eviction safe for an in-use Result); not reached by the plain Extractor | F10 | ratio flat (both engines) | TextMemo / hmemo_ leave Session |
| R5 | decode_marked clean-list fast path | - | mixed ~25% of its gap; helps bed | none |
| R6 | Row structure from R0 inside the extractor | F1 | -0.1..-0.3k beyond R0 | no trusted row list in Session |

Projection: R0+R1+R2+R3 -> vitals new/old ~0.95-1.0. extract-bed without R1x: R0, R2, R3, R5, R6 ~5-7% -> vitals 0.93 -> ~0.97-0.99.

F5+F8 under R0: F5's cursor stays per segment (Message already holds the token index; R0 adds roles/tags, not a field table). F8's
ObxRow field array can go if walk reads fields through cursors (review 3: cheaper than building ObxRow); the period rule stays in
Session.

Design answers (review 3 recommendation; accepted by the owner 2026-11-11; start with R2, R3):
- Q1 fill cells: move seq, obx_seg and source span as generic metadata item kinds; MSH-7 as a header_dt kind decoded once per
  accepted message, first in the fold stream (not a plain MSH-7 plan item: it would re-decode per store call and change fold counters
  and canon; needs a rule for rejected messages). hospital/unit/bed and channel as a recipe_out kind and channel_type as a table_of
  kind (needs a Resolver in EngineContext), or keep those as ScopeFill row-span. Not through the code engine (a channel is a name,
  not a code table). Session loses fill()/text_n/int_n/the Fill mapping (~-80 lines).
- Q2 row selection: a generic RowSpec {row tag, parent tag, filter field/text} on StoreBinding (~-80 Session lines, +60 extractor).
  The waveform period rule (ISS-143: recipe-name test, unit table, backward carry, four counters) is Session/KindSpec semantics and
  stays in Session (largest canon risk if moved). Flag: the literal unit strings in period_value are existing Session code.
- Extractor-only API: Q1/Q2 are additive ABI-6 entries (new bind_kind values, bind_recipe, set_rows; docs/ABI_CHANGES.md) and give
  C/Python callers row ordinals and row selection without callbacks; they share hl7core_c.h / c_api.cpp / bindings.cpp /
  ABI_CHANGES.md with step 7b, so sequence them after 7b's S3.
- Q3 order: R2, R3, then R0, then R1 (with Q1-a/b kinds), R6, R5, R4, then Q1-c / Q2. R1x after R1 if extract-bed still needs it.
- Every R item is measured on extract-bed u0/u1 against the 0.95 gate as well as on Session (no > 1% regression).

Items (titles prefixed "S5-" 2026-11-14 so they do not collide with API_REVIEW R numbers): registered 2b2fb0a as ISS-258 (R2), ISS-259 (R3), ISS-260 (R0), ISS-261 (R1), ISS-262 (R6), ISS-263 (R5), ISS-264 (R4),
ISS-265 (R1x); Q1/Q2 as features after 7b S3.

## Round 2 results (2026-11-11)

perf stat per message, core 7, interleaved best-of-9, each against the previous kept build.

| # | Change | Outcome | Measured |
|---|---|---|---|
| R2 | plan_at (OBX-5 plan from the held tag and cursor), f32 one-token direct decode, no null scan on a clean field | kept c5b015d (ISS-258) | cycles vs ddbd30e: vitals g100 new Session -1.9%, extract-bed -1.3%; mixed bed -1.0%; others -0.2..-0.8% |
| R3 | TimeResolver::resolve_inplace; dt cell straight to dt_token; digits only with a digits column | kept bfe2480 (ISS-259) | extract-bed g100 cycles -1.0..-1.3%; new Session cycles flat (vitals instructions -1.0%) |
| R0 | lazy per-message tags/TagIdx index | reverted, retired (ISS-260) | new g100 instructions +0.1..+0.3%, cycles +0.7 / -0.8 / +1.5% (vitals / mixed / waveform); bed flat. Roles must stay per call (the binding decides them), so only tags were cached: too thin to pay |
| R1a | per-group run_open/run_close row pass | reverted (ISS-261 open) | new g100 instructions +0.3..+1.0%, cycles +2.4..+3.6%; bed +0.9..+1.2%. Run setup and teardown per group (~2.0k cycles/msg in the profile) outweighs the per-cell saving at ~2.5 rows per group |

Also found and fixed on the way:
- ISS-266 (dbdd7d8): a prepare that throws left the binding marked prepared.
- ISS-270 (0b630bb): a store call that throws left partial rows in the batch; `RecordBatch::discard_open_rows`.

Gates at bfe2480:
- extract-bed g100 u0 / Session: 0.97 / 0.96 / 0.98 (pass);
- phase-2 new/old full-take g100: 0.894 / 0.827 / 0.914 (fail).

### R1 redesign (Fable, scratchpad fable/r1_redesign.md)

The gain of runs is in the write, not in the visiting order. The design:
- Keep today's row-wise visiting order, which also keeps the fold stream order. It does not depend on DES-049 or R0.
- Replace only the sink. Every nullable or string non-list column is a run open for the whole batch, written at an absolute row
  index k0 + j.
- An unwritten row is null. end_rows advances every run column by n.
- Append calls on a run column write at its cursor, so ScopeFill, store_message and the C ABI work unchanged.
- The run mask is decided at prepare; each call does only a key compare, reserve_rows and k0.
- There is no sizing pass: string data grows on demand, fixed-width and validity grow geometrically.
- take() and the C ABI accessors call finish_runs. RunCol holds a column index, not a pointer, because take() moves the columns.
- A throw cuts back via discard_open_rows.

Expected cycles/msg:
- vitals g100: -3.7..-4.3k of the 5.7k gap (new/old ~0.98-1.0);
- mixed and waveform: -1.5..-2.5k;
- extract-bed through R1x: -1.5..-2.5k on vitals.

First step (~120 lines, measured alone): run API + append bridge + text sink; expected ~-1.2k cycles/msg vitals, bed flat. Then
typed cells and repeats, then the post-loop, span fills and Q1-a kinds.

Step 1 tried 2026-11-11/12 and reverted (patch scratchpad fable/r1s1.patch; profiles fable/prof_r1s1, fable/prof_h480). Canon
identical and tests green, but vs 480a281 (perf stat, best of 9):
- new g100: instructions +0.8..+1.8%, cycles -0.9..+1.0%;
- new g1: cycles +5.0..+7.3%;
- extract-bed g100: cycles +2.2..+5.8%, with no runs opened there.

Profile, cycles/msg:
- **bed:** the bridge made append_bytes_trusted too large to inline. put_bytes and append_raw went out of line (+945, against
  -365 for the old appender); memmove +363; check_rows +194 for the run-aware length check.
- **g1:** each take() gives a fresh batch, so runs open and finish every message: open_runs +2.5k, vector reserve +1.4k,
  grow_runs +1.2k, finish_runs +1.1k, malloc +3.3k.

Reboot, 2026-11-12: the /tmp scratchpad was wiped.
- Lost: the saved patches (f4/f6/f7/f10a/f10b, r0, r1a, r1s1, s0), the profiles, reviews 2/3 and the runner snapshots.
- Recovered from session transcripts: the measurement script is now `tools/pstat.py` (it builds the vitals20 corpus, 20 x
  bench/data/synth/vitals.hl7, itself); Fable's fable/r1_redesign.md and r1_redesign2.md are now
  .frugal/plans/r1-redesign-1.md and r1-redesign-2.md.
- References above to scratchpad paths are historical; for "r1_redesign" read the plans above. The numbers recorded here and in docs/DESIGN.md remain the record.

Night of 2026-11-12, owner answers:
- S0: remove RowFill and move its two test checks onto the stored rows.
- Commit each kept step after green tests, both canons and the measurement.
- Scope: S0..S6 + R5, in order.
- On a failed invariant or a missed keep rule: revert by reverse patch, record, continue with steps that do not depend on it.

Lessons for a redo:
- No bridge in the shared appenders. Only columns that no other writer touches become runs; the binding decides that at prepare.
  The plain appenders and check_rows stay as they are.
- Opening a run must not allocate. Reuse the capacity reserve_like already gave, so a one-message batch pays nothing beyond a few
  stores, or does not open runs at all.
- Exports read the used length from offsets[rows] rather than data.size(). Then readers never mutate the batch (the C ABI thread
  safety point).

## Invariants and measurement (unchanged)

Per kept change: ctest green (build/ Debug), `frugal test --changed` green, extract.canon byte-identical, new-Session canon equals
build/5e-expected/session.canon, session_diff green with no new allowed differences, a unit test per new logic path.
taskset -c 7, one thread, one heavy job at a time, never while building, load < 2; perf stat cycles and instructions per message
(tools/pstat.py), interleaved best-of-9 wall clock (bench/gate_ab.py, tools/phase2.py), re-profile (fable/prof.sh, lost; build/prof).

## Night of 2026-11-12: S0..S6 + R5

Kept:
- S0+S1 fe169c2;
- S2 19041d4;
- S3 450f30e;
- S5 4906f22 (-35 lines, flat).

Deferred, reasons in each item:
- S4 ISS-276: premise false, net +1 line;
- S6 ISS-278: +30 lines, extract-bed +2.7..3.7% cycles;
- R5 ISS-263: no measurable change.

Patches are in build/meas/{s4,s6,r5}.patch.

Gates at 4906f22 (best of 9, load < 2; mixed / vitals / waveform):
- phase-2 new/old full-take g100: 0.944 / 0.906 / 0.939, g1 0.918 / 0.932 / 0.954. Fails, except mixed g100 within its spread (60k msgs/s: noisy). It was 0.894 / 0.827 / 0.914 at bfe2480.
- extract-bed g100 u0 / Session: 0.96 / 0.94 / 0.94. The 480a281 base measures the same in the same run (0.96 / 0.94 / 0.95), so tonight's steps did not move it. vitals and waveform sit at the 0.95 line; earlier runs gave 0.97 / 0.96 / 0.98.
- Next: re-profile vitals and mixed new Session g100 at 4906f22 before choosing the next R item. R5's premise had gone stale.
