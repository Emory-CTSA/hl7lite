# S-series profile: ISS-278 (S6), ISS-276 (S4), ISS-279 (S7), 2026-11-30

This is a profile and plan only. No source file was changed and nothing was staged or committed.

## Setup
- Base: HEAD 7ab4f15, `build/release` runner. The profiling copy is a new `build/prof2`: Release -O3 plus `-g`, with kJump=8 and
  kLinearMax=4 pinned. Its instruction count matches release exactly enough: bed vitals over 10 passes gave 4,181,376,101 against
  4,181,375,666. Only `hl7core_runner` was built (`-j 2`, `taskset -c 0-3`).
- Profiling: `perf record -e instructions:u`, `taskset -c 3`, self cost per symbol and per source line (`tmp/sprof/flat.py`,
  `tmp/sprof/lines.py`).
  - Deviation: this host has `perf_event_max_sample_rate` = 2250, so `-c 20000` is throttled. It gave 297 samples for about
    790M instructions. I used `-c 4000037` with more passes (`--min-passes`), which gives 1.5k to 28k samples per row.
  - No LBR call graph: self costs answer the question.
- Per message means over all passes, warm-up included. Synthetic corpora only: `synth_churn/{vitals,mixed,waveform}.hl7` and
  `synth_stays/mixed.hl7`. vitals20 is the same per-message work as vitals for the extractor, because extract-bed has no site
  layer.

## 1. Where extras bindings run today

| row (pstat) | binding | extras? | path |
|---|---|---|---|
| new g100 / new g1 (Session, the gate's usual targets) | `extract_site.cpp:598` `extras_col = kNoExtras`, `store_unbound = false` | no | program (`store_program`, `row_program`, runs) |
| **bed g100** (`--extract-bed --store-unbound=0`, all 5 extraction corpora) | runner `bed_binding`: `extras_col = raw + 1` | **yes** | EX instance: item scan `one()`, append mode, `set_ids`, extras buffering |
| **store** op row (`--c-store`, hl7-2-large and mixed) | C ABI `set_extras(kN-1)`; `store_unbound` keeps its default, true | **yes** | EX, plus every unbound field to the extras writer |
| bench `records` task, hl7core contestant (`records_glue.py:201`) | no items, extras only | yes | `unbound_segment` only; `one()` never runs (no TagIdx) |
| bench extract tasks (`run_bench.py`) | none | no | n/a |

`extract_prepare.cpp:74` builds the program only for kNoExtras, so every extras binding uses the scan.
`store_segment::one()` (lambda #2) does not appear at all in the Session profiles (new g1 mixed, new g100 vitals): **Session
rows have no S6 target.**

### Profiles (instructions per message, self cost)

| row | total | `one()` | `store_segment` self | `put_general` (+lambda) | settle (`store_rows_impl` λ#1) | repeat family¹ | extras appends² |
|---|---:|---:|---:|---:|---:|---:|---:|
| bed vitals | 37,143 | 6,290 (16.9%) | 2,388 | 5,290 | 939 | 3,671 | 1,136 (3.1%) |
| bed mixed | 55,153 | 6,464 (11.7%) | 2,720 | 4,832 | 1,520 | ~3,000 | n/m |
| bed waveform | 65,912 | 7,378 (11.2%) | 2,978 | 4,133 | 1,600 | ~4,600 | n/m |
| bed stays-mixed | 55,249 | 6,336 (11.5%) | 2,880 | 4,736 | 1,440 | n/m | n/m |
| store (c-store) mixed | 29,577 | 1,623 (5.5%) | 4,126³ | 2,537 | 629 | ~790 | ~6,700 (23%)⁴ |
| new g1 mixed (Session) | 65,747 | 0 | 987 | 613 | 880 | ~1,170 | 0 |

- ¹ `append_last_repeat`, `push_validity_n`, `repeat`, `repeat_item`, `append_*_repeat`, `run_repeat`, `text_n`.
- ² `list_push_extra_trusted`, `push_extra`, `set_ids`.
- ³ Mostly the inlined extras writer pushing unbound fields (batch.hpp:176-193, memcpy).
- ⁴ `unbound_segment` 2,091, `list_push_extra_trusted` 994, `size_extras` 777, `push_extra` 457, `set_ids` 469,
  `write_extra` 217, open and close 182, plus about 1.5k inlined in `store_segment`.
- n/m: not measured.

Where `one()`'s 6,290 per message goes on bed vitals (build/prof2, 4,733 samples):

| part | lines | instr/msg |
|---|---|---:|
| item resolution: `cur` walk, `done_`/mask/scope checks, `sib_` push | extract.cpp:457-476, vector ops | ~3,100 |
| `plan_at` (OBX-2 plan lookup) | extract.cpp:497, plan_routing.hpp, extract.hpp:209/665-670 | ~1,170 |
| text / special dispatch | extract.cpp:484-492 | ~820 |
| decode set-up, code-table loop | extract.cpp:502-513 | ~390 |
| prologue / epilogue | extract.cpp:522-554 | ~340 |

Calls of `one()` per message (bound non-empty fields, `tmp/sprof/count_fields.py`):

| corpus | total | op_general | eligible for the program |
|---|---:|---:|---:|
| vitals | 29.4 | 8.0 | 21.4 (73%) |
| mixed | 27.8 | 8.8 | 19.0 |
| waveform | 29.0 | 10.0 | 19.0 |

The op_general fields are the dictionary and partition kinds (MSH-3, MSH-4, MSH-9, OBX-3, OBX-6) and, in the waveform binding,
OBX-5, a 3-item group (value, samples and raw text), which `build_program` classifies as op_general.

## 2. ISS-278 (S6): estimate
- The 1% bar is 371 instr/msg for bed vitals, 552 for bed mixed, 659 for bed waveform and 296 for store mixed.
- Gross scan cost that the program could take over on bed vitals is about 4.2k per message:
  - 73% of the item resolution (~2.3k);
  - all of `plan_at` (~1.2k), since only plan and sib fields call it;
  - prologue and call overhead (~0.25k);
  - the `store_segment` bit loop (~0.5k).
- Decode, text and special stores, and the extras appends stay: each mode keeps its counts (owner rule), so op_plan would still
  decode through `put(..., &x)` as the scan does.
- The program's own dispatch costs about 50-90 per op × 21 ops, so 1.1-1.9k. On the Session profile, the dispatch lines of
  `store_program` are about 650 of its 2,023.
- Theoretical net ceiling: about -2.3 to -3.1k per message, 6-8%, on the **bed rows only**. On store mixed it is about 1%
  (about 0.8k gross, and `store_unbound=1` needs the per-field loop the trial added). On Session rows it is 0.
- The trial is the only direct measurement. It was taken on 4906f22, which already had the u0 bed row. It came out **+0.7% /
  +1.9% / +1.8% instructions** on vitals, mixed and waveform.
  - The costs that only extras mode has ate the ceiling: the hand-backs to the scan, `text_shapes` on extras calls, and
    `push_rest`.
- ISS-278's own revisit condition is "a design that also retires one()". That is not met: the op_general fields above (8 to 10
  per message) stay on the scan in both modes.

**Verdict: stop.** Keep ISS-278 parked, or retire it.
- It has no target on a Session row.
- On the bed rows the ceiling is real (6-8%), but the one measured design lost 0.7-1.9%.
- `one()` cannot retire, so the stated revisit condition is unmet.
- If the bed rows matter, a separate item that makes the scan itself cheaper could reach -1% on them. It would cover the item
  resolution at extract.cpp:457-476 (~3.1k per message, 8% of bed vitals) and `plan_at` (~1.2k). It would not merge the paths
  and would not touch counts. That needs an owner decision; I am not proposing it here.

## 3a. ISS-276 (S4): settle / by_scope_ / done_
- Session new g1 mixed: settle (λ#1) self is 880 per message (1.34%). The `done_` resets and the `by_scope_` loops in
  `store_rows_impl` add about 100 (extract.cpp:1187, 1235). The 1% bar is 657.
- bed vitals: settle 939. The lines S4 touches (extract.cpp:1104-1130, 1185, 1205-1211, 1235) total about 660 per message
  (1.8%). The 1% bar is 371.
- What S4 can remove:
  - binary `done_`: nothing measurable;
  - the by_scope_ split: the kind load and test per item, about 2-3 instructions × items × rows.
  - That is roughly 1/4 to 1/3 of those lines: about 200-300 per message, 0.3-0.5%, on either row.
- The trial's line result was net +1 line. The by_scope_ split would change settle order and needs a canon decision.

**Verdict: stop.** Retire it.
- It cannot reach -1% on any row. Its best case is about 0.5% on bed vitals and about 0.4% on Session mixed g1.
- It has no line saving either.
- The "after S5/S6" premise falls away if S6 stops.

## 3b. ISS-279 (S7): repeat-appender family
- bed_rows is gone: ISS-235 is implemented, and `BedRowBuilder` and `bed_rows` have no hits in core, cabi or bindings.
- The family still has live production users:
  - `repeat_item` → `append_last_repeat`: settle in extras and append mode (extract.cpp:815-817, 1113, 1121, 1124);
  - `null_item` → `append_null_repeat` / `append_bytes_repeat_trusted` (extract_internal.hpp:254-274);
  - `empty_from` → `append_copy_last` (extract.cpp:810);
  - row metadata → `append_int_repeat` (extract.cpp:975, 979);
  - Session's `text_n` / `int_n` fills (extract_site.cpp:1374-1381);
  - internally, `push_validity_n`, `repeat` and `fill_arith` (batch.cpp:182-263, 581-650).
  - Only the validating `append_bytes_repeat` has no production caller. It is public RecordBatch API, used by tests and by the
    fill-callback pattern in extract_test.cpp:1724.
- Cost today:
  - bed vitals: about 3.7k per message (10%);
  - Session new g1 mixed: about 1.2k (1.8%).
  - These are the cells themselves, not removable overhead.
- Removing the users would need the extras path on runs. That item, ISS-265 (R1x), was retired on 2026-11-15, so the extras path
  keeps the appenders for good.

**Verdict: stop.** Retire it or re-scope it.
- It is not dead-code removal: every family member except `append_bytes_repeat` has live callers.
- It makes no speed claim and its users will not go away.
- A code-cleanup-only remainder would be dropping public `append_bytes_repeat`, about 5 lines. That is an API change, not worth
  an item.

## Files
- `tmp/sprof/flat.py`, `tmp/sprof/lines.py`, `tmp/sprof/count_fields.py`, and the `tmp/sprof/*.data` perf files.
- `build/prof2`: Release with `-g`, kJump=8, kLinearMax=4; only the runner is built.
