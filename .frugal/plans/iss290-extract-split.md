# ISS-290: split core/src/extract.cpp at the directory move (plan only)

Draft 2026-11-16 at 8f9f4f7 (overnight rule; no code: depends on ISS-207, the step-10 directory move, which has no plan, so the
target directory and the timing are not decided). Owner Q12 / N15: split into the store program, the time/dt path,
dictionaries/extras and row metadata, with the move; pure move, frugal markers move with the code.

## State
`core/src/extract.cpp` 2106 lines, one TU: file-local helpers (Slot, FirstN, routing_targets_match, supported, group_ok, group_sub,
bad_zone, widens, float_col, fit, each_token, hl7_null, part, null_tokens, list_gaps, digits_given, accepted_digits, Asg, guards,
bad_utf8_cell/run) and PlanExtractor members.

## Proposed cut (by symbol; one header of shared file-local helpers)
- `extract_internal.hpp` (private, next to the .cpp files): the helpers above as `inline` in an internal namespace (they are used by
  more than one part), Asg, OpenRowsGuard, FoldGuard.
- `extract_store.cpp` (store program): put, put_fast, fast_fit, cell_null, cell_f32, run_repeat, run_none, put_fit, put_general,
  store_message, store_special, store_segment, store_program, index_items, build_program, null_item, none_item, repeat_item,
  store_rows (x2), prepared, prepare_rows, prepare_runs, open_runs, grow_runs, store_rows_impl.
- `extract_time.cpp` (time/dt): cell_dt_group, dt_token, dt_one, dt_text, decode_time.
- `extract_text.cpp` (dictionaries/extras): text_cell, text_cell_run, store_text, code_engine, push_extra, text_shapes.
- `extract_meta.cpp` (row metadata): set_ids, write_meta.

## Edit scope (when decided)
`core/src/extract.cpp` (removed or reduced), the four new .cpp files and `extract_internal.hpp` at the ISS-207 location,
`core/CMakeLists.txt`, `.frugal/impact.json` (component globs if they name extract.cpp), docs naming extract.cpp lines
(`docs/API_REVIEW_2026-11-14.md`, `docs/DESIGN.md`).

## Tests
Pure move: no new test. Full suite, extract.canon byte-identical, `frugal annotate check` (markers moved).

## Gates
Builds, frugal test (full), ASan matrix. Speed: the hot path crosses the new TU boundaries (store_program -> put_fit/put_general ->
dt_* and text_cell*); today the compiler can inline them in one TU. Proposed gate: the ISS-087 full timing gate (pstat.py rows, best
of 9; no row slower outside the spread), or keep each hot call chain inside one TU.

## Risks
Lost inlining across TUs (dt path and text cells are called per cell); a build-time unity/LTO fix would be a new build option.

## Owner questions
Q1 Wait for the ISS-207 plan (target directory, e.g. core/extract/) or split in place now and move later? [recommend wait: Q12 says
"at step 10"; one move, not two]
Q2 Speed gate for the split: full timing gate as ISS-087 [recommend yes], and if a row is slower, keep the hot chain in one TU
rather than enable LTO [recommend yes].
Q3 Cut as above (four parts + internal header)? [recommend yes; the store program part stays the largest, ~1500 lines]

## Trace map
ISS-290 > ISS-207 (step 10); R27; N15; API_REVIEW_2026-11-14 Q12.

## Owner decisions 2026-11-16
Q1: wait for the ISS-207 relocation plan (no split in place, no second move). Q2/Q3 stand for when it comes up: the full timing gate (instruction screen first), the 4-part cut plus a private internal header.
