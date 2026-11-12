# R1 redesign, round 2 (ISS-261, part of ISS-234) — and a simplification plan for the store path

Read-only, 2026-11-12, at 480a281 (phase-d). Sources: fable/r1s1.patch, fable/p_r1s1.out, fable/prof_{h480,r1s1}/{bed,g1}.top
(scaled to cycles/msg below; the .top files cut at 0.7%, so a symbol "0" at HEAD may hide up to ~215 cycles on bed and ~900 on g1),
fable/ana_now.out (vitals g100 symbol samples, 1 sample ~1.9 cycles), batch.hpp L72-130/L170-282, batch.cpp L54-243/L563-718,
extract.cpp L113-131, L311-377, L925-967, L1047-1106, L1134-1412, L1538-1849, session.cpp L448-534/L945-1069,
bed_rows.cpp L150-210/L234-243, c_api.cpp L335-361, schema/generated/records.hpp (numeric_sample: 34 columns).

## 0. Why step 1 was flat on g100 and lost on bed and g1 (the accounting that drives the redesign)

Step 1's own path (vitals g100) gained ~-0.9k on text cells and ~-0.3k on text nulls, and paid it all back:
- the append bridge: every appender called with runs open (fills: 4/row + 7/call; dt/f32 nulls; message text repeats; parent
  repeats; ~45 calls/msg) went through the out-of-line `bridge_run` first: ~+0.8k;
- end_rows and check_rows walked `runs_` (34 x 128-byte RunCol = 4.3 KB) per call, `b.values()` per fill: ~+0.3k;
- `b.run(col, n)` per cell: a size test, a 128-byte-stride load and three compares before each write: ~+0.1k.
bed (no runs opened): the bridge grew `append_bytes_trusted` past the inliner's limit, so put_bytes (+425) and append_raw (+520)
went out of line and the memcpy became a memmove call (+363); check_rows +194. g1 (one call per batch): `runs_.assign` (malloc),
three resizes per column, `finish_runs` per message: +2.5k/+1.2k/+1.1k plus malloc +3.3k.

Consequences, all kept below: (1) the run/append decision is per ITEM at prepare, held in the extractor, never consulted in a
shared appender; (2) the batch holds no run table: the extractor owns the RunCols, the batch holds one token; (3) end_rows and
check_rows are untouched: the extractor advances the run columns' `length` itself before calling end_rows; (4) readers use
logical lengths; the only trim is `discard_open_rows`, which already exists.

## (a) Which writes go to runs; what fills and other writers do

Run-written = an item (not a column) that satisfies, at prepare (`prepare_rows`, kNoExtras only):
- kind `text` with ncols 1 on a string column (nullable: an unwritten row is null; non-nullable: it is "", today's tshape_ 1 rule), or
  (step 2) kind `plan` whose columns are nullable FLOAT32 / TIMESTAMP_NS (the put_fit shapes: f32, dt group); nullable fixed-width
  only (a non-nullable fixed-width column has no free null and today throws on one: it stays append);
- no other item binds any of its columns (two items on one column: neither is a run);
- not a `fill`, `dict_*`, `partition_key` or list item.
Session's numeric_sample binding: 19 text items (7 message, 3 parent, 9 row) and 4 plan items (obr_start/end, obx_time, value) are
runs; the 11 fill columns (msg_time, msg_tz, seq, hospital, bed_unit, bed_id, source_offset/length, channel, channel_type, obx_seg)
stay append. Mixed batches are the design: a fill column is an ordinary append column, check_rows sees it at rows()+n as today.

Fills: unchanged in step 1-2 (ScopeFill appends to its own columns; `fill_rows()` repeats for message scope as today). They are
NOT a precondition. They become a later step (section S3) because the thunk cost (~0.9k/msg: 4 std::function calls/row + switch +
put_typed) is independent of runs. The one interaction to respect: an append-mode op that reads another column's last value
(`append_copy_last` for OBR-8 empty_from OBR-7, `append_last_repeat`) reads `length - 1`; a run column's `length` lags inside a
call, so those ops are replaced by run-to-run copies for run items (step 2) and step 1 keeps dt items in append mode.

Other writers: store_message, the C ABI appenders and any C++ caller of the append API must only see exact buffers. Rule: the
WRITER trims, the reader never does. Session::take() trims the batches it hands out (`discard_open_rows` on a closed batch = a trim:
shrink-only, no allocation); the C ABI append wrappers trim first when the token is set (a load+branch in the C wrapper, not in
RecordBatch); `store_message` trims at entry. Readers (c_api column_data/offsets/validity, Python export) use `offsets[length]`,
`length + 1`, `(length + 7) / 8` instead of `.size()`: no mutation, thread-safe. Debug builds assert buffer exactness in the
appenders (free in release; this is the safety net for a C++ caller appending to a batch with open runs).

## (b) Lifecycle with zero allocation at open; take()/reserve_like/g1; no threshold

State: extractor: `rc_` (one RunCol per column, sized at prepare: no per-batch allocation), `irun_[k]` per item, `token_`
(unique per extractor), `run_base_`, `run_cap_rows_`, `rows_seen_`. Batch: `run_token_` (0 = exact buffers).
- per call (first thing after text_shapes): `if (b.run_token() != token_ || b.rows() != rows_seen_) open(b)` (two compares);
  `k0 = b.rows() - run_base_`; `if (k0 + nrows > run_cap_rows_) grow(b, k0 + nrows)` (one compare; grow doubles, reallocates,
  re-points, amortized as today's push_back growth).
- open(b): `b.discard_open_rows()` if a stale token (trim; no-op cost on a fresh batch), then per run column (23 in vitals):
  `validity.resize(validity.capacity(), 0)`, `offsets.resize(offsets.capacity())`, `data.resize(data.capacity())` (fixed width:
  validity + data), pointers, `base = length`, `pos = offsets[length]`. Capacity comes from reserve_like (next batch) or from the
  previous growth; no malloc. The resizes are the whole cost: ~3 x ~10 cycles x 23 = ~0.5-0.7k per open. run_cap_rows_ = the
  minimum over the run columns; b.set_run_token(token_).
- write: `rc_[c].put(k, v)` / `put_bytes(k, sv)` / `put_bytes_n(k, n, sv)` / `put_n` / `copy(k, n, src, ksrc)`; a null writes nothing.
- close (end of the call, before `b.end_rows(n)`): per run column: fill varlen offsets up to k0 + n (loop of the unwritten tail,
  usually 0-2 iterations), `col->length += n`. Then end_rows/check_rows run unchanged and pass. rows_seen_ = b.rows().
- throw inside the call: OpenRowsGuard -> `discard_open_rows()` (already cuts validity bits, offsets and data back to rows(); add
  `run_token_ = 0`): the next call re-opens on a zeroed tail. Exact already; one line added.
- trim (= discard_open_rows on a closed batch): Session::take() before the move; the C ABI append wrappers; store_message entry;
  copy/move construction and reserve_like clear the token (a copy trims itself).
take()/g1: a fresh batch gets reserve_like(o) (capacity, as today) and the next call opens at that capacity: ~0.5-0.7k per
message at g1 (0.4-0.5% of 131k) plus the trim in take() (~0.2k), against the same message's cell savings (~-1.6k text+nulls at
step 1): g1 nets ~-0.5..-1%. No threshold: open is O(run columns) with no allocation and no table scan, and a row-count threshold
would be a tuned literal. If the g1 measurement contradicts this, the fallback is to drop the three resizes by opening lazily per
column at its first write of the batch (one predictable branch per cell); it does not change the design.

## (c) end_rows and check_rows

Untouched. Run columns' `length` is advanced by the extractor's close loop, append columns' by their appenders; `check_rows`
compares `length == rows_ + n` for all as today (list columns, extras and fills included). No skip mask, no run lookup.
A foreign append to a run column between calls is a contract violation (debug assert); a foreign end_row changes rows() and
forces a re-open (trim + open), which is correct.

## (d) Expected savings (vitals g100, cycles/msg; new 34.8k, old 31.0k, gap 3.8k)

| What | Today | After | Saving |
|---|---|---|---|
| row text cells (~4 written/row x 3.5 rows): append_bytes_trusted 732 samples = 1.4k: at(), checks, push_validity, _M_default_append call, memmove call, offsets push | ~75/cell | put_bytes: offsets tail, cap test, memmove call, 2 stores, validity OR: ~30/cell | -0.6..-0.9k |
| row text nulls (~5/row): none_item -> null_item -> put_null + the post-loop iteration | ~40/cell | 0 | -0.5..-0.7k |
| row post-loop (16 items/row): shrinks to the non-run list (empty for vitals) | ~0.3k | ~0 | -0.2k |
| message/parent cells: 7 text repeats + 3 parent text + 2 parent dt repeats: push_validity_n .part.0 (484 samples) + repeat/fill_arith + append_last_repeat | ~1.5k | put_bytes_n / put_n: the same byte copies, validity as a mask OR, no calls | -0.5..-0.7k |
| dt/f32 cells (step 2): append_dt/append_f32 need()+push_validity+store (resize call) | ~35/cell x 2/row | raw store + bit | -0.2..-0.3k |
| per-call: token/rows compare, k0, cap compare, close loop over 23 runs (~4 instr each) | 0 | ~0.1k | +0.1k |
| per-batch open: amortized over 100 messages | 0 | ~0.006k | 0 |
| **R1 total** | | | **-2.0..-2.7k -> new/old 0.94..0.97** |
| fills on the append path (unchanged): 4 thunks/row + 7/call | ~0.9k | ~0.9k | 0 |
| S3 (seq, obx_seg as extractor kinds, 2 of the 4 row thunks) | | | -0.3..-0.4k |
| S4 (settle without state 2 / repeat_item for run items; binary done_) | | | -0.1k |

Everything survives with fills on the append path; fills cost the same before and after. R1 + S3 + R6 reach ~0.97-0.99; the
last 1-3% of the vitals gate is Session's own work (group 660 + add 578 + hrecipe 536 samples = 3.4k/msg) and R4, not the sink.
mixed/waveform: fewer text cells per message, the same per-call costs: -1.0..-1.5k (0.83 -> ~0.85-0.87; 0.91 -> ~0.93-0.94); R5
(decode_marked) is what moves mixed. extract-bed: 0 by construction (nothing on the extras path changes) until R1x enables the
mask on extras bindings (the extras path is row-wise already; then the same per-cell savings apply: ~-1.5k, the 0.95 gate has
margin today at 0.96-0.98).

## (e) First step, measurable alone, unable to regress bed or g1

Step 1 = text runs (~110 lines; no shared appender, no check_rows/end_rows change):
- batch.hpp/cpp (+~35): `run_token()/set_run_token()`; `open_run(c)` = run_open sized to the column's capacity (no n/bytes; keep
  run_open for bed_rows); `close_rows(RunCol&, n)` (offsets tail + length += n; no trim, no count check: nullable or "" columns
  only); `discard_open_rows` clears the token; copy ctor/move/reserve_like clear it. RunCol keeps `Column* col`.
- c_api.cpp (+3 changed lines): logical lengths in column_validity/data/offsets; hl7c_batch_append_* wrappers (if any) trim first.
- extract.cpp (+~70): `irun_`, `rc_`, `token_`, `run_base_/cap/rows_seen_`; open/grow/close; `row_k_` set by the row lambda and
  by settle (message: k0; parent: k0 + rows so far); a NEW `text_cell_run` used only by store_program (op_text, op_sib raw) with
  `if (irun_[k]) rc_[col].put_bytes(row_k_, txt) / put_bytes_n / nothing-for-null else today's appenders`; `text_cell` and
  `store_text` (the extras-path copies) are not touched; null_item/none_item/repeat_item skip run text items; by_scope_[row]
  split at prepare into fill items / run items / the rest, the post-loop walks the rest only. Dt items stay append in step 1 so
  append_copy_last (OBR-8) keeps working.
- session.cpp (+2): take() trims (`discard_open_rows`) each moved-out batch before returning.
- tests: batch_test (open_run/close_rows across calls, trim equals append-mode buffers, discard after a throw then a good call);
  extract_test differential WITHOUT a test switch: the same binding with and without an extras column (store_unbound false, nullable
  text columns), compare the bound columns byte for byte over many calls, a failing call included; canon checks.
Verification before measuring: an `objdump -d --no-show-raw-insn` per-symbol hash of libhl7core (script in tools/, ~20 lines) must
show every RecordBatch::append_*, check_rows, end_rows, put_bytes, push_validity*, store_text, store_segment, put_general and
the extras-path `run<true>` lambdas byte-identical to HEAD; only store_program, store_rows_impl, prepare_rows, text_shapes,
null_item/none_item/repeat_item, the new batch functions and c_api readers may differ. Then perf stat: bed must be within noise
(it executes no new instruction), g1 within 1% (the open/trim per message, repaid by the text savings).
Expected step 1 alone: -1.2..-1.6k on vitals g100 (text cells, text nulls, post-loop), bed 0, g1 ~-0.5%.
Step 2 (~60 lines): `cell_f32` / `cell_dt_group` helpers (the run switch) used by put_fit AND put_general's two f32/dt sinks
(L339/L360, L768-782), run copy for empty_from, put_n for dt repeats: -0.5..-0.8k. Step 3 = S3/S4 below.

## (f) R1 against the alternatives, and what to drop from the earlier design

Ranked by gain per line and risk (vitals g100 cycles/msg; lines are net new):
1. R1 step 1 (text runs): -1.2..-1.6k / ~110 lines / low risk (no shared symbol changes; differential test). Best ratio.
2. R1 step 2 (dt/f32 runs, repeats, copy): -0.5..-0.8k / ~60 / low-medium (two put_general sinks must switch).
3. S3 fills -> kinds (seq, obx_seg): -0.3..-0.4k / +40 extractor, -40 Session / low; ABI-6 sequencing after 7b S3 for the C ABI.
4. R6 (row structure from Session's refs_, trusted row list): -0.1..-0.3k / ~40 / low.
5. Cheaper append path, no runs (extractor-side inline unchecked put for its own text columns: skips at(), checks and the
   _M_default_append call but keeps push_validity, offsets push and explicit nulls): -0.6..-0.9k / ~60 / low. Half of R1 step 1
   for half the lines, and it leaves nulls, the post-loop and repeats as they are, so it has no step 2. Only if R1 step 1 fails.
6. R5 (decode_marked clean path): mixed only, ~25% of its gap / 30-60 / low-medium. Independent; do it for the mixed gate.
7. R4 (Resolver memo): ratio flat / ~80 / medium. Not for the gate.
Recommendation: R1 step 1, then step 2, then S3 (which also simplifies, below), with R5 for mixed; R6 last.
Drop from the earlier design: the append bridge, `runs_` in the batch, `values()`, `reserve_rows`, `finish_runs` and its calls in
readers, the RecordBatch copy constructor, `set_runs` (test switch), the process-wide run key, the extras-mask plan ("R1x" becomes:
allow `irun_` on extras bindings once the program path runs there, section S6).

## Simplification of the whole store path (owner's request), ranked by gain per line and risk

Order of work: every step leaves the code smaller or equal and is measured alone (perf stat + both canons).
| # | Change | Lines | Speed | Risk | Depends |
|---|---|---|---|---|---|
| S0 | Remove `RowFill` (Session passes `{}`, no production user): the `fill` parameter of store_rows/store_rows_impl, `if (fill) fill(j, seg)` | -12 | 0 | none | - |
| S1 | R1 step 1 as above; the row post-loop and null_item lose their text branches for run items | +110, then -20 in S4 | -1.2..-1.6k | low | S0 |
| S2 | R1 step 2: `cell_f32`/`cell_dt_group` replace `append_dt_group` + the two put_general sinks (one helper each, run or append); `none_item`'s copy and `repeat_item` become run copies for run items | +60 -30 | -0.5..-0.8k | low | S1 |
| S3 | Fills -> kinds. Q1-a: `row_ordinal` (int32 base + row; base = a per-call argument replacing `record`'s neighbour), `row_segment`, `record_offset/length` written inline by the extractor (runs or appenders; generic row metadata, not benchmark-specific). Session: `seq`, `obx_seg`, `source_offset/length` leave `fill()`/`what`. ScopeFill stays for channel, channel_type, period, msg_time/tz, hospital/unit/bed (Session data) | +45 extractor, -45 Session | -0.3..-0.4k | low; ABI-6 entries for C/Python later | S1 |
| S4 | Per-scope bookkeeping: with run items, `done_` is binary (state 2 "written with the count" existed only to skip repeat_item; scope cells are written with n at their k), `repeat_item` and `scope_n_`'s repeat branch apply only to append-mode scope items (fills via fill_rows, and non-run plan items); `by_scope_` split at prepare into fills / runs / rest; the per-row `done_` reset covers the rest only | -40 | -0.1..-0.2k | low-medium (settle order must stay: canon) | S2 |
| S5 | Merge `store_message` into `store_rows_impl`: store_message = store_rows with no row list, every item message-scoped (esc_ all message, mask 7), `finish_row` = the existing settle + post-loop. Removes store_message's loop, finish_row and the third null path | -45 | 0 (+ R6-style per-call overhead must not grow: the row-list validation is skipped when rows is empty) | medium: extract.canon byte-identical is the test; extras push order (segments then the row's unwritten items) matches today's | S4 |
| S6 | One field path for both extras modes: `store_program` on extras bindings too (op_text pushes the other components/repetitions to extras as store_text does; op_plan/op_sib call put() with the ExtraCtx; op_general keeps the scan). The scan (`one()`, ~90 lines) then serves op_general fields only, and R1x is "set irun_ on extras bindings" | -50 | extract-bed -1..-2% (no per-field closure, no sib_ scan for program fields), then R1x -1.5k | medium-high: extract canon (extras order per field) | S5 |
| S7 | Retire the RecordBatch repeat family (`append_null/int/bytes_repeat*`, `append_last_repeat`, `append_copy_last`, push_validity_n, repeat, fill_arith: ~150 lines of batch.cpp) once their users are gone: the extractor after S2/S4, bed_rows (old engine, retired after M6 per DES-004), Session's `text_n`/`int_n` (message fills: after Q1-b/c or by writing them as run cells through a caller-supplied per-call value table). Not before bed_rows goes | -150 | 0 | low once users are gone | S2, DES-004 |
Not recommended: merging the two `run<EX>` instances (ISS-236 split them for measured speed: the xbuf_ replay state would be live
on the Session path); moving the waveform period rule or Session's OBX-3 cache into the extractor (Q1-c, largest canon risk, no
speed).
What stays complex on purpose: the sibling-group scan (op_general) for general bindings, and the extras buffering (xbuf_) for
rows stored before the last non-row segment: both are semantics (canon), not machinery.

## Risks (new design)

1. Contract: a batch with open runs must not be appended to through the append API until trimmed. Mitigation: writers trim
   (take, C ABI wrappers, store_message), readers use logical lengths, debug asserts in the appenders, documented on run_token().
2. `data.resize(capacity())` on BufVec: DefaultInitAllocator's no-op construct loop must be eliminated by the compiler (it is an
   empty loop); check in the objdump of open(). If not, resize data lazily in put_bytes's grow path only (one more compare).
3. g1: the open per message is the one cost not amortized; measured gate < 1%, expected net negative. Fallback in (b).
4. RunCol is 128 bytes; `count`/`last` are debug-only and can go under NDEBUG (two fields): 23 x 128 B = 3 KB touched per close loop
   is fine, but keep the close loop tight (no per-column function call).
5. S5/S6 touch the extract canon path; each is its own commit with the canon as the acceptance test and a revert if it differs.
