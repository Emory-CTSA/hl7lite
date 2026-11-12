# R1 redesign (ISS-261, part of ISS-234): persistent column runs on the row-wise store path

Read-only design, 2026-11-11, at dbdd7d8 (phase-d). Sources: core/include/hl7core/batch.hpp (RunCol L86-130, RecordBatch
L170-279), core/src/batch.cpp (run_open/run_close L649-687), core/src/extract.cpp (store_rows_impl L1649-1821, settle/row
lambdas, null_item/none_item/repeat_item L1550-1577, prepare_rows L1622-1642), core/src/session.cpp (group L921-1016, fill
L1033-1069, take L525-534, make_bind L448-516), core/src/bed_rows.cpp (Run L150-210), core/src/c_api.cpp (column buffers
L335-361), fable/r1a.patch, fable/p_r1a.out, perf report of fable/prof_r1a/vitals20_g100_new.data, fable/ana_now.out
(symbol-level profile of the pre-R1a build, vitals full: 18607 samples, 87.8k instr / 34.8k cycles per message, so one sample
is about 1.9 cycles/msg), .frugal/plans/step5-f4-f10.md, fable/review3.md, .frugal/plans/fold-order-independent.md.

## 0. What R1a's profile says, and the one decision that follows

R1a (column-wise per group, runs opened and closed per group): instructions +1.0%, cycles +3.6% on vitals g100 (p_r1a.out).
Its profile (self samples, vitals g100): r1_group 1187, store_rows_impl 694, run_open 377, r1_call 329, r1_cell 269,
r1_open 196, run_close 157, check_rows 143, memset 122, plus put_fit_to<RunCells> 475. Run setup and teardown alone
(run_open + r1_open + run_close + r1_call) are about 1060 samples, about 2.0k cycles/msg, for about 1.4 groups of about
2.5 rows per message: three vector resizes with zero fill per column per group, a byte-sizing pass over the group's rows, and a
per-group eligibility pass over the ops. That is more than the per-cell saving it bought (append_bytes_trusted went 746 -> 321,
push_validity_n stayed 486 because parent/message repeats still used the repeat appenders).

Decision: the gain of runs is in the cell WRITE (no growing vectors, no validity read-modify-write, free nulls, no per-row
"what is still unwritten" scan), not in the visiting order. So this design keeps today's row-wise visiting order exactly
(segments in message order: parent, its rows, ...; store_segment / store_program per row unchanged) and replaces only the
sink: every scalar/string column of the batch is a run that stays open for the whole batch, written at an absolute row index.
Consequences:
- the fold stream order is unchanged by construction: this design does NOT need .frugal/plans/fold-order-independent.md and
  does not depend on it (it remains useful later for a true column-wise pass, which this design does not do);
- no per-group or per-call eligibility walk, no R1a "block" interleave, no run_cut, no fallback to a per-row path: there is one
  path;
- a message-scope item between two rows, two dt row items, empty_from, op_sib, first_too_wide positions and every counter are
  exactly today's, because every decode happens where it happens today.

## 1. Data layout and lifecycle of open runs

Runs live in the RecordBatch (not in the extractor): the batch owns the buffers and must stay readable and closable without the
extractor (take(), C ABI export). New state in RecordBatch:

    struct Column { ...; RunCol* run = nullptr; }      // or: std::vector<RunCol> runs_ parallel to cols_, runs_[c].col == nullptr: append mode
    std::vector<RunCol> runs_;   // one per column, engaged or not
    bool runs_on_ = false;
    std::int64_t run_base_ = 0;  // rows_ when the runs were opened

RunCol changes (batch.hpp): row index k is relative to run_base_ and increases across store calls; `rows` becomes `cap_rows`
(the rows the buffers hold, grown geometrically); `next` (varlen: first offset unwritten) and a new `cursor` (the implicit row
for append-API writes, section 2) replace `count`/`last` checks; `base` stays the column length at open. New methods:
`put_repeat<T>(k, n, v)`, `put_bytes_repeat(k, n, v)`, `put_null_repeat(k, n)` (= nothing for nullable, "" fill for a
non-nullable string, i.e. nothing), `copy_from(const RunCol& src, k_src, k_dst, n)` (empty_from: fixed width only, as
append_copy_last). A debug assert keeps k monotonic per column.

Lifecycle:
- open: `RecordBatch::open_runs(std::span<const std::uint8_t> mask)`; precondition: no row open (every column length == rows_).
  A column in the mask becomes a run when it is not list/extras and is either nullable or a string/bytes column (a non-nullable
  fixed-width column stays in append mode: it cannot have a free null; today it throws on a null anyway). base = length,
  cap_rows = what reserve_like already reserved (nothing is resized at open). Opened once per batch by the extractor at the first
  store call whose mask differs from the batch's (`b.runs_mask_key() != prep key`): on a fresh batch after take() that is the
  first call of the next batch. Cost: one compare per call.
- extend (per store call, "no first pass"): `b.reserve_rows(n)` with n = the call's row count: for every run column, if
  cap_rows < rows_ - run_base_ + n grow to max(2 * cap_rows, needed): fixed width: data.resize(zero fill of the new tail);
  validity.resize(zero); varlen: offsets.resize(+1). String data is NOT sized: put_bytes grows it on demand (existing
  RunCol::grow, doubling). After reserve_like() the first call of a batch at g100 never grows; cost is about 20 compares per
  call. Pointers are refreshed in place in runs_ (the extractor holds `RunCol&`, never copies).
- write: the extractor writes `b.run(c).put(k, v)` / `put_bytes(k, v)` with k = k0 + j, k0 = rows_ - run_base_ computed once
  per call, j = the row within the call. An absent value writes nothing.
- close rows (per call): end_rows(n): for every run column: fill varlen offsets up to k0 + n (loop of 0..n iterations), set
  cursor = k0 + n, length += n; then check_rows for the append-mode columns only (list columns, extras). About 4 instructions
  per run column per call. `length`, validity, offsets and data are therefore exact for every closed row at every moment; only
  the varlen data buffer carries slack (data.size() > bytes used) and fixed-width buffers carry zeroed capacity.
- finish: `RecordBatch::finish_runs()` trims varlen data to the bytes used, drops cursors, runs_on_ = false. Called by
  Session::take() before the move (one line), by the C ABI column-buffer accessors (c_api.cpp L335-361 export data.size()
  and offsets.size(): without the trim an Arrow consumer sees a longer buffer; values are unaffected) and by whatever hands a
  batch to Python. A batch with open runs is readable (ts_at in session.cpp L272 reads validity/data at a closed row: fine).
- schema change / another batch: the mask is keyed on the column table (text_shapes / shape_key_, recomputed only when the
  column table changes) and on the batch: a batch of another table is simply opened with its own mask. Store calls from two
  extractors into one batch (Session has one extractor per binding and one batch per binding: never today) each open the runs
  with their own mask; a second extractor whose mask differs calls finish_runs() + open_runs() (cheap, correct).
- flush: nothing to do (end_rows left every closed row exact); finish_runs() only when the batch leaves.

Canon: bench/records.py's checksum is value-based (num_sum, epoch_sum, str_len), so it cannot see buffer slack; after
finish_runs() the buffers are byte-identical to append mode (validity (rows+7)/8, offsets rows+1, data == bytes used).

## 2. Row alignment and nulls across columns

Alignment comes from the absolute row index, not from counts: every run column of a call covers rows [k0, k0 + n) whether
or not it was written, and end_rows(n) advances every run column by n. Null rules, all free:
- nullable column, row never written: validity bit 0 (buffers are zero-filled at growth), fixed-width slot zero bytes (what
  put_null writes today), varlen: an empty slice (offset filled at the next write or at end_rows). Identical bytes to append_null.
- non-nullable string (tshape_ == 1, "" for an absent field): an unwritten row IS "" (offset fill). Identical to today's
  append_bytes_repeat_trusted(c, {}, n).
- list columns stay append mode: list_push / end_list per row as today, so the per-row "unwritten items" loop survives only for
  row items that bind a list column (a prepared list `row_list_items_`, empty for vitals/mixed, one item for waveform samples);
  done_ is kept for those alone.
Append-API bridge (keeps every other writer correct without an API change): append_X(c, v) / append_null(c) /
append_*_repeat on an open run column writes at the column's implicit `cursor` and advances it (append_null: cursor++ only).
The explicit put(k) sets cursor = k + 1. Mixing both on one column inside a call is a debug assert. This is what makes
Session's ScopeFill (b.append_i32 / append_bytes_trusted per row in fill(), session.cpp L1033-1069), a C ABI caller's own
appends and store_message on the same batch correct with no change. Cost on the pure append path (extract-bed): one load and a
predictable branch per append, below F4's noise level (F4 removed six checks for nothing measurable).

## 3. Reject rollback

- Session rejects (add(), L1076-1083) all happen before header() and before any store_rows: nothing was written, nothing to
  roll back; the resolver needs no snapshot, as today.
- An exception inside store_rows_impl (std::invalid_argument on the row list is thrown before begin(m) and before any write;
  a column-type logic_error from put()/append can happen mid-call) today leaves the batch with unequal column lengths and no
  recovery API (existing issue: a C ABI caller cannot continue after such a throw; surfaced, not in scope). With runs a
  half-written call also leaves validity bits and slots set at rows >= rows_, which the NEXT call would inherit as false
  non-nulls. So the Reset guard in store_rows_impl gains `b.discard_open_rows()` on the exception path (std::uncaught_exceptions
  or a `done` flag): for every run column clear the validity bytes from bit k0 on (mask the partial byte), zero the fixed-width
  slots [k0, high-water), set varlen pos back to off[k0 - 1] (or start) and next = cursor = k0; for append-mode columns truncate
  to rows_ (resize validity/offsets/data by the column's own length; a list column truncates its children to offsets[rows_]).
  O(rows of the failed call) and only on that path. Also usable by C ABI callers (additive entry, later).
- The fold stream: unchanged (today a mid-call throw does not roll it back either; Session never reaches that state).

## 4. Decided at prepare (prepare_rows / text_shapes), nothing per group

- Binding (prepare_rows, once per binding + row tag, keyed by prepared()): the row items that need done_ (list columns only),
  the fill items (row scope: called in span form, section 6; parent/message: as today), the Q1-a kinds if added. No "eligible /
  not eligible" verdict: there is nothing to fall back to.
- Column table (text_shapes, recomputed only when shape_key_ changes): the run mask = every non-list column that is nullable or
  a string; tshape_ as today; the mask's key.
- Per call: `if (b.runs_key() != key) { b.finish_runs(); b.open_runs(mask); }`, `b.reserve_rows(nrows)`, `k0`. Nothing else.
- The op caches (plan_op_cache gen_/fkey) stay as today (per op per call compare, already in store_program).
- Value rules (rules_), escapes, CQ units, repetitions: irrelevant to the sink; put_general writes through the same sinks.

## 5. The sinks (what changes in extract.cpp)

A small set of always-inline extractor helpers replaces the b.append_* calls on the store path:
`cell_f32(c, k, v)`, `cell_i64/i16/u8/...`, `cell_bytes(c, k, sv, trusted)`, `cell_null(c, k)` (= nothing on a run column),
`cell_repeat_*(c, k, n, v)`, `cell_copy_last(dst, src, k, n)`: each is `if (RunCol& r = b.run(c); r.on) r.put(k, v); else
b.append_X(c, v);`. Call sites: put_fit (f32 and the dt group: append_dt_group becomes three puts), put_general's appenders,
store_text, store_special, null_item (becomes nothing for run columns), none_item (copy_from), repeat_item (put_repeat: replaces
append_last_repeat's copy_elems), settle's message/parent "with the count" writes (put_repeat at k0 / at the group's first row with
groups_[gi].count), and the fill path. The row post-loop (`for k in by_scope_[row]: if (!done_[k]) none_item`) shrinks to the
list-column items; the per-row done_ reset to those too. The current row index k is a member set by the row lambda (row_k_),
so put_fit/put_general signatures do not change (F6's lesson: no template duplication; one path).

## 6. Fills (the 4 ScopeFill calls per row)

Profile: the std::function thunk is 375 samples + State::cell 116 + two append_i32 and two text appends per row: about 0.6k
cycles/msg for seq, obx_seg, channel, channel_type. Two steps, both generic:
- span form per CALL (not per group): fill_span() = the call's rows; Session's fill() loops the span and appends each row's
  value (R1a's 4-line change in session.cpp L1033; the appends land in the run through the bridge, in order). Thunks go from
  4 per row to 4 per call (10 -> 4 per vitals message).
- Q1-a kinds (review 3, accepted): `row_ordinal` (int32 = base + row, base passed per call: a `row_base` argument or
  set_row_base()), `row_segment` (int32), later record_offset/length: written inline by the extractor (`r.put(k, v)`), the two
  hottest fills leave Session (-2 thunks per call, about -20 Session lines). Not benchmark-specific: they describe the stored row.
channel / channel_type / period stay Session fills in span form (Q1-c decided after R4).

## 7. Expected savings per message (vitals g100; ana_now symbol numbers, 1 sample about 1.9 cycles)

| What | Today (samples) | After | Cycles/msg |
|---|---|---|---|
| text cells: append_bytes_trusted (type/nullable checks, push_validity RMW, offsets push, data insert, length) -> put_bytes (cap compare, memcpy, offset store, validity OR) | 732 | about 250 (memcpy stays, in memmove) | -0.9k |
| explicit nulls: put_null / null_item, append_bytes_repeat_trusted for "" | about 300 (126 + 173) | 0 | -0.55k |
| parent/message repeats: push_validity_n 484, repeat 179, append_last_repeat, check_rows 143 | about 800 | about 150 (put_repeat loops of n <= 3) | -1.2k |
| store_rows_impl self (row done_ reset + post-loop over 16 row items x 2.5 rows, settle) | 1101 (full) | about 650 | -0.8k |
| dt/f32 typed cells: 3 x put_typed -> 3 raw stores | part of store_program 1238 / put_fit | | -0.3k |
| fills: 10 thunks -> 4 per call (span form) then 2 (Q1-a kinds) | 375 + 116 + appends | about 150 | -0.5..-0.7k |
| per-call run overhead (key compare, reserve_rows, end_rows settle): about 150 instr | 0 | +0.08k | +0.1k |

Total about -3.7k..-4.3k cycles/msg and about -11k..-13k instructions of the 5.7k-cycle / 16k-instruction gap (new 35.3k vs old
29.6k at g100): new/old vitals 0.894 -> about 0.98-1.0 on its own; with R2/R3 already in (dbdd7d8 includes ISS-258/259) the
measured base is a little better than ana_now's. mixed/waveform: same per-cell savings on fewer cells per message; their gap is
store_rows_impl per-call overhead and decode_marked (R5), so expect about -1.5..-2.5k there (0.83 -> about 0.87-0.90, 0.91 ->
about 0.94-0.96). The old engine does the same per-OBR run_open/run_close that R1a did (bed_rows.cpp L158-163, 284 samples) and
still wins because its cells are inlined RunCol writes with constant column positions; this design removes even that per-OBR cost.

## 8. Risks

1. Buffer slack visible through the C ABI before finish_runs() (c_api.cpp L350/L359 export data.size()/offsets.size()): every
   export point must call finish_runs(); the canon cannot see it (value checksum) but an Arrow round trip could. Mitigation: the
   accessors call finish_runs() themselves (the handle is the owner's; a const_cast on a mutable member or a non-const handle).
2. The append bridge on the pure append path (+1 branch per append on extract-bed): measure in step 1 (expected flat).
3. Mixed implicit/explicit writes on one column (a ScopeFill that writes a column an item also binds): debug assert; today it
   would throw at end_rows (double value), so the failure mode is not worse.
4. Growth policy: reserve_rows doubling + reserve_like keeps growth rare; a first batch without a hint grows log2(rows) times
   with zero fills (today's vectors grow the same way without the zero fill). Zero fill of fixed-width tails is memset, cheap.
5. discard_open_rows must be exact (validity partial byte, varlen pos/next) or the next call inherits ghosts: a unit test per
   column kind (batch_test) with a failing call followed by a good one.
6. RunCol pointers after a RecordBatch move (take() moves out_): vector moves keep the heap buffers, so data/valid/off stay
   valid, but `col` must be an index, not a Column*; finish_runs() before the move in take() sidesteps it anyway.
7. store_message on a batch with open runs goes through the bridge (slower than today by the branch, correct). Session never does
   it; a C ABI caller mixing both on one batch gets correctness, not speed.
8. The row post-loop removal must keep list-column items (waveform samples: end_list per row) and the extras end_list: the
   prepared `row_list_items_` list; differential test old-vs-new Session canon on waveform.

## 9. First step, measurable on its own (about 120 lines)

Step 1 (batch.hpp/batch.cpp + the text sink only): RecordBatch open_runs / reserve_rows / run-aware end_rows / finish_runs /
discard_open_rows, the append bridge, RunCol cursor; in extract.cpp only store_text's cell write and null_item's text case go
through `cell_bytes` / `cell_null`; Session::take calls finish_runs; the C ABI accessors call finish_runs. Everything else
(dt/f32 cells, repeats, fills, done_ loop) keeps the append API, which the bridge makes legal. Expected alone: about -1.2k
cycles/msg on vitals g100 (text cells + text nulls), extract-bed flat (bridge branch only, runs not opened there yet because
the mask is built only on the kNoExtras path in step 1). Tests: batch_test (open/reserve/end_rows/finish, discard after a throw,
bridge appends interleaved with puts across two calls, buffer sizes after finish equal to append mode); extract_test
differential (store_rows runs vs a copy of the batch written with runs disabled via a test-only `set_runs(false)`); canon checks.
Step 2: typed cells + repeats + none_item (-1.5..-2k). Step 3: row post-loop to list items only, span-form fills, then Q1-a kinds
(-1k..-1.3k). Each step is its own A/B with the keep rule of the plan.

## 10. Extractor-only users (extract-bed, R1x / ISS-265, C ABI, Python)

- The design is not kNoExtras-specific: runs are per column, the extras column is a list column (append mode) and the extras
  path's row-wise visiting (xbuf_ replay) is unchanged. Enabling the mask on the extras path IS R1x: no second design, no
  column-wise extras pass, no two passes over the rows. extract-bed's profile (review 3): push_validity_n 494, append_last_repeat
  384, null_item 175, text appends through put_general's sinks: the same per-cell savings apply, about -1.5..-2.5k cycles/msg
  on vitals bed (about 4-7%), which on its own closes the 0.93 -> 0.95 gate. Order: Session (steps 1-3) first, then flip the mask
  on for extras bindings and measure u0/u1 (ISS-265 becomes "enable and measure", about 20 lines).
- store_rows(row_tag) and store_rows(RowRefs) via the C ABI / Python Extractor gain automatically; store_message is unchanged
  (bridge only). Batch readers (hl7c_column_* and the Python Arrow export) must see finished runs: handled in the accessors, no
  caller change; no ABI change. discard_open_rows as an additive ABI entry later (it also fixes today's "no recovery after a
  throw" gap).
- Q1-a kinds are additive bind_kind values (ABI 6, sequenced after 7b S3 as review 3 says); until then Session uses the span form.
- Nothing benchmark-specific: the mask, the bridge and the kinds are properties of the batch and the binding, not of a corpus.
