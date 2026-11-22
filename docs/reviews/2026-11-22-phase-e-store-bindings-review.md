# Phase E store path and bindings review (Fable, 2026-11-21; HEAD 41b7f18)

Read-only; nothing built or run. Scope: the code the phase E review (`2026-11-22-phase-e-code-review.md`) marked "In flux, glanced
only": extract.cpp, extract_put/prepare/decode.cpp, extract_internal.hpp, extract.hpp, extract_site.cpp, extract_named.cpp,
session.cpp, records/batch*.{cpp,hpp}, c_api.cpp (whole file), bindings.cpp (whole file). C = code path read and confirmed;
S = suspected (effect inferred, not executed). No finding below was run under a test.

Checked sound: ExtrasRun open / grow / sync / close and its exception path (Reset closes it before OpenRowsGuard cuts back; a
stale local copy in unbound_segment only shrinks); push_extra never uses the batch appender while the writer is open; row buffer and
replay order (row 0 after every non-row extra); list_decode grow / gap fill / trim bounds; RunCol row order per run column (one item
per column); run reopen after a batch move, copy, take or address reuse (epoch, ISS-404); plan run items never reach a direct
appender (column types restrict the targets); parent groups (ascending, one role-2 segment per group; ISS-440) and the no-row
parent; A17 pairing by position and its duplicate count (ISS-453, no underflow); max_message_bytes from site, C and Python
(ISS-450); BatchPool give / make / close under the mutex and batches outliving the session; store_named_outputs record check per
batch; C ABI argument checks of bind, bind_kind, set_extras, store, store_outputs, session_create_limited, take (handles allocated
first); column spans use logical lengths with open runs; Python view export counting, add_list buffer lifetimes, Message input
lifetime, Validator rerun loop.

## Security
| id | sev | where | finding | scenario | fix | st |
|---|---|---|---|---|---|---|
| F-S1 | med | `extract.cpp:782-819,971-981` (no trim); `extract.cpp:51,61` (store_message trims); `batch.hpp:356-362`; `c_api.cpp:176-208` | store_rows trims a batch's open runs only on its runs path (open_runs). The extras path, the append view (`count_whole_`, i.e. kNoExtras with store_unbound, or a batch-rows-0 call) and a binding with no run item append to columns whose buffers another writer left sized to capacity. The C ABI has no trim call and `store` does not trim | a `numeric_sample` batch filled by `hl7c_parse_plan_extractor_store_outputs` (second call opens runs), then `hl7c_parse_plan_extractor_store(..., "OBX")` with a plan extractor on the same batch (kNoExtras, store_unbound true: append view): values are appended after the capacity-sized tail, `offsets[length]` is an unwritten slot, `hl7c_column_data` returns that as the byte length and the next trim resizes data to it. Same in C++ when one binding's `store_unbound` is flipped between calls on one batch. Debug builds assert (`exact_buffers`) | in store_rows_impl, before the write phase: `if (b.run_token() && !(runs_view_ && !rc_.empty() && !msg)) b.trim_runs();` (one branch per call); or trim in `store_record` | C no trim; S corruption |
| F-S2 | low (C++ API only) | `extract.cpp:170-176,185-191` | check_binding marks columns with `for (c = it.col; c < it.col + it.ncols; ...)`: an item with ncols 0 (or col + ncols wrapping) marks nothing and passes, then `b.column(it.col)` is read unchecked for a row-metadata kind (and bound as a reference in resolve_text_items) | `store_record` with an item `{kind = row_ordinal, col = 1000, ncols = 0}` on a 5-column batch: out-of-bounds read of `cols_[1000].desc.type`. The C ABI rejects ncols < 1, so C and Python callers are not affected | reject `it.ncols == 0` and `it.col >= n` (binding error at `it.col`) before the loop | C |
| F-S3 | low | `bindings.cpp:91-100,652-657,662-681,698-713` | the fold debug sink calls `logging.getLogger("hl7core").debug` inside `hl7c_session_add` / `add_many` / store; a logging handler is arbitrary Python and can call back into the same Session | a handler that calls `session.take()` (or `add`) during an add: take() moves the output batches out while the site layer still holds `curb_` / `b` references and open runs on them | a `busy` flag on the Python Session / ParsePlanExtractor set around each C call; a re-entrant call raises RuntimeError | S |

## Implementation
| id | sev | where | finding | scenario | fix | st |
|---|---|---|---|---|---|---|
| F-I1 | med | `extract.hpp:382-384`; `extract.cpp:939-940,1119-1145,1047-1066`; `extract_prepare.cpp:165-167`; `extract_site.cpp:1076-1093,1122` | the ISS-442 child rule covers only an NTE right after a row OBX. An NTE after an OBR (order note) or after PID (patient note) is role 0: visited with the message mask, so its content goes to row 0's extras whatever order it belongs to, and no default-scope or parent-scope NTE item can take it. The same holds for the unbound fields of every OBR after the first, and for an OBR with no OBX | `MSH PID NTE(a) OBR(1) OBX(1) NTE(b) OBR(2) NTE(c) OBX(2)`, row segment OBX. With an extras column: row 0 (OBX 1, order 1) = MSH, PID, NTE(a), OBR(1), OBR(2) and NTE(c) entries, then OBX(1) and NTE(b); row 1 = OBX(2) only. NTE(c) is order 2's note in order 1's row; only its set_id (3) hints at it. With a bound NTE item (default scope = row): row 0 cell = NTE(b); row 1 cell = null; NTE(a) and NTE(c) go whole to row 0's extras (kNoExtras: counted `undecoded` with store_unbound, else dropped uncounted). An NTE item of scope `parent` is never filled (mask 6 only at the OBR itself); one of scope `message` takes NTE(a) for every row. Session `notes`: NTE(a), NTE(c) not stored, not counted | give a parent's leading child segments to the parent: mark the child-tag segments right after a role-2 segment (before its first row) as a new role "parent's child"; store them with mask 4 (a parent-scope item of the child tag fills from them, settled with the parent) and send their extras, and the parent segment's own, to the first row of that parent's group (the row buffer already delays row extras); a parent with no row keeps row 0. Child segments before the first parent stay message level (row 0), documented. Files: extract.cpp, extract_prepare.cpp, extract.hpp, EXTRACT_WIRING.md; Session: count the dropped NTE or add an order-notes column | C |
| F-I2 | med | `extract_put.cpp:596-598`; `extract.cpp:273-274`; `batch.cpp:405-415`; `c_api.cpp:192-207` | a code value outside its table stores its raw token with `append_code`, which validates UTF-8 and throws std::logic_error; text cells were changed to null + `bad_utf8` (ISS-271) but this path was not. The plan extractor's messages are not pre-validated (`trusted_text_` false) | C / Python plan extractor, a Latin-1 message, a bound coded field (or `partition_key` on MSH-9) with a token that is not in the table and has a byte >= 0x80: the store returns HL7C_E_INTERNAL, every row of the record is cut back, the report keeps the record's partial counts. Session is not affected (message validated first) | in put_general and store_special: when `!trusted_text_ && !valid_utf8(raw)`, count `bad_utf8` (first_bad_utf8) and store the code cell null (index null, raw null); never call append_code with unchecked text | C |
| F-I3 | med | `extract_site.cpp:1174-1188,1285,1342-1352`; `c_api.cpp:703-741,192-207` | a throw in the middle of a message (bad_alloc, a column check) rolls back the fold stream and the open rows of the failing store call only. Rows the same message already closed (the message_unrouted row, earlier OBR groups, an A17's first pair) stay in the outputs, `messages`, `rows.*` and `errors.*` keep their increments, and the plan extractor's BatchReport keeps the failed record's value counts | Session.add of a message with two bed-kind groups; allocation fails while group 2 grows a column: HL7C_E_NOMEM, group 1's rows remain with no outcome for the message; `hl7c_session_add_many` returns position i and the caller cannot tell which rows of message i to drop | SiteLayer::add: record `rows()` of every output batch at entry, on a throw cut each back (a `RecordBatch::truncate_rows(n)` over truncate_column) and restore the report from a copy of the counters WarnSnap already reads; store_record: add the report delta only after the store returns | C |
| F-I4 | low | `extract.cpp:1091`; `extract_prepare.cpp:154-157`; `extract.hpp:290-293` | an item of explicit scope `message` (or `parent`) bound to the row tag is never filled: row segments are stored with mask 1 (row scope only), and in store_rows(row_tag) every row-tag segment is a row | binding `{tag = OBX, field = 14, scope = message}` with row segment OBX: the cell is null in every row (with extras, OBX-14 goes whole to each row's extras), where the header promises "the first occurrence in the message is decoded once and repeated" | store row segments with mask 3 (row + message), as the child segments already are; a parent-scope item on a non-parent tag: std::invalid_argument at prepare | C |
| F-I5 | low | `bindings.cpp:175,508-516`; `extract.cpp:239,282,315,328`; `batch.cpp:512` | bytes the plan extractor stores unvalidated reach Python through strict UTF-8 decodes: the extras `raw` child (a bytes column) with `strings(col, child, text=True)`, and dictionary texts (`intern(f)` has no check) through `dictionary_text` | a non-UTF-8 message stored with an extras column or `dict_obx3`: `Batch.strings(..., text=True)` raises UnicodeDecodeError for the whole column; `dictionary_text` raises for that index | decode with `errors="replace"` (or return bytes for an invalid value) in both; or validate at intern and count `bad_utf8` | C code; S use |
| F-I6 | low | `extract.cpp:976,846-858`; `batch_runs.cpp:23-27,46-48`; `extract_site.cpp:326-330,931-933`; `session.cpp:131-134` | two bed kinds that share a record share one Bind and extractor but write two batches: each switch reopens the runs (trim, then every fixed-width run column resized to capacity and its spare bytes zeroed). `Session::outputs()` between adds costs the same | a site with kinds A and B on `numeric_sample`, messages alternating: per message a trim plus a memset of the spare capacity of every run column of the batch (megabytes for a large batch) | key the Bind (extractor, run state) per bed output, not per record; or zero only the newly exposed rows in open_run | S |
| F-I7 | low | `extract.cpp:393-394` | the segment-name escape loop stops at `len < 4`, so a valid 4-byte UTF-8 sequence in a name that is invalid elsewhere is escaped byte by byte | a segment name with U+1F600 and a stray 0xFF byte: the emoji is stored as four `\xNN` escapes | `len <= 4` in both tests | C |

## Proposed regression tests
- F-S1 extract_test: store_rows (runs) twice into a batch, then store_rows with `store_unbound = true` on it; columns exact and
  values right (ASan preset). c_api test: store_outputs twice, then a plan `store` on the same batch.
- F-S2 extract_test: store_record with an ncols 0 row-metadata item -> StoreError::binding.
- F-S3 test_session.py: a logging handler that calls `take()` during add -> RuntimeError, session intact.
- F-I1 extract_test: the message above with an extras column (NTE(c) in row 1, not row 0) and with a parent-scope NTE item
  (row 1 = NTE(c) text); test_session.py: the dropped order note is counted.
- F-I2 test_extractor.py: a code field with an invalid UTF-8 token outside the table -> row stored, cell null, `bad_utf8` 1.
- F-I3 session_test: a ScopeFill-free way to fail the second group (a throwing allocator, as BatchPool tests do) -> no row of the
  message in any output, counters as before the call.
- F-I4 extract_test: `{OBX-14, scope message}` with rows of OBX -> the first OBX-14 in every row.
- F-I5 test_extractor.py: `strings(text=True)` and `dictionary_text` on a non-UTF-8 message do not raise.
- F-I6 instruction-count test: two kinds on one record, alternating messages, linear in messages (pstat).
- F-I7 extract_test: a 4-byte sequence in an invalid name is kept.

## Design notes
- "Extras of every non-row segment land in row 0" (extract.hpp:369-371) is the root of F-I1: with more than one OBR the first
  row carries other orders' data. Per-parent placement would make an extras row self-describing.
- An OBR with no OBX gives no row in store_rows(row_tag): its typed parent items are stored nowhere (extras only).
- A17 with no PV1 in either pair: a PV1 before the first PID is neither paired nor counted `duplicate_segment` (only
  `missing_segment` twice). Non-A17 messages with two PIDs take the first PV1 wherever it is (counted duplicate, as designed).
- SessionOptions::max_message_bytes 0 now means "the site's limit": a caller cannot turn a site limit off for one session.
- `store_outputs` (the Session form, C++ only) checks the batch count, not each batch's record: `bind_[b.kind()]` with kind -1
  indexes out of range. store_named_outputs checks; the C ABI uses only that one.
- `hl7c_parse_plan_extractor_store_outputs` maps every std::invalid_argument to HL7C_E_ARG 4 (c_api.cpp:880), including ones
  from inside the store (row-list validation, index_items).
- A plan extractor alternating between two batches bumps the binding version on every call (c_api.cpp:187): the binding check,
  resolve_text_items and the prepare compare run per message (O(columns)).
- store_text with two component text items of one field (OBR-4.1, OBR-4.2) and extras: the first item pushes component 2 to
  extras and the second stores it typed (stored twice).
- BatchPool zeroes `size()` bytes of a returned table; value bytes past size() that a discard_open_rows cut off (or an ExtrasRun
  wrote before a throw) stay until overwritten (batch_pool.cpp:40-41 says so). Zeroing to capacity on the discard path would
  close it.
- `store_record` calls `b.end_row()` after store_message outside OpenRowsGuard (extract.cpp:219-220); not reachable with a
  binding that passed check_binding, but a throw there would leave the row's cells.
- text_cell reports first_bad_utf8 as an offset into `m.body()`; with the caller's fields (store_message with fields) that
  assumes the fields are slices of `m`.

## Not reviewed
Not read: sites/recipe.cpp (kind_for versus the dispatch memo key of extract_site.cpp:555-590 was not cross-checked), site.cpp
beyond the options line, time.cpp and TimeResolver, the number / time / code engines, slicer.hpp (slice_field), message.cpp,
batch_report.hpp, text_memo.hpp, py_input.hpp, batch_handle.hpp, the hl7core Python package (records.py only grepped), the tests,
the bench runner. The fold-stream order and counts (ISS-267/269) were read for control flow only.
