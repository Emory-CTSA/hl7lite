# Step 5: Session on PlanExtractor (R2), with R25 data-type parity

Status: design, 2026-11-07. Owner decisions: docs/API_REVIEW.md 5.2 R2 / R10 / R23 / R25, 5.4.5; measurements in
`.frugal/plans/night/iss-217.md`, `iss-218.md`. Depends on step 4 (R4 shared `NumberCounts` + enum-indexed counters; R5
generated column indexes and engine -> target ladders) landing first.

## 1. Goal and trace map

One row engine: Session's bed rows are built by `PlanExtractor` (bed kinds as `StoreBinding`s, recipe outputs via the
`RowFill` post-step, OBR grouping / dispatch / patient_to_bed / ADT as a thin site layer); bed_rows.cpp ~1340 -> ~400
lines; one writer, one report, one router; Session timestamps and OBX-5 go through the engines (the "TS bypass" goes).
R25 rules land in the same builder. No benchmark-specific code in core (bench rules stay in bench/).

Trace (`frugal tree CAP-001`, `frugal trace-req REQ-068`):
- OBJ-001 > CAP-001 > REQ-068 (Session; implemented by `BedRowBuilder`, `hl7c_session`, session.py `Session`)
  - ISS-202 (Session through parse_plan routing) = this step's umbrella; ISS-199 (TS parse once) is implemented, its
    remaining part (TS through the dt engine) closes here.
- CAP-001 > REQ-055 (router, OBX-5 by OBX-2), REQ-057 (engine interface; ISS-211 `""` -> null), REQ-061 (ISS-212 orphan
  engines), REQ-056 (ISS-213 stale field_engines.hpp), CAP-001 (ISS-215 decode_sn / unescape), REQ-053 (too_wide position).
- New (items JSON): design $1 (implements REQ-068), REQ $2 (R25 one behaviour per type), tasks $3..$11 (below).

## 2. Current state (what Session does that PlanExtractor does not)

| Session behaviour | Where | PlanExtractor today |
|---|---|---|
| Whole-field / first-rep component text columns (MSH-3/4/9/10/21, PV1-3/6, OBR-4/21, OBX-2/3/4/6/7/8/11/21, PID-3/5); `""` and `""`-HL7 -> null | bed_rows.cpp:160-167 `Row::put`, :74 `nul`, :288 `comp` | no string target: field goes to extras (`store_segment` extract.cpp:601-604), ~8 text cols/row, ~67 pushes/msg (iss-218) |
| Message columns written once, repeated for all rows of an OBR group (`Bulk`, `append_*_repeat`) | :244-282, :1026-1033, :1040-1057 | `store_rows` re-runs `store_segment` on every non-row segment for every row (extract.cpp:633-645): re-parse of MSH-7 etc. per row |
| Three scopes: message (MSH/PID/PV1/EVN), OBR group (OBR-4/7/8/21), OBX row | :1040-1057, :1059-1158 | two scopes (message, row); OBR fields are "message-level" (first OBR only) |
| Row selection: only OBX of routed OBRs; waveform: sample OBX only (OBX-2 == `sample_value_type`), period OBX applies backwards to earlier samples, `skipped_obx`, `no_period` | walk :909-980 | every `row_tag` segment is a row |
| OBX-5 decoded by hand: numeric = first token via `detail::float_token` regardless of OBX-2; waveform = `decode_floats`, NaN placeholder per bad/empty token; `value_text`/`samples_text` = OBX-5 whole when null/inexact/multi-token | :1098-1155 | routed by OBX-2 (`obx5()` cache, extract.hpp:148); one column group per binding: a waveform message's NM period OBX is lost to extras (5.4.5); bad tokens dropped from the list and pushed to extras |
| Times: own `time()` = TimeParser + one TimeResolver, counters by TimeErr name, gap_shifted, fold_second | :496-514 | dt engine via `ctx_.time` + `tres_` (extract.cpp:181, :304); counts only `bad` |
| Recipes (OBX-3 channel/channel_type/vendor codes, PV1-3, PID-3/5/18) with text memos; dispatch memo | :684-832 | value_rules only (`set_value_rules`) |
| Rejects (utf8, parse, multiple_msh, missing_pid) -> message_error; unrouted -> message_unrouted; patient_to_bed (3 sources, no-pid drop, conflict) ; ADT row | :1167-1337, :836-902 | none (stores a duplicate-MSH message) |
| Report: `BedReport` (std::map counters, `numbers.{rounded,too_wide,bad,empty}`) | bed_rows.hpp:91-104 | `BatchReport` (rounded/too_wide/bad with first position, undecoded) |

Writers today: `Row`/`Run`/`Bulk` (bed_rows.cpp:92-282) vs `put()` appends (extract.cpp:386-433). Users of `BedRowBuilder`:
c_api.cpp (`hl7c_session`), conformance_test.cpp, bed_rows_test.cpp, perf_hash_test.cpp, hl7core_runner.cpp. The Python
`Session` is a C ABI client (bindings.cpp:205-507): no binding change needed.

## 3. Target architecture

`PlanExtractor` (extract.cpp, generic, no site literal) gains four binding features, all data on `StoreBinding::Item`:
1. **Text items** (cost 1): an item whose group is one nullable string column stores the field text with no plan lookup:
   `text.rep` = all | first, `text.comp` = 0 (whole) | c (1-based, first repetition). `""` -> null; UTF-8 checked
   unless the caller marks the message trusted (Session validates once per message, as today, ISS-151).
2. **Scopes** (cost 2): `scope` = message | parent | row. `store_rows` takes an explicit row list
   `std::span<const RowRef{seg, parent}>` (overload; the `row_tag` form builds it). Message items are decoded once per
   call, parent items once per parent segment; their cells are repeated for the rows of that scope with the existing
   `RecordBatch::append_*_repeat` / `end_rows` (batch.hpp:233-238). Caller-filled columns join the same mechanism:
   `kind = fill` items with a scope; `RowFill` becomes `fill(scope, row, seg)`, called once per scope instance.
3. **Sibling groups** (cost 3): several items may bind the same (tag, field, scope); `store_segment` decodes once and the
   plan's target picks the sibling whose column group matches (`group_ok`); numeric widening: an i16/u16/i32 result into a
   float column when exact. Unpicked siblings get null. A sibling text item with `when = inexact` is the raw-text column
   (`value_text`, `samples_text`): the field whole when the typed value is null, rounded/too wide, bad, or has an undecoded
   part. This is the extras-less form of "nothing is dropped" for records without an extras column.
4. **List placeholder rule** (R25): a float_list keeps token positions; a bad or `""`/empty token is NaN, counted (Q4).

Session = `core/src/session.cpp` (~400 lines, site layer): reject checks, per-OBR dispatch with the memo, OBR grouping,
waveform walk (period OBX decoded through `plan()` + the f32 engine, backward fill, skipped/no_period), recipe memos
(OBX-3, header sets), patient_to_bed, ADT row, message_unrouted/error. Per bed kind one `StoreBinding` built at
construction from the R5 generated column indexes plus a field-source table (Q5). The OBX-3 recipe outputs (channel,
channel_type) and header recipe outputs (hospital, bed_unit, bed_id, patient ids) are `fill` items. ADT and
patient_to_bed rows stay site-written through the same `RecordBatch` appends (they are 1 row/message).
One router: `plan()` / `obx5()` (cached). One writer: `RecordBatch` appends + `RunCol` for row columns. One report: the
step-4 counter arrays; `BatchReport` value counts and Session's `errors.*`, `time.*`, `patient_to_bed.*`, `rows.*` groups
in one struct; the dt engine path reports TimeErr names, gap_shifted, fold_second (needs R4 enum counters). Fold stream
order unchanged: MSH-7, EVN-2, then per emitted OBR OBR-7, OBR-8, its OBX-14 in segment order; a reject restores it.

## 4. Sub-steps (each keeps ctest + pytest + conformance green; measured)

Measurement protocol (every sub-step; agent runs indicative numbers, owner runs final on an idle core):
- Release build, same flags as the baseline; corpus `bench/corpus/mixed.hl7` (+ `bench/data/synth/{vitals,waveform}.hl7`
  for dispatch_bench); `taskset -c <idle core>`, `--budget 0`, 5 repeats, report median and min-max.
- `hl7core_runner --task full` / `--task full-take --group 1` / `--group 100` (Session) and
  `--task extract --extract-bed --group 1` / `--group 100` (extractor); `hl7core_dispatch_bench --reps=11`.
- Baseline = the commit where step 4 lands (record sha + numbers in `.frugal/plans/night/step5-bench.md`).
- Regression rule: a Session median below the baseline median minus the baseline min-max spread is a regression.

| # | Sub-step | Exit criteria |
|---|---|---|
| 5.0 | Baseline + equal work: runner prints Session rows/msg per kind and the extract-bed binding mirrors Session's columns (bench/ only) | baseline file written; extract-bed and Session rows/msg compared on mixed |
| 5a | Cost 1, text items (extract.cpp `put`/`store_segment`, extract.hpp `Item`); runner `bed_binding` binds its 8 text columns | extract-bed extras/msg ~67 -> unbound fields only (target <= 5); msg/s up; dispatch_bench (a)/(b) unchanged within 5%; extract.canon unchanged (its binding set has no string column) |
| 5b | Cost 2, scopes + repeat (store_rows row-list overload, `fill` items) | a message/parent item is decoded once per scope (unit test: counters of an N-row message equal a 1-row one, TimeParser call count = timestamp fields); dispatch_bench (c) vitals ratio recorded (30x today); extract.canon unchanged |
| 5c | Cost 3, sibling groups + numeric widening + raw-text sibling | waveform period NM OBX typed (not extras) in extract-bed; combined gate after 5a-5c: extract-bed with Session-equivalent bindings >= 0.95x Session full-take (g1 and g100) |
| 5d | R25 rules in the shared paths: `""` -> null once in the slice/token sink (ISS-211), list placeholder rule, Q1 escapes, clean-up ISS-212/213/215 (Q8); per-type fixture matrix added to tests/fixtures/conformance (R25 x R26) | three layers green; extract.canon regenerated with a history entry (below) |
| 5e | `Session` site layer (session.cpp) beside `BedRowBuilder`; a differential test runs both over the conformance fixtures and the synth corpus (bench/gen_synth_corpus.py, no real data) and allows only the listed differences; `hl7c_session_*` switched | session.canon regenerated + history entry; perf gate: Session full, full-take g1/g100 not regressed (rule above); owner confirms |
| 5f | Delete bed_rows.cpp/.hpp (`Row`/`Run`/`Bulk`, hand float loops, `time()`), rename `BedRowBuilder` -> `Session` (Q7), move `frugal: REQ-068` markers, `frugal index`, `frugal annotate check`, ABI_CHANGES / API_REVIEW rows | old path gone only after 5e passes the owner's perf run; differential test retired into the conformance suite |

## 5. Expected-output changes (conformance; each regenerated by the C++ runner, reviewed column by column, logged in
tests/fixtures/conformance/README.md "Expected-file history")

- 5a-5c: none (extract.canon's binding set has no string, scope or sibling use; session.canon untouched until 5e).
- 5d, extract.canon: 01_vitals_nm NM `""` -> null instead of `bad` (report: bad -1; `empty` +1 if step 4 adds it, Q9).
  Per-type fixtures add new lines (new files), not changes.
- 5e, session.canon (OBX-5 routed by OBX-2; Q2, Q3), fixture 02_vitals_types: DTM, TM, CWE, CE `value` -> null (today a
  first-token float); TM gains `value_text` (single exact token today, so none); SN/TS/ST: value already null, counter
  `numbers.bad` drops (no float attempt on a non-numeric type); SI keeps `value` 3 via widening. Fixture 03_vitals_na
  (NA in a numeric kind): `value` 120 -> null, `value_text` unchanged. 05_waveform: no change (`1^2^x^-4^5` keeps NaN at
  position 3 and `samples_text`). Time columns and `time.*` counters: none expected (same parser and resolver).
  Anything else in the diff is a defect of 5e, not a new expectation.
- digests.txt follows both files; core/tests/digests.txt (c_abi fixtures) is checked the same way.

## 6. R25 rules applied

- `""` -> null everywhere, at the slice level (whole field, repetition, component, list token -> NaN placeholder), once
  in the shared sink, for typed and text items (ISS-211).
- OBX-5 routed by OBX-2 everywhere (Session included); separators from the message; one behaviour per type defined in
  `engine_policy.yaml`, the target picks the column group; no group -> raw text (Session) or extras (Extractor).
- Escapes stored raw (Q1). Clean-up (Q8 as decided): delete `u32` engine; keep `date32`/`b64` as unbuilt targets (DT
  alternative, ED/RP); delete generated/field_engines.hpp, tools/gen_field_engines.py and its code_test part (ISS-213);
  delete `decode_sn` only after the 5d SN fixtures pass through `sn_cmp`, else give it the SN caller (ISS-215; `unescape` is already test-only in
  core/tests/text_helpers.hpp, so ISS-215's body is out of date).

## 7. C ABI and binding impact

- `hl7c_session_*`: no signature change, same records; behaviour changes = section 5 values and counter names unchanged
  (new counters, if any, appear through `hl7c_session_counter` enumeration). Additive within ABI 6: if ABI 6 is still
  unreleased, append the entry to the ABI 6 section of docs/ABI_CHANGES.md; else a behaviour-only note without a bump
  (ISS-201 precedent). No ABI 7 needed for step 5 (Q6).
- `hl7c_extractor_*`: behaviour change only: a string column bound with `hl7c_extractor_bind` becomes a whole-field text
  item (today always null + the field in extras); `""` -> null. Scopes, siblings, text options are C++-only in step 5. `StoreBinding::store_unbound` (ISS-229, default true; false skips unbound fields) is C++-only too; exposing it through the C ABI is an R10 question.
- R10 (not decided here): after R2 the Extractor and Session are one engine. Keeping the 12 functions as public API
  implies ABI 7 additions to reach parity (text options, sibling/alternative binding, scope); bench-only moves them with
  `hl7c_scan_*` and the bench binds through C++. Decide once 5f lands.
- Python (pybind11 over the C ABI, R23): no change; session.py docs for the value semantics; `test_conformance.py`
  follows the regenerated files.

## 8. Risks

- Session's tuned paths (ISS-152/153/161/163/164: pre-sized `RunCol`, bulk OBR columns, trusted slices, memos) are lost
  if the generic store loses them: 5b/5c must use `run_open`/`append_*_repeat`, and the 5e perf gate guards it.
- Per-message `std::vector` and `done_.assign` in `store_rows` (iss-218 caveat): move to members (REQ-033).
- Waveform period backward fill needs look-ahead: the site layer walks the OBR first (as `walk` does), then stores.
- Time counters: if step 4 does not give the dt path TimeErr-named counters, `time.*` drops out of the Session report.
- Behaviour drift hidden by the regeneration: the differential test (5e) lists allowed differences explicitly.
- Machine noise (WSL2, shared host): agent numbers are indicative; the owner's idle-core run is the gate.

## 9. Owner decisions (2026-11-07)

Q1, Q2, Q4-Q7, Q9: recommendation accepted. Q3 changed: a value always takes its column's type (an integer OBX-2 into the
f32 `value` converts; inexact counts `rounded`, never null). Q8 changed: remove only what no HL7 type needs. Delete:
`u32` (no type maps to it; SI -> si_u16), field_engines.hpp + generator (stale generated code, ISS-213). Keep: `date32`
(alternative DT target) and `b64` (ED/RP encapsulated data) stay as declared unbuilt targets. `decode_sn`: delete only
after the 5d SN fixtures (comparator, num1, separator/suffix, num2) pass through the `sn_cmp` plan; otherwise give it the
SN caller. Section 6 clean-up follows this.

5e phase 1 review (owner, 2026-11-09): session.canon diff accepted as planned (applied in phase 2). no_period in
05/18 is the decided ISS-143 F1 rule (period OBX before its samples); fixtures stay as they are. `1^`, `2~`, `3^^`, `^5`:
the R25 raw-sibling rule holds (an empty component is not undecoded content; no value_text) - the differential test's
`b_empty_tokens` becomes an allowed rule. Timestamps must go through the dt engine, not Session's TimeParser as fill
items: the dt path gains what Session needs (a timestamp-only column group for records without precision/zone columns,
TimeErr-named counters, gap_shifted, fold_second, the fold stream order) before phase 2. Phase 1 committed; profile and
optimize the new Session to the phase-2 gate (new >= old median - spread for full, full-take g1/g100) before phase 2.

5e (owner, 2026-11-08): check why 05_waveform and 18_waveform_nan count `errors.no_period` although a period OBX
(`0^MDC_ATTR_TIME_PD_SAMP`) is present (existing Session behaviour; fixture OBX-3 code vs profile mismatch, or a bug).

5d (owner, 2026-11-08): integer NM overrides become unsigned: the 41 `nm_i16` entries (engine_policy.yaml overrides, spec
length <= 4, counts/sequences/durations) -> `nm_u16` (uint16); ARQ-3, SCH-3 (NM 5), SPM-13 (NM 6) -> `nm_u32` (new uint32
target; the u32 engine returns under its unreleased id 9). Negative or too-large -> bad, raw kept. `nm_i16`/`nm_i32` stay for
value_rules. check_policy rejects retired engines, u32 not among them. build/ is configured HL7CORE_BUILD_PYTHON=ON (REQ-073).

5d (owner, 2026-11-08): SN.3 (ST; standard values - + / . :) gets its own u8 code column in the sn_cmp group (bad value:
raw kept); SI stays si_u16 (standard: <= 4 digits), u32 stays retired and the generator rejects retired engines.

5d (owner, 2026-11-08): Q3 applies everywhere, extract.canon included (fixture 02 SI `value` null -> 3.0; show the diff
before regenerating).

5a (owner, 2026-11-07): `StoreBinding::store_unbound` (default true: unbound fields to extras; false: skipped; Session uses
false in 5e). Measurement rule for every later sub-step: extract-bed is measured with store_unbound=1 and =0 (runner
`--store-unbound`), both reported; gates (5a extras <= 5, 5c >= 0.95x full-take) apply to store_unbound=0.

## 9a. Open questions as asked (each with a recommendation)

- Q1 Escapes: (a) store raw everywhere, as today; (b) unescape text columns (raw kept in extras/raw sibling); (c) a
  profile option. **Recommend (a)**: no copy on the hot path, byte offsets stay true, consumers can unescape; revisit
  with a per-column option if a consumer needs it. ISS-215 then closes as "no unescape in core".
- Q2 Non-numeric OBX-2 in a numeric kind (NA, SN, DTM, TM, CWE, CE): **recommend strict routing** (value null,
  `value_text` whole) over a "first element/first token" fallback; it is the R25 rule and today's first-token floats of a
  DTM or CWE are not meaningful values.
- Q3 Integer OBX-2 (SI, NM-as-int) into the f32 `value`: **recommend numeric widening when exact** (else rounded counted)
  so SI keeps its value.
- Q4 Lists: **recommend Session's rule everywhere** (NaN placeholder per bad/empty token, raw text kept) over dropping
  bad tokens: positions stay aligned with the sample period.
- Q5 Field-to-column map of the bed records: **recommend a `source:` key per column in the record YAML, emitted by
  schemagen with the R5 column indexes**; fallback a static table in session.cpp.
- Q6 ABI accounting: **recommend folding into the ABI 6 entry if ABI 6 is unreleased**, else a behaviour note; no bump.
- Q7 Names: **recommend renaming `BedRowBuilder` -> `Session`, `BedReport` -> `SessionReport`, `BedOutputs` ->
  `SessionOutputs`, bed_rows.* -> session.* in 5f** (C++ only; C names unchanged).
- Q8 Clean-up: **recommend deleting** `u32`, the `date32`/`b64` targets, field_engines.hpp + generator, `decode_sn` (no
  product caller; YAGNI) rather than completing them.
- Q9 Step-4 coordination: **recommend `NumberCounts` carries `empty`** (Session's `numbers.empty`) and the time counter
  group is enum-indexed in the shared report; otherwise 5e loses counters.
