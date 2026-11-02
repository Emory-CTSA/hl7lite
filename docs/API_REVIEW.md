# API/ABI review: inventory, naming, deprecation (ISS-190, ISS-191, ISS-192)

Status: report only, 2026-10-31, branch p0-hl7core-plan, updated 2026-11-02 to HEAD 17114ba; D1-D4 decided (commits a8b7962, 5190b3c, 17114ba). Resolved findings are marked
"done <commit>"; no placement or name proposal has been applied. Every proposal here waits for the owner's decision and becomes its own item.

Classes used (owner's framing): **core** (the product pipeline and its C ABI), **binding** (Python product API), **compat**
(hl7lite-shaped layers kept for old callers or parity), **prim** (primitive parsers: token and field value decoders), **test**
(test-only code and oracles), **prof** (profiling and diagnostic tools: micro-benchmarks, counters, data surveys), **bench**
(the cross-library benchmark: runners, glue, harness, equal-work rules). "Profile" below means the site Profile (YAML/JSON)
unless written "profiling".

Evidence method: `frugal outline/refs`, ranged reads, `grep` for users. "Users" lists production (P), binding (B), tests (T),
benchmark (Bn), micro-benchmarks (MB). "not verified" marks a claim not checked against callers.

Line numbers are those of the working tree on 2026-10-31.

---

## 1. Inventory (ISS-190)

Flags: **DUP** duplicate of another parser or routine; **BENCH-IN-PRODUCT** benchmark logic in product code; **NAME** name does not
match purpose (see section 3); **TEST-IN-PRODUCT** test/oracle code in a product header; **DETAIL-LEAK** a `detail::` symbol used
from another module.

### 1.1 Plain-C ABI: core/include/hl7core/hl7core_c.h (ABI 5) and schema/generated/hl7core_schema.h

All rows are ABI-visible (yes). Current location: core.

| Name | file:line | Purpose (plain words) | Rec. | Users | Flags |
|---|---|---|---|---|---|
| `HL7C_API`, `HL7C_ABI_VERSION` (5) | hl7core_c.h:28-37 | export macro; the version number a client compares against | core | B (`_check_abi`), T, compat tests | - |
| `hl7c_code` enum (`HL7C_OK`..`HL7C_E_BINDING`) | :39-48 | error codes of every call | core | B, T | - |
| `hl7c_status`, `hl7c_span`, `hl7c_column_desc` | :50-71 | result code + position; pointer/length of one column buffer; column description | core | B, T | - |
| `hl7c_abi_version`, `hl7c_schema_json`, `hl7c_kind_count`, `hl7c_kind_name` | :74-78 | version; the built-in schema as JSON text; list of built-in batch kinds | core | B (`abi_version`, `schema_json`, `kind_names`), T | - |
| `hl7c_batch_create` | :80 | empty batch in the layout of a built-in kind | core | T only (capi_test, compat_client); not used by B | - |
| `hl7c_batch_free`, `hl7c_batch_rows`, `hl7c_batch_column_count` | :81-84 | free a batch; row and column counts | core | B (`Batch`), T | - |
| `hl7c_column_info/validity/data/offsets` | :85-88 | read-only access to a column's null bitmap, values and offsets (zero copy) | core | B (`Batch.*`, numpy views), T | - |
| `hl7c_extractor` (opaque), `hl7c_column_spec`, `hl7c_report` | :96-114 | generic plan extractor handle; caller-defined column; cumulative counters (rounded, too_wide, bad, first too_wide position) | core | B (`Extractor`), T, Bn (records/extract glue) | - |
| `hl7c_batch_create_columns` | :116 | empty batch with a caller-defined column table | core | B (`new_batch`), T, Bn | - |
| `hl7c_extractor_create/free` | :119-120 | extractor with a profile: time zone, and the profile's `value_rules` (`set_value_rules`, c_api.cpp; behavior only, no ABI change) | core | B, T, Bn | - |
| `hl7c_extractor_bind` | :122 | map (segment, field) to N consecutive columns; values decoded by that field's routing plan | core | B, T, Bn | - |
| `HL7C_ITEM_*` defines (5), `hl7c_extractor_bind_kind` | :125-130 | bind special items: dictionary index of OBX-3/OBX-6/MSH-3/MSH-4, partition key | core | B, T | - |
| `hl7c_extractor_set_dictionaries/clear_dictionaries/dictionary_text` | :132-135 | interning of repeated texts into uint16 indexes | core | B, T | - |
| `hl7c_extractor_set_extras` | :136 | the column that receives every field not bound to a typed column ("extras": raw text with its position) | core | B, T, Bn | - |
| `hl7c_extractor_store_message` | :138 | parse one message, append one row | core | B, T, Bn (records glue; extract/4 no longer uses it, see `EqExtract`) | NAME (minor) |
| `hl7c_extractor_store_rows` | :140 | parse one message, append one row per OBX (or other row segment) | core | B, T | NAME (minor) |
| `hl7c_extractor_report/reset_report` | :141-142 | read/zero counters | core | B, T | - |
| `hl7c_rows` (opaque), `HL7C_ROWS_*` defines (9) | :149-158 | legacy hl7lite row builder (4 kinds + pat_infos) and its site options | compat | T only (legacy_rows_test, compat_client); B `Rows` (deprecated, warns) | see 2(d) |
| `hl7c_rows_create/free/option/kind_name/error_name/batch_create` | :159-165 | legacy rows lifecycle and options | compat (deprecate) | same as above | - |
| `hl7c_extract_message` | :169 | legacy rows: append one message's legacy rows | compat (deprecate) | same | NAME (generic name for a legacy-only call) |
| `hl7c_profile`, `hl7c_profile_error`, `HL7C_FAMILY_*` (3), `hl7c_kind_info` | :180-199 | immutable site Profile handle; load error with JSON pointer; kind families | core | B (`Profile`, `load_profile`), T | - |
| `hl7c_profile_load/free/name/zone/kind_count/kind` | :203-208 | load/validate site Profile; read its kinds | core | B, T | - |
| `hl7c_session`, `HL7C_SESSION_NO_PATIENT_TO_BED/NO_ADT` | :181, :210-211 | streaming bed-centric ingest handle; output switches | core | B (`Session`), T, Bn (full, full-take) | - |
| `hl7c_session_create/free/bed_count/bed_kind` | :214-218 | create a session for some or all bed kinds | core | B, T, Bn | - |
| `HL7C_BED_*` codes (6), `hl7c_bed_error_count/name` | :221-227, :258 | reject/count reasons per message | core | B, T | - |
| `hl7c_outcome` | :229-236 | per-message result (kind, MSH-10, error, rows) | core | B | - |
| `hl7c_session_add` | :239 | parse one message and append its rows to the session's pending batches | core | B, T, Bn | - |
| `HL7C_SPLIT_*` (4), `hl7c_split_buffer` | :241-248 | find message boundaries in a whole-file buffer (MLLP, blank lines, MSH) | core (placement: audit, ISS-207) | B (`split_buffer` -> testing.files), bench_c scan, T | - |
| `hl7c_session_add_buffer` | :250 | split a buffer and add every message | core (placement: audit, ISS-207) | B, T | - |
| `hl7c_session_reset_stream` | :252 | start a new file for DST fold resolution | core | B, T | - |
| `hl7c_session_take`, `HL7C_SESSION_TAKE_MESSAGES` | :257-259 | hand the pending batches to the caller; the session starts new empty ones | core | B, T, Bn | - |
| `hl7c_session_report`, `HL7C_COUNTERS_*` (4), `hl7c_session_get_report/counter_count/counter/reset_report` | :262-277 | cumulative counters and named counter groups | core | B, T | - |
| `hl7c_type` enum (14) | hl7core_schema.h:8-23 | column value types | core | B, T | - |
| `hl7c_kind` enum (12 + COUNT), `HL7C_SCHEMA_VERSION` | hl7core_schema.h:5, :25-39 | built-in batch kinds (generic kinds 0-4, bed kinds 5-7, patient/message kinds 8-11) | core | P (profile outputs, bed_rows), B, T | - |

### 1.1a C ABI layer placement (ISS-207)

Owner, 2026-10-31: the C ABI exists for language bindings and gets its own directory in the reorganization; binding-specific code
belongs with the bindings or in a thin C layer. A read-only audit of core/src/c_api.cpp runs before relocation. Suspects:

- `check_bindings` / `store` (extractor bind validation and message-to-column store, c_api.cpp ~L125-169).
- `split_spans` (~L173-218): core takes messages one by one or as a vector, so text-block splitting is a binding concern; affects
  `hl7c_split_buffer` and `hl7c_session_add_buffer` (rows above, marked "placement: audit (ISS-207)").

### 1.2 C components outside the ABI

| Name | file:line | Purpose | Now | Rec. | Users | ABI | Flags |
|---|---|---|---|---|---|---|---|
| `hl7c_scan_counts`, `HL7C_SCAN_TOKENIZE/EXTRACT/TOKENIZE_PURE` | core/bench_c/include/hl7core/bench/scan_c.h:17-27 | counts from a parse-only (or parse + walk) pass | bench (ISS-184) | bench | B `_bench`, Bn | no (own lib) | NAME (`tokenize` = parse + count values; `tokenize-pure` = parse only) |
| `hl7c_scan_messages`, `hl7c_scan_buffer` | scan_c.h:30-32, src/scan.cpp | parse each message into a reused Message, optionally decode NM/NA OBX-5 as float32 and sum | bench | bench | B `_bench`, Bn, T (scan_test) | no | DUP of runner `process()` (scan.cpp:60-95 vs hl7core_runner.cpp:306-363); `hl7c_` prefix suggests core ABI |
| `hl7c_fixture_batch` | core/testing/include/hl7core/testing/fixtures_c.h:13 | seeded synthetic batch of a kind | test (ISS-182) | test | B `_testing`, T | no | `HL7C_API`-exported but not installed: fine |
| `fixture_batch` (2 overloads) | core/testing/include/hl7core/testing/fixtures.hpp:20-21 | seeded synthetic RecordBatch | test | test | T | no | - |

### 1.3 C++ public headers: core/include/hl7core/*.hpp

ABI-visible: no for all (header-only or C++ API). Current location: core (product headers).

| Name | file:line | Purpose | Rec. | Users | Flags |
|---|---|---|---|---|---|
| `Status`, `status_name`, `ParseOptions` | message.hpp:36-53 | parse result; option to skip the escape scan | core | P, Bn, T | - |
| `detail::Scan`, `parse_as`, `scan_available` | message.hpp:109-124 | force the scalar/SSE2/AVX2 tokenizer path | core (keep as test hook) | T, MB | DUP enum of `SimdTier` (engine.hpp:47); NAME (`Scan` collides with `hl7c_scan_*`) |
| `Message` | message.hpp:129-275 | one parsed message: segment/field offsets into the original text, zero copy | core | P, B (indirect), Bn, T | - |
| `Message::generation()` (new, 5190b3c) | message.hpp:225-227 | counter incremented by every parse and `clear()`; lets a cache detect a re-parse at the same address | core | P (`Resolver::begin_message`), T (router_test) | - |
| `parse(buf, Message&[, opts])` | message.hpp:302-303 | tokenize one message into a reused Message | core | P, Bn, bench_c, T | - |
| `segment_tag` | message.hpp:277-282 | 3-letter segment id as an integer for fast compare | core | P, Bn | - |
| `Quarantine`, `BatchReport`, `parse_batch` | message.hpp:307-369 | parse many records; collect failures | core (public API: decided 2026-10-31, ISS-204, done) | T only (e2e, engine, fuzz, message tests); `BatchReport` also used by PlanExtractor | documented public C++ API (docs/HL7CORE_PY.md 4b; contract comment at message.hpp:348-352); not in the ABI snapshot or compat tests; test-only callers |
| `Separators` | separators.hpp:11-17 | field/component/repetition/escape/subcomponent characters | core | all | - |
| `for_each_split`, `for_each_repetition/component/subcomponent` | text.hpp:148-162 | call f for each piece between one separator | prim | P, Bn, T | - |
| `unescape` | text.hpp:177-220 | decode HL7 escape sequences | prim | P, T | - |
| `parse_double` | text.hpp:233-272 | one whole token -> double (exact; accepts exponent; rejects inf/nan/out of range) | prim | P only inside `number_walk` slow path and `F64::reference` (oracle); T, docs | NAME |
| `NumberCount` | text.hpp:274-279 | per-field counters parsed/bad/too_wide/rounded | prim | P, Bn, T | too_wide/rounded meaningful for f32 only |
| `NumberStats`, `number_stats`, `number_stats_reset`, `HL7CORE_NSTAT` | text.hpp:287-345 | per-thread kernel-shape counters, compiled out unless `HL7CORE_NUMBER_STATS=1` | prof | Bn (`--number-stats`), T, tools/e2e_report.py | profiling code in a product header (zero cost by default; keep) |
| `detail::CallSink`, `detail::ArraySink` | text.hpp:406-417 | where decoded doubles go: a callback, or an array with a capacity | prim | internal | NAME ("sink") |
| `detail::number_walk`, `number_walk_as` | text.hpp:1313-1469 | the f64 field walker (SIMD windows, shape locks, scalar tail) | prim | internal, MB (`number_walk_as`), T | - |
| `for_each_number_f64` | text.hpp:1479-1482 | walk a field, call f(double) per number token | prim | Bn (runner `--f64`), MB, T. **No production caller** | NAME |
| `decode_numbers_f64` | text.hpp:1491-1496 | walk a field, store doubles into an array | prim | P via `F64` engine (engine.hpp:245) only; Bn (`--f64-bulk`), MB, T | NAME |
| `decode_ints<I>` | text.hpp:1955-1962 | walk a field, store int16/uint16/int32/uint32 (out of range = bad) | prim | P via `IntEngine`; MB, T | - |
| `detail::float_token`, `detail::fs_*` | text.hpp:1979, :2046-2081 | one token -> float with ok/rounded/too_wide/bad status | prim (make public) | P: bed_rows.cpp:974, :1130, :1162; cmp.hpp:127; T | DETAIL-LEAK; NAME |
| `decode_floats` | text.hpp:2691-2707 | walk a field, store float32 (D2 rules) | prim | P via `F32` engine and bed_rows.cpp:1145; bench_c scan; MB; T | NAME |
| `decode_numbers(float*)` | text.hpp:2715-2718 | alias of `decode_floats` | prim (alias) | Bn runner, bench_c scan, MB, T | NAME (says "numbers", means float32) |
| `decode_numbers(double*)` (no longer `[[deprecated]]`: done a8b7962, ISS-198/DES-034) | text.hpp:2720-2723 | forwarder to `decode_numbers_f64` | forwarder (owner: keep or remove, section 3) | T (deprecated_api_test, no_double_number_api.cmake adjusted), runner legacy-lib build | - |
| `for_each_number` (no longer `[[deprecated]]`: done a8b7962) | text.hpp:2727-2729 | forwarder to `for_each_number_f64` | forwarder (as above) | T, runner legacy-lib build | - |
| `TimeValue` (new field `gap_seconds`, a8b7962, ISS-199: C++ API only, layout change before `utc_ns`; not in the C ABI), `TimeParser`, `TimeResolver`, `TimeBrief`, `TimeCount`, `time_err_name` | time.hpp:56-168 | HL7 DTM text -> UTC ns with the profile zone, DST fold/gap rules | prim | P (bed_rows, extract), B (indirect), T (time_test) | the one timestamp routine (copies: see 2(e)) |
| `decode_times`, `decode_times_brief` | time.hpp:222-229 | walk a field of timestamps into ns | prim | P via `DtEngine`, MB, T | - |
| `TodValue`, `parse_tod`, `parse_tod_reference`, `TodCount`, `TodOut`, `decode_tods(_brief)` | time.hpp:240-416 | time-of-day (TM) tokens | prim | P via `Tod` engine, MB, T | `*_reference` TEST-IN-PRODUCT |
| `I64Parse`, `i64_parse`, `i64_parse_reference`, `DecValue`, `DecParse`, `dec_parse`, `dec_parse_reference` | dec.hpp:33-194 | int64 and exact decimal (mantissa + scale) tokens | prim | P via `I64`/`Dec` engines; T, MB | `*_reference` TEST-IN-PRODUCT |
| `SnValue`, `cmp_op(_reference)`, `sn_sep`, `SnCount`, `decode_sn` | cmp.hpp:40-176 | structured numeric (`>`, `<=`, ranges) | prim | P via `Cmp` engine; T, MB | `*_reference` TEST-IN-PRODUCT |
| `CodeTableView`, `code_width`, `code_index_reference`, `tri_of`, `code_table`, `code_table_for_field`, `code_version_index` | code.hpp:27-91 | closed HL7 table lookups (code -> small index) | prim | P (extract), T | `*_reference` TEST-IN-PRODUCT |
| `ValueKind`, `SimdTier`, `ValueCount`, `Verdict`, `EngineResult`, `EngineCaps`, `EngineContext`, `Engine` concept | engine.hpp:46-103 | uniform "engine" interface over the primitive decoders | core | P (extract), T, MB | `SimdTier` DUP of `detail::Scan` |
| `detail::ref_int`, `detail::ref_f32` | engine.hpp:117-190 | scalar oracles for the int and f32 engines | test | `reference()` of the engines -> parity tests | TEST-IN-PRODUCT |
| `IntEngine` (I16/I32/U16/U32), `F32`, `F64`, `I64`, `Dec`, `DtEngine`, `Tod`, `CodeEngine`, `Cmp` | engine.hpp:198-588 | adapters: one engine per value kind, `decode()` + `reference()` | core | P (PlanExtractor), T, MB | - |
| `engine_name`, `engine_from_name`, `EngineOps`, `EngineList`, `engine_ops`, `engine_instantiated` | engine.hpp:592-691 | type-erased engine table indexed by `EngineId` | core | P (extract.cpp:202), T | - |
| `PlanEntry`, `plan_shape`, `plan_maxc`, `PlanRef`, `Routing*Spec`, `routing_key`, `RoutingTable`, `routing_version_index`, `engine_plan`, `obx5_plan`, `routing_err_name`, `build_routing` | router.hpp:26-207 | the schema-based parse plan: (version, segment, field) or OBX-2 type -> list of (component, engine, target) | core | P (extract, recipe value rules), Bn (`--router`), MB, T | - |
| `SliceRec`, `slice_field`, `slice_into` | slicer.hpp:34-292 | cut a field into the pieces a plan names | core | P (extract), Bn, MB, T (`slice_into` T only) | - |
| `TextDictionary`, `PlanExtractor` | extract.hpp:51-295 | generic extractor: plan-dispatched typed columns + extras + dictionaries | core | P (C ABI extractor), Bn (`--router` uses `obx5()` lookup only; `process_eq` and `EqExtract` use `plan()`), T | - |
| `PlanExtractor::set_value_rules(shared_ptr<const Profile>)`, `has_rules()` (new, 5190b3c) | extract.hpp:104-110 | opt-in per-thread rule router: builds a `Resolver` only if the profile has `value_rules`; `plan()` then answers from the rules (else unchanged, one branch); `obx5(ty)` never consults rules | core | P (`hl7c_extractor_create`, c_api.cpp), Bn (process_eq, EqExtract), T (router_test, extract_test) | not thread-safe: one extractor per thread; a loop using `obx5()` must test `has_rules()` |
| `Profile` structs (`ProfileError`..`LoadResult`), `profile_err_name`, `load_profile`, `regex_in_subset` | profile.hpp:58-316 | site Profile model and loader | core | P, tools/profile, T | - |
| `Result`, `HookOutputs`, `HookArgs`, `HookFn`, `HookRegistry`, `Resolver` (+ `begin_message`, new 5190b3c: per-message cache of value_rule tests, keyed on message address and `Message::generation()`), `code_name` | recipe.hpp:42-195 | evaluates the Profile's recipes/dispatch rules on a message | core | P (bed_rows, legacy_rows, PlanExtractor), T | - |
| `ExampleFailure`, `check_examples` | recipe.hpp:193-198 | run the Profile's embedded examples | core (tool support) | tools/profile, T | - |
| `Sha256`, `sha256_hex`, `Coding*`, `CsvError`, `compile_coding_csv`, `LoadedCoding`, `load_coding` | coding.hpp:30-181 | site code-mapping tables (CSV -> compiled), integrity hash | core | P (profile load), tools/profile, T | - |
| `fixed_width`, `is_varlen`, `TargetColumns`, `target_columns`, `Column`, `RunCol`, `ReserveHint`, `utf8_decode`, `valid_utf8`, `RecordBatch` | batch.hpp:29-264 | columnar record batch (struct of arrays) and append helpers | core | P, B (via C ABI), T | - |
| `BedOptions`, `BedReport`, `BedOutputs`, `BedRowBuilder`, `bed_err_name`, `bed_schema_kind` | bed_rows.hpp:77-281 | the streaming bed-centric builder behind `hl7c_session_*` | core | P (C ABI session), Bn (runner `full`), T | numbers bypass the parse_plan; Session goes through parse_plan_routing (decided 2026-10-31, ISS-202, phase D). `too_wide` is a count only (`rep_.numbers.too_wide`, bed_rows.cpp ~L959/1115/1128/1147; `too_wide` in `hl7c_session_report`): nearest float kept plus OBX-5 text in samples_text, no error flag or position (REQ-053's index+offset holds only for PlanExtractor); fix plan in .frugal/plans/roadmap-2026-10-31.md, not registered. Timestamps parsed twice: done a8b7962 (ISS-199, `TimeValue::gap_seconds`) |
| `LegacyOptions`, `LegacyRowBuilder`, `legacy_kind_name`, `legacy_columns`, `legacy_err_name` | legacy_rows.hpp:30-125 | hl7lite-parity row builder (adt/vitals/alarm/waveform + pat_infos) | compat | C ABI `hl7c_rows_*`; T (legacy_rows_test; bed_rows_test differential oracle :979) | see 2(d) |
| `json::Error`, `json::Value`, `json::Document`, `json::equal`, `json::error_name` | json.hpp:38-114 | small JSON reader for the Profile | core | P | - |
| `write_canonical`, `fnv1a64`, `digest_hex` | canonical.hpp:21-23 | deterministic text dump of a batch and its hash (golden tests) | test | T (batch, canonical, capi, e2e tests; canon_dump) | TEST-IN-PRODUCT (built into the product library) |
| `SeparatorCounts` | corpus.hpp:11-15 | separator statistics of a buffer | test/prof | T only (corpus_test) | no product user |
| `RecordSplitter` | corpus.hpp:21-31 | split a buffer into records (blank lines) | core | P (`hl7c_split_buffer` BLANK), Bn, MB, T | - |
| `MappedFile` | corpus.hpp:35-52 | read-only memory-mapped file | core | P (coding.cpp), Bn, MB, T | - |
| generated tables (`code_tables`, `engine_ids`, `field_engines`, `field_types`, `routing_tables`) | core/include/hl7core/generated/*.hpp | compiled HL7 spec data | core | P | `field_types.hpp` used by runner `--digit-stats` (prof) |

### 1.4 Python binding: bindings/python

ABI-visible: no (Python API; they call the C ABI). "py API" marks public Python names.

| Name | file:line | Purpose | Now | Rec. | Users | Flags |
|---|---|---|---|---|---|---|
| `_core.ABI_VERSION`, `abi_version`, `schema_json`, `kind_names` | src/bindings.cpp:472-480 | C ABI version check, schema text, kind list | binding | binding | `__init__._check_abi`, T | - |
| `Batch` (`rows`, `column_count`, `column_info(s)`, `strings`, `validity`, `data`, `offsets`) | src/bindings.cpp:486-529 | numpy views onto a C batch's buffers (zero copy) | binding | binding | session.KindBatch, Bn, T | - |
| `Batch.extras_table` | src/bindings.cpp:151-200, :298 (`ExtrasView` now in src/extras_view.hpp, shared with bench.cpp) | pivot the extras entries of one segment into a set_id x field table of raw texts | binding | binding; decided 2026-10-31 (D3): rename to `segment_field_table` (owner name; `extras_pivot` dropped) | Bn (run_bench.py), T (test_extras_select) | NAME (resolved by the rename) |
| `Batch.extras_numbers` + `decimal_token` (done a8b7962, ISS-193: removed from bindings.cpp; now `hl7core.bench.extras_numbers`, src/bench.cpp:71-100, over `decode_numbers_f64`) | src/bench.cpp:71-100 | split extras entries into tokens and convert each | bench | bench (done) | Bn (run_bench.py), T (test_bench_extras) | no longer in product bindings |
| `Batch.extras_epoch_ns` + `epoch_token` (done a8b7962, ISS-193/194: `hl7core.bench.extras_epoch_ns` over `TimeParser`, src/bench.cpp:101-128; `epoch_token` deleted) | src/bench.cpp:101-128 | convert extras timestamps (no zone) | bench | bench (done) | Bn (records glue), T (test_bench_extras) | no longer in product bindings |
| `hl7core.bench.EqExtract(profile_json).run(msg)` (new, 5190b3c, ISS-206) | src/bench.cpp:129-200, :237; hl7core/bench/__init__.py:20-24 | extract/4 for hl7core-py: same route as the C++ `process_eq` (PlanExtractor `plan()` with `bench/profiles/extract4.profile.json`); returns (touched, tokens, one ndarray per decoded OBX-5); glue only sums | bench | bench | Bn (run_bench.py), T (test_bench_eq_extract) | - |
| `new_batch` | src/bindings.cpp:531 | batch with a caller-defined column table | binding | binding | Bn, T | - |
| `Extractor` (`bind`, `bind_kind`, `set_dictionaries`, `clear_dictionaries`, `dictionary_text`, `set_extras`, `store_message`, `store_rows`, `report`, `reset_report`) | src/bindings.cpp:549-610 | generic plan extractor (C ABI `hl7c_extractor_*`) | binding | binding | Bn (records glue; extract/3 glue removed, a8b7962/5190b3c), T | NAME (minor) |
| `_core.Rows` (`option`, `kind_names`, `error_name`, `new_batches`, `extract`) | src/bindings.cpp:615-660 | legacy rows (C ABI `hl7c_rows_*`) | binding | compat (deprecate) | `hl7core.Rows` subclass only | - |
| `hl7core.Rows` | hl7core/__init__.py:16-22 | same, warns DeprecationWarning (ISS-135) | binding | compat (remove at ABI 6) | T (test_session.py:17-25 smoke) | - |
| `_core.Profile`, `profile_load`, `bed_error_names` | src/bindings.cpp:667-692 | site Profile handle | binding | binding | session.py | - |
| `_core.split_buffer` | src/bindings.cpp:693 | message boundaries of a buffer | binding | binding | testing/files.py | - |
| `_core.Session` (`bed_kinds`, `add`, `add_list`, `add_buffer`, `reset_stream`, `take`, `report`, `reset_report`) | src/bindings.cpp:706-802 | thin wrapper of `hl7c_session_*`; `add_list` loops in C++ | binding | binding | session.Session | - |
| `Error`, `ProfileError`, `MessageError`, `Hl7CoreWarning` | hl7core/session.py:37-59 | exceptions and warning class | binding | binding | users, T | - |
| `KindInfo`, `Outcome`, `Outcomes`, `Report` | session.py:73-109 | per-kind info, per-message result(s), counters dict | binding | binding | users, Bn, T | - |
| `Profile`, `load_profile` | session.py:113-158 | load a site Profile (path/JSON/YAML) | binding | binding | users, compat, T | - |
| `KindBatch` (`column`, `strings`, `list_column`, `extras`, `to_columns`, `to_row_dicts`, `to_arrow`, `to_pandas`) | session.py:173-390 | one output table of a take(), with conversions | binding | binding | users, compat, Bn, T | - |
| `Outputs` (`to_arrow`) | session.py:405-438 | all tables of one take(), by kind | binding | binding | users, Bn, T | - |
| `Session` (`add`, `add_many`, `add_list`, `add_buffer`, `reset_stream`, `take`, `take_arrow`, `report`, `reset_report`) | session.py:444-531 | streaming ingest: add messages, take batches | binding | binding | users, compat, Bn (full, full-rows, full-take), T | - |
| `MessageRecords`, `parse_message` | session.py:534-560 | one-message convenience; with `stream=` it **takes that stream's pending batches** | binding | binding | compat, T | NAME (side effect on `stream`) |
| `format_time` | session.py:579-593 | ns -> ISO text in the profile zone | binding | binding | compat, T | formatting only, no parser |
| `canonical_text`, `fnv1a64` | hl7core/canonical.py:48-88; exported in `__init__.py:3,7` | Python twin of the C++ canonical dump (golden digests) | binding (public) | test (`hl7core.testing`) | T (test_canonical, test_e2e, test_extract) | TEST-IN-PRODUCT (public names) |
| `HAS_EXTRAS_TABLE` (done a8b7962, ISS-193: `HAS_EXTRAS_EPOCH`, `HAS_EXTRAS_NUMBERS` (and `HAS_EQ_EXTRACT`) live in `hl7core.bench`; `HAS_EXTRAS_TABLE` covers `extras_table` only) | __init__.py:34 | feature flag for `Batch.extras_table` | binding | binding (follows `segment_field_table`, D3) | Bn (run_bench.py) | - |
| `_bench.scan`, `scan_one`, `scan_buffer`, `SCAN_MODES` | src/bench.cpp:63-98 | Python access to `hl7c_scan_*` | bench (ISS-184) | bench | hl7core.bench | - |
| `hl7core.bench.ScanCounts`, `scan`, `scan_buffer` | hl7core/bench/__init__.py:17-42 | named-tuple results of the scan hooks | bench | bench | Bn (run_bench.py:485-593), T (test_scan) | NAME (mode names) |
| `_testing.fixture_batch` / `hl7core.testing.fixture_batch` | src/testing.cpp:17; testing/__init__.py:11-14 | seeded synthetic batch | test (ISS-182) | test | T | - |
| `testing.files` (`split_messages`, `read_hl7_file`, `convert_msg_to_json`) | testing/files.py:12-36 | read and split HL7 files into a Session | test | test (or binding, owner) | T, compat | `read_hl7_file` also exists in compat.py:330 with the hl7lite signature (same name, different meaning) |
| `testing.join.assign_patients`, `PATIENT_COLUMNS` | testing/join.py:36-72 | reference patient-to-bed join (the binding never joins) | test | test | T, compat | - |
| `testing.parquet` (`write_batch_parquet`, `write_outputs_parquet`, `read_parquet`) | testing/parquet.py:13-46 | typed parquet writers for tests | test | test | T | - |
| `testing.compat` (`install`, `set_profile/get_profile`, `HL7ORUData/HL7WaveformData/HL7ADTData`, `hl7_data_factory`, `read_hl7_file`, `update_patient_info`, `read_hl7_file_for_segment`, parquet writers/loaders, `get_file_list`, `convert_msg_to_json`, `tokenize_hl7_message`, `HierarchicalMessage`) | testing/compat.py:1-705 | hl7lite-shaped functions rebuilt on `Session` so tests/hl7lite run against hl7core | compat | compat (test-only) | tests/conftest.py (`--backend=hl7core`), tests/hl7lite/versions.py, tests/differential/test_app_parity.py, test_baseline_dv.py | **does not use legacy rows** (imports Session only, compat.py:29-30) |

### 1.5 Tools and executables

| Name | file:line | Purpose | Now | Rec. | Users | Flags |
|---|---|---|---|---|---|---|
| `hl7core-profile` (`check`, `examples`, `resolve`, `table compile/verify`) | core/tools/profile/cli.cpp:111-344, main.cpp:5 | site Profile authoring CLI | core tool | core (tool) | users, T (profile_tool_test) | NAME risk: "profile" vs profiling |
| `schemagen` | core/tools/schemagen/schemagen.cpp | schema/*.yaml -> hl7core_schema.h, records.hpp | core tool | core (build tool) | build | - |
| `tools/gen_field_engines.py`, `tools/render_field_tables.py` | tools/gen_field_engines.py:79, :512; render_field_tables.py:127 | generate routing/field tables from the HL7 spec checkout; since a8b7962 they refuse to write when the spec commit differs from schema/hl7_spec.lock unless `--allow-lock-mismatch` | core tool | core (build tool) | build, developers | - |
| `number_digest` (new, a8b7962, ISS-197; replaces runner `checksum_mode`) | core/tests/number_digest.cpp; ctest `number_digest` (core/tests/CMakeLists.txt:30-34, number_digest.cmake) | FNV-1a over decoded number bits of a fixture: proves two builds decode the same values; not in the library or C ABI | test + prof | test + prof (placement per ISS-190 owner review) | ctest, tools/e2e_bench.sh | - |
| `simd_bench` | core/bench/simd_bench.cpp (2177 lines) | ns/token of number walk, split, tokenizer paths | prof | prof | developers, docs/SIMD_BASELINE.md | - |
| `floats_bench`, `ints_bench`, `doubles_bench`, `time_bench`, `engines_bench`, `router_bench` | core/bench/*.cpp | cycles/token micro-benchmarks of one engine each | prof | prof | developers, tools/*_report.py | `doubles_bench` uses the `for_each_number` names (comment :3; no longer deprecated, a8b7962) |
| `hl7bench::run`, `Checks`, `rss_kb`, `cpu_model`, `count_segments`, `has_full/has_untimed/has_records` | bench/runners/cpp/harness.hpp:30-330 | shared CLI, threading, timing and JSON report for every C++ contestant | bench | bench | runners (cpp, hl7core) | - |
| runner `process` | bench/runners/hl7core/hl7core_runner.cpp:306-363 | tokenize (parse only) or extract (NM/NA OBX-5 decoded by f32 / `--f64` callback / `--f64-bulk` array; other fields' sizes summed) | bench | bench | run_bench | NAME (one function, 5 tasks/modes); DUP of bench_c scan extract |
| runner `process_eq` | :385-460 | equal-work extract/4 (bench/SPEC.md): OBX-2 NM/NA gate, `PlanExtractor::plan` with the value_rules of bench/profiles/extract4.profile.json, then the plan's engine (f32 `decode_numbers` / f64 `for_each_number_f64`); replaces extract/3 for all contestants (done 5190b3c, ISS-201/206) | bench | bench | run_bench extract | OK (recbench::number left for `records` and the legacy tree) |
| runner `process_records` | :462-510 | equal-work records task with `recbench::epoch_wrap` (core `TimeParser`, explicit offsets) and `recbench::number` | bench | bench | run_bench records | epoch DUP removed (a8b7962, ISS-194) |
| runner `process_full` | :512-537 | `BedRowBuilder.add` per message, `take` every N (512; `full-take --group N`) | bench | bench | run_bench full/full-take | - |
| runner `process_router` / `router_slice` | :539-610 | extract with OBX-5 typed by `PlanExtractor::obx5()`; f32 plans decoded by `decode_numbers`, others only sliced | bench | bench | run_bench `--router` | does not call `PlanExtractor::put`, so no f64 entry is ever decoded; `PlanExtractor::obx5()` never consults value_rules, so `--router` with a rules profile ignores the rules |
| runner `sum_array` (2), `count_rep_comp`, `lexical_counts`, `column_bytes`, `batch_bytes`, `full_profile` | :82-250 | benchmark sinks and untimed counts | bench | bench | runner | `count_rep_comp` DUP of scan.cpp `rep_comp_count` |
| runner `print_number_stats` (`--number-stats`) | :122-172 | print `NumberStats` after a run | prof | prof | developers | - |
| runner `checksum_mode` (`--checksum`, `--cast-f32`) (done a8b7962, ISS-197: removed from the runner; now `number_digest`, see section 1.5 above) | hl7core_runner.cpp:44 (pointer comment) | FNV-1a over bit patterns of all decoded numbers | test + prof | test + prof | tools/e2e_bench.sh, docs | - |
| runner `digit_stats_mode` (`--digit-stats`) + `Tally`, `KeySplit`, `LocStat`, `load_field_types`, `field_type` | :671-1096 | data survey: digits/significant figures per field type (counts only) | bench | prof | owner surveys, tools/hl7_field_types.py | decided 2026-11-02: moves to a profiling tool (same pattern as ISS-197 `number_digest`) |
| runner `epoch_mode` (`--epoch-ns`) (done a8b7962, ISS-194: removed; also in the Go/Rust/Java runners) | (removed) | print epoch ns per line for the golden table | bench | removed | tests (tests/fixtures/profile/time_utc_table.json) | - |
| runner `records_checksum_mode`, `extract_checksum_mode`, `eq_string`, `rec_string` | :401-457, :1118-1173 | equal-work audit strings, compared with the Python glue | bench | bench | bench/extract_audit.py, tests/test_bench_*.py | NAME ("checksum" used for 3 different things) |
| `recbench::epoch_parts/epoch_text` (done a8b7962, ISS-194: removed); `epoch_wrap` kept as a thin wrapper over core `TimeParser` | bench/runners/hl7core/records.hpp:20-33 | benchmark epoch (explicit offsets, no local epoch routine) | bench | bench | runner | DUP removed |
| `recbench::number` | records.hpp:34-58 | benchmark number rule (shape test + from_chars) | bench | bench (ISS-195 simplified) | runner `process_records`, legacy tree | DUP of parse_double (`process_eq` no longer uses it, 5190b3c) |
| `recbench::Checksum` | records.hpp:59-70 | records task accumulator | bench | bench | runner | - |
| `run_bench.py` | bench/run_bench.py | orchestrator: contestants, tasks, groups, report; `--call-modes 1 100` batched call mode (done 17114ba, ISS-189); `--budget 0` = no time stop | bench | bench | users | - |
| runner `--group N`, `--budget` | harness.hpp:92-101, :238; Go main.go, Rust main.rs, Java Runner.java | messages per timed call (batched mode) in the C++, hl7core, Go, Rust and Java runners; `--budget 0` = no time stop in all (done 17114ba, ISS-189/187; bench/SPEC.md) | bench | bench | run_bench, tests/test_bench_group.py | - |
| `bench/profiles/extract4.profile.json` | bench/profiles/ | benchmark profile for extract/4: OBR.4 MDC_OBS_WAVE + OBX.2 NA -> na_f32; OBX.2 NM/NA -> nm_f64 (static f64 source via value_rules) | bench | bench | runner `process_eq`, `EqExtract` | - |
| `summarize.py`, `ledger.py`, `import_reports.py`, `group_report.py` | bench/*.py | reports and results ledger | bench | bench | users | - |
| `records.py`, `records_glue.py`, `records_golden.json` (done a8b7962, ISS-194: epoch routine removed, `timestamp_ns` in records.py uses `datetime`; native facilities in Go/Java, hand-written `epoch_parts` kept in Rust; golden table moved to tests/fixtures/profile/time_utc_table.json) | bench/ | shared records rule and per-contestant glue | bench | bench | run_bench | DUP number |
| `extract_audit.py`, `debug_records.py`, `extract_records.py`, `inspect_record.py`, `gen_corpus.py` | bench/ | audit, failure reproduction, PHI-safe record inspection, synthetic corpus | bench | bench | users | - |
| `tools/perf_stage.sh`, `tools/e2e_bench.sh`, `tools/*_report.py` | tools/ | per-stage profiling, before/after e2e runs, micro-bench reports | prof | prof | developers | out of the requested scope; listed for completeness, not reviewed |

### 1.6 Counts per recommended class (rows above; a row may group several symbols)

Recounted 2026-11-02 from the current rows of 1.1-1.5 (146 rows; a row may group several symbols). Method: one count per row by the
first word of its Rec. cell; qualified recommendations ("core (public API...)", "core (placement: audit...)") count under their main
class; rows whose Rec. is removed, a forwarder, or "bench (done)" count under remove/done.

| Class | Rows |
|---|---|
| core | 59 |
| prim | 18 |
| binding | 17 |
| bench | 22 |
| test | 9 |
| prof | 6 |
| test + prof | 3 (`SeparatorCounts`, `number_digest`, runner `checksum_mode`) |
| compat | 7 (6 legacy-rows rows: C handle and defines, `hl7c_rows_*`, `hl7c_extract_message`, `LegacyRowBuilder`, `_core.Rows`, `hl7core.Rows`; plus `testing.compat`) |
| remove/done | 5 (`epoch_mode`, `extras_numbers`, `extras_epoch_ns`; `for_each_number`, `decode_numbers(double*)` forwarders) |

### 1.7 Misplaced items (summary)

1. `Batch.extras_numbers` + `decimal_token` and `Batch.extras_epoch_ns` + `epoch_token`: benchmark rules in the product binding:
   done a8b7962 (ISS-193/194; now in hl7core.bench).
2. `HAS_EXTRAS_EPOCH` / `HAS_EXTRAS_NUMBERS`: done a8b7962 (moved to `hl7core.bench`); `HAS_EXTRAS_TABLE` stays (follows `segment_field_table`, D3 decided).
3. `canonical_text`, `fnv1a64` exported from `hl7core` (__init__.py:3,7) and `write_canonical`/`fnv1a64`/`digest_hex` compiled into the
   product library (canonical.hpp): golden-test helpers.
4. Legacy rows (`hl7c_rows_*`, `hl7c_extract_message`, `LegacyRowBuilder`, `hl7core.Rows`): compat code inside the core library and
   ABI with only test users.
5. `checksum_mode`: done a8b7962 (`number_digest`, ISS-197). `digit_stats_mode` in the benchmark runner: decided 2026-11-02, moves to a profiling tool (same pattern as ISS-197); not yet moved.
6. `detail::float_token` used by bed_rows.cpp and cmp.hpp: a primitive parser hidden in `detail` but used as public API.
7. Oracles (`*_reference`, `detail::ref_f32`, `detail::ref_int`) in product headers: test code. Low priority: they are the
   `reference()` half of the `Engine` concept, compiled only when called.
8. `parse_batch`/`Quarantine` (message.hpp:307-369): documented public API (ISS-204, docs/HL7CORE_PY.md 4b), not in the ABI snapshot or compat tests; only callers are tests; decided 2026-10-31 (ISS-204, done): public API.
9. `SeparatorCounts` (corpus.hpp:11-15): only corpus_test uses it.
10. bench_c scan extract duplicates the runner's `process()` loop.

---

## 2. Answers to the specific questions

### (a) The number routines: unit, semantics, speed

| | `parse_double` (text.hpp:233) | `for_each_number_f64` (:1479) | `decode_numbers_f64` (:1491) | `decode_floats` (:2691) | `detail::float_token` (:2046) |
|---|---|---|---|---|---|
| Unit | one whole token | a whole field, walked | a whole field, walked | a whole field, walked | one whole token |
| Output | `double&`, bool | `f(double)` per token (callback) | `double* out[cap]`, returns stored count | `float* out[cap]`, returns stored count | `float&`, status ok/rounded/too_wide/bad |
| Split | none | repetition and component (not subcomponent), empty tokens skipped | same | same | none |
| Exactness | correctly rounded double (fast path for at most 15 significant / 22 fraction digits, else `from_chars`) | same values as `parse_double` per token (the SIMD kernels are proven equal, DES-016/017) | same | correctly rounded float, bit-equal to `from_chars<float>` | same as decode_floats per token |
| Exponent `1e3` | **accepted** | **accepted** (cut and passed to `parse_double`) | **accepted** | **bad** (decision 8, 2026-10-27; REQ-059) | **bad** |
| Out of range | beyond double: **bad** (from_chars range error) | bad | bad | integer beyond int32 or decimal with more than 8 significant digits: **too_wide**, stored as nearest float (beyond float range: +-inf); mantissa above 2^24: **rounded**, stored | same |
| Sign | `-`; `+` only before a digit or `.` | same | same | `+`/`-` | same |
| Counters | none | `NumberCount{parsed, bad}` (too_wide/rounded stay 0) | same, counts continue past cap; slots `[stored, cap)` may hold scratch | `parsed, bad, too_wide, rounded` | status per token |

`for_each_number` and `decode_numbers(double*)` are forwarders to the `_f64` forms (no longer `[[deprecated]]`, a8b7962, DES-034); `decode_numbers(float*)` is
`decode_floats`. The two engines therefore disagree on exponent forms and on what out of range means: a token the f32 engine calls
`bad` (`1e3`) the f64 engine accepts. There is no dynamic f32-to-f64 fallback (D1 decided 2026-10-31); the grammar is fixed by
the static choice of engine (ISS-195 moves exponent forms to tests).

Why the callback form measures faster than the array form in the scratchpad floors: **yes, the array rows include a separate sum
pass.** In floor.cpp:72-73 (and floor2.cpp) `decode_numbers_f64` and `decode_floats` write into a 65536-entry vector and a second
loop then sums `o64[i]` with **one** accumulator (a dependent add chain of about 4 cycles per value), while the callback row
(floor.cpp:70) folds the add into the walk. The array rows thus measure decode + store + reload + a serial sum pass; the decode-only
cost of the array form was not measured. The runner avoids part of this with a four-accumulator `sum_array`
(hl7core_runner.cpp:82-117) but still sums in a second pass. A rerun today on bench/corpus/waveform.hl7 (5.4 M tokens, one run, a loaded
machine) gave callback 6.0, f64 array + sum 9.9, f32 array + sum 8.9, runner `split+recbench::number` 56 ns/token; the last row
of floor2 (which contains the callback walk) came in at 3.3 ns/token, so run-order noise is at least 2x: treat these as indicative
only. A fair comparison needs the array forms timed without the sum (or with a 4-way sum) and the same field-sized capacity.

### (b) Who calls them; is production float32 with an f64 fallback?

Production callers (excluding tests, micro-benchmarks and the runner):

- `decode_floats`: `F32` engine (engine.hpp:229) -> `PlanExtractor`; bed_rows.cpp:1145 (waveform samples).
- `detail::float_token`: bed_rows.cpp:974 (sample period), :1130 (numeric/lab value), :1162 (waveform per-token path); cmp.hpp:127.
- `decode_numbers_f64`: only the `F64` engine (engine.hpp:245) -> `PlanExtractor`, for plan entries whose engine is f64.
- `parse_double`: only inside the f64 walker's slow path and `F64::reference` (an oracle).
- `for_each_number_f64`: **no production caller.**

**There is no per-token float32-to-float64 fallback in any production path.** Verified:

1. The engine is chosen statically per field by tools/data/engine_policy.yaml: `NM: nm_f32` (types table, ruling 1 and 7), `NA/MA/NR:
   na_f32`, `MO: mo_dec`, `CP: cp_dec`. f64 appears only in the `nm_f64` field rules for AIG-9/11, AIL-7/9, AIP-7/9, AIS-5/7,
   ARQ-9 and SCH-9 (engine_policy.yaml:100-105), plus the unused `mo_f64`/`cp_f64` plans. A second static source of `nm_f64` is the
   site profile's `value_rules` (`PlanExtractor::set_value_rules`), e.g. bench/profiles/extract4.profile.json. `PlanExtractor::put` (extract.cpp:34-50,
   :201-202) decodes each entry with the engine its plan names; nothing re-decodes a too_wide token with F64.
2. `too_wide` is decided inside the f32 grammar (`float_slow`, text.hpp:2023-2039; `ref_f32`, engine.hpp:173-187). The token is
   stored as the nearest float and counted. `PlanExtractor` adds it to `BatchReport` and the C report sets `error = too_wide > 0` with
   the first row and byte position (c_api.cpp:407-410, hl7core_c.h:110-113). **REQ-053** (reworded to the REQ-066 mechanism, D1
   decided 2026-10-31): too_wide is counted, then a `BatchReport` error with record index and field byte offset; the value is stored
   as the nearest float (+-inf beyond range); no text is echoed; f32 exponent forms are bad, f64 accepts them via `parse_double`.
3. The main product path, `Session` -> `BedRowBuilder`, **does not use the router or PlanExtractor at all**: it calls `float_token`
   and `decode_floats` directly (bed_rows.cpp:974-1172) and writes float32 columns. On too_wide/rounded/bad it keeps the whole OBX-5
   text in `value_text`/`samples_text` (bed_rows.cpp:1135, :1174). Its "fallback" is the raw text, not f64. `too_wide` here is a
   count only (`rep_.numbers.too_wide`, bed_rows.cpp ~L959/1115/1128/1147; `too_wide` in `hl7c_session_report`): no error flag or
   position, so REQ-053's index+offset holds only for PlanExtractor; fix plan in .frugal/plans/roadmap-2026-10-31.md, not
   registered. Decided 2026-10-31 (ISS-202, phase D): Session goes through parse_plan_routing.
4. The runner's `--router` mode uses `PlanExtractor::obx5()` only to look up the plan, then calls `decode_numbers(float*)` for f32
   stream plans and only slices every other plan (hl7core_runner.cpp:522-540): the f64 engine is never exercised there either.

**D1 decided 2026-10-31:** no dynamic f32-to-f64 fallback; REQ-053 stands (reworded as in item 2). f32 vs f64 is chosen statically
by the parse_plan (engine policy and profile `value_rules`, e.g. `nm_f64` via `PlanExtractor::set_value_rules`). ISS-198 done
a8b7962; ISS-196 retired.

### (c) Session vs Rows vs Extractor vs Batch

| Class | What it is for | State | Streaming? |
|---|---|---|---|
| `Session` (session.py:444; C `hl7c_session_*`) | the product ingest: a site Profile decides each message's kind; rows go to fixed bed-centric tables (numeric_sample, alarm, waveform_segment, patient_adt_event, patient_to_bed, message_unrouted, message_error) | pending batches, DST fold stream, counters | **yes**: add messages, `take()` returns everything since the last take and starts new batches (sized to the last take) |
| `Extractor` (bindings.cpp:549; C `hl7c_extractor_*`) | generic: the caller defines the columns and binds (segment, field) to them; values decoded by the routing plan; everything else into an extras column | profile zone, dictionaries, counters; **the batch is the caller's** | yes, but the caller manages batches (create a new one to rotate); no take |
| `Rows` (deprecated; C `hl7c_rows_*`) | hl7lite parity rows (4 legacy kinds + pat_infos) | site options; batches are the caller's | technically yes; deprecated since ISS-135 |
| `Batch` / `KindBatch` | a result table (columns as numpy views); not a processor | none | n/a |

`parse_message` is a one-message helper over a throwaway Session; with `stream=` it also takes that stream's pending batches
(session.py:553-560), which can return rows of earlier messages: rename or drop `stream` (section 3).

### (d) legacy_rows / hl7c_rows_* and hl7core.testing.compat

Users of legacy rows (grep over core, bindings, bench, tests): core/tests/legacy_rows_test.cpp (223 lines), core/tests/bed_rows_test.cpp:971-1120
(differential of bed rows against legacy rows, ISS-107: `LegacyRowBuilder` is its oracle), core/tests/compat/compat_client.c:307+
(ABI 4 flows of the ISS-186 compatibility test), core/tests/abi_surface.txt (7 entries), tests/hl7core_py/test_session.py:17-25 (smoke of
the deprecated `Rows`). **No product, benchmark or compat-layer user.** `hl7core.testing.compat` is built on `Session`, not on legacy
rows (compat.py:29-30).

Recommendation: **deprecate now, remove at ABI 6.** Cost of removal: core/src/legacy_rows.cpp 638 lines, legacy_rows.hpp 127, c_api.cpp
:41-42 and :421-500 (about 80), bindings.cpp `Rows` (about 45), `hl7core.Rows`, legacy_rows_test.cpp; abi_surface.txt and
docs/ABI_CHANGES.md updated; compat_client.c drops its ABI 4 section (a removal is the documented reason for an ABI bump, ISS-185);
the bed_rows differential loses its oracle: decided 2026-10-31 (D2, ISS-203): the legacy differential becomes golden files (the
builder's outputs are frozen; no move of `LegacyRowBuilder` to core/testing).

`hl7core.testing.compat`: **keep as test-only compat** (it runs tests/hl7lite against hl7core and feeds the differential harness:
tests/conftest.py, tests/hl7lite/versions.py, tests/differential/*). It is not installed as an API. Removal point: when tests/hl7lite and
the DV register are retired (owner).

### (e) Duplicated parsing and benchmark logic in product code, with the minimal relocation

| # | Where | Duplicates | Minimal relocation |
|---|---|---|---|
| 1 | `decimal_token` / `extras_numbers` | recbench::number, bench/records.py `number`, Go/Rust/Java glue | done a8b7962 (ISS-193): `extras_numbers` in `hl7core.bench` over `decode_numbers_f64`; `decimal_token` deleted |
| 2 | `epoch_token` / `extras_epoch_ns` | benchmark epoch routine, Go/Rust/Java; core `TimeParser` | done a8b7962 (ISS-194): `epoch_token` and the benchmark epoch routine deleted; contestants use explicit offsets / native facilities (Rust keeps hand-written `epoch_parts`) |
| 3 | `process_eq` hand split + recbench::number | core engines | done 5190b3c (ISS-201/206): extract/4 goes through `PlanExtractor::plan`; Python twin `EqExtract` |
| 4 | bench_c scan.cpp:60-95 vs hl7core_runner.cpp:306-363 | same NM/NA walk twice; `rep_comp_count` vs `count_rep_comp` | one shared bench header in bench/runners/hl7core, or the runner calls `hl7c_scan_*` |
| 5 | bed_rows.cpp:495-509 | timestamp parsed twice for the gap check | done a8b7962 (ISS-199): gap read from `TimeValue::gap_seconds` |
| 6 | token splitters: `for_each_split` (text.hpp:148), `detail::for_each_token_at` (engine.hpp:258), `each_token` (extract.cpp:68), `sample_tokens` + hand loops (bed_rows.cpp:79, :1123, :1153) | the same rep/comp split rule, four times | product code, not benchmark; decided 2026-11-02: the four splitters are consolidated into one; placement still to be decided with the reorganization |
| 7 | `detail::Scan` (message.hpp:109) vs `SimdTier` (engine.hpp:47) | same scalar/sse2/avx2 enum | keep `SimdTier`, alias the other |
| 8 | `canonical.py` vs canonical.cpp | intentional cross-language twin | move the Python exports to `hl7core.testing` |
| 9 | scan hooks | already moved (ISS-184): core/bench_c + `hl7core._bench`; `hl7c_scan_*` keeps the `hl7c_` prefix | rename prefix only if the owner wants (section 3) |

No other number or timestamp parser was found in bindings/python/hl7core/*.py (session.py and compat.py only format times or wrap
pandas values; checked with grep for `float(`, `int(`, `strptime`, `datetime`).

### (f) Does Session (and the hl7core-py full-take) accumulate rows across add calls until take()?

**Yes, from the code.** `hl7c_session_add` -> `BedRowBuilder::add` appends rows to the builder's `out_` batches; `take()` moves `out_`
to the caller and starts fresh batches that reserve the high-water capacity of the taken ones (bed_rows.cpp:431-441, ISS-154,
`RecordBatch::reserve_like`, batch.hpp:250-257). The Python `Session.take` wraps exactly that (session.py:505-519). Benchmark use:
`full-take` does N `sess.add` then one `take` per timed call (run_bench.py:540-549; N = `--group`); `full` does one `add_list` of 512 then
one `take` (:522-531); `full-rows` adds per message and takes every 512 (:559-568); the C++ runner's `process_full` takes every
`g_take_every` messages (512, or `--group` for full-take; hl7core_runner.cpp:463-476). So the batch grows across adds and is emptied at
each take; with group 1 it is taken after every message.

---

## 3. Naming review (ISS-191)

Only names that mislead. "py" = public Python API (not C ABI but a user-visible break); "C++" = header API; "ABI" = hl7core_c.h.

| Current name | What it really does | Proposed name | Callers affected | Visible |
|---|---|---|---|---|
| `parse_double` | one whole token -> double | `parse_f64_token` | F64::reference, f64 walker, tests, docs | C++ |
| `detail::float_token` (+ `fs_*`) | one whole token -> float with status | `parse_f32_token` (public, + `F32Status`) | bed_rows.cpp (3), cmp.hpp, tests | C++ |
| `for_each_number_f64` | walk a field, callback per double | `for_each_f64` | runner, micro-benches, tests | C++ |
| `decode_numbers_f64` | walk a field into a double array | `decode_f64` | F64 engine, runner, micro-benches, tests | C++ |
| `decode_floats` | walk a field into a float array | `decode_f32` | F32 engine, bed_rows, bench_c, tests | C++ |
| `decode_numbers(float*)` | alias of decode_floats | remove after one release (alias `decode_f32`) | runner, bench_c, simd_bench, tests | C++ |
| `for_each_number`, `decode_numbers(double*)` | forwarders to `_f64` (no longer `[[deprecated]]`, a8b7962) | remove, or keep as aliases (owner) | deprecated_api_test, no_double_number_api.cmake, doubles_bench comment, runner legacy-lib build | C++ |
| `NumberCount` | counters of one field walk (too_wide/rounded only for f32) | keep; document per field | - | C++ |
| `detail::CallSink` / `ArraySink` | where decoded values go: callback / array | `ValueCallback` / `ValueArray` | text.hpp only | internal |
| "sink" in the runner/harness (`g_sink`), scan counts (`sink` field), slicer (`Sink&& sink`) | a value kept alive so the compiler cannot delete the timed work; in the slicer: the per-slice callback | `g_keep` / `keep_alive`; scan field `checksum_sum`; slicer `on_slice` | runner, bench_c, `_bench` ScanCounts, slicer callers | bench only; `hl7c_scan_counts.sink` is bench-lib |
| `detail::Scan`, `parse_as(Scan, ...)` | tokenizer SIMD tier | `SimdTier` (one enum) | message tests, simd_bench | C++ |
| `hl7c_scan_messages/buffer`, `HL7C_SCAN_TOKENIZE`, `TOKENIZE_PURE`, `EXTRACT`; Python `scan` modes `tokenize`, `tokenize-pure`, `extract` | parse + count values / parse only / parse + decode NM/NA f32 and sum | prefix `hl7cb_` (bench lib); modes `COUNT_VALUES`, `PARSE_ONLY`, `SUM_NUMBERS` (keep old strings as aliases for the bench fallbacks) | bench_c, `_bench`, run_bench, test_scan, test_abi | bench lib, not ABI |
| `Batch.extras_table` | pivot one segment's extras into set_id x field raw text | `segment_field_table`: decided 2026-10-31 (D3, owner name; `extras_pivot` dropped); glossary: matches (decided) | run_bench, test_extras_select | py |
| `extras_numbers` | split extras tokens, benchmark number rule | done a8b7962 (ISS-193): now `hl7core.bench.extras_numbers`; rename to `extras_decimal_tokens` optional | run_bench, tests | bench |
| `HAS_EXTRAS_TABLE` | covers `extras_table` only | done a8b7962: one flag per accessor (`HAS_EXTRAS_NUMBERS`, `HAS_EXTRAS_EPOCH`, `HAS_EQ_EXTRACT` in `hl7core.bench`) | run_bench | py |
| `Extractor` (py) | generic plan extractor with caller-defined columns | `PlanExtractor` (py name only; keep C `hl7c_extractor_*`); glossary: parse_plan (plan -> parse_plan; conflicts with "Plan" in the name) | run_bench, records_glue, tests | py |
| `hl7c_extractor_store_message` / `store_rows` | one row per message / one row per row segment | keep (ABI cost); document | - | ABI |
| `Rows` / `hl7c_extract_message` | legacy hl7lite rows | no rename: deprecated, remove at ABI 6 | - | ABI |
| `parse_message(prof, text, stream=)` | adds to `stream` and takes its whole pending batches | drop `stream` (use Session directly) or rename `add_and_take` | compat, tests | py |
| runner `process` | tokenize, or extract with NM/NA gate and three number modes | split: `process_tokenize`, `process_extract_typed` | runner only | bench |
| runner `process_eq`; py `hl7core.bench.EqExtract` | equal-work extract/4 | `process_extract_equal_work`; `EqExtract` fine | runner | bench |
| runner `process_router` | extract with OBX-5 plan lookup (f32 decoded, others sliced) | `process_extract_routed`; glossary: parse_plan_routing (plan routing -> parse_plan_routing) | runner | bench |
| runner `process_full` | Session-equivalent add/take | `process_session` | runner | bench |
| runner `checksum_mode` (done a8b7962, ISS-197: moved to `core/tests/number_digest.cpp`, target and ctest `number_digest`) | FNV-1a over decoded number bits (cross-build identity) | `number_digest` tool (name applied) | e2e_bench.sh, docs | tool |
| runner `records_checksum_mode`, `extract_checksum_mode`, `eq_string` | equal-work audit strings | `records_audit`, `extract_audit`, `extract_audit_string` | extract_audit.py, test_bench_* | bench |
| `hl7core-profile` | site Profile CLI | keep; say "site profile" in help text to avoid confusion with profiling; glossary: site (site-sense profile -> site; `hl7core-profile` would become a `site` tool) | - | tool |
| `testing.files.read_hl7_file` vs `testing.compat.read_hl7_file` | file -> Outputs vs hl7lite signature | `files.read_outputs` | tests | test |

Glossary (docs/GLOSSARY.md) renames that touch names outside the table above; flagged only, not decided here:

- plan -> parse_plan: `PlanEntry`, `plan_shape`, `plan_maxc`, `PlanRef`, `engine_plan`, `obx5_plan`, `PlanExtractor` (C++, extract.hpp),
  `PlanExtractor::plan()`/`obx5()`, py `Extractor` -> proposed `PlanExtractor` (row above). glossary: parse_plan
- plan routing -> parse_plan_routing: `Routing*Spec`, `RoutingTable`, `routing_key`, `build_routing`, `routing_err_name`,
  `routing_version_index`, runner `process_router`/`router_slice`, router.hpp. glossary: parse_plan_routing
- site-sense "profile" -> site: `Profile`, `ProfileError`, `load_profile`, `profile_err_name`, `hl7c_profile_*`, `hl7core-profile`,
  `set_value_rules(shared_ptr<const Profile>)`, py `Profile`/`load_profile`. glossary: site
- performance-sense "profile" -> profiling: runner `full_profile`, `tools/perf_stage.sh`; section 3 rows say "profiling" already. glossary: profiling
- `segment_field_table` (D3): already in the glossary Terms table.

---

## 4. Deprecation and relocation plan (ISS-192)

### 4.1 Per item

| Item | Decision | Removal point / target | ABI note |
|---|---|---|---|
| `hl7c_rows_*`, `hl7c_extract_message`, `HL7C_ROWS_*`, `LegacyRowBuilder`, `_core.Rows`, `hl7core.Rows` | deprecate (Python already warns) | remove at ABI 6; differential becomes golden files, decided 2026-10-31 (ISS-203, D2) | removal = ABI bump 6; update core/tests/abi_surface.txt (ISS-185), drop compat_client.c ABI 4 section, keep abi5 pinned header for the detect path (ISS-186); docs/ABI_CHANGES.md "ABI 6" |
| `hl7core.testing.compat` | keep (test-only compat) | when tests/hl7lite retire | none |
| scan hooks (`hl7c_scan_*`, `hl7core.bench`) | keep in bench (done, ISS-184) | optional prefix rename | not ABI |
| `Batch.extras_numbers`, `decimal_token` | done a8b7962 (ISS-193) | `hl7core.bench.extras_numbers`; `decimal_token` deleted | none (binding) |
| `Batch.extras_epoch_ns`, `epoch_token`, `HAS_EXTRAS_EPOCH` | done a8b7962 (ISS-193/194) | `hl7core.bench.extras_epoch_ns` over `TimeParser`; `epoch_token` deleted | none |
| `Batch.extras_table` | keep in binding; rename to `segment_field_table`: decided 2026-10-31 (D3) | - | none |
| `HAS_EXTRAS_TABLE` | stays (covers the table accessor only) | follows `segment_field_table` | none |
| `for_each_number`, `decode_numbers(double*)` | no longer deprecated (a8b7962, ISS-198); forwarders remain | remove or keep as aliases: owner | C++ only |
| `for_each_number_f64`, `decode_numbers_f64`, `F64` | keep (f64 engine; deprecation dropped a8b7962) | renamed per section 3 with aliases | C++ only |
| `decode_numbers(float*)` | deprecate alias | one release after `decode_f32` exists | C++ only |
| `detail::float_token` | promote to public `parse_f32_token` | - | C++ only |
| `parse_double` | keep (prim), rename | - | C++ only |
| `canonical_text`, `fnv1a64` (py public) | move to `hl7core.testing`; keep top-level aliases with DeprecationWarning for one release | next release | py |
| `write_canonical`, `fnv1a64`, `digest_hex` (C++) | move to core/testing library | with the fixtures move pattern (ISS-182) | not ABI |
| `parse_batch`, `Quarantine` | keep as public batch API: decided 2026-10-31 (ISS-204, done; docs/HL7CORE_PY.md 4b; not in ABI snapshot/compat tests) | - | C++ only |
| `SeparatorCounts` | move to tests (or delete) | - | C++ only |
| `*_reference` oracles, `detail::ref_*` | keep (Engine contract); optional move to core/testing later | - | C++ only |
| `NumberStats` | keep (profiling, compiled out) | - | C++ only |
| runner `checksum_mode` | done a8b7962 (ISS-197): `number_digest` | - | none |
| runner `digit_stats_mode` | move to a profiling tool (core/tools or tools/): decided 2026-11-02 | same pattern as ISS-197 | none |
| runner `epoch_mode`, `recbench::epoch_*`, records_golden.json epoch table | done a8b7962 (ISS-194); table now tests/fixtures/profile/time_utc_table.json | - | none |
| runner `process_eq` number path | done 5190b3c (ISS-201/206): through `PlanExtractor::plan` engines | - | none |
| bench_c scan extract vs runner `process` | share one bench header | low priority | none |
| `detail::Scan` | alias to `SimdTier` | - | C++ only |
| bed_rows double timestamp parse | done a8b7962 (ISS-199, `TimeValue::gap_seconds`) | - | none |

### 4.2 Staged plan, ordered by risk

1. **Decisions** (no code): D1-D4 decided 2026-10-31 (see 4.3); D5 and the placements remain (4.4).
2. **Benchmark-side only, no ABI, no product behaviour** (lowest risk): ISS-194, ISS-195, ISS-193, ISS-197, ISS-189 done (a8b7962,
   17114ba); open: the same move for `digit_stats_mode` (decided 2026-11-02, to a profiling tool). Checksums stay bit-identical except where ISS-195 re-pins fixtures.
3. **Python surface** (public names, warn one release): move `canonical_text`/`fnv1a64` to `hl7core.testing` with aliases;
   `parse_message(stream=)` change; `Extractor` alias `PlanExtractor`.
4. **C++ headers** (internal callers, tests; no ABI): ISS-198 deprecation drop done a8b7962 (forwarders remain; deletion is the owner's),
   ISS-199 done a8b7962, section 3 renames with aliases, public `parse_f32_token`, `SimdTier` unification,
   canonical to core/testing. ISS-196 retired (D1 decided 2026-10-31).
5. **C ABI removal** (highest risk): legacy rows removal at ABI 6 with abi_surface.txt, compat_client.c, docs/ABI_CHANGES.md and the
   binding updated in one change.

### 4.3 Existing owner decisions this plan honors (cross-references, not repeated)

- ISS-184 (scan hooks out of the ABI: done), ISS-185 (ABI surface snapshot: every ABI row above is in core/tests/abi_surface.txt),
  ISS-186 (compatibility test: the ABI 6 removal must update it), ISS-182 (fixtures to core/testing: the pattern for canonical).
- ISS-189 (batched mode, group 100): done 17114ba; benchmark only, unaffected by the moves.
- ISS-193 (extras_numbers/extras_epoch_ns to the benchmark side; `extras_table` -> `segment_field_table`: D3 decided 2026-10-31).
- D1 decided 2026-10-31: no dynamic f32-to-f64 fallback; Session goes through parse_plan_routing (ISS-202, phase D). D2 decided
  2026-10-31: legacy differential becomes golden files (ISS-203). D3 decided 2026-10-31: `segment_field_table` (owner name).
  D4 decided 2026-10-31: `parse_batch`/`Quarantine` are public API (ISS-204, done).
- ISS-207 (C ABI gets its own directory; audit of core/src/c_api.cpp before relocation, 1.1a).
- ISS-194 (no benchmark epoch rule; remove copies).
- ISS-195 (exponents and out-of-range out of the benchmark rule): also removes the f32/f64 exponent disagreement from benchmark data.
- ISS-196 (hl7core extract through the plan dispatch): retired (D1 decided 2026-10-31; 2(b)).
- ISS-197 (checksum_mode to a test/profiling tool).
- ISS-198 (DES-034 wording): done a8b7962; no dynamic fallback exists or is planned (D1 decided 2026-10-31).
- ISS-199 (bed_rows timestamp parse once).
- ISS-135 (Rows deprecated), ISS-107 (legacy differential), REQ-053 (too_wide is an error, never widened), REQ-059 (D2 rules).

### 4.4 Decisions needed from the owner

- **D1-D4**: decided: see 4.3.
- **D5**: approve the renames of section 3 (each a separate item), in particular the number family (`parse_f64_token`, `parse_f32_token`,
  `for_each_f64`, `decode_f64`, `decode_f32`) and the scan mode names. Glossary conflicts to resolve: py `Extractor` -> `PlanExtractor`
  (glossary: parse_plan); `process_extract_routed` (glossary: parse_plan_routing); `hl7core-profile` and the `Profile` names
  (glossary: site); C++ `PlanExtractor`, `PlanEntry`, `engine_plan`, `obx5_plan` (glossary: parse_plan).
- **C ABI placement (ISS-207)**: audit of core/src/c_api.cpp (`check_bindings`/`store`, `split_spans`), then relocation to its own
  directory (1.1a).
- **Open placements**: bench_c scan vs runner `process()` duplicate (2(e) #4); canonical to core/testing; `SeparatorCounts` to tests;
  `detail::Scan` -> `SimdTier`; placement of the consolidated token splitter (2(e) #6).
