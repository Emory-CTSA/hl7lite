# API/ABI review: inventory, naming, deprecation (ISS-190, ISS-191, ISS-192)

Status: report only, 2026-10-31, branch p0-hl7core-plan, updated 2026-11-07 (directory layout revised by the owner; section 5 refactor plan added); D1-D4 decided (commits a8b7962, 5190b3c, 17114ba). Resolved findings are marked
"done <commit>"; no placement or name proposal has been applied. Every proposal here waits for the owner's decision and becomes its own item.
Each table has a Proposed column (the agent's proposal) and a Review column (the owner's decision or comment); section 4.4 was migrated into the Proposed cells.

The Proposed column of every inventory table starts with the target directory.

### Directory layout

Owner layout 2026-11-02, revised by the owner 2026-11-04 and 2026-11-06 (Review cells), with the agent's proposals.
Top level: `core`, `cabi`, `profiles`, `bindings`, `tools`, `eval`, `docs` (2026-11-07: no `io`, framing is core/parse/framing, R17).

| Directory | Holds | Today | Proposed | Review |
|---|---|---|---|---|
| `core` | `libhl7core`: all processing, which works on a message (or a vector of messages) | core/src, core/include/hl7core | - | agreed |
| `core/generated` | generated code only, mirroring `profiles/`: hl7, records | - | 2026-11-07 (R16): no `sites` subdirectory; after R7 the profile model is a few plain structs, hand-written in core/parse/sites | owner 2026-11-06; owner 2026-11-07: agreed |
| `core/generated/hl7` | generated code: HL7 standard tables (field types, engine ids, routing, code tables), and the compiled artifacts `coding/*.h7ct`, `field_engines/*.h7fe` | core/include/hl7core/generated | Owner 2026-11-06: generated code from profiles goes in core/generated, same pattern as the HL7 spec. Conflict: REQ-018 ("overlay changes output without rebuild; grep finds no Emory literals in core"); site data compiled into core breaks both. Option: generate only the profile model and format code in core/generated/sites; site data stays loaded at run time (canonical JSON). Bigger plan change: needs its own item. | agreed; owner 2026-11-06: generated code goes in core/spec (may be a bigger plan change); owner 2026-11-06 (later): option accepted, only the profile model and format code is generated, site data stays run-time (REQ-018 holds); owner 2026-11-06: renamed from core/spec |
| `core/generated/records` | code generated from `profiles/records`: `hl7core_schema.h`, `records.hpp`, `schema.json` | schema/generated | `postgres.sql` and `cql.cql` are DDL, not library code: schemagen keeps emitting them, output to tools/pipeline/ddl (R20) | owner 2026-11-06; owner 2026-11-06: renamed from core/schema/generated; owner 2026-11-07: DDL kept (rapids, TSDB) |
| `core/generated/records/kind` | built-in kinds: `hl7c_kind`, `hl7c_kind_info`, kind names (Profile-defined `KindSpec` stays in core/parse/sites) | generated header | Rec. 8. R22: "kind" means message kind only; the layouts are records: `hl7c_kind` -> `hl7c_record`, `hl7c_kind_info` -> `hl7c_record_info`, `kind_names` -> `record_names` (ABI 6); YAML `output:` -> `record:`. R18: the five legacy records (ids 0..4) go with `LegacyRowBuilder`; the `bed_`/`patient_` prefixes become unnecessary | agreed; not optional; owner 2026-11-06: renamed from core/schema/kind; owner 2026-11-07: message kinds vs records agreed; R18 agreed |
| `core/parse` | the two entry points: Session (`BedRowBuilder`, `BedOptions`, `BedOutputs`, outcomes) and `PlanExtractor`, `TextDictionary` | bed_rows, extract (.hpp/.cpp) | Rec. 1: rename `BedRowBuilder` -> `Session` (C++) to match C and Python; after ISS-202 Session routes through parse_plan_routing | owner: core/ingest renamed core/parse; 2026-11-06: `PlanExtractor` moves up next to Session |
| `core/parse/records` | the output schema at run time: column types, `RecordBatch`, `Column`, `TargetColumns` | core/include/hl7core/batch.hpp | - | agreed; owner 2026-11-06: renamed from core/schema |
| `core/parse/sites` | run-time site code: Profile model (hand-written plain structs), `load_profile`, `Resolver`, coding-table reader (byte buffer in), JSON reader, `KindSpec` (message kinds) | profile, recipe, coding, json (.hpp/.cpp) | Follows from owner 2026-11-06 (profiles/ holds specifications only, so the code that loads and applies them stays in the library); Rec. 2 layering. R13: `HookRegistry` deleted. R6/R7: loader split and DSL shrink. R8: `compile_coding_csv`, SHA-256, CSV reader and `check_examples` to tools/codegen | owner 2026-11-06: agreed; owner 2026-11-06: renamed from core/site; owner 2026-11-07: R13 delete HookRegistry, R7 shrink |
| `core/parse/parsers` | the message tokenizer and the value parsers: primitive token and field decoders (numbers, ints, times, decimals, codes) and composite parsers built from them (SN today) | message, text, time, dec, separators (.hpp/.cpp) | Rec. 4: split text.hpp (about 2700 lines) into splitters (home of the consolidated token splitter, 2(e) #6), unescape, f64 walker, f32 decoder, int decoder; `NumberStats` to an eval/perf hook header | agreed |
| `core/parse/dispatch` | parse_plan routing, which picks the engine for each field: router, slicer | router, slicer (.hpp/.cpp) | - | agreed |
| `core/parse/dispatch/engines` | one header per engine | engine.hpp, code.hpp, cmp.hpp | Rec. 5: `detail::ref_*` oracles and `*_reference` functions go to eval/tests | agreed |
| `cabi` | `libhl7core-c`: the plain-C ABI over libhl7core (ISS-207); Python binds through it (1.1a) | core/src/c_api.cpp, hl7core_c.h | R17: cabi is a pure wrapper: every `hl7c_*` body is handle -> core call -> status; `check_bindings`, `store` to core/parse, `split_spans` to core/parse/framing; a lint in eval/tests enforces it (cabi sources include only `hl7core_c.h` and core public headers; no body longer than about 15 lines). R9: 53 -> about 28 functions at ABI 6 | owner 2026-11-06: top level, libhl7core-c, migrate C ABI-heavy code into the core components; owner 2026-11-07: wrapper only, no logic |
| `core/parse/framing` | splitting a byte buffer into messages (MLLP, MSH, blank-line modes): `RecordSplitter`, `split_spans` | core/src/corpus.cpp, c_api.cpp `split_spans` | R17 (replaces Rec. 3 and the 2026-11-06 `io` / libhl7core-io decision): framing is the step that produces messages, so it is part of libhl7core; no third library, no `io` top level. The C ABI keeps one forwarding call `hl7c_split_buffer`; `hl7c_session_add_buffer` (split + add) is dropped at ABI 6. `MappedFile` goes to tools (Python mmaps files itself); the coding reader takes a byte buffer. File readers and Parquet writers: tools/pipeline (R20) | owner: tools/io and core/io merged into io; 2026-11-06: core works on a message, io gets messages from buffers, libhl7core-io; owner 2026-11-06 (later): coding reader takes a byte buffer; owner 2026-11-07: R17 agreed, C ABI is a wrapper only |
| `profiles` | specifications only, in YAML (and CSV): HL7 spec, output schema, base, vendor, site, coding | profiles/ | Compiled artifacts in profiles/ today: `coding/*.h7ct`, `field_engines/*.h7fe`, `site/emory.profile.json`; under the specifications-only rule `coding/*.h7ct` and `field_engines/*.h7fe` move to core/generated/hl7; `site/emory.profile.json` is compiled site data (REQ-018: loaded at run time, never in core), so it is a build output kept beside its YAML in profiles/sites or produced at install | owner 2026-11-06: profile renamed profiles (reuse the existing directory), specifications only; compiled artifacts move to core/spec; owner 2026-11-07: emory.profile.json stays site data (R16 amendment agreed) |
| `profiles/hl7` | HL7 standard YAML from hl7spec, with its lock file | schema/hl7_structures, schema/hl7_spec.lock | - | owner 2026-11-04/06; owner 2026-11-06: renamed from profiles/spec |
| `profiles/records` | the output schema YAML, hand-written, one file per kind (not generated from the HL7 spec) | schema/*.yaml | - | owner 2026-11-06; owner 2026-11-06: renamed from profiles/schema |
| `profiles/sites`, `profiles/vendors`, `profiles/coding` | site and vendor rule YAML, embedded examples, site tables; coding CSV | profiles/ | - | owner 2026-11-06; owner 2026-11-06: renamed from profiles/site, profiles/vendor |
| `bindings` | the language bindings; every binding is a client of libhl7core-c | bindings/ | R19: no compat layer (legacy rows removed at ABI 6, parity by golden files ISS-203; `testing/compat.py` to eval/tests/python) | agreed; owner 2026-11-06: renamed from binding; owner 2026-11-07: R19 agreed |
| `bindings/python` | the Python product API | bindings/python | R23: glue measured (pybind11 today, nanobind, cffi ABI mode) in the R2 bench; decision rule in section 5. R12: session.py under 250 lines | agreed; owner 2026-11-06: renamed from binding/python; owner 2026-11-07: measure pybind11, nanobind, cffi |
| `tools` | tools | tools/, core/tools | - | agreed; owner 2026-11-06: core/tools -> tools |
| `tools/codegen` | generators: `schemagen`, `gen_field_engines`, `render_field_tables`, the `hl7core-profile` compiler (YAML -> canonical JSON) | core/tools/schemagen, core/tools/profile, tools/*.py | Owner first said profile/codegen; with profiles/ holding specifications only, generators stay in tools | owner 2026-11-06: yes, tools/codegen |
| `tools/pipeline` | the Python package `hl7core.pipeline`: HL7 file(s) -> Session -> sink; sinks for Parquet (pyarrow, from the zero-copy Arrow export), HDF5 (h5py) and a TSDB loader using the generated DDL; CLI `hl7core-pipeline`; `MappedFile`-style file access | testing/files.py, testing/parquet.py (test helpers) | R20: persistence lives here and in the consumer (rapids, C++), never in libhl7core; `testing/parquet.py` becomes a thin wrapper over it | agreed; owner 2026-11-07: R20 agreed |
| `tools/pipeline/ddl` | generated DDL for the records: `postgres.sql`, `cql.cql` (schemagen output, same source as `records.hpp`) | schema/generated/*.sql, *.cql | R20 | owner 2026-11-07 |
| `eval` | evaluation code | - | - | agreed |
| `eval/tests` | test-only code, oracles and fixtures | core/testing, testing/ (Python) | Test suites go to eval/tests/core, eval/tests/bindings/python and eval/tests/python (rows below) | agreed; owner 2026-11-06: core/testing -> eval/test; owner 2026-11-06: renamed from eval/test |
| `eval/tests/core` | the C++ and C test suites | core/tests | test-only support code (fixtures, oracles, canonical) stays in eval/tests and is linked by the suites | owner 2026-11-06: core/tests -> tests/core; owner 2026-11-06: renamed from tests/core |
| `eval/tests/bindings/python` | the Python binding test suites | bindings/python/tests | as above | owner 2026-11-06: bindings/python/tests -> tests/bindings/python; owner 2026-11-06: renamed from tests/bindings/python |
| `eval/tests/python` | the existing top-level Python test suites; `testing/compat.py` (hl7lite-shaped readers for parity, R19) | tests/, testing/compat.py | as above | owner 2026-11-06: renamed from tests |
| `eval/perf` | profiling and diagnostic tools (kernel counters, per-stage timing) | - | Micro-benchmarks now go to eval/benches (owner 2026-11-06) | agreed |
| `eval/benches` | benchmarks: the cross-library benchmark (runners, glue, harness, equal-work rules) and the micro-benchmarks | eval/benches/, core/bench | Runners, glue and harness from eval/benches/; micro-benchmarks in eval/benches/micro (row below) | owner 2026-11-06: eval/benchmark renamed eval/bench; eval/benches/ and core/bench -> eval/bench; owner 2026-11-06: renamed from eval/bench |
| `eval/benches/micro` | the micro-benchmarks (`*_bench.cpp`) | core/bench | - | owner 2026-11-06: agreed; owner 2026-11-06: renamed from eval/bench/micro |
| `eval/benches/c` | the C tokenize scan used by the benchmark | core/bench_c | - | owner 2026-11-06; owner 2026-11-06: renamed from eval/bench/c |
| `eval/stats` | data surveys (digit statistics, separator counts) | - | - | agreed |
| `docs` | documentation | docs/ | - | owner 2026-11-06: stays |
| Layering (dependency direction) | today `PlanExtractor` and bed_rows call site's `Resolver` | - | Rec. 2, revised 2026-11-06: bottom to top: core/generated (hl7, records) + core/parse/records, core/parse/parsers + core/parse/framing, core/parse/dispatch (router, slicer, engines), core/parse/sites, core/parse (Session, `PlanExtractor`); then cabi (on core), bindings and tools/pipeline (on cabi). Moving `PlanExtractor` up to core/parse removes today's cycle: `Resolver` and profile.cpp include router.hpp and engine.hpp, while extract and bed_rows call `Resolver`; with the entry points above site, every edge points down. | agreed (Rec. 2); owner 2026-11-06: revised order confirmed |
| Build targets | - | - | R21 (replaces Rec. 6): five targets: `libhl7core` = core; `libhl7core-c` = cabi; the Python package (`_core` glue per R23, `hl7core.pipeline`); `hl7core_testing` = eval/tests support (canonical, oracles, fixtures); executables from eval/benches (micro, c, runner). `_bench` gated by `HL7CORE_BUILD_BENCH`; the wheel ships neither `hl7core/bench` nor `hl7core/testing`; test-only code cannot reach a product library. R14: baseline `-march=x86-64-v3` (AVX2 is the production tier everywhere); scalar and SSE2 tiers stay compiled and test-forced via `Scan`; function multi-versioning (`target_clones`, ifunc, resolved once at load) is the mechanism for the future `avx512` clone; `HL7CORE_MARCH=native` kept for host-only benchmarks; Debug builds use the same flags as Release | owner 2026-11-07: R21 agreed; R14: v3 baseline (not v2 + AVX2 clone), function multi-versioning for AVX-512 later |

The "Now" column of 1.2, 1.4 and 1.5 keeps the location before the 2026-11-02 layout (old class names core, binding, compat, test, perf, bench).
Open placements are in the Proposed cells. "Profile" below means the site Profile (YAML/JSON) unless written "profiling".

Evidence method: `frugal outline/refs`, ranged reads, `grep` for users. "Users" lists production (P), binding (B), tests (T),
benchmark (Bn), micro-benchmarks (MB). "not verified" marks a claim not checked against callers.

Line numbers are those of the working tree on 2026-10-31.

### Component and call graph (current code)

Built 2026-11-04 from the `#include` graph of `core/src`, `core/include/hl7core` and `bindings/python/src`, and from the handle
structs in `c_api.cpp`. Boxes are grouped by the directory each component goes to (Directory layout table); the file
names are where it is today. Arrows mean "calls or includes". Dashed arrows: site code calling dispatch (router, engines); with
`PlanExtractor` moved up to core/parse this is no longer a cycle (Layering row).

```mermaid
flowchart TD
  subgraph PY["bindings/python"]
    pyapi["hl7core package<br/>Session, KindBatch, Extractor, Profile<br/>__init__.py, session.py"]
    core_ext["_core extension<br/>bindings.cpp"]
    bench_ext["_bench extension<br/>bench.cpp"]
    test_ext["_testing extension<br/>testing.cpp"]
  end
  subgraph CAPI["cabi (libhl7core-c)"]
    capi["c_api.cpp, hl7core_c.h (ABI 5)<br/>5 opaque handles"]
  end
  subgraph COMPAT["legacy (removed at ABI 6, R3/R19)"]
    legacy["LegacyRowBuilder<br/>legacy_rows.cpp"]
  end
  subgraph INGEST["core/parse"]
    session["BedRowBuilder (Session)<br/>bed_rows.cpp"]
    extractor["PlanExtractor, TextDictionary<br/>extract.cpp"]
  end
  subgraph DISPATCH["core/parse/dispatch"]
    router["RoutingTable, slicer<br/>router.cpp, slicer.hpp"]
    engines["engines<br/>engine.hpp, code/cmp/dec.hpp"]
  end
  subgraph SITE["core/parse/sites"]
    resolver["Resolver<br/>recipe.cpp"]
    profile["Profile, load_profile<br/>profile.cpp, json.cpp"]
    coding["coding tables<br/>coding.cpp"]
  end
  subgraph PARSERS["core/parse/parsers"]
    message["Message, parse, parse_batch<br/>message.cpp"]
    text["value parsers, splitters<br/>text.hpp"]
    time["TimeParser, TimeResolver<br/>time.cpp"]
  end
  subgraph IO["core/parse/framing (R17)"]
    splitter["RecordSplitter, MappedFile<br/>corpus.cpp"]
  end
  subgraph SCHEMA["core/parse/records"]
    batch["RecordBatch, Column<br/>batch.cpp"]
  end
  subgraph SPEC["core/generated/hl7"]
    gen["generated tables<br/>routing, code, engine ids"]
  end
  subgraph EVAL["eval"]
    fixtures["fixtures<br/>eval/tests (today core/testing)"]
    scan["tokenize scan<br/>eval/benches/c (today core/bench_c)"]
  end

  pyapi --> core_ext --> capi
  capi -->|hl7c_session| session
  capi -->|hl7c_extractor| extractor
  capi -->|hl7c_profile| profile
  capi -->|hl7c_batch| batch
  capi -->|hl7c_rows| legacy
  capi -->|split_spans| splitter

  session --> message
  session --> resolver
  session --> time
  session -->|hand token loops| text
  session --> batch

  extractor --> message
  extractor --> router
  extractor --> engines
  extractor -->|value_rules| resolver
  extractor --> time
  extractor --> batch

  resolver --> profile
  resolver -.-> router
  resolver -.-> engines
  router --> engines
  router --> gen
  engines --> text
  engines --> time
  engines --> gen
  profile -.-> router
  time --> profile
  coding --> splitter
  coding --> profile
  splitter --> message
  legacy --> message
  legacy --> time
  legacy --> batch

  bench_ext -->|C++ direct, not the C ABI| extractor
  bench_ext --> scan
  test_ext --> fixtures
```

Main call paths:

1. **Session (production ingest).** `hl7core.Session.add` -> `_core` -> `hl7c_session_add` / `hl7c_session_add_buffer` (buffer
   split by `split_spans` / `RecordSplitter`) -> `BedRowBuilder::add` -> `parse` -> `Message` -> `Resolver` applies the Profile
   (kind, bed, recipes) -> `TimeResolver` for times, hand token loops in bed_rows for OBX-5 numbers (not the engines or
   `RoutingTable` until ISS-202) -> one `RecordBatch` per kind. `take()` -> `BedOutputs` -> `hl7c_batch*` -> numpy views
   (`Batch`, `KindBatch`).
2. **Extractor (generic columns).** `hl7core.Extractor` -> `hl7c_extractor_create` (columns, value_rules) -> `PlanExtractor`;
   each message: `parse` -> `RoutingTable` picks the parse_plan per field -> slicer cuts the component -> engine `decode()` ->
   `Resolver` for value_rules -> `RecordBatch` -> `hl7c_batch`.
3. **Benchmark.** `hl7core.bench` -> `_bench` calls `PlanExtractor`, `Message`, `text.hpp` and `time.hpp` directly in C++
   (bypassing the C ABI) and the eval/benches/c scan (today `bench_c`).

What the graph shows for the review: site (core/parse/sites) depends on dispatch's router and engines (the dashed edges), and the
entry points in core/parse (Session, `PlanExtractor`) sit above site and call `Resolver`, so every other edge points down;
Session and Extractor reach the parsers by two routes (ISS-202, token splitter consolidation); `_bench` is the only binding
that skips the C ABI.

---

## 0. Concepts across the layers

One row per concept. The same concept often has a different name in each layer. "C++ kind" shows what the core type really is:
**class** (state and behaviour), **struct** (plain data), **fn** (free functions only), **concept** (a compile-time interface).

| Concept | What it is | C++ (core) | C++ kind | C ABI | Python | Directory | Proposed | Review |
|---|---|---|---|---|---|---|---|---|
| Message | one parsed HL7 message: segment and field offsets into the caller's text, zero copy, reused across parses | `Message`, `parse`, `Separators`, `Status`, `ParseOptions` | class | none (calls take message text) | none | core/parse/parsers | - | |
| Quarantine | records that failed `parse_batch`, with a `BatchReport` | `Quarantine`, `BatchReport`, `parse_batch` | struct + fn | none | none | core/parse/parsers | - | |
| Value parser | one token or one field to typed values | `decode_floats`, `decode_numbers_f64`, `decode_ints`, `parse_double`, `float_token`, `dec_parse`, `decode_tods` | fn | none | none | core/parse/parsers | rename family per section 3 (D5) | |
| Time parser | DTM text to UTC ns with the site zone and DST fold/gap rules | `TimeParser`, `TimeResolver`, `TimeValue` | class | none | `format_time` formats only | core/parse/parsers | - | |
| Engine | the decoder for one value kind, as `decode()` plus `reference()` | `Engine` concept; `IntEngine`, `F32`, `F64`, `I64`, `Dec`, `DtEngine`, `Tod`, `CodeEngine`, `Cmp`; `EngineOps` table | concept + classes | none | none | core/parse/dispatch/engines | - | Rec. 5 (agent, 2026-11-04): core/dispatch/engines, one header per engine |
| Parse plan | for each (version, segment, field) or OBX-2 type: the list of (component, engine, target) | `PlanEntry`, `PlanRef`, `RoutingTable`, `engine_plan`, `obx5_plan` | struct + class | none | none | core/parse/dispatch (data in core/generated/hl7) | - | |
| Extractor | generic message-to-columns extraction with caller-defined columns, extras and dictionaries | `PlanExtractor`, `TextDictionary` | class | `hl7c_extractor` (opaque) | `Extractor` | core/parse | py `Extractor` -> `PlanExtractor` (D5, glossary parse_plan) | |
| Session | streaming ingest driven by the site Profile into fixed bed-centric tables; add, then take | `BedRowBuilder`, `BedOptions` | class | `hl7c_session` (opaque) | `_core.Session`, `Session` | core/parse | - | Rec. 1 (agent, 2026-11-04): core/ingest; rename `BedRowBuilder` -> `Session` (C++) |
| Outcome | the per-message result of a Session add | inside `BedRowBuilder::add` | - | `hl7c_outcome` | `Outcome`, `Outcomes` | core/parse (with Session) | - | Rec. 1 (agent, 2026-11-04): core/ingest with Session |
| Outputs | all batches of one take, by kind | `BedOutputs` | struct | array of `hl7c_batch*` | `Outputs` | core/parse (with Session) | - | Rec. 1 (agent, 2026-11-04): core/ingest with Session |
| Batch | a columnar output table (struct of arrays, Arrow-like) | `RecordBatch` | class | `hl7c_batch` (opaque), `hl7c_batch_*` | `_core.Batch` (numpy views); `KindBatch` (adds kind column names and conversions) | core/parse/records | one name per layer is fine, but document that `RecordBatch`, `hl7c_batch`, `Batch`, `KindBatch` are the same table | |
| Column | one column of a batch: type, null bitmap, values, offsets | `Column`, `RunCol`, `TargetColumns` | struct | `hl7c_column_desc` (read), `hl7c_column_spec` (define), `hl7c_column_*` | no object: `Batch.column_info`, `data`, `validity`, `offsets`; `KindBatch.column` | core/parse/records | - | |
| Value type | the element type of a column | `hl7c_type` (generated); `ValueKind` on the engine side | enum | `hl7c_type` | numpy dtype | core/generated/records (`hl7c_type`, generated); core/parse/dispatch/engines (`ValueKind`) | - | |
| Kind | two meanings. Record kind: a named output table layout, the 12 built-in kinds from profiles/records (`adt_event`, `numeric_sample`, `alarm`, `waveform_segment`, `lab_result`, ...); a Profile cannot add layouts. Dispatch kind: a Profile's `kinds:` entry (e.g. `adt`, `vitals`, `alarm`, `waveform` in vendors/ihe_pcd.yaml) that a dispatch rule assigns to a message and that names which record kind it fills and how: `output`, row grain (`rows`: per OBX, per sample OBX, per message), family (bed/adt/patient), patient-to-bed mapping (`map`), channel-type table, waveform sample selection | `hl7c_kind` (generated), `KindSpec` (Profile dispatch kind, profile.hpp:207) | enum + struct | `hl7c_kind`, `hl7c_kind_info`, `hl7c_kind_*` | `KindInfo`, `kind_names` | core/generated/records/kind (record kinds), core/parse/sites (`KindSpec`) | NAME: one word for two things; rename the Profile side, e.g. `kinds:` -> `routes:` (or `outputs:`), `KindSpec` -> `RouteSpec`; YAML key change touches profiles/, docs/PROFILES.md, the loader and its tests (glossary, ISS-191) | Rec. 8 (agent, 2026-11-04): core/schema/kind (optional) for built-in kinds |
| Profile | the site configuration: kinds, dispatch, recipes, value_rules, zone, coding | `Profile` plus about 25 sub-structs, `load_profile` | struct + fn | `hl7c_profile` (opaque) | `_core.Profile`, `Profile` | core/parse/sites | - | |
| Resolver | evaluates the Profile's rules on a message | `Resolver` | class | none | none | core/parse/sites | - | Rec. 2 (agent, 2026-11-04): site; see Layering row |
| Coding table | a site code mapping (CSV compiled to a table) | `LoadedCoding`, `compile_coding_csv` | struct + fn | none | none | core/parse/sites | - | |
| Report | counters of a run | `BatchReport` (extractor), `BedReport` (session); per field: `NumberCount`, `TimeCount` | struct | `hl7c_report`, `hl7c_session_report`, counter groups | `Report` (dict) | with the owner of each report | name each by owner: `ExtractorReport`/`SessionReport` (C++), keep ABI names until ABI 6 | |
| Rows (legacy) | hl7lite-parity rows | `LegacyRowBuilder` | class | `hl7c_rows` (opaque) | `Rows` (deprecated) | none: removed at ABI 6 (R3, R19) | remove at ABI 6 (4.1) | Rec. 7 (agent, 2026-11-04): remove at ABI 6, do not move |

How much is a real C++ class: Message, RecordBatch, PlanExtractor, TextDictionary, BedRowBuilder, Resolver,
RoutingTable, TimeParser, TimeResolver and the engines. Profile, Column, PlanEntry and the reports are plain data. Every value
parser is a free function. The C ABI wraps the classes in five opaque handles: batch, extractor, session, profile and rows.

---

## 1. Inventory (ISS-190)

Flags: **DUP** duplicate of another parser or routine; **BENCH-IN-PRODUCT** benchmark logic in product code; **NAME** name does not
match purpose (see section 3); **TEST-IN-PRODUCT** test/oracle code in a product header; **DETAIL-LEAK** a `detail::` symbol used
from another module.

### 1.1 Plain-C ABI: core/include/hl7core/hl7core_c.h (ABI 5) and schema/generated/hl7core_schema.h

All rows are ABI-visible (yes). Current location: core.

| Name | file:line | Purpose (plain words) | Users | Flags | Proposed | Review |
|---|---|---|---|---|---|---|
| `HL7C_API`, `HL7C_ABI_VERSION` (5) | hl7core_c.h:28-37 | export macro; the version number a client compares against | B (`_check_abi`), T, compat tests | - | cabi | |
| `hl7c_code` enum (`HL7C_OK`..`HL7C_E_BINDING`) | :39-48 | error codes of every call | B, T | - | cabi; rename -> `hl7c_err_code` (owner) or `hl7c_result`, since it includes `HL7C_OK`; ABI rename: bundle with ABI 6 | rename to hl7c_err_code |
| `hl7c_status`, `hl7c_span`, `hl7c_column_desc` | :50-71 | result code + position; pointer/length of one column buffer; column description | B, T | - | cabi | |
| `hl7c_abi_version`, `hl7c_schema_json`, `hl7c_kind_count`, `hl7c_kind_name` | :74-78 | version; the built-in schema as JSON text; list of built-in batch kinds | B (`abi_version`, `schema_json`, `kind_names`), T | - | cabi; `hl7c_schema_json` stays in cabi (ABI call) serving core/generated/records data | consider having separate "kind" sub directory; Rec. 8 (agent, 2026-11-04): built-in kinds data in core/schema/kind (optional) |
| `hl7c_batch_create`, `hl7c_batch_create_columns`, `hl7c_batch_free` | :80, :81, :116 | empty batch in the layout of a built-in kind; empty batch with a caller-defined column table; free a batch | `hl7c_batch_create`: T only (capi_test, compat_client), not used by B; `hl7c_batch_create_columns`: B (`new_batch`), T, Bn; `hl7c_batch_free`: B (`Batch`), T | - | cabi | move to row with hl7c_batch_create (regrouped) |
| `hl7c_batch_rows`, `hl7c_batch_column_count` | :82-84 | row and column counts | B (`Batch`), T | - | cabi; rename `hl7c_batch_rows` -> `hl7c_batch_row_count` (ABI 6) | rename to hl7c_batch_row_count. move hl7c_batch_free to previous row (regrouped) |
| `hl7c_column_info/validity/data/offsets` | :85-88 | read-only access to a column's null bitmap, values and offsets (zero copy) | B (`Batch.*`, numpy views), T | - | cabi | |
| `hl7c_extractor` (opaque), `hl7c_column_spec`, `hl7c_report` | :96-114 | generic plan extractor handle; caller-defined column; cumulative counters (rounded, too_wide, bad, first too_wide position) | B (`Extractor`), T, Bn (records/extract glue) | - | cabi | |
| `hl7c_extractor_create/free` | :119-120 | extractor with a profile: time zone, and the profile's `value_rules` (`set_value_rules`, c_api.cpp; behavior only, no ABI change) | B, T, Bn | - | cabi | |
| `hl7c_extractor_bind` | :122 | map (segment, field) to N consecutive columns; values decoded by that field's routing plan | B, T, Bn | - | cabi | |
| `HL7C_ITEM_*` defines (5), `hl7c_extractor_bind_kind` | :125-130 | bind special items: dictionary index of OBX-3/OBX-6/MSH-3/MSH-4, partition key | B, T | - | cabi | |
| `hl7c_extractor_set_dictionaries/clear_dictionaries/dictionary_text` | :132-135 | interning of repeated texts into uint16 indexes | B, T | - | cabi | |
| `hl7c_extractor_set_extras` | :136 | the column that receives every field not bound to a typed column ("extras": raw text with its position) | B, T, Bn | - | cabi | |
| `hl7c_extractor_store_message` | :138 | parse one message, append one row | B, T, Bn (records glue; extract/4 no longer uses it, see `EqExtract`) | NAME (minor) | cabi; keep (ABI cost); document | |
| `hl7c_extractor_store_rows` | :140 | parse one message, append one row per OBX (or other row segment) | B, T | NAME (minor) | cabi; keep (ABI cost); document | |
| `hl7c_extractor_report/reset_report` | :141-142 | read/zero counters | B, T | - | cabi | |
| `hl7c_rows` (opaque), `HL7C_ROWS_*` defines (9) | :149-158 | legacy hl7lite row builder (4 kinds + pat_infos) and its site options | T only (legacy_rows_test, compat_client); B `Rows` (deprecated, warns) | see 2(d) | remove at ABI 6 (R3, R9); deprecated until then (Python already warns) | Rec. 7 (agent, 2026-11-04): remove at ABI 6 rather than move (a move needs a separate compat C library) |
| `hl7c_rows_create/free/option/kind_name/error_name/batch_create` | :159-165 | legacy rows lifecycle and options | same as above | - | remove at ABI 6 (R3, R9); deprecated until then | Rec. 7 (agent, 2026-11-04): remove at ABI 6 rather than move (a move needs a separate compat C library) |
| `hl7c_extract_message` | :169 | legacy rows: append one message's legacy rows | same | NAME (generic name for a legacy-only call) | remove at ABI 6 (R3, R9); deprecated until then; no rename | Rec. 7 (agent, 2026-11-04): remove at ABI 6 rather than move (a move needs a separate compat C library) |
| `hl7c_profile`, `hl7c_profile_error`, `HL7C_FAMILY_*` (3), `hl7c_kind_info` | :180-199 | immutable site Profile handle; load error with JSON pointer; kind families | B (`Profile`, `load_profile`), T | - | cabi; glossary rename (D5), not decided: site-sense profile -> site (`hl7c_profile_*`) | |
| `hl7c_profile_load/free/name/zone/kind_count/kind` | :203-208 | load/validate site Profile; read its kinds | B, T | - | cabi; glossary rename (D5), not decided: profile -> site | |
| `hl7c_session`, `HL7C_SESSION_NO_PATIENT_TO_BED/NO_ADT` | :181, :210-211 | streaming bed-centric ingest handle; output switches | B (`Session`), T, Bn (full, full-take) | - | cabi | |
| `hl7c_session_create/free/bed_count/bed_kind` | :214-218 | create a session for some or all bed kinds | B, T, Bn | - | cabi | |
| `HL7C_BED_*` codes (6), `hl7c_bed_error_count/name` | :221-227, :258 | reject/count reasons per message | B, T | - | cabi | |
| `hl7c_outcome` | :229-236 | per-message result (kind, MSH-10, error, rows) | B | - | cabi | |
| `hl7c_session_add` | :239 | parse one message and append its rows to the session's pending batches | B, T, Bn | - | cabi | |
| `HL7C_SPLIT_*` (4), `hl7c_split_buffer` | :241-248 | find message boundaries in a whole-file buffer (MLLP, blank lines, MSH) | B (`split_buffer` -> testing.files), bench_c scan, T | - | keep as a pure forwarder to core/parse/framing (R17); `HL7C_SPLIT_*` modes stay | owner 2026-11-06: libhl7core-c does not expose buffer splitting |
| `hl7c_session_add_buffer` | :250 | split a buffer and add every message | B, T | - | remove from the C ABI (ABI 6 batch, ISS-208, R9/R17); callers call `hl7c_split_buffer`, then `hl7c_session_add` | owner 2026-11-06: libhl7core-c does not expose buffer splitting |
| `hl7c_session_reset_stream` | :252 | start a new file for DST fold resolution | B, T | - | cabi | |
| `hl7c_session_take`, `HL7C_SESSION_TAKE_MESSAGES` | :257-259 | hand the pending batches to the caller; the session starts new empty ones | B, T, Bn | - | cabi | |
| `hl7c_session_report`, `HL7C_COUNTERS_*` (4), `hl7c_session_get_report/counter_count/counter/reset_report` | :262-277 | cumulative counters and named counter groups | B, T | - | cabi | |
| `hl7c_type` enum (14) | hl7core_schema.h:8-23 | column value types | B, T | - | core/generated/records (generated from profiles/records) | |
| `hl7c_kind` enum (12 + COUNT), `HL7C_SCHEMA_VERSION` | hl7core_schema.h:5, :25-39 | built-in batch kinds (generic kinds 0-4, bed kinds 5-7, patient/message kinds 8-11) | P (profile outputs, bed_rows), B, T | - | core/generated/records/kind | Rec. 8 (agent, 2026-11-04): built-in kinds data in core/schema/kind (optional) |

### 1.1a C ABI layer placement (ISS-207)

Owner, 2026-10-31: the C ABI exists for language bindings and gets its own top-level directory, `cabi/` (libhl7core-c), in the reorganization; binding-specific code
belongs with the bindings or in a thin C layer. A read-only audit of core/src/c_api.cpp runs before relocation. Suspects:

- `check_bindings` / `store` (extractor bind validation and message-to-column store, c_api.cpp ~L125-169).
- `split_spans` (~L173-218): core takes messages one by one or as a vector, so text-block splitting is a binding concern; affects
  `hl7c_split_buffer` and `hl7c_session_add_buffer` (rows above, noted "ISS-207 audit" in the Proposed column; see the Proposed column).

Role of the C ABI (added 2026-11-06). Design: DES-008 (CAP-004, REQ-027): "schema files plus a plain C ABI plus a conformance
suite"; REQ-067 (extractor in the C ABI and Python), REQ-069 (versioned stable C ABI, ABI check at import).

| Item | Now | Proposed | Review |
|---|---|---|---|
| What the C ABI is for | the one interface every language can load at run time with no compiled glue: ctypes/cffi, Julia `ccall`, Go cgo, Rust FFI, Java Panama/JNA, C# P/Invoke, R `.Call`, MATLAB `loadlibrary`; zero-copy buffers (REQ-027), `hl7c_status {code, position}` errors with no input text, `HL7C_ABI_VERSION` check (REQ-069) | - | |
| Languages that can use the C++ API directly | only through a C++ glue module compiled with the same compiler and standard library as the core: C++ itself, Python (pybind11/nanobind), R (Rcpp), Julia (CxxWrap), Rust (cxx, which generates a C bridge), Java (JavaCPP/SWIG), Node (N-API addon), Swift (C++ interop, partial); C# only via C++/CLI (Windows) or SWIG; Go, MATLAB, LuaJIT: no | - | |
| Python route | `bindings.cpp` (`_core`) calls only `hl7core_c.h`; `_bench` calls C++ directly; Python is the only real user of the C ABI; ABI 5 not declared stable | Owner decides: (A) keep Python on the C ABI if non-Python users are a goal (keeps the C ABI used and tested; declare stable after the ABI 6 batch); (B) Python binds C++ directly with the core linked statically into the wheel, C ABI kept thin and tested only by the C tests (eval/tests/core, today core/tests/c) (or deferred); B means revising DES-008, REQ-067, REQ-069 and enforcing the no-input-text error rule in pybind11 too | Owner, 2026-11-06 (in session): keep the C ABI (A). |
| Order | - | The ISS-207 audit comes first either way: `check_bindings`, `store`, `split_spans` are core logic in c_api.cpp and move into C++ classes under A or B | |

### 1.2 C components outside the ABI

| Name | file:line | Purpose | Now | Users | ABI | Flags | Proposed | Review |
|---|---|---|---|---|---|---|---|---|
| `hl7c_scan_counts`, `HL7C_SCAN_TOKENIZE/EXTRACT/TOKENIZE_PURE` | core/bench_c/include/hl7core/bench/scan_c.h:17-27 | counts from a parse-only (or parse + walk) pass | bench (ISS-184) | B `_bench`, Bn | no (own lib) | NAME (`tokenize` = parse + count values; `tokenize-pure` = parse only) | eval/benches/c; keep in bench (done, ISS-184); rename -> prefix `hl7cb_` (bench lib); modes `COUNT_VALUES`, `PARSE_ONLY`, `SUM_NUMBERS` (keep old strings as aliases for the bench fallbacks); optional prefix rename | |
| `hl7c_scan_messages`, `hl7c_scan_buffer` | scan_c.h:30-32, src/scan.cpp | parse each message into a reused Message, optionally decode NM/NA OBX-5 as float32 and sum | bench | B `_bench`, Bn, T (scan_test) | no | DUP of runner `process()` (scan.cpp:60-95 vs hl7core_runner.cpp:306-363); `hl7c_` prefix suggests core ABI | eval/benches/c; share one bench header, or the runner calls `hl7c_scan_*` (2(e) #4); rename -> prefix `hl7cb_` (bench lib); low priority | |
| `hl7c_fixture_batch` | core/testing/include/hl7core/testing/fixtures_c.h:13 | seeded synthetic batch of a kind | test (ISS-182) | B `_testing`, T | no | `HL7C_API`-exported but not installed: fine | eval/tests | |
| `fixture_batch` (2 overloads) | core/testing/include/hl7core/testing/fixtures.hpp:20-21 | seeded synthetic RecordBatch | test | T | no | - | eval/tests | |

### 1.3 C++ public headers: core/include/hl7core/*.hpp

ABI-visible: no for all (header-only or C++ API). Current location: core (product headers).

| Name | file:line | Purpose | Users | Flags | Proposed | Review |
|---|---|---|---|---|---|---|
| `Status`, `status_name`, `ParseOptions` | message.hpp:36-53 | parse result; option to skip the escape scan | P, Bn, T | - | core/parse/parsers | |
| `detail::Scan`, `parse_as`, `scan_available` | message.hpp:109-124 | force the scalar/SSE2/AVX2 tokenizer path | T, MB | DUP enum of `SimdTier` (engine.hpp:47); NAME (`Scan` collides with `hl7c_scan_*`) | core/parse/parsers (keep as test hook); rename -> `SimdTier` (one enum); alias to `SimdTier` (one enum; 2(e) #7) | |
| `Message` | message.hpp:129-275 | one parsed message: segment/field offsets into the original text, zero copy | P, B (indirect), Bn, T | - | core/parse/parsers | |
| `Message::generation()` (new, 5190b3c) | message.hpp:225-227 | counter incremented by every parse and `clear()`; lets a cache detect a re-parse at the same address | P (`Resolver::begin_message`), T (router_test) | - | core/parse/parsers | |
| `parse(buf, Message&[, opts])` | message.hpp:302-303 | tokenize one message into a reused Message | P, Bn, bench_c, T | - | core/parse/parsers | |
| `segment_tag` | message.hpp:277-282 | 3-letter segment id as an integer for fast compare | P, Bn | - | core/parse/parsers | |
| `Quarantine`, `BatchReport`, `parse_batch` | message.hpp:307-369 | parse many records; collect failures | T only (e2e, engine, fuzz, message tests); `BatchReport` also used by PlanExtractor | documented public C++ API (docs/HL7CORE_PY.md 4b; contract comment at message.hpp:348-352); not in the ABI snapshot or compat tests; test-only callers | core/parse/parsers (public API: decided 2026-10-31, ISS-204, done); keep as public batch API | |
| `Separators` | separators.hpp:11-17 | field/component/repetition/escape/subcomponent characters | all | - | core/parse/parsers | |
| `for_each_split`, `for_each_repetition/component/subcomponent` | text.hpp:148-162 | call f for each piece between one separator | P, Bn, T | - | core/parse/parsers | Rec. 4 (agent, 2026-11-04): home of the consolidated token splitter (2(e) #6) |
| `unescape` | text.hpp:177-220 | decode HL7 escape sequences | P, T | - | core/parse/parsers | |
| `parse_double` | text.hpp:233-272 | one whole token -> double (exact; accepts exponent; rejects inf/nan/out of range) | P only inside `number_walk` slow path and `F64::reference` (oracle); T, docs | NAME | core/parse/parsers; rename -> `parse_f64_token`; keep (4.1) | |
| `NumberCount` | text.hpp:274-279 | per-field counters parsed/bad/too_wide/rounded | P, Bn, T | too_wide/rounded meaningful for f32 only | core/parse/parsers; keep; document per field | |
| `NumberStats`, `number_stats`, `number_stats_reset`, `HL7CORE_NSTAT` | text.hpp:287-345 | per-thread kernel-shape counters, compiled out unless `HL7CORE_NUMBER_STATS=1` | Bn (`--number-stats`), T, tools/e2e_report.py | profiling code in a product header (zero cost by default; keep) | eval/perf; keep (profiling, compiled out); `NumberStats` to an eval/perf hook header | |
| `detail::CallSink`, `detail::ArraySink` | text.hpp:406-417 | where decoded doubles go: a callback, or an array with a capacity | internal | NAME ("sink") | core/parse/parsers; rename -> `ValueCallback` / `ValueArray` | |
| `detail::number_walk`, `number_walk_as` | text.hpp:1313-1469 | the f64 field walker (SIMD windows, shape locks, scalar tail) | internal, MB (`number_walk_as`), T | - | core/parse/parsers | |
| `for_each_number_f64` | text.hpp:1479-1482 | walk a field, call f(double) per number token | Bn (runner `--f64`), MB, T. **No production caller** | NAME | core/parse/parsers; rename -> `for_each_f64`; keep (f64 engine, deprecation dropped a8b7962), renamed with aliases | |
| `decode_numbers_f64` | text.hpp:1491-1496 | walk a field, store doubles into an array | P via `F64` engine (engine.hpp:245) only; Bn (`--f64-bulk`), MB, T | NAME | core/parse/parsers; rename -> `decode_f64`; keep, renamed with aliases | |
| `decode_ints<I>` | text.hpp:1955-1962 | walk a field, store int16/uint16/int32/uint32 (out of range = bad) | P via `IntEngine`; MB, T | - | core/parse/parsers | |
| `detail::float_token`, `detail::fs_*` | text.hpp:1979, :2046-2081 | one token -> float with ok/rounded/too_wide/bad status | P: bed_rows.cpp:974, :1130, :1162; cmp.hpp:127; T | DETAIL-LEAK; NAME | core/parse/parsers (make public); rename -> `parse_f32_token` (public, + `F32Status`); promote to public | |
| `decode_floats` | text.hpp:2691-2707 | walk a field, store float32 (D2 rules) | P via `F32` engine and bed_rows.cpp:1145; bench_c scan; MB; T | NAME | core/parse/parsers; rename -> `decode_f32` | |
| `decode_numbers(float*)` | text.hpp:2715-2718 | alias of `decode_floats` | Bn runner, bench_c scan, MB, T | NAME (says "numbers", means float32) | core/parse/parsers (alias); remove after one release (alias `decode_f32`); deprecate alias, one release after `decode_f32` exists | |
| `decode_numbers(double*)` (no longer `[[deprecated]]`: done a8b7962, ISS-198/DES-034) | text.hpp:2720-2723 | forwarder to `decode_numbers_f64` | T (deprecated_api_test, no_double_number_api.cmake adjusted), runner legacy-lib build | - | forwarder (owner: keep or remove, section 3); remove, or keep as aliases (owner) | |
| `for_each_number` (no longer `[[deprecated]]`: done a8b7962) | text.hpp:2727-2729 | forwarder to `for_each_number_f64` | T, runner legacy-lib build | - | forwarder (as above); remove, or keep as aliases (owner) | |
| `TimeValue` (new field `gap_seconds`, a8b7962, ISS-199: C++ API only, layout change before `utc_ns`; not in the C ABI), `TimeParser`, `TimeResolver`, `TimeBrief`, `TimeCount`, `time_err_name` | time.hpp:56-168 | HL7 DTM text -> UTC ns with the profile zone, DST fold/gap rules | P (bed_rows, extract), B (indirect), T (time_test) | the one timestamp routine (copies: see 2(e)) | core/parse/parsers | |
| `decode_times`, `decode_times_brief` | time.hpp:222-229 | walk a field of timestamps into ns | P via `DtEngine`, MB, T | - | core/parse/parsers | |
| `TodValue`, `parse_tod`, `parse_tod_reference`, `TodCount`, `TodOut`, `decode_tods(_brief)` | time.hpp:240-416 | time-of-day (TM) tokens | P via `Tod` engine, MB, T | `*_reference` TEST-IN-PRODUCT | core/parse/parsers; `*_reference` oracles: keep (Engine contract), optional move to eval/tests later | |
| `I64Parse`, `i64_parse`, `i64_parse_reference`, `DecValue`, `DecParse`, `dec_parse`, `dec_parse_reference` | dec.hpp:33-194 | int64 and exact decimal (mantissa + scale) tokens | P via `I64`/`Dec` engines; T, MB | `*_reference` TEST-IN-PRODUCT | core/parse/parsers; `*_reference` oracles: keep (Engine contract), optional move to eval/tests later | |
| `cmp_op(_reference)` (`SnValue`, `sn_sep`, `SnCount`, `decode_sn` deleted in 5d, ISS-215) | cmp.hpp | structured numeric (`>`, `<=`, ranges) | P via `Cmp` engine; T, MB | `*_reference` TEST-IN-PRODUCT | core/parse/parsers; `*_reference` oracles: keep (Engine contract), optional move to eval/tests later | |
| `CodeTableView`, `code_width`, `code_index_reference`, `tri_of`, `code_table`, `code_table_for_field`, `code_version_index` | code.hpp:27-91 | closed HL7 table lookups (code -> small index) | P (extract), T | `*_reference` TEST-IN-PRODUCT | core/parse/parsers; `*_reference` oracles: keep (Engine contract), optional move to eval/tests later | |
| `ValueKind`, `SimdTier`, `ValueCount`, `Verdict`, `EngineResult`, `EngineCaps`, `EngineContext`, `Engine` concept | engine.hpp:46-103 | uniform "engine" interface over the primitive decoders | P (extract), T, MB | `SimdTier` DUP of `detail::Scan` | core/parse/dispatch/engines; keep `SimdTier`, alias `detail::Scan` to it | |
| `detail::ref_int`, `detail::ref_f32` | engine.hpp:117-190 | scalar oracles for the int and f32 engines | `reference()` of the engines -> parity tests | TEST-IN-PRODUCT | eval/tests; keep (Engine contract); optional move to eval/tests later | |
| `IntEngine` (I16/I32/U16/U32), `F32`, `F64`, `I64`, `Dec`, `DtEngine`, `Tod`, `CodeEngine`, `Cmp` | engine.hpp:198-588 | adapters: one engine per value kind, `decode()` + `reference()` | P (PlanExtractor), T, MB | - | core/parse/dispatch/engines | Rec. 5 (agent, 2026-11-04): core/dispatch/engines, one header per engine |
| `engine_name`, `engine_from_name`, `EngineOps`, `EngineList`, `engine_ops`, `engine_instantiated` | engine.hpp:592-691 | type-erased engine table indexed by `EngineId` | P (extract.cpp:202), T | - | core/parse/dispatch/engines | |
| `PlanEntry`, `plan_shape`, `plan_maxc`, `PlanRef`, `Routing*Spec`, `routing_key`, `RoutingTable`, `routing_version_index`, `engine_plan`, `obx5_plan`, `routing_err_name`, `build_routing` | router.hpp:26-207 | the schema-based parse plan: (version, segment, field) or OBX-2 type -> list of (component, engine, target) | P (extract, recipe value rules), Bn (`--router`), MB, T | - | core/parse/dispatch; glossary rename (D5), not decided: plan -> parse_plan (`PlanEntry`, `plan_shape`, `plan_maxc`, `PlanRef`, `engine_plan`, `obx5_plan`); plan routing -> parse_plan_routing (`Routing*Spec`, `RoutingTable`, `routing_key`, `build_routing`, `routing_err_name`, `routing_version_index`, router.hpp) | |
| `SliceRec`, `slice_field`, `slice_into` | slicer.hpp:34-292 | cut a field into the pieces a plan names | P (extract), Bn, MB, T (`slice_into` T only) | - | core/parse/dispatch | |
| `TextDictionary`, `PlanExtractor` | extract.hpp:51-295 | generic extractor: plan-dispatched typed columns + extras + dictionaries | P (C ABI extractor), Bn (`--router` uses `obx5()` lookup only; `process_eq` and `EqExtract` use `plan()`), T | - | core/parse; glossary rename (D5), not decided: plan -> parse_plan (`PlanExtractor`, `plan()`/`obx5()`) | |
| `PlanExtractor::set_value_rules(shared_ptr<const Profile>)`, `has_rules()` (new, 5190b3c) | extract.hpp:104-110 | opt-in per-thread rule router: builds a `Resolver` only if the profile has `value_rules`; `plan()` then answers from the rules (else unchanged, one branch); `obx5(ty)` never consults rules | P (`hl7c_extractor_create`, c_api.cpp), Bn (process_eq, EqExtract), T (router_test, extract_test) | not thread-safe: one extractor per thread; a loop using `obx5()` must test `has_rules()` | core/parse; glossary rename (D5), not decided: site-sense profile -> site (`set_value_rules(shared_ptr<const Profile>)`) | |
| `Profile` structs (`ProfileError`..`LoadResult`), `profile_err_name`, `load_profile`, `regex_in_subset` | profile.hpp:58-316 | site Profile model and loader | P, tools/profile, T | - | core/parse/sites; glossary rename (D5), not decided: site-sense profile -> site (`Profile`, `ProfileError`, `load_profile`, `profile_err_name`) | |
| `Result`, `Resolver` (+ `begin_message`, new 5190b3c: per-message cache of value_rule tests, keyed on message address and `Message::generation()`), `code_name` | recipe.hpp:42-195 | evaluates the Profile's recipes/dispatch rules on a message | P (bed_rows, legacy_rows, PlanExtractor), T | - | core/parse/sites | Rec. 2 (agent, 2026-11-04): core depends on site today (PlanExtractor, bed_rows): see Layering row |
| `ExampleFailure`, `check_examples` | core/tools/profile/profile_yaml.hpp (moved from recipe.hpp, step 6) | run a profile's examples (parsed by the tool, not the runtime loader) | tools/profile, T | - | tools/codegen | |
| `Sha256`, `sha256_hex`, `Coding*`, `CsvError`, `compile_coding_csv`, `LoadedCoding`, `load_coding` | coding.hpp:30-181 | site code-mapping tables (CSV -> compiled), integrity hash | P (profile load), tools/profile, T | - | core/parse/sites | |
| `fixed_width`, `is_varlen`, `TargetColumns`, `target_columns`, `Column`, `RunCol`, `ReserveHint`, `utf8_decode`, `valid_utf8`, `RecordBatch` | batch.hpp:29-264 | columnar record batch (struct of arrays) and append helpers | P, B (via C ABI), T | - | core/parse/records | |
| `BedOptions`, `BedReport`, `BedOutputs`, `BedRowBuilder`, `bed_err_name`, `bed_schema_kind` | bed_rows.hpp:77-281 | the streaming bed-centric builder behind `hl7c_session_*` | P (C ABI session), Bn (runner `full`), T | numbers bypass the parse_plan; Session goes through parse_plan_routing (decided 2026-10-31, ISS-202, phase D). `too_wide` is a count only (`rep_.numbers.too_wide`, bed_rows.cpp ~L959/1115/1128/1147; `too_wide` in `hl7c_session_report`): nearest float kept plus OBX-5 text in samples_text, no error flag or position (REQ-053's index+offset holds only for PlanExtractor); fix plan in .frugal/plans/roadmap-2026-10-31.md, not registered. Timestamps parsed twice: done a8b7962 (ISS-199, `TimeValue::gap_seconds`) | core/parse (rename `BedRowBuilder` -> `Session`, Rec. 1); after ISS-202 through parse_plan_routing; too_wide error flag + position (roadmap fix plan, ABI addition with ISS-208); bed_rows double timestamp parse: done a8b7962 | Rec. 1 (agent, 2026-11-04): core/ingest (new); optionally rename `BedRowBuilder` -> `Session` |
| `LegacyOptions`, `LegacyRowBuilder`, `legacy_kind_name`, `legacy_columns`, `legacy_err_name` | legacy_rows.hpp:30-125 | hl7lite-parity row builder (adt/vitals/alarm/waveform + pat_infos) | C ABI `hl7c_rows_*`; T (legacy_rows_test; bed_rows_test differential oracle :979) | see 2(d) | remove at ABI 6 (R3, R18, R19); deprecated until then; differential becomes golden files (ISS-203, D2) | Rec. 7 (agent, 2026-11-04): remove at ABI 6 rather than move (a move needs a separate compat C library) |
| `json::Error`, `json::Value`, `json::Document`, `json::equal`, `json::error_name` | json.hpp:38-114 | small JSON reader for the Profile | P | only user is the Profile loader; moves with it unless another module needs JSON | core/parse/sites | |
| `write_canonical`, `fnv1a64`, `digest_hex` | canonical.hpp:21-23 | deterministic text dump of a batch and its hash (golden tests) | T (batch, canonical, capi, e2e tests; canon_dump) | TEST-IN-PRODUCT (built into the product library) | eval/tests; move to the eval/tests library with the fixtures move pattern (ISS-182); not ABI | |
| `SeparatorCounts` | corpus.hpp:11-15 | separator statistics of a buffer | T only (corpus_test) | no product user | eval/stats or eval/tests, or delete; move to eval/tests/core (or delete) | |
| `RecordSplitter` | corpus.hpp:21-31 | split a buffer into records (blank lines) | P (`hl7c_split_buffer` BLANK), Bn, MB, T | - | core/parse/framing (R17) | Rec. 3 (agent, 2026-11-04): core/io (new) |
| `MappedFile` | corpus.hpp:35-52 | read-only memory-mapped file | P (coding.cpp), Bn, MB, T | - | tools/pipeline (R17: Python mmaps files itself); coding.cpp takes a byte span | Rec. 3 (agent, 2026-11-04): core/io (new) |
| generated tables (`code_tables`, `engine_ids`, `field_engines`, `field_types`, `routing_tables`) | core/include/hl7core/generated/*.hpp | compiled HL7 spec data | P | `field_types.hpp` used by runner `--digit-stats` (perf) | core/generated/hl7 | |

### 1.4 Python binding: bindings/python

ABI-visible: no (Python API; they call the C ABI). "py API" marks public Python names.

| Name | file:line | Purpose | Now | Users | Flags | Proposed | Review |
|---|---|---|---|---|---|---|---|
| `_core.ABI_VERSION`, `abi_version`, `schema_json`, `kind_names` | src/bindings.cpp:472-480 | C ABI version check, schema text, kind list | binding | `__init__._check_abi`, T | - | bindings/python | |
| `Batch` (`rows`, `column_count`, `column_info(s)`, `strings`, `validity`, `data`, `offsets`) | src/bindings.cpp:486-529 | numpy views onto a C batch's buffers (zero copy) | binding | session.KindBatch, Bn, T | - | bindings/python | |
| `Batch.extras_table` (done ISS-241: `hl7core.bench.segment_field_table`, src/bench.cpp) | src/bench.cpp (`ExtrasView` in src/extras_view.hpp; `_core` has none) | pivot the extras entries of one segment into a set_id x field table of raw texts | bench | Bn (records glue), T (test_bench_segment_field_table) | NAME (resolved by the rename) | bindings/python; D3 (2026-10-31: keep in binding, rename to `segment_field_table`) superseded by R11: moved to the bench as `segment_field_table` (ISS-241) | |
| `Batch.extras_numbers` + `decimal_token` (done a8b7962, ISS-193: removed from bindings.cpp; now `hl7core.bench.extras_numbers`, src/bench.cpp:71-100, over `decode_numbers_f64`) | src/bench.cpp:71-100 | split extras entries into tokens and convert each | bench | Bn (run_bench.py), T (test_bench_extras) | no longer in product bindings | eval/benches (done); `decimal_token` deleted; rename to `extras_decimal_tokens` optional | |
| `Batch.extras_epoch_ns` + `epoch_token` (done a8b7962, ISS-193/194: `hl7core.bench.extras_epoch_ns` over `TimeParser`, src/bench.cpp:101-128; `epoch_token` deleted) | src/bench.cpp:101-128 | convert extras timestamps (no zone) | bench | Bn (records glue), T (test_bench_extras) | no longer in product bindings | eval/benches (done); `HAS_EXTRAS_EPOCH` done a8b7962 (ISS-193/194) | |
| `hl7core.bench.EqExtract(profile_json).run(msg)` (new, 5190b3c, ISS-206) | src/bench.cpp:129-200, :237; hl7core/bench/__init__.py:20-24 | extract/4 for hl7core-py: same route as the C++ `process_eq` (PlanExtractor `plan()` with `eval/benches/profiles/extract4.profile.json`); returns (touched, tokens, one ndarray per decoded OBX-5); glue only sums | bench | Bn (run_bench.py), T (test_bench_eq_extract) | - | eval/benches; `EqExtract` name fine | |
| `new_batch` | src/bindings.cpp:531 | batch with a caller-defined column table | binding | Bn, T | - | bindings/python | |
| `Extractor` (`bind`, `bind_kind`, `set_dictionaries`, `clear_dictionaries`, `dictionary_text`, `set_extras`, `store_message`, `store_rows`, `report`, `reset_report`) | src/bindings.cpp:549-610 | generic plan extractor (C ABI `hl7c_extractor_*`) | binding | Bn (records glue; extract/3 glue removed, a8b7962/5190b3c), T | NAME (minor) | bindings/python; rename -> `PlanExtractor` (py name only; keep C `hl7c_extractor_*`; D5, glossary: parse_plan); py alias `PlanExtractor` in the Python surface stage | |
| `_core.Rows` (`option`, `kind_names`, `error_name`, `new_batches`, `extract`) | src/bindings.cpp:615-660 | legacy rows (C ABI `hl7c_rows_*`) | binding | `hl7core.Rows` subclass only | - | remove at ABI 6 (R3, R19); deprecated until then; no rename | |
| `hl7core.Rows` | hl7core/__init__.py:16-22 | same, warns DeprecationWarning (ISS-135) | binding | T (test_session.py:17-25 smoke) | - | remove at ABI 6 (R3, R19); no rename | |
| `_core.Profile`, `profile_load`, `bed_error_names` | src/bindings.cpp:667-692 | site Profile handle | binding | session.py | - | bindings/python | |
| `_core.split_buffer` | src/bindings.cpp:693 | message boundaries of a buffer | binding | testing/files.py | - | bindings/python | |
| `_core.Session` (`bed_kinds`, `add`, `add_list`, `add_buffer`, `reset_stream`, `take`, `report`, `reset_report`) | src/bindings.cpp:706-802 | thin wrapper of `hl7c_session_*`; `add_list` loops in C++ | binding | session.Session | - | bindings/python | |
| `Error`, `ProfileError`, `MessageError`, `Hl7CoreWarning` | hl7core/session.py:37-59 | exceptions and warning class | binding | users, T | - | bindings/python | |
| `KindInfo`, `Outcome`, `Outcomes`, `Report` | session.py:73-109 | per-kind info, per-message result(s), counters dict | binding | users, Bn, T | - | bindings/python | |
| `Profile`, `load_profile` | session.py:113-158 | load a site Profile (path/JSON/YAML) | binding | users, compat, T | - | bindings/python; glossary rename (D5), not decided: site-sense profile -> site (py `Profile`/`load_profile`) | |
| `KindBatch` (`column`, `strings`, `list_column`, `extras`, `to_columns`, `to_row_dicts`, `to_arrow`, `to_pandas`) | session.py:173-390 | one output table of a take(), with conversions | binding | users, compat, Bn, T | - | bindings/python | |
| `Outputs` (`to_arrow`) | session.py:405-438 | all tables of one take(), by kind | binding | users, Bn, T | - | bindings/python | |
| `Session` (`add`, `add_many`, `add_list`, `add_buffer`, `reset_stream`, `take`, `take_arrow`, `report`, `reset_report`) | session.py:444-531 | streaming ingest: add messages, take batches | binding | users, compat, Bn (full, full-rows, full-take), T | - | bindings/python | |
| `MessageRecords`, `parse_message` | session.py:534-560 | one-message convenience; with `stream=` it **takes that stream's pending batches** | binding | compat, T | NAME (side effect on `stream`) | bindings/python; drop `stream` (use Session directly) or rename `add_and_take` | |
| `format_time` | session.py:579-593 | ns -> ISO text in the profile zone | binding | compat, T | formatting only, no parser | bindings/python | |
| `canonical_text`, `fnv1a64` | hl7core/canonical.py:48-88; exported in `__init__.py:3,7` | Python twin of the C++ canonical dump (golden digests) | binding (public) | T (test_canonical, test_e2e, test_extract) | TEST-IN-PRODUCT (public names) | eval/tests (`hl7core.testing`); move to `hl7core.testing`; keep top-level aliases with DeprecationWarning for one release (next release) | |
| `HAS_EXTRAS_TABLE` (removed ISS-241: `hl7core.bench.HAS_SEGMENT_FIELD_TABLE`; done a8b7962, ISS-193: `HAS_EXTRAS_EPOCH`, `HAS_EXTRAS_NUMBERS` (and `HAS_EQ_EXTRACT`) live in `hl7core.bench`; `HAS_EXTRAS_TABLE` covers `extras_table` only) | __init__.py:34 | feature flag for `Batch.extras_table` | binding | Bn (run_bench.py) | - | bench (follows `segment_field_table`; D3 superseded by R11, ISS-241); one flag per accessor: done a8b7962 | |
| `_bench.scan`, `scan_one`, `scan_buffer`, `SCAN_MODES` | src/bench.cpp:63-98 | Python access to `hl7c_scan_*` | bench (ISS-184) | hl7core.bench | - | eval/benches; optional prefix rename | |
| `hl7core.bench.ScanCounts`, `scan`, `scan_buffer` | hl7core/bench/__init__.py:17-42 | named-tuple results of the scan hooks | bench | Bn (run_bench.py:485-593), T (test_scan) | NAME (mode names) | eval/benches; rename modes `COUNT_VALUES`, `PARSE_ONLY`, `SUM_NUMBERS` (keep old strings as aliases); scan field `sink` -> `checksum_sum` | |
| `_testing.fixture_batch` / `hl7core.testing.fixture_batch` | src/testing.cpp:17; testing/__init__.py:11-14 | seeded synthetic batch | test (ISS-182) | T | - | eval/tests | |
| `testing.files` (`split_messages`, `read_hl7_file`, `convert_msg_to_json`) | testing/files.py:12-36 | read and split HL7 files into a Session | test | T, compat | `read_hl7_file` also exists in compat.py:330 with the hl7lite signature (same name, different meaning) | eval/tests (or bindings/python, owner); rename `read_hl7_file` -> `files.read_outputs` | |
| `testing.join.assign_patients`, `PATIENT_COLUMNS` | testing/join.py:36-72 | reference patient-to-bed join (the binding never joins) | test | T, compat | - | eval/tests | |
| `testing.parquet` (`write_batch_parquet`, `write_outputs_parquet`, `read_parquet`) | testing/parquet.py:13-46 | typed parquet writers for tests | test | T | - | eval/tests | |
| `testing.compat` (`install`, `set_profile/get_profile`, `HL7ORUData/HL7WaveformData/HL7ADTData`, `hl7_data_factory`, `read_hl7_file`, `update_patient_info`, `read_hl7_file_for_segment`, parquet writers/loaders, `get_file_list`, `convert_msg_to_json`, `tokenize_hl7_message`, `HierarchicalMessage`) | testing/compat.py:1-705 | hl7lite-shaped functions rebuilt on `Session` so tests/hl7lite run against hl7core | compat | tests/conftest.py (`--backend=hl7core`), tests/hl7lite/versions.py, tests/differential/test_app_parity.py, test_baseline_dv.py | **does not use legacy rows** (imports Session only, compat.py:29-30) | eval/tests/python (R19, test-only); removal point: when tests/hl7lite retire | |

### 1.5 Tools and executables

| Name | file:line | Purpose | Now | Users | Flags | Proposed | Review |
|---|---|---|---|---|---|---|---|
| `hl7core-profile` (`check`, `examples`, `resolve`, `table compile/verify`) | core/tools/profile/cli.cpp:111-344, main.cpp:5 | site Profile authoring CLI | core tool | users, T (profile_tool_test) | NAME risk: "profile" vs profiling | tools/codegen (tool); keep; say "site profile" in help text to avoid confusion with profiling; glossary rename (D5), not decided: `hl7core-profile` would become a `site` tool | |
| `schemagen` | core/tools/schemagen/schemagen.cpp | schema/*.yaml -> hl7core_schema.h, records.hpp | core tool | build | - | tools/codegen | |
| `tools/gen_field_engines.py`, `tools/render_field_tables.py` | tools/gen_field_engines.py:79, :512; render_field_tables.py:127 | generate routing/field tables from the HL7 spec checkout; since a8b7962 they refuse to write when the spec commit differs from schema/hl7_spec.lock unless `--allow-lock-mismatch` | core tool | build, developers | - | tools/codegen | |
| `number_digest` (new, a8b7962, ISS-197; replaces runner `checksum_mode`) | core/tests/number_digest.cpp; ctest `number_digest` (core/tests/CMakeLists.txt:30-34, number_digest.cmake) | FNV-1a over decoded number bits of a fixture: proves two builds decode the same values; not in the library or C ABI | test + perf | ctest, tools/e2e_bench.sh | - | eval/tests + eval/perf (placement per ISS-190 owner review); name applied: `number_digest` (done a8b7962, ISS-197) | |
| `simd_bench` | core/bench/simd_bench.cpp (2177 lines) | ns/token of number walk, split, tokenizer paths | perf | developers, docs/SIMD_BASELINE.md | - | eval/benches | |
| `floats_bench`, `ints_bench`, `doubles_bench`, `time_bench`, `engines_bench`, `router_bench` | core/bench/*.cpp | cycles/token micro-benchmarks of one engine each | perf | developers, tools/*_report.py | `doubles_bench` uses the `for_each_number` names (comment :3; no longer deprecated, a8b7962) | eval/benches | |
| `hl7bench::run`, `Checks`, `rss_kb`, `cpu_model`, `count_segments`, `has_full/has_untimed/has_records` | eval/benches/runners/cpp/harness.hpp:30-330 | shared CLI, threading, timing and JSON report for every C++ contestant | bench | runners (cpp, hl7core) | - | eval/benches; rename "sink" in the runner/harness (`g_sink`) -> `g_keep` / `keep_alive` | |
| runner `process` | eval/benches/runners/hl7core/hl7core_runner.cpp:306-363 | tokenize (parse only) or extract (NM/NA OBX-5 decoded by f32 / `--f64` callback / `--f64-bulk` array; other fields' sizes summed) | bench | run_bench | NAME (one function, 5 tasks/modes); DUP of bench_c scan extract | eval/benches; share one bench header, or the runner calls `hl7c_scan_*` (2(e) #4); rename -> split: `process_tokenize`, `process_extract_typed`; low priority | |
| runner `process_eq` | :385-460 | equal-work extract/4 (eval/benches/SPEC.md): OBX-2 NM/NA gate, `PlanExtractor::plan` with the value_rules of eval/benches/profiles/extract4.profile.json, then the plan's engine (f32 `decode_numbers` / f64 `for_each_number_f64`); replaces extract/3 for all contestants (done 5190b3c, ISS-201/206) | bench | run_bench extract | OK (recbench::number left for `records` and the legacy tree) | eval/benches; rename -> `process_extract_equal_work`; number path done 5190b3c (ISS-201/206) | |
| runner `process_records` | :462-510 | equal-work records task with `recbench::epoch_wrap` (core `TimeParser`, explicit offsets) and `recbench::number` | bench | run_bench records | epoch DUP removed (a8b7962, ISS-194) | eval/benches | |
| runner `process_full` | :512-537 | `BedRowBuilder.add` per message, `take` every N (512; `full-take --group N`) | bench | run_bench full/full-take | - | eval/benches; rename -> `process_session` | |
| runner `process_router` / `router_slice` | :539-610 | extract with OBX-5 typed by `PlanExtractor::obx5()`; f32 plans decoded by `decode_numbers`, others only sliced | bench | run_bench `--router` | does not call `PlanExtractor::put`, so no f64 entry is ever decoded; `PlanExtractor::obx5()` never consults value_rules, so `--router` with a rules profile ignores the rules | eval/benches; rename -> `process_extract_routed`; glossary rename (D5), not decided: plan routing -> parse_plan_routing | |
| runner `sum_array` (2), `count_rep_comp`, `lexical_counts`, `column_bytes`, `batch_bytes`, `full_profile` | :82-250 | benchmark sinks and untimed counts | bench | runner | `count_rep_comp` DUP of scan.cpp `rep_comp_count` | eval/benches; glossary rename (D5), not decided: performance-sense profile -> profiling (`full_profile`) | |
| runner `print_number_stats` (`--number-stats`) | :122-172 | print `NumberStats` after a run | perf | developers | - | eval/perf | |
| runner `checksum_mode` (`--checksum`, `--cast-f32`) (done a8b7962, ISS-197: removed from the runner; now `number_digest`, see section 1.5 above) | hl7core_runner.cpp:44 (pointer comment) | FNV-1a over bit patterns of all decoded numbers | test + perf | tools/e2e_bench.sh, docs | - | eval/tests + eval/perf; done a8b7962 (ISS-197): `number_digest` | |
| runner `digit_stats_mode` (`--digit-stats`) + `Tally`, `KeySplit`, `LocStat`, `load_field_types`, `field_type` | :671-1096 | data survey: digits/significant figures per field type (counts only) | bench | owner surveys, tools/hl7_field_types.py | decided 2026-11-02: moves to a profiling tool (same pattern as ISS-197 `number_digest`) | eval/stats; move to a profiling tool (tools/): decided 2026-11-02; same pattern as ISS-197 | |
| runner `epoch_mode` (`--epoch-ns`) (done a8b7962, ISS-194: removed; also in the Go/Rust/Java runners) | (removed) | print epoch ns per line for the golden table | bench | tests (tests/fixtures/profile/time_utc_table.json) | - | removed; done a8b7962 (ISS-194); table now tests/fixtures/profile/time_utc_table.json | |
| runner `records_checksum_mode`, `extract_checksum_mode`, `eq_string`, `rec_string` | :401-457, :1118-1173 | equal-work audit strings, compared with the Python glue | bench | eval/benches/extract_audit.py, eval/benches/tests/test_bench_*.py | NAME ("checksum" used for 3 different things) | eval/benches; rename -> `records_audit`, `extract_audit`, `extract_audit_string` | |
| `recbench::epoch_parts/epoch_text` (done a8b7962, ISS-194: removed); `epoch_wrap` kept as a thin wrapper over core `TimeParser` | eval/benches/runners/hl7core/records.hpp:20-33 | benchmark epoch (explicit offsets, no local epoch routine) | bench | runner | DUP removed | eval/benches; done a8b7962 (ISS-194) | |
| `recbench::number` | records.hpp:34-58 | benchmark number rule (shape test + from_chars) | bench | runner `process_records`, legacy tree | DUP of parse_double (`process_eq` no longer uses it, 5190b3c) | eval/benches (ISS-195 simplified) | |
| `recbench::Checksum` | records.hpp:59-70 | records task accumulator | bench | runner | - | eval/benches | |
| `run_bench.py` | eval/benches/run_bench.py | orchestrator: contestants, tasks, groups, report; `--call-modes 1 100` batched call mode (done 17114ba, ISS-189); `--budget 0` = no time stop | bench | users | - | eval/benches | |
| runner `--group N`, `--budget` | harness.hpp:92-101, :238; Go main.go, Rust main.rs, Java Runner.java | messages per timed call (batched mode) in the C++, hl7core, Go, Rust and Java runners; `--budget 0` = no time stop in all (done 17114ba, ISS-189/187; eval/benches/SPEC.md) | bench | run_bench, eval/benches/tests/test_bench_group.py | - | eval/benches | |
| `eval/benches/profiles/extract4.profile.json` | eval/benches/profiles/ | benchmark profile for extract/4: OBR.4 MDC_OBS_WAVE + OBX.2 NA -> na_f32; OBX.2 NM/NA -> nm_f64 (static f64 source via value_rules) | bench | runner `process_eq`, `EqExtract` | - | eval/benches | |
| `summarize.py`, `ledger.py`, `import_reports.py`, `group_report.py` | eval/benches/*.py | reports and results ledger | bench | users | - | eval/benches | |
| `records.py`, `records_glue.py`, `records_golden.json` (done a8b7962, ISS-194: epoch routine removed, `timestamp_ns` in records.py uses `datetime`; native facilities in Go/Java, hand-written `epoch_parts` kept in Rust; golden table moved to tests/fixtures/profile/time_utc_table.json) | eval/benches/ | shared records rule and per-contestant glue | bench | run_bench | DUP number | eval/benches; done a8b7962 (ISS-194) | |
| `extract_audit.py`, `debug_records.py`, `extract_records.py`, `inspect_record.py`, `gen_corpus.py` | eval/benches/ | audit, failure reproduction, PHI-safe record inspection, synthetic corpus | bench | users | - | eval/benches | |
| `tools/perf_stage.sh`, `tools/e2e_bench.sh`, `tools/*_report.py` | tools/ | per-stage profiling, before/after e2e runs, micro-bench reports | perf | developers | out of the requested scope; listed for completeness, not reviewed | eval/perf; glossary rename (D5), not decided: `tools/perf_stage.sh` -> profiling | |
| `tools/pipeline` | - | - | - | - | - | no tool assigned yet; owner to define | |

### 1.6 Counts per recommended class

Counts were dropped 2026-11-04: they go stale with every Proposed change; `grep` the Proposed column instead.

### 1.7 Misplaced items (summary)

| # | Item | Proposed | Review |
|---|---|---|---|
| 1 | `Batch.extras_numbers` + `decimal_token` and `Batch.extras_epoch_ns` + `epoch_token`: benchmark rules in the product binding | done a8b7962 (ISS-193/194; now in hl7core.bench) | |
| 2 | `HAS_EXTRAS_EPOCH` / `HAS_EXTRAS_NUMBERS` | done a8b7962 (moved to `hl7core.bench`); `HAS_EXTRAS_TABLE` removed (ISS-241; `hl7core.bench.HAS_SEGMENT_FIELD_TABLE`; D3 superseded by R11) | |
| 3 | `canonical_text`, `fnv1a64` exported from `hl7core` (__init__.py:3,7) and `write_canonical`/`fnv1a64`/`digest_hex` compiled into the product library (canonical.hpp): golden-test helpers | - | |
| 4 | Legacy rows (`hl7c_rows_*`, `hl7c_extract_message`, `LegacyRowBuilder`, `hl7core.Rows`): compat code inside the core library and ABI with only test users | - | |
| 5 | `checksum_mode`; `digit_stats_mode` in the benchmark runner | `checksum_mode`: done a8b7962 (`number_digest`, ISS-197); `digit_stats_mode`: decided 2026-11-02, moves to a profiling tool (same pattern as ISS-197); not yet moved | |
| 6 | `detail::float_token` used by bed_rows.cpp and cmp.hpp: a primitive parser hidden in `detail` but used as public API | - | |
| 7 | Oracles (`*_reference`, `detail::ref_f32`, `detail::ref_int`) in product headers: test code | Low priority: they are the `reference()` half of the `Engine` concept, compiled only when called | |
| 8 | `parse_batch`/`Quarantine` (message.hpp:307-369): documented public API (ISS-204, docs/HL7CORE_PY.md 4b), not in the ABI snapshot or compat tests; only callers are tests | decided 2026-10-31 (ISS-204, done): public API | |
| 9 | `SeparatorCounts` (corpus.hpp:11-15): only corpus_test uses it | - | |
| 10 | bench_c scan extract duplicates the runner's `process()` loop | - | |

---

## 2. Answers to the specific questions

### (a) The number routines: unit, semantics, speed

| | `parse_double` (text.hpp:233) | `for_each_number_f64` (:1479) | `decode_numbers_f64` (:1491) | `decode_floats` (:2691) | `detail::float_token` (:2046) | Proposed | Review |
|---|---|---|---|---|---|---|---|
| Unit | one whole token | a whole field, walked | a whole field, walked | a whole field, walked | one whole token | - | |
| Output | `double&`, bool | `f(double)` per token (callback) | `double* out[cap]`, returns stored count | `float* out[cap]`, returns stored count | `float&`, status ok/rounded/too_wide/bad | - | |
| Split | none | repetition and component (not subcomponent), empty tokens skipped | same | same | none | - | |
| Exactness | correctly rounded double (fast path for at most 15 significant / 22 fraction digits, else `from_chars`) | same values as `parse_double` per token (the SIMD kernels are proven equal, DES-016/017) | same | correctly rounded float, bit-equal to `from_chars<float>` | same as decode_floats per token | - | |
| Exponent `1e3` | **accepted** | **accepted** (cut and passed to `parse_double`) | **accepted** | **bad** (decision 8, 2026-10-27; REQ-059) | **bad** | decided: f32 bad, f64 accepts; exponent forms test-only (ISS-195) | |
| Out of range | beyond double: **bad** (from_chars range error) | bad | bad | integer beyond int32 or decimal with more than 8 significant digits: **too_wide**, stored as nearest float (beyond float range: +-inf); mantissa above 2^24: **rounded**, stored | same | decided: REQ-053 too_wide error with index+offset (REQ-066 mechanism) | |
| Sign | `-`; `+` only before a digit or `.` | same | same | `+`/`-` | same | - | |
| Counters | none | `NumberCount{parsed, bad}` (too_wide/rounded stay 0) | same, counts continue past cap; slots `[stored, cap)` may hold scratch | `parsed, bad, too_wide, rounded` | status per token | - | |

`for_each_number` and `decode_numbers(double*)` are forwarders to the `_f64` forms (no longer `[[deprecated]]`, a8b7962, DES-034); `decode_numbers(float*)` is
`decode_floats`. The two engines therefore disagree on exponent forms and on what out of range means: a token the f32 engine calls
`bad` (`1e3`) the f64 engine accepts. There is no dynamic f32-to-f64 fallback (D1 decided 2026-10-31); the grammar is fixed by
the static choice of engine (ISS-195 moves exponent forms to tests).

Why the callback form measures faster than the array form in the scratchpad floors: **yes, the array rows include a separate sum
pass.** In floor.cpp:72-73 (and floor2.cpp) `decode_numbers_f64` and `decode_floats` write into a 65536-entry vector and a second
loop then sums `o64[i]` with **one** accumulator (a dependent add chain of about 4 cycles per value), while the callback row
(floor.cpp:70) folds the add into the walk. The array rows thus measure decode + store + reload + a serial sum pass; the decode-only
cost of the array form was not measured. The runner avoids part of this with a four-accumulator `sum_array`
(hl7core_runner.cpp:82-117) but still sums in a second pass. A rerun today on eval/benches/corpus/waveform.hl7 (5.4 M tokens, one run, a loaded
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
   site profile's `value_rules` (`PlanExtractor::set_value_rules`), e.g. eval/benches/profiles/extract4.profile.json. `PlanExtractor::put` (extract.cpp:34-50,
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

| Class | What it is for | State | Streaming? | Proposed | Review |
|---|---|---|---|---|---|
| `Session` (session.py:444; C `hl7c_session_*`) | the product ingest: a site Profile decides each message's kind; rows go to fixed bed-centric tables (numeric_sample, alarm, waveform_segment, patient_adt_event, patient_to_bed, message_unrouted, message_error) | pending batches, DST fold stream, counters | **yes**: add messages, `take()` returns everything since the last take and starts new batches (sized to the last take) | core/parse | |
| `Extractor` (bindings.cpp:549; C `hl7c_extractor_*`) | generic: the caller defines the columns and binds (segment, field) to them; values decoded by the routing plan; everything else into an extras column | profile zone, dictionaries, counters; **the batch is the caller's** | yes, but the caller manages batches (create a new one to rotate); no take | py rename -> `PlanExtractor` (D5) | |
| `Rows` (deprecated; C `hl7c_rows_*`) | hl7lite parity rows (4 legacy kinds + pat_infos) | site options; batches are the caller's | technically yes; deprecated since ISS-135 | remove at ABI 6 | |
| `Batch` / `KindBatch` | a result table (columns as numpy views); not a processor | none | n/a | - | |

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

| # | Where | Duplicates | Proposed | Review |
|---|---|---|---|---|
| 1 | `decimal_token` / `extras_numbers` | recbench::number, eval/benches/records.py `number`, Go/Rust/Java glue | done a8b7962 (ISS-193): `extras_numbers` in `hl7core.bench` over `decode_numbers_f64`; `decimal_token` deleted | |
| 2 | `epoch_token` / `extras_epoch_ns` | benchmark epoch routine, Go/Rust/Java; core `TimeParser` | done a8b7962 (ISS-194): `epoch_token` and the benchmark epoch routine deleted; contestants use explicit offsets / native facilities (Rust keeps hand-written `epoch_parts`) | |
| 3 | `process_eq` hand split + recbench::number | core engines | done 5190b3c (ISS-201/206): extract/4 goes through `PlanExtractor::plan`; Python twin `EqExtract` | |
| 4 | bench_c scan.cpp:60-95 vs hl7core_runner.cpp:306-363 | same NM/NA walk twice; `rep_comp_count` vs `count_rep_comp` | one shared bench header in eval/benches/runners/hl7core, or the runner calls `hl7c_scan_*` | |
| 5 | bed_rows.cpp:495-509 | timestamp parsed twice for the gap check | done a8b7962 (ISS-199): gap read from `TimeValue::gap_seconds` | |
| 6 | token splitters: `for_each_split` (text.hpp:148), `detail::for_each_token_at` (engine.hpp:258), `each_token` (extract.cpp:68), `sample_tokens` + hand loops (bed_rows.cpp:79, :1123, :1153) | the same rep/comp split rule, four times | product code, not benchmark; decided 2026-11-02: the four splitters are consolidated into one; placement still to be decided with the reorganization | |
| 7 | `detail::Scan` (message.hpp:109) vs `SimdTier` (engine.hpp:47) | same scalar/sse2/avx2 enum | keep `SimdTier`, alias the other | |
| 8 | `canonical.py` vs canonical.cpp | intentional cross-language twin | move the Python exports to `hl7core.testing` | |
| 9 | scan hooks | already moved (ISS-184): eval/benches/c (today core/bench_c) + `hl7core._bench`; `hl7c_scan_*` keeps the `hl7c_` prefix | rename prefix only if the owner wants (section 3) | |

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
The last five rows are glossary (docs/GLOSSARY.md) renames that touch names outside the rows above; flagged only, not decided here.

| Current name | What it really does | Proposed | Callers affected | Visible | Review |
|---|---|---|---|---|---|
| `parse_double` | one whole token -> double | `parse_f64_token` | F64::reference, f64 walker, tests, docs | C++ | |
| `detail::float_token` (+ `fs_*`) | one whole token -> float with status | `parse_f32_token` (public, + `F32Status`) | bed_rows.cpp (3), cmp.hpp, tests | C++ | |
| `for_each_number_f64` | walk a field, callback per double | `for_each_f64` | runner, micro-benches, tests | C++ | |
| `decode_numbers_f64` | walk a field into a double array | `decode_f64` | F64 engine, runner, micro-benches, tests | C++ | |
| `decode_floats` | walk a field into a float array | `decode_f32` | F32 engine, bed_rows, bench_c, tests | C++ | |
| `decode_numbers(float*)` | alias of decode_floats | remove after one release (alias `decode_f32`) | runner, bench_c, simd_bench, tests | C++ | |
| `for_each_number`, `decode_numbers(double*)` | forwarders to `_f64` (no longer `[[deprecated]]`, a8b7962) | remove, or keep as aliases (owner) | deprecated_api_test, no_double_number_api.cmake, doubles_bench comment, runner legacy-lib build | C++ | |
| `NumberCount` | counters of one field walk (too_wide/rounded only for f32) | keep; document per field | - | C++ | |
| `detail::CallSink` / `ArraySink` | where decoded values go: callback / array | `ValueCallback` / `ValueArray` | text.hpp only | internal | |
| "sink" in the runner/harness (`g_sink`), scan counts (`sink` field), slicer (`Sink&& sink`) | a value kept alive so the compiler cannot delete the timed work; in the slicer: the per-slice callback | `g_keep` / `keep_alive`; scan field `checksum_sum`; slicer `on_slice` | runner, bench_c, `_bench` ScanCounts, slicer callers | bench only; `hl7c_scan_counts.sink` is bench-lib | |
| `detail::Scan`, `parse_as(Scan, ...)` | tokenizer SIMD tier | `SimdTier` (one enum) | message tests, simd_bench | C++ | |
| `hl7c_scan_messages/buffer`, `HL7C_SCAN_TOKENIZE`, `TOKENIZE_PURE`, `EXTRACT`; Python `scan` modes `tokenize`, `tokenize-pure`, `extract` | parse + count values / parse only / parse + decode NM/NA f32 and sum | prefix `hl7cb_` (bench lib); modes `COUNT_VALUES`, `PARSE_ONLY`, `SUM_NUMBERS` (keep old strings as aliases for the bench fallbacks) | bench_c, `_bench`, run_bench, test_scan, test_abi | bench lib, not ABI | |
| `Batch.extras_table` | pivot one segment's extras into set_id x field raw text | `segment_field_table` (owner name, D3 2026-10-31); D3 keep-in-binding superseded by R11: `hl7core.bench.segment_field_table` (ISS-241) | records glue, test_bench_segment_field_table | py | |
| `extras_numbers` | split extras tokens, benchmark number rule | done a8b7962 (ISS-193): now `hl7core.bench.extras_numbers`; rename to `extras_decimal_tokens` optional | run_bench, tests | bench | |
| `HAS_EXTRAS_TABLE` | covers `extras_table` only | removed ISS-241 (`hl7core.bench.HAS_SEGMENT_FIELD_TABLE`); done a8b7962: one flag per accessor (`HAS_EXTRAS_NUMBERS`, `HAS_EXTRAS_EPOCH`, `HAS_EQ_EXTRACT` in `hl7core.bench`) | run_bench | py | |
| `Extractor` (py) | generic plan extractor with caller-defined columns | `PlanExtractor` (py name only; keep C `hl7c_extractor_*`); glossary: parse_plan (plan -> parse_plan; conflicts with "Plan" in the name) | run_bench, records_glue, tests | py | |
| `hl7c_extractor_store_message` / `store_rows` | one row per message / one row per row segment | keep (ABI cost); document | - | ABI | |
| `Rows` / `hl7c_extract_message` | legacy hl7lite rows | no rename: deprecated, remove at ABI 6 | - | ABI | |
| `parse_message(prof, text, stream=)` | adds to `stream` and takes its whole pending batches | drop `stream` (use Session directly) or rename `add_and_take` | compat, tests | py | |
| runner `process` | tokenize, or extract with NM/NA gate and three number modes | split: `process_tokenize`, `process_extract_typed` | runner only | bench | |
| runner `process_eq`; py `hl7core.bench.EqExtract` | equal-work extract/4 | `process_extract_equal_work`; `EqExtract` fine | runner | bench | |
| runner `process_router` | extract with OBX-5 plan lookup (f32 decoded, others sliced) | `process_extract_routed`; glossary: parse_plan_routing (plan routing -> parse_plan_routing) | runner | bench | |
| runner `process_full` | Session-equivalent add/take | `process_session` | runner | bench | |
| runner `checksum_mode` (done a8b7962, ISS-197: moved to `core/tests/number_digest.cpp`, target and ctest `number_digest`) | FNV-1a over decoded number bits (cross-build identity) | `number_digest` tool (name applied) | e2e_bench.sh, docs | tool | |
| runner `records_checksum_mode`, `extract_checksum_mode`, `eq_string` | equal-work audit strings | `records_audit`, `extract_audit`, `extract_audit_string` | extract_audit.py, test_bench_* | bench | |
| `hl7core-profile` | site Profile CLI | keep; say "site profile" in help text to avoid confusion with profiling; glossary: site (site-sense profile -> site; `hl7core-profile` would become a `site` tool) | - | tool | |
| `testing.files.read_hl7_file` vs `testing.compat.read_hl7_file` | file -> Outputs vs hl7lite signature | `files.read_outputs` | tests | test | |
| `PlanEntry`, `plan_shape`, `plan_maxc`, `PlanRef`, `engine_plan`, `obx5_plan`, `PlanExtractor` (C++, extract.hpp), `PlanExtractor::plan()`/`obx5()`, py `Extractor` (proposed `PlanExtractor`, row above) | glossary term change: plan -> parse_plan | glossary rename (D5), not decided | - | - | |
| `Routing*Spec`, `RoutingTable`, `routing_key`, `build_routing`, `routing_err_name`, `routing_version_index`, runner `process_router`/`router_slice`, router.hpp | glossary term change: plan routing -> parse_plan_routing | glossary rename (D5), not decided | - | - | |
| `Profile`, `ProfileError`, `load_profile`, `profile_err_name`, `hl7c_profile_*`, `hl7core-profile`, `set_value_rules(shared_ptr<const Profile>)`, py `Profile`/`load_profile` | glossary term change: site-sense "profile" -> site | glossary rename (D5), not decided | - | - | |
| runner `full_profile`, `tools/perf_stage.sh` (section 3 rows say "profiling" already) | glossary term change: performance-sense "profile" -> profiling | glossary rename (D5), not decided | - | - | |
| `segment_field_table` (D3) | already in the glossary Terms table | glossary: already in the Terms table (D3 decided) | - | - | |

---

## 4. Deprecation and relocation plan (ISS-192)

### 4.1 Per item

| Item | Proposed | Removal point / target | ABI note | Review |
|---|---|---|---|---|
| `hl7c_rows_*`, `hl7c_extract_message`, `HL7C_ROWS_*`, `LegacyRowBuilder`, `_core.Rows`, `hl7core.Rows` | deprecate (Python already warns) | remove at ABI 6; differential becomes golden files, decided 2026-10-31 (ISS-203, D2) | removal = ABI bump 6; update core/tests/abi_surface.txt (ISS-185), drop compat_client.c ABI 4 section, keep abi5 pinned header for the detect path (ISS-186); docs/ABI_CHANGES.md "ABI 6" | |
| `hl7core.testing.compat` | keep (test-only compat) | when tests/hl7lite retire | none | |
| scan hooks (`hl7c_scan_*`, `hl7core.bench`) | keep in bench (done, ISS-184) | optional prefix rename | not ABI | |
| `Batch.extras_numbers`, `decimal_token` | done a8b7962 (ISS-193) | `hl7core.bench.extras_numbers`; `decimal_token` deleted | none (binding) | |
| `Batch.extras_epoch_ns`, `epoch_token`, `HAS_EXTRAS_EPOCH` | done a8b7962 (ISS-193/194) | `hl7core.bench.extras_epoch_ns` over `TimeParser`; `epoch_token` deleted | none | |
| `Batch.extras_table` | D3 (keep in binding, rename) superseded by R11: done ISS-241 | `hl7core.bench.segment_field_table` | none | |
| `HAS_EXTRAS_TABLE` | removed (D3 superseded by R11; ISS-241) | `hl7core.bench.HAS_SEGMENT_FIELD_TABLE` | none | |
| `for_each_number`, `decode_numbers(double*)` | no longer deprecated (a8b7962, ISS-198); forwarders remain | remove or keep as aliases: owner | C++ only | |
| `for_each_number_f64`, `decode_numbers_f64`, `F64` | keep (f64 engine; deprecation dropped a8b7962) | renamed per section 3 with aliases | C++ only | |
| `decode_numbers(float*)` | deprecate alias | one release after `decode_f32` exists | C++ only | |
| `detail::float_token` | promote to public `parse_f32_token` | - | C++ only | |
| `parse_double` | keep (core/parse/parsers), rename | - | C++ only | |
| `canonical_text`, `fnv1a64` (py public) | move to `hl7core.testing`; keep top-level aliases with DeprecationWarning for one release | next release | py | |
| `write_canonical`, `fnv1a64`, `digest_hex` (C++) | move to the eval/tests library | with the fixtures move pattern (ISS-182) | not ABI | |
| `parse_batch`, `Quarantine` | keep as public batch API: decided 2026-10-31 (ISS-204, done; docs/HL7CORE_PY.md 4b; not in ABI snapshot/compat tests) | - | C++ only | |
| `SeparatorCounts` | move to tests (or delete) | - | C++ only | |
| `*_reference` oracles, `detail::ref_*` | keep (Engine contract); optional move to eval/tests later | - | C++ only | |
| `NumberStats` | keep (profiling, compiled out) | - | C++ only | |
| runner `checksum_mode` | done a8b7962 (ISS-197): `number_digest` | - | none | |
| runner `digit_stats_mode` | move to a profiling tool (tools/): decided 2026-11-02 | same pattern as ISS-197 | none | |
| runner `epoch_mode`, `recbench::epoch_*`, records_golden.json epoch table | done a8b7962 (ISS-194); table now tests/fixtures/profile/time_utc_table.json | - | none | |
| runner `process_eq` number path | done 5190b3c (ISS-201/206): through `PlanExtractor::plan` engines | - | none | |
| bench_c scan extract vs runner `process` | share one bench header | low priority | none | |
| `detail::Scan` | alias to `SimdTier` | - | C++ only | |
| bed_rows double timestamp parse | done a8b7962 (ISS-199, `TimeValue::gap_seconds`) | - | none | |

### 4.2 Staged plan, ordered by risk

1. **Decisions** (no code): D1-D4 decided 2026-10-31 (see 4.3); D5 and the placements remain (Proposed column).
2. **Benchmark-side only, no ABI, no product behaviour** (lowest risk): ISS-194, ISS-195, ISS-193, ISS-197, ISS-189 done (a8b7962,
   17114ba); open: the same move for `digit_stats_mode` (decided 2026-11-02, to a profiling tool). Checksums stay bit-identical except where ISS-195 re-pins fixtures.
3. **Python surface** (public names, warn one release): move `canonical_text`/`fnv1a64` to `hl7core.testing` with aliases;
   `parse_message(stream=)` change; `Extractor` alias `PlanExtractor`.
4. **C++ headers** (internal callers, tests; no ABI): ISS-198 deprecation drop done a8b7962 (forwarders remain; deletion is the owner's),
   ISS-199 done a8b7962, section 3 renames with aliases, public `parse_f32_token`, `SimdTier` unification,
   canonical to eval/tests. ISS-196 retired (D1 decided 2026-10-31).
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

Migrated 2026-11-04 into the Proposed cells: D5 renames (section 3), C ABI placement (1.1 and 1.1a, ISS-207), open placements (rows for bench_c scan, canonical, `SeparatorCounts`, `detail::Scan`, `for_each_split`), and directory placements (Directory layout table: core/parse, io, Layering, legacy rows, `Resolver`, tools/pipeline). D1-D4: decided (4.3). The owner decides in the Review column.

---

## 5. Refactor and simplification plan (code-organization review, 2026-11-06/07)

Goal as stated by the owner (2026-11-06): the fastest possible sequential processor for HL7 v2 messages, driven by the HL7
specification YAML, with value, segment and message parsing and optional validation; C++ core (another language only if
faster and easy to integrate with C++ downstream); thin C ABI; thin Python binding; testing, profiling and benchmarking with
simple I/O handling. Survey evidence: two read-only agent surveys (code; docs, plans, items), spot-checked by the lead.

### 5.1 Where the code stands against the goal

- The tracked items say something narrower and older: OBJ-001 is "portable ingest core to time-series/relational sinks";
  CAP-003/004/007 keep writers and rapids embedding; nothing records "fastest", "optional validation", "simple I/O" or "thin".
- Three row builders write `RecordBatch`, each with its own column mapping, null rule, time path and report struct:
  `PlanExtractor` (generic, engine-driven, extract.cpp:100-651), `BedRowBuilder` (Session, bed_rows.cpp; hand-coded OBX-5 and
  timestamp decode at :1104-1155 and :497-515, bypassing the engines), `LegacyRowBuilder` (deprecated). The production path is
  the one that skips the spec-driven dispatch.
- Validation against the spec does not exist: `parse()` checks framing and separators only; `generated::kFieldTypes` (4208
  lines) and `schema/hl7_structures/*.yaml` (required, reps, length) are extracted but never used by the product.
- The C ABI has 53 functions; 19 serve only tests or the benchmark (extractor handle, legacy rows handle).
- `bindings.cpp` (591 lines) and `session.py` (593) hold logic (a pivot, per-message report deltas, two Arrow paths, a
  per-element Python time formatter, hand-copied type tables).
- Five report structs overlap (`BatchReport`, `BedReport`, `NumberCount`, `hl7c_report`, `hl7c_session_report`); the Session
  counts errors through a `std::map<std::string>` lookup per event (bed_rows.hpp:221).
- Profile loading is 1835 lines, of which about 645 are a recipe DSL compiler plus a 557-line interpreter, serving a handful of
  component picks, table lookups and regexes in the shipped profiles.
- SIMD selection is compile-time only (`__AVX2__`), Release and the wheel are `-march=x86-64-v3`; the scalar and SSE2 tiers
  exist only for tests.

### 5.2 Recommendations

Status in Review: "agreed" = owner decision 2026-11-07; "measure" = decided after the R2 bench; "deferred" = not now.

| # | Area | Proposed | Items | Review |
|---|---|---|---|---|
| R1 | Goal items | Add a CAP for optional spec validation and CON/REQs for thin C ABI, thin Python binding and simple I/O; amend OBJ-001 to "fastest sequential processor"; restate DES-008 per R20; retire ISS-009 (in-core writers) | OBJ-001, CAP-003/004/007, DES-008, ISS-009; new items via frugal-capture | agreed (goal restated 2026-11-06; writers per R20) |
| R2 | One row engine | Measure first: micro-bench `dispatch_bench` (eval/benches/micro) decoding the same OBX-5 fields (a) directly via `detail::float_token` / `decode_floats` as bed_rows does, (b) `RoutingTable::obx5()` lookup + engine `decode()`, (c) full `PlanExtractor::store_rows`; plus end-to-end Session vs Extractor rows from the runner on the same corpus; ns/OBX and ns/message, per-message mode, pinned core, `--budget 0`; owner runs it. Rule: if (b) is within about 5% of (a), rebuild Session on `PlanExtractor` (bed kinds as `StoreBinding`s, recipe outputs via the `RowFill` post-step, OBR grouping / dispatch / patient_to_bed / ADT as a thin site layer; about 1340 -> 400 lines, one writer, one report, one router; also fixes the TS bypass); otherwise make the plan lookup cheaper (cache per message type) rather than keep two row engines | ISS-202 (design first), ISS-199 | agreed: measure performance of the two extractors first; 2026-11-07: 5.4.5 reading accepted (Session on `PlanExtractor`, after the three `store_rows` costs are removed) |
| R3 | Legacy | Delete `LegacyRowBuilder`, `hl7c_rows_*` (7 functions), the hand-written column tables, the second `days_from_civil` and the literal `'~' '&' '^'` splitters (legacy_rows.cpp:69-110) at ABI 6 | ISS-192, ISS-203, ISS-208 (Rec. 7) | agreed |
| R4 | Reports | One `NumberCounts{parsed, bad, too_wide, rounded}` shared by every report; counters as a fixed `std::array` indexed by enum, names only at report time; removes the hot-path `std::map` in `count()` (bed_rows.hpp:221) and `rep_.time["..."]` (bed_rows.cpp:506-511); one named-counter API in the C ABI; add the too_wide index and position to the Session report | ISS-208; the unregistered Session too_wide finding | agreed |
| R5 | Generate the hand-mirrored tables | schemagen emits per-record column indexes (replaces `HL7CORE_BED_FIELDS`, bed_rows.cpp:23-72, runtime `logic_error` today); engine -> target / column-group ladders (extract.cpp:34-51, batch.hpp:53-69) from `engine_ids.yaml`; `BedErr` / `ProfileErr` names and counts from one X-macro or YAML; `hl7c_type`, item-kind and option string tables in bindings.cpp:352-463 and session.py:25-35 exposed from `_core` or generated; the `take()` output order spelled once (today hl7core_c.h:253-257, c_api.cpp:678, bindings.cpp:564, session.py:514-517) | REQ-056, REQ-060 | agreed |
| R6 | profile.cpp | Split: recipe DSL compiler (profile.cpp:341-984) to its own file; field-descriptor table for the section loaders (`kinds`, `vendors`, `dispatch`, `tz`, `options`, `coding`; about -250 lines); `examples` (test data) out of the runtime loader into the profile tool | REQ-019 | agreed; done (4b8ba2e; examples moved to the profile tool, ISS-286) |
| R7 | Recipe DSL | Survey what `profiles/base.yaml`, `vendors/*.yaml`, `sites/emory.yaml` use (step kinds, regex count, table ops); shrink the DSL to a fixed vocabulary (component pick, table lookup, regex capture, default) so the 645-line compiler and 557-line interpreter become a loader filling plain structs; REQ-019 and REQ-021 (Emory goldens) are the acceptance tests | REQ-018, REQ-019, REQ-021 | agreed: okay to shrink; done at the middle option (4b8ba2e), closed (owner 2026-11-14; may revisit later) |
| R8 | Tool code in the library | `coding.cpp` (481 lines: SHA-256, CSV compiler, `compile_coding_csv`, `load_coding`) and `canonical.cpp` are compiled into libhl7core but used only by the profile tool and tests: coding compiler to tools/codegen, runtime keeps a table reader over a byte buffer; canonical to eval/tests; drop the unused `#include "hl7core/coding.hpp"` in router.cpp | ISS-207 | agreed |
| R9 | Thinner C ABI | 53 -> about 28 functions at ABI 6: remove the rows handle (-7); drop `hl7c_session_add_buffer` (keep `hl7c_split_buffer` as a forwarder, R17); fold `hl7c_session_get_report` into the counter API (subset; `p2b_null_pid` always 0); one `hl7c_enum_name(group, i)` instead of per-enum name functions; drop the `take()` dual `n = bed_count+2 \| +4` form; one error style (`hl7c_status`) instead of three; `hl7c_enum_name(group, i)` is a value-return getter (NULL out of range), exempt from the status style like the other plain getters | ISS-208, ISS-155 | agreed |
| R10 | Extractor handle | Outside tests its Python callers are bench glue only: after R2 it is either the documented generic API (keep the 12 functions) or bench-only (move with `hl7c_scan_*`) | ISS-208 | measure (depends on R2); 2026-11-07: decide once Session runs on `PlanExtractor` |
| R11 | bindings.cpp | `extras_table` pivot (:156-197) to C++ core or the bench; per-message `get_report` delta in `add_list` (:527-554, two ABI calls per message) replaced by the delta from `hl7c_outcome`; `split_buffer` double call (:481-490) replaced by one call; string -> enum tables from R5 | - | agreed; done: `extras_table` to the bench (ISS-241, a2d42da); `split_buffer` / `add_buffer` one scan (ISS-240, 352a26c); per-message warning delta from `hl7c_outcome` (ISS-242, a7621e6); `add_list` already one `hl7c_session_add_many` with `patient_to_bed` per message (4b8ba2e, ISS-208) |
| R12 | session.py | 593 -> under 250 lines: one Arrow path (drop `_to_arrow_copy`), `to_columns` / `to_row_dicts` / `to_pandas` derived from Arrow, `format_time` via `datetime64` (no per-element loop), warning and delta logic into the C report, type constants from `_core`, drop the always-empty `patient_to_segment` | REQ-068 | agreed; done: ISS-243 (11375d1, 461e15b: one Arrow path and list decoder; 5ed4f9d: split into records.py / session.py / profile.py), ISS-244 (bf7e0c4: `format_time` vectorized), ISS-242 (a7621e6: warning logic in the C outcome). "Under 250 lines" is aspirational (owner Q6, 2026-11-09): session.py 289, records.py 218, profile.py 94 |
| R13 | Dead or test-only code in product sources | Delete `HookRegistry` / `HookFn` (always empty at the three product sites: bed_rows.cpp:392, legacy_rows.cpp:231, extract.hpp:108); remove `RecordBatch::list_push_i16` (no callers), `unescape()` (tests only; escapes stored raw), `Resolver::engine_for`, `RoutingTable::plan_narrowing` / `plan_unbuilt` / `version_name` / `bytes`, `Message::emit`, `BedOutputs::find` (tests only: move to eval/tests or drop); `NumberStats` to eval/perf; `kFieldTypes` stays bench-only until R15. `parse_batch` / `Quarantine` stay (public API); `Scan` / `parse_as` stay (tier testing, R14) | ISS-207 | agreed: delete HookRegistry; done with leftovers (4b8ba2e; `list_push_i16` deleted, ISS-285; `BedOutputs::find` and duplicates in ISS-235; `NumberStats` in step 8) |
| R14 | SIMD tiers and -march | Baseline `-march=x86-64-v3`: AVX2 is the production tier on every supported machine (v3 = Intel Haswell 2013+, AMD Zen 2017+; RHEL 10's baseline); scalar and SSE2 stay compiled and test-forced via `Scan`. Function multi-versioning (`__attribute__((target_clones("avx512...","default")))` or per-tier TUs + ifunc, CPUID once at load, no per-call cost) is added on the tiered kernels only (`parse_impl`, `valid_utf8`, slicer scan, `sample_tokens`, number-decode windows) when AVX-512 hardware is available; `HL7CORE_MARCH=native` kept for host-only benchmarks; Debug uses the same flags. Required change: `HL7CORE_NUMBER_WINDOW` / `WINDOW32` (text.hpp:20-31) become template parameters of the kernels so tiers coexist in one binary; the per-file `#if` ladders (message.cpp:333-341, batch.cpp:283-289, slicer.hpp, bed_rows.cpp:79) and the `Scalar/Sse2/Avx2Utf8` structs collapse into one `simd/` selection header. One portable wheel; REQ-069 clean install stays binary; Linux/ELF (ifunc); other platforms fall back to the baseline | CON-007, REQ-065, REQ-069 | agreed: x86-64-v3 baseline (owner prefers v3 over v2 + AVX2 clone), scalar + SSE2 + AVX2 tiers, function multi-versioning; AVX-512 deferred until hardware Owner 2026-11-30 (REQ-047 design review): R14 kept, v3 baseline; REQ-047 rescoped to AVX-512 multi-versioning, deferred until hardware. |
| R15 | Spec validation | Deferred: generate a compact `required \| max_reps \| max_len \| type` table per (version, segment, field) next to `routing_tables.hpp` (`field_engines.hpp` was removed, ISS-213), walked once after `parse()`; engine failures already land in `BatchReport.bad`; segment-order grammar per trigger event later (no data extracted yet); `ParseOptions` flag plus a `validation` counter group; off by default | new CAP (R1), REQ-056 | deferred until the hl7 spec YAML is updated |
| R16 | Docs and items | Stale against the code and layout: ARCHITECTURE.md hl7core section, PROFILES.md, HL7CORE_PY.md ("design draft"), about 18 docs naming schema/, profiles/site, eval/benches/, core/testing; GLOSSARY renames unapplied (ISS-200); items to re-word for the layout: ISS-207, 182, 184, 202, 203; `docs/API_REVIEW.pdf` is generated (gitignore). Amendment: `emory.profile.json` is site data (REQ-018), not core/generated; no core/generated/sites (layout table) | ISS-200, ISS-207, ISS-010 | agreed (amendment agreed) |
| R17 | Framing and the C ABI as a wrapper | Replaces the `io` / libhl7core-io decision: framing (`RecordSplitter`, `split_spans`) is core/parse/framing inside libhl7core; the C ABI keeps `hl7c_split_buffer` as a forwarder and drops `hl7c_session_add_buffer`; `MappedFile` to tools. cabi holds no logic: every `hl7c_*` body is handle -> core -> status; a lint test enforces it | ISS-207, ISS-208 | agreed: C ABI is a wrapper only |
| R18 | Legacy record layouts | Drop the five legacy records (ids 0..4) with `LegacyRowBuilder`: 12 -> 7 records, smaller `records.hpp` / `schema.json`, `bed_` / `patient_` prefixes no longer needed (rename at the same ABI 6 bump) | ISS-208, REQ-056 | agreed |
| R19 | Compat layer | None left after R3 and golden files: no bindings/compat; `testing/compat.py` to eval/tests/python | ISS-203 | agreed |
| R20 | Persistence | DES-008 restated: contract = `schema.json` + generated DDL + C ABI + conformance tests; schemagen keeps the `postgres.sql` / `cql.cql` emitters, output in tools/pipeline/ddl; `tools/pipeline` = Python `hl7core.pipeline` (file(s) -> Session -> Parquet / HDF5 / TSDB loader, CLI `hl7core-pipeline`); rapids (C++) persists with `records.hpp` + DDL on its side; no writers in libhl7core; ISS-009 retired; today tools/pipeline holds only DDL (the writers are test helpers in `hl7core_testing`, ISS-430) | DES-008, CAP-003/004/007, ISS-009 | agreed (DDL needed for rapids and TSDB) |
| R21 | Build targets | Five: `libhl7core`, `libhl7core-c`, the Python package, `hl7core_testing`, eval/benches executables; `_bench` gated by `HL7CORE_BUILD_BENCH`; the wheel ships neither `hl7core/bench` nor `hl7core/testing` | REQ-069 | agreed |
| R22 | Message kinds vs records | "Kind" means message kind only (`vitals`, `alarm`, `waveform`, `adt`: the profile's `kinds:` and `KindSpec` keep their names); the output layouts are records (`numeric_sample`, ...): YAML `output:` -> `record:`, `hl7c_kind*` -> `hl7c_record*` except `hl7c_kind_info`, which stays (it describes a message kind) with fields `record` / `record_id`, `kind_names` -> `record_names`, Python `KindBatch` -> a record-named class; matches profiles/records and core/generated/records | ISS-191, ISS-200, ISS-208 | agreed |
| R23 | Python glue and whether a C ABI is needed | Measure in the R2 bench: `Session.add` per message and in groups of 100 through pybind11 (today), nanobind and cffi ABI mode, as us/call overhead over the C ABI call. cffi: pure-Python binding generated from `hl7core_c.h`, one `libhl7core-c.so` for every Python version, about 0.3 us/call; compiled glue about 0.1 us/call but needs a compiler or per-version wheels. C ABI decision rule: keep it unless all of (a) Python is the only non-C++ consumer for the foreseeable future, (b) rapids is built with the core's compiler and standard library, (c) the measured compiled-glue advantage is material; otherwise the C ABI stays and every binding is its client (no C++ bypass; `_bench` becomes a C++ executable in eval/benches) | DES-008, REQ-068, REQ-069, 1.1a | measure pybind11, nanobind, cffi; consider future language bindings; 2026-11-07: keep pybind11 (over the C ABI) for now, revisit nanobind later |
| R24 | SIMD tier parity (5.4.1) | Every tiered kernel has scalar, SSE2, SSE4 (SSE4.1/4.2 + SSSE3, the x86-64-v2 level) and AVX2 implementations, selected per call by one `SimdTier` template parameter (today only the message scan, `valid_utf8` and the f64 walk are per-call; the rest are `#if` per build), with one parity test per kernel that runs every tier the build machine supports. Add an `x86-64-v2` preset. Fix `kBuildTier` (engine.hpp:107-113) so each engine reports the tier it has. The consolidated token splitter (2(e) #6) is written once with all four tiers and replaces `each_token`, `for_each_token_at`, `sample_tokens` and the bed_rows byte loops. Selection per kernel and per ISA level, decided by micro-benchmark, not by "highest tier wins": a `kernel_bench` in eval/benches/micro runs every implementation of every tiered kernel on representative inputs (short fields, long NA lists, long messages) and the results fix a per-kernel table `{v2: fastest of scalar/SSE2/SSE4, v3: fastest of scalar/SSE2/SSE4/AVX2}` (for byte-compare kernels SSE4 adds little over SSE2, and on very short fields scalar can win, so the answer may differ per kernel). The table is checked in with the measurements that produced it and re-measured whenever a kernel changes; the v2 and v3 builds instantiate the kernels from it. Every implementation stays compiled and parity-tested regardless of which one a level uses | R14, CON-007, REQ-065 | agreed 2026-11-07; owner: SSE4.1/4.2 + SSSE3 tier required; most machines are v3, so the comparison is SSE2/SSE4/SSSE3 vs AVX2; use micro-benchmarks to pick the fastest implementation (scalar up to AVX2) per kernel for the v2 and v3 builds; one machine for now: the table comes from it and is re-measured when a second v3 machine is available Owner 2026-11-30: no SSE4 tier (in a v2 build the sse2 tier compiles with v2 flags); kernels stay scalar/SSE2/AVX2. |
| R25 | Data-type parity (5.4.2) | One behaviour per HL7 type, defined once in `engine_policy.yaml` and executed by one row builder (R2); per-type conformance fixtures (NM, NA/MA/NR, SN, SI, DT/DTM/TS, TM, DR and X*-dates, MO/CP, ID/IS/CE/CWE/CNE, ST/TX/FT) x {value, `""`, escape, bad token, repetition, component} with expected columns, run at all three layers (R26). Rules: `""` -> null everywhere (Session's rule; Extractor counts it `bad` today); OBX-5 routed by OBX-2 everywhere; separators from the message; escapes: decide once (store raw, as today, or unescape text columns). Clean-up: `generated/field_engines.hpp` deleted with its generator writer (ISS-213, 2026-11-08); orphan `u32` engine removed, id 9 stays reserved (ISS-212, 2026-11-08); `date32` and `b64` plans get engines or the targets go; `decode_sn` gets a caller (SN composite) or goes; Python reassembles dt/dec/cmp/code/tod from the physical columns in `KindBatch` | R2, R5, REQ-056, REQ-060, REQ-053 | agreed 2026-11-07 |
| R26 | Layer parity: tests, perf, benchmarks (5.4.3) | Rule for eval/tests: each product feature has one fixture-driven conformance test executed through the C++ API, a plain-C client of `libhl7core-c` and Python, sharing the canonical digests already used by `c_abi_<kind>_<seed>`; the R25 matrix is the first suite. C ABI: a plain-C test that covers all functions (today 12 of 53 from C; `hl7c_rows_error_name` untested anywhere; `hl7c_batch_create` untested from C or Python). Benchmarks: the runner gains an `hl7core-c` contestant (same tasks through `hl7c_*`; today the runner calls C++ directly); micro-benches for Session `add`/`take`, `store_rows`, `RecordBatch` construction, recipes and profile load; Python micro-benches for the glue (R23). Retire `tests/hl7lite` (240 functions testing the removed package through compat) with R19; `eval/benches/tests/test_bench_*` (about 250 functions) move with the harness to eval/benches | R19, R23, REQ-069, CAP-006 | agreed 2026-11-07 |

### 5.3 Order

1. R1 + R20: restate the goal items, retire in-core writers (frugal-capture, owner approves).
2. R2 + R23 measurement (owner runs on an idle pinned core): dispatch overhead, Session vs Extractor, binding glue.
3. R3 + R18 + R19 + R9 + R22: deletions and renames in one ABI 6 batch (ISS-208; re-pin the ABI snapshot and compat baseline).
4. R4 + R5: reports and generated tables.
5. R2 implementation (or the plan-lookup fix) and R10.
6. R6 + R7 + R13: loader split, DSL shrink, dead code.
7. R8, R11, R12: tool code out of the library, binding slimming.
8. R14: multi-versioned kernels, `simd/` header, v2 baseline.
9. R17 + R21: framing in core, cabi lint, build targets.
10. Directory move (ISS-207), after the deletions so about 60% less code moves.
11. R16: docs and item re-wording (ISS-200, ISS-010).
12. R15 when the hl7 spec YAML is updated.

R24-R26 (parity) run alongside: R26's three-layer fixture suite is built before step 3 so the ABI 6 batch is checked at every
layer; R25 lands with R2 (step 5); R24 lands with R14 (step 8) and the splitter consolidation.

### 5.4 Parity assessment (2026-11-07)

Evidence: two read-only surveys (SIMD tiers and data types; tests, profiling and benchmarks), spot-checked by the lead
(`kBuildTier`, `sample_tokens` tiers, no `""` handling in extract.cpp). Line numbers are those of the working tree on 2026-11-07.

#### 5.4.1 SIMD tiers

Build default `-march=x86-64-v3` (CMakeLists.txt:38-42); presets scalar (FORCE_SCALAR) and sse2 (`x86-64`); no v2 preset; no kernel has an SSE4/SSSE3 tier.

| Kernel | Scalar | SSE2 | SSE4 | AVX2 | Tier chosen | Parity test |
|---|---|---|---|---|---|---|
| message delimiter scan `parse_impl` (message.cpp:75-118) | yes | yes | - | yes | per call (`Scan`) | message_test, fuzz_test loop over `Scan` |
| `valid_utf8` (batch.cpp:219-289) | yes | yes | - | yes (tail via SSE2) | per call | batch_test:270-288 |
| `for_each_split` / `split_mask` (text.hpp:50-153) | yes | yes | - | yes | per build | text_test vs memchr only |
| f64 `number_walk` (text.hpp:519-1313) | yes | yes (w16) | - | yes (w32, lock) | per call (`NumWin`) | simd_parity_test, number_stats_test |
| `decode_ints` (text.hpp:1546-1930) | yes | **missing, falls to scalar** | - | yes | per build | scalar reference only |
| `decode_floats` F32 (text.hpp:2046-2665), the production number path | yes | **missing, falls to scalar** | - | yes | per build | decode_floats_test, tiny_fields_test |
| `RecordSplitter::find_boundary` (corpus.cpp:7-82) | yes | **missing, falls to scalar** | - | yes | per build | none |
| slicer `delim_mask16` (slicer.hpp:44-60) | yes | yes | - | **missing, AVX2 uses SSE2** | per build | slicer_test (scalar vs mask) |
| bed `sample_tokens` (bed_rows.cpp:79-90) | yes | yes | - | **missing, AVX2 uses SSE2** | per build | none |
| bench_c scan (scan.cpp) | yes | yes | - | - | per build | bench only |

Findings: (a) `kBuildTier` (engine.hpp:107-113) reports sse2 whenever `HL7CORE_NUMBER_WINDOW` is set, so `IntEngine` and `F32`
advertise an SSE2 tier that runs scalar code; only F64 has one. (b) Scalar-only splitters sit on the hot path beside SIMD siblings:
`each_token` (extract.cpp:68, every plan entry), `for_each_token_at` (engine.hpp:258), the OBX-5 first-token scan and waveform
fallback loop (bed_rows.cpp:1105-1150). (c) Per-call tier forcing exists for three kernels; the others are compared only by building
three presets (`tools/test_matrix.sh`); `sample_tokens` and `find_boundary` have no parity test. (d) No ISA error: every `_mm_*`
under an SSE2 guard is SSE2; SSSE3/SSE4.1 ops appear only inside AVX2 blocks. (e) MSVC gets the SIMD message scan but scalar
numbers (`__BYTE_ORDER__` gate, text.hpp:20). (f) Today the highest compiled tier is always used; nothing checks that it is the
fastest for that kernel on that level (the w16 vs w32 and lock4/lock8 choices in the f64 walk are the one place where this was
measured, eval/benches/simd_bench.cpp). Plan: R24: per-kernel, per-level selection by micro-benchmark.

#### 5.4.2 Data types

Type-to-plan mapping: `tools/data/engine_policy.yaml` -> `generated/routing_tables.hpp`; OBX-5 routed by OBX-2 (`obx5_plan`, router.hpp:205).

| HL7 type | Engine (engine.hpp) | Extractor | Session (production) | Legacy | C ABI storage | Python |
|---|---|---|---|---|---|---|
| NM | F32 :220 (`nm_f32`); overrides F64, I16/I32, Dec, I64 | by plan or OBX-2 | first token as float **regardless of OBX-2** (bed_rows.cpp:1103-1117); else `value_text` | raw string | FLOAT32 / FLOAT64 / INT* / dec | numpy dtype |
| NA / MA / NR | F32 list (`na_f32`) | list; bad tokens to extras, no NaN placeholder | waveform when OBX-2 == `sample_value_type`; NaN placeholders | strings | LIST<FLOAT32> | `list_column` |
| SN | Cmp :549 + F32 (`sn_cmp`); `decode_sn` (cmp.hpp:40) has **no caller** | comparator + num1 + num2 | `<` token is bad; null + `value_text` | string | u8 + f32 + f32 | three raw columns |
| SI | U16 :214 (`si_u16`) | yes | text (OBX-4 sub-id) | string | UINT16 | uint16 |
| DT / DTM / TS | DtEngine :347 via `TimeParser` | first token, precision + zone columns, needs `ctx_.time` | `time()` on comp 1, fold resolve, no precision | **own parser**: tz fudge, 14-digit re-render (legacy_rows.cpp:255-282) | TIMESTAMP_NS (+ u8 prec + i16 zone in Extractor) | int64 / `_time_out` |
| TM | Tod :395 | yes | **not handled** | no | INT64 + u8 + i16 | raw int64 |
| DR, XCN/XPN/XAD dates | dt components | yes | PID-5 via `comp()`; `""`/`U` -> empty | split on literal `^` | dt group | int64 |
| MO / CP | Dec :311 | yes; > 18 digits keeps text | n/a | n/a | INT64 + INT8 | two raw columns |
| ID / IS / CE / CWE / CNE | CodeEngine :441 where a table exists | yes | OBX-3 via recipe cache; OBX-5 CWE -> float bad + text | string | u8/u16 + STRING, DICT_* | ints + `dictionary_text` |
| ST / TX / FT / HD / PL / XPN | none | extras text or unbound | raw text | raw | STRING / EXTRAS | strings |
| `""` null | - | **no special case: reaches the engine, counted `bad`** | null (`nul`, bed_rows.cpp:75) | names only | - | - |
| escapes | `unescape` (text.hpp:177), **no caller in any builder** | raw | raw | raw | raw | raw |
| separators | - | from the message | from the message | **hard-coded `~ ^ &`** (legacy_rows.cpp:92-103) | - | - |

(Finding as of 2026-11-07; `u32` and `field_engines.hpp` were removed 2026-11-08, ISS-212/ISS-213.) Engines and plans: `u32` engine has no plan, target or C type; `date32` and `b64` plans have no engine (id 255; binding them is a
load error); `i64`/`f64` reachable only through overrides or value_rules. `generated/field_engines.hpp` (974 lines) is stale:
engines i32/f32/dt/dec only, SI -> i32 where policy says `si_u16`; its only consumer is code_test.cpp. Plan: R25.

#### 5.4.3 Tests, profiling and benchmarks by layer

Inventory: C++ 37 test files (about 360 Catch2 cases, `hl7core_tests`) plus ctest tools (abi_surface, abi_compat_abi5, 12 schemagen
cases, `c_abi_<kind>_<seed>` byte parity); C: `c/c_abi_test.c` (12 of 53 functions: batch and canonical only), `compat_client.c`
(52 of 53, pinned abi5), `capi_test.cpp` (9 cases, C++ linked to the C library); Python: 37 tests in bindings/python/tests, 39 in
tests/hl7core_py, about 240 in tests/hl7lite (the removed package via compat), 13 differential, about 95 unit (generator guards),
about 250 `eval/benches/tests/test_bench_*` (the harness itself); micro-benches 7 files, C++ only; runner `hl7core_runner` calls C++ directly;
no pytest-benchmark; two Python overhead guards.

| Feature | C++ | C ABI | Python | Micro-bench | Cross-library | Perf tool |
|---|---|---|---|---|---|---|
| parse / Message | message, corpus, fuzz | scan_test only | test_scan* | simd_bench | tokenize | perf_stage.sh |
| record splitting (modes) | slicer, corpus, message | capi 1 case | add_buffer, split_messages | simd_bench | records | - |
| UTF-8 validation | text, e2e | - | - | - | runner | - |
| value engines ints / f32 / f64 / i64 / dec / dt / tod / code / cmp, SN | one test file each | **none direct** | f32/f64/dt indirectly; none for ints, i64, tod, cmp | ints, floats, doubles, engines, time | extract (f32/f64) | floats/ints/tiny reports, number_digest |
| RoutingTable / plan lookup | router (12) | - | - | router_bench | - | - |
| PlanExtractor store / extras / dictionaries | extract (23), e2e | capi 2 cases | test_extract, test_e2e, extras | **none** | extract | - |
| Session add / take / report / counters / outcomes / p2b / ADT / error rows | bed_rows (45) | capi 2 cases | test_session (26) | **none** | full, full-take (C++ only) | perf_stage.sh |
| Profile load / validation / examples | profile, profile_tool (gated), json | capi 1 case | load_profile errors | - | - | profile_parity.py |
| Resolver recipes | recipe (18), emory | - | 2 tests | **none** (HL7CORE_TIMING only) | - | - |
| TimeParser zone / DST fold / gap | time (27) | zone name only | **none** (DST tested for legacy hl7lite only) | time_bench | records | - |
| RecordBatch columns / validity / offsets | batch, canonical | c_abi_test, byte parity | test_canonical | **none** | - | perf_hash |
| legacy rows | legacy_rows (5) | legacy_rows 1 case, compat_client | deprecation warning only | - | - | - |
| ABI version check | deprecated_api, capi | compat tests | test_abi (3) | - | - | abi_surface |
| SIMD parity | simd_parity (C++ only) | - | - | - | - | test_matrix.sh presets |
| threading | - | - | test_threading (3) | - | - | - |

Findings: the C ABI is the least-tested layer (engines, routing, recipes, TimeParser/DST, UTF-8, profile examples are C++-only;
no plain-C consumer touches extractor, session or profile; `hl7c_rows_error_name` untested anywhere; `hl7c_batch_create` untested
from C or Python); no benchmark runs through `hl7c_*`; no Python micro-benchmarks; Session, `store_rows`, `RecordBatch`, recipes and
profile load have no micro-bench; heavy build-option gating (micro-benches, schemagen, profile tool, compat) and Python skips when
`_bench`/`_testing` are missing. Plan: R26.

#### 5.4.4 Defects to register (frugal-capture, owner approves)

1. `kBuildTier` overstates the tier for `IntEngine` and `F32` (engine.hpp:107-113, :202, :224).
2. Extractor has no `""` null rule; `""` is counted `bad` (extract.cpp; engine.hpp:55). (Resolved 2026-11-08, step 5d: `""` -> null, counted
   `empty`, at field / repetition / component / list-token level in `PlanExtractor::put`; ISS-211.)
3. Session decodes OBX-5 as float regardless of OBX-2 (bed_rows.cpp:1103); SN, TS, TM, CWE values become bad + text (ISS-202 scope).
4. Orphans: `u32` engine (no plan, target, C type); `date32`, `b64` plans (no engine, id 255).
5. `generated/field_engines.hpp` stale (SI -> i32 vs policy `si_u16`), consumer code_test.cpp only.
6. `hl7c_rows_error_name` untested at every layer; `hl7c_batch_create` untested from C and Python.
7. `decode_sn` (cmp.hpp:40-89) and `unescape` (text.hpp:177) have no product caller. (Resolved 2026-11-08, step 5d: `decode_sn` deleted
   after the SN fixtures passed through `sn_cmp`; `unescape` is test-only, escapes stored raw, Q1; ISS-215.)
8. Legacy rows hard-code `~ ^ &` and re-render timestamps (legacy_rows.cpp:92-103, 255-282); removed with R3.
9. `sample_tokens` and `RecordSplitter::find_boundary` have no tier parity test.

#### 5.4.5 Step 2 measurements (agent-run 2026-11-07, i7-11850H under WSL2, `taskset -c 2`, other agents loading the machine; owner to confirm on an idle core)

Details and tables: `.frugal/plans/night/iss-217.md`, `iss-218.md`, `iss-219.md`; corpus `eval/benches/gen_synth_corpus.py` (ISS-221).

| Bench | Result | Reading |
|---|---|---|
| ISS-217 dispatch_bench (`core/bench/dispatch_bench.cpp`) | vitals ns/OBX: direct 102.8, engine without lookup 87.7, routed uncached 107.3 (+4%, +18% in a second run), routed cached 100.5 (-2%), `PlanExtractor::obx5` cache 89.1 (-13%); waveform ns/sample: direct 5.37, every routed variant 4.6-4.8 (-11 to -15%); full `store_rows` 30x (vitals) / 4.4x (waveform) direct | The 5% rule holds for (b) when the plan lookup is cached (it already is in `PlanExtractor::obx5`); the engine itself is faster than Session's hand loops. (c) is not dispatch cost: it is extras pushes, timestamp parsing and re-storing message-level items per row. Design gap: one `StoreBinding` cannot type OBX-5 by OBX-2 within a message (a waveform message's NM period OBX is lost to extras); fix in `put`/`store_segment`: an item binds both an f32 and a list<f32> column and the plan's target picks the group |
| ISS-218 runner `--extract-bed` | mixed corpus: `full-take` 24-27k msg/s (g1), 64k (g100); `extract --extract-bed` 9-10k (g1 and g100); `extract --eq` 200k | End to end the extractor is 2.5-6.5x slower than Session with about 67 extras pushes per message (no string target, so 8 text columns go to extras). R2 needs: string columns as a target type, no per-row re-store of message-level items, and the OBX-5 dual binding, before Session can move onto `PlanExtractor` |
| ISS-219 glue_bench (`eval/benches/glue/`) | overhead per message over C (isolated, g1/g100): pybind11 0.46/0.10 us, nanobind 0.23/0.14 us, cffi 1.95/2.49 us; C cost vitals 6.1 us, waveform 12.9 us; `take()` ms/call nanobind 0.60 vs pybind11 0.87; parity same across all three | Compiled glue wins; nanobind on the group-1 tie-breaker and on `take()`. cffi's cost is its Python loop over `add` because the C ABI has no batch add: `hl7c_session_add_many` is added in the ABI 6 batch regardless. R23 reading: nanobind over the C ABI (CON-011 holds). Found: `hl7core_c` is built static only (no shared `libhl7core-c` yet, R21) and would export 656 internal symbols without hidden visibility |

R2 decision (owner, 2026-11-07): accepted; the rule holds, so step 5 proceeds as a design (`.frugal/plans/session-on-planextractor.md`) that first removes the three `store_rows` costs above. R10 waits for R2 to land. R23 (owner, 2026-11-07): stay on pybind11 now (step 7b slims it over the C ABI), revisit nanobind later.
