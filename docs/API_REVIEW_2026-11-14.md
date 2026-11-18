# API/ABI review: inventory, naming, deprecation (ISS-190, ISS-191, ISS-192)

Date: 2026-11-14. Branch: phase-d. Base commit: fb8b933.
Supersedes docs/API_REVIEW.md (2026-11-07, kept as the record of that review).

Status: report only. A refresh of the 2026-11-07 review against the code at fb8b933 (evidence: `.frugal/plans/api-review-refresh.md`,
re-checked with `frugal symbol/refs/outline`, `wc -l` and `grep -c '^HL7C_API'`). Applied rows are marked "done <commit/items>".
"Decided (owner Qn, 2026-11-14)" marks a decision re-made on 2026-11-14 (section 6); the old decision text stays and nothing marked
open is decided. Owner decisions: section 6. Step 5 (5.3) is HELD until the owner has reviewed this document.
Each table has a Proposed column (the agent's proposal) and a Review column (the owner's decision or comment).

Sections 0-4 name symbols instead of line numbers (`frugal symbol NAME` finds them); a line number is kept only where a symbol
name is not enough. Sizes are `wc -l` at fb8b933.

### Changes from the 2026-11-07 version

- Header, figures (5.1, 1.1 counts) and every Today/Now cell regenerated from the code at fb8b933.
- Call graph redrawn: legacy rows, `HookRegistry`, `hl7c_session_add_buffer` and `KindBatch` gone; new `Session` site layer;
  `hl7c_session` still drives `BedRowBuilder` until the step-5 phase-2 switch.
- 1.1 regenerated from hl7core_c.h (ABI 6, 46 functions) by symbol; 1.3 and 1.4 drop removed symbols, add report.hpp, session.hpp,
  sha256.hpp, profile_loader.hpp, records.py, profile.py.
- Done rows collapsed in 1.7, 2(d), 3, 4.1; 4.2 replaced by a pointer to 5.3. Glossary rows in 3: "decided, apply ISS-200 pending".
- 5.2 gains a Status column, corrections to R25 (`u32` is back) and 5.3 step 8 (v3, not v2), re-decide notes for R2, R9, R10,
  R14/R24, R20, R23, R25, and two new rows R27, R28. 5.3 gains per-step status. 5.4 defects annotated, 5.4.3 recounted.
- New section 6: owner questions Q1-Q12. New findings N1-N18 (review numbering) are cited where they apply.

### Directory layout

Owner layout 2026-11-02, revised 2026-11-04, 2026-11-06 and 2026-11-07. Proposed and Review are unchanged from 2026-11-07 (step 10,
the directory move, has not run); only Today is updated. Top level: `core`, `cabi`, `profiles`, `bindings`, `tools`, `eval`, `docs`.

| Directory | Holds | Today | Proposed | Review |
|---|---|---|---|---|
| `core` | `libhl7core`: all processing, which works on a message (or a vector of messages) | core/src, core/include/hl7core | - | agreed |
| `core/generated` | generated code only, mirroring `profiles/`: hl7, records | - | 2026-11-07 (R16): no `sites` subdirectory; after R7 the profile model is a few plain structs, hand-written in core/parse/sites | owner 2026-11-06; owner 2026-11-07: agreed |
| `core/generated/hl7` | generated code: HL7 standard tables (field types, engine ids, routing, code tables), and the compiled artifacts `coding/*.h7ct`, `field_engines/*.h7fe` | core/include/hl7core/generated (`field_engines.hpp` deleted, ISS-213); artifacts in profiles/coding, profiles/field_engines | Generate only the profile model and format code; site data stays loaded at run time (canonical JSON, REQ-018) | agreed; owner 2026-11-06 (later): option accepted, site data stays run-time (REQ-018 holds); renamed from core/spec |
| `core/generated/records` | code generated from `profiles/records`: `hl7core_schema.h`, `records.hpp`, `schema.json` | schema/generated | `postgres.sql` and `cql.cql` are DDL, not library code: schemagen keeps emitting them, output to tools/pipeline/ddl (R20) | owner 2026-11-06; owner 2026-11-07: DDL kept (rapids, TSDB) |
| `core/generated/records/kind` | built-in records: `hl7c_record`, `hl7c_kind_info`, record names (`KindSpec` stays in core/parse/sites) | generated header (7 records, R18 done 4b8ba2e) | R22: "kind" = message kind only; layouts are records (done 4b8ba2e in C and Python; C++ leftover `KindSpec::output`, N4) | agreed; not optional; owner 2026-11-07: message kinds vs records agreed; R18 agreed |
| `core/parse` | the two entry points: Session and `PlanExtractor`, `TextDictionary` | core/src: bed_rows (`BedRowBuilder`, shipped), session (`Session`, runner `--new-session` and tests only), extract | Rec. 1: one C++ `Session` (5f, ISS-235 deletes bed_rows) | owner: core/ingest renamed core/parse; 2026-11-06: `PlanExtractor` moves up next to Session |
| `core/parse/records` | the output schema at run time: column types, `RecordBatch`, `Column`, `TargetColumns` | core/include/hl7core/batch.hpp | - | agreed; owner 2026-11-06: renamed from core/schema |
| `core/parse/sites` | run-time site code: Profile model, `load_profile`, `Resolver`, coding-table reader (byte buffer in), JSON reader, `KindSpec` | core/src: profile.cpp, profile_loader.hpp (private), recipe_compile.cpp, recipe.cpp, coding.cpp, sha256.cpp, json.cpp | R13 done (`HookRegistry` gone); R6 (examples to the profile tool, ISS-286) and R7 done; R8: coding compiler and `check_examples` in core/tools/profile (interim); N1: reader, SHA-256, `MappedFile` have no run-time caller (Q6) | owner 2026-11-06: agreed; owner 2026-11-07: R13 delete HookRegistry, R7 shrink |
| `core/parse/parsers` | the message tokenizer and the value parsers (numbers, ints, times, decimals, codes; SN) | message, text, time, dec, separators (.hpp/.cpp) | Rec. 4: split text.hpp (2718 lines) into splitters, f64 walker, f32 decoder, int decoder; `NumberStats` to an eval/perf hook header (step 8) | agreed |
| `core/parse/dispatch` | parse_plan routing: router, slicer | router, slicer (.hpp/.cpp) | - | agreed |
| `core/parse/dispatch/engines` | one header per engine | engine.hpp, code.hpp, cmp.hpp, dec.hpp | Rec. 5: `detail::ref_*` oracles and `*_reference` functions go to eval/tests | agreed |
| `cabi` | `libhl7core-c`: the plain-C ABI over libhl7core (ISS-207); Python binds through it | core/src/c_api.cpp (777), hl7core_c.h; target `hl7core_c`, static only | R17: cabi is a pure wrapper; `check_bindings`, `store` to core/parse, `split_spans` to core/parse/framing; a lint enforces it. R9: see 5.2 | owner 2026-11-06: top level, libhl7core-c; owner 2026-11-07: wrapper only, no logic |
| `core/parse/framing` | splitting a byte buffer into messages (MLLP, MSH, blank-line modes): `RecordSplitter`, `split_spans` | core/src/corpus.cpp; `split_spans` in c_api.cpp | R17: framing is part of libhl7core; the C ABI keeps `hl7c_split_buffer` (forwarder); `hl7c_session_add_buffer` dropped (done 4b8ba2e). `MappedFile` to tools | owner 2026-11-06 (later): coding reader takes a byte buffer; owner 2026-11-07: R17 agreed |
| `profiles` | specifications only, in YAML (and CSV) | profiles/ (base, vendor, site, coding, field_engines) | `coding/*.h7ct`, `field_engines/*.h7fe` move to core/generated/hl7; `site/emory.profile.json` is compiled site data (REQ-018), kept beside its YAML | owner 2026-11-06: specifications only; owner 2026-11-07: emory.profile.json stays site data |
| `profiles/hl7` | HL7 standard YAML from hl7spec, with its lock file | schema/hl7_structures, schema/hl7_spec.lock | - | owner 2026-11-06: renamed from profiles/spec |
| `profiles/records` | the output schema YAML, one file per record | schema/*.yaml (7 records + common.yaml) | - | owner 2026-11-06: renamed from profiles/schema |
| `profiles/sites`, `profiles/vendors`, `profiles/coding` | site and vendor rule YAML, embedded examples, site tables; coding CSV | profiles/site, profiles/vendor, profiles/coding | - | owner 2026-11-06: renamed from profiles/site, profiles/vendor |
| `bindings` | the language bindings; every binding is a client of libhl7core-c | bindings/ | R19 done in substance (legacy rows gone; compat test-only) | agreed; owner 2026-11-07: R19 agreed |
| `bindings/python` | the Python product API | bindings/python (session.py 289, records.py 218, profile.py 94; bindings.cpp 585) | R23: pybind11 over the C ABI (decided). R12: done; close-out ISS-246 done: Python A/B gate passed after ISS-294 (head/base g1 1.013-1.020, g100 1.025-1.042, full-rows 1.002-1.021) | agreed; owner 2026-11-07: measure pybind11, nanobind, cffi |
| `tools` | tools | tools/, core/tools | - | agreed; owner 2026-11-06: core/tools -> tools |
| `tools/codegen` | generators: `schemagen`, `gen_field_engines`, `render_field_tables`, the `hl7core-profile` compiler | core/tools/schemagen, core/tools/profile (incl. coding_compile.*, profile_yaml.* with `check_examples`), tools/*.py | `tools/gen_field_engines.py` writes `routing_tables.hpp`: rename at step 10 (N10) | owner 2026-11-06: yes, tools/codegen |
| `tools/pipeline` | `hl7core.pipeline`: HL7 file(s) -> Session -> sink; Parquet, HDF5, TSDB loader; CLI `hl7core-pipeline` | bindings/python/hl7core/testing/{files,parquet}.py (test helpers) | R20 (code part: Re-decide, 5.2) | agreed; owner 2026-11-07: R20 agreed |
| `tools/pipeline/ddl` | generated DDL: `postgres.sql`, `cql.cql` | schema/generated/*.sql, *.cql | R20 | owner 2026-11-07 |
| `eval` | evaluation code | - | - | agreed |
| `eval/tests` | test-only code, oracles and fixtures | core/testing (fixtures, canonical), bindings/python/hl7core/testing | Test suites to eval/tests/core, eval/tests/bindings/python, eval/tests/python | agreed; owner 2026-11-06: renamed from eval/test |
| `eval/tests/core` | the C++ and C test suites | core/tests (incl. core/tests/c, core/tests/conformance, core/tests/compat) | test-only support code stays in eval/tests | owner 2026-11-06: renamed from tests/core |
| `eval/tests/bindings/python` | the Python binding test suites | bindings/python/tests | as above | owner 2026-11-06: renamed from tests/bindings/python |
| `eval/tests/python` | the top-level Python suites; compat.py (R19) | tests/; tests/hl7core_py/compat.py (704), tests/hl7lite/compat.py | as above | owner 2026-11-06: renamed from tests |
| `eval/perf` | profiling and diagnostic tools | - | micro-benchmarks go to eval/benches | agreed |
| `eval/benches` | benchmarks: cross-library harness, runners, micro-benchmarks | eval/benches/, core/bench | runners, glue and harness from eval/benches/; micro-benchmarks in eval/benches/micro | owner 2026-11-06: renamed from eval/bench |
| `eval/benches/micro` | the micro-benchmarks (`*_bench.cpp`) | core/bench (8 files, incl. dispatch_bench) | - | owner 2026-11-06: agreed |
| `eval/benches/c` | the C tokenize scan used by the benchmark | core/bench_c | - | owner 2026-11-06 |
| `eval/stats` | data surveys (digit statistics, separator counts) | runner `digit_stats_mode` (not moved) | - | agreed |
| `docs` | documentation | docs/ | - | owner 2026-11-06: stays |
| Layering (dependency direction) | today `PlanExtractor`, `BedRowBuilder` and `Session` call site's `Resolver` | - | Rec. 2: bottom to top: core/generated + core/parse/records, core/parse/parsers + core/parse/framing, core/parse/dispatch, core/parse/sites, core/parse (Session, `PlanExtractor`); then cabi, bindings and tools/pipeline | agreed (Rec. 2); owner 2026-11-06: revised order confirmed |
| Build targets | today: `hl7core` (static), `hl7core_c` (static, no `STATIC`/`SHARED` keyword, no `BUILD_SHARED_LIBS`), `_core`, `_bench` (always built), `_testing`; the wheel ships `hl7core/bench` and `hl7core/testing` (`wheel.packages = ["hl7core"]`) | - | R21: five targets; `_bench` gated by `HL7CORE_BUILD_BENCH`; the wheel ships neither `hl7core/bench` nor `hl7core/testing`. R14: baseline `-march=x86-64-v3`, scalar and SSE2 tiers test-forced; function multi-versioning for AVX-512 later; Debug same flags (done, ISS-291) | owner 2026-11-07: R21 agreed; R14: v3 baseline, multi-versioning for AVX-512 later |

"Profile" below means the site Profile (YAML/JSON) unless written "profiling" (GLOSSARY: site, decided; apply ISS-200 pending).

Evidence method: `frugal outline/refs/symbol`, ranged reads, `grep` for users. "Users": production (P), binding (B), tests (T),
benchmark (Bn), micro-benchmarks (MB). "not verified" marks a claim not re-checked on 2026-11-14.

### Component and call graph (current code, fb8b933)

From the `#include` graph of core/src, core/include/hl7core and bindings/python/src, and the handle structs in c_api.cpp. Boxes
are grouped by target directory; labels name today's files. Arrows: "calls or includes". Dashed: site code calling dispatch.

```mermaid
flowchart TD
  subgraph PY["bindings/python"]
    pyapi["hl7core package<br/>Session, Records, Extractor, Profile<br/>session.py, records.py, profile.py"]
    core_ext["_core extension<br/>bindings.cpp"]
    bench_ext["_bench extension<br/>bench.cpp"]
    test_ext["_testing extension<br/>testing.cpp"]
  end
  subgraph CAPI["cabi (libhl7core-c)"]
    capi["c_api.cpp, hl7core_c.h (ABI 6, unreleased)<br/>4 opaque handles"]
  end
  subgraph INGEST["core/parse"]
    bedrows["BedRowBuilder (shipped Session)<br/>bed_rows.cpp; deleted at 5f"]
    session["Session (site layer)<br/>session.cpp"]
    extractor["PlanExtractor, TextDictionary<br/>extract.cpp"]
  end
  subgraph DISPATCH["core/parse/dispatch"]
    router["RoutingTable, slicer<br/>router.cpp, slicer.hpp"]
    engines["engines<br/>engine.hpp, code/cmp/dec.hpp"]
  end
  subgraph SITE["core/parse/sites"]
    resolver["Resolver<br/>recipe.cpp"]
    profile["Profile, load_profile<br/>profile.cpp, recipe_compile.cpp, json.cpp"]
    coding["CodingTable, CodingSet, Sha256<br/>coding.cpp, sha256.cpp"]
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
  subgraph TOOLS["tools/codegen"]
    proftool["hl7core-profile<br/>core/tools/profile: coding compiler, check_examples"]
  end
  subgraph EVAL["eval"]
    fixtures["fixtures, canonical<br/>core/testing"]
    scan["tokenize scan<br/>core/bench_c"]
  end

  pyapi --> core_ext --> capi
  capi -->|hl7c_session, until phase 2| bedrows
  capi -->|hl7c_extractor| extractor
  capi -->|hl7c_profile; check_site_profile| profile
  capi -->|hl7c_batch| batch
  capi -->|split_buffer| splitter

  bedrows --> message
  bedrows --> resolver
  bedrows --> time
  bedrows -->|hand token loops| text
  bedrows --> batch

  session --> extractor
  session --> resolver
  session -->|Bed* types| bedrows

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
  proftool --> profile
  proftool --> coding

  bench_ext -->|C++ direct, not the C ABI (CON-011, Q5)| extractor
  bench_ext --> scan
  test_ext --> fixtures
```

Main call paths:

1. **Session (shipped).** `hl7core.Session.add` / `add_many` / `add_buffer` -> `_core` -> `hl7c_session_add_many` (`add_buffer`:
   one `split_spans` pass, then `add_many`, ISS-240) -> `BedRowBuilder::add` -> `parse` -> `Resolver` (kind, bed, recipes) ->
   `TimeResolver`; OBX-5 numbers by hand token loops (`float_token`, `decode_floats`) -> one `RecordBatch` per output.
   `take()` -> `BedOutputs` -> `hl7c_batch*` -> numpy views (`Batch`, `Records`).
2. **Session (step 5e, not shipped).** C++ `Session` (session.hpp) = site layer over `PlanExtractor`; OBX-5 through the engines.
   Reached from the runner `--new-session` and tests only; the phase-2 switch points `hl7c_session` at it, 5f deletes bed_rows.
3. **Extractor (generic columns).** `hl7core.Extractor` -> `hl7c_extractor_create` -> `PlanExtractor`; each message: `parse` ->
   `RoutingTable` picks the parse_plan per field -> slicer -> engine `decode()` -> `Resolver` for value_rules -> `RecordBatch`.
   Python stores through `hl7c_extractor_store` only.
4. **Benchmark.** `hl7core.bench` -> `_bench` calls `PlanExtractor`, `Message`, text.hpp and time.hpp in C++ (bypassing the C ABI)
   and the bench_c scan.

What the graph shows: every edge points down once `PlanExtractor` sits in core/parse; two Session implementations coexist until
5f; the site-profile check is `check_site_profile` in the loader (N7 done ISS-288);
`_bench` is the only binding that skips the C ABI.

---

## 0. Concepts across the layers

One row per concept. "C++ kind": **class** (state and behaviour), **struct** (plain data), **fn** (free functions), **concept**.

| Concept | What it is | C++ (core) | C++ kind | C ABI | Python | Directory | Proposed | Review |
|---|---|---|---|---|---|---|---|---|
| Message | one parsed HL7 message: offsets into the caller's text, zero copy | `Message`, `parse`, `Separators`, `Status`, `ParseOptions` | class | none | none | core/parse/parsers | - | |
| Quarantine | records that failed `parse_batch`, with a `BatchReport` | `Quarantine`, `BatchReport`, `parse_batch` | struct + fn | none | none | core/parse/parsers | N2: `BatchReport` carries extractor-only fields; split out `ExtractorReport` (R28) | |
| Value parser | one token or one field to typed values | `decode_floats`, `decode_numbers_f64`, `decode_ints`, `parse_double`, `float_token`, `dec_parse`, `decode_tods` | fn | none | none | core/parse/parsers | rename family per section 3 | |
| Time parser | DTM text to UTC ns with the site zone and DST fold/gap rules (DES-049) | `TimeParser`, `TimeResolver`, `TimeValue` | class | none | `format_time` formats only (vectorized, ISS-244) | core/parse/parsers | - | |
| Engine | the decoder for one value kind: `decode()` + `reference()` | `Engine` concept; `IntEngine` (I16/I32/U16/U32), `F32`, `F64`, `I64`, `Dec`, `DtEngine`, `Tod`, `CodeEngine`, `Cmp`; `EngineOps` | concept + classes | none | none | core/parse/dispatch/engines | - | Rec. 5: one header per engine |
| Parse plan | per (version, segment, field) or OBX-2 type: (component, engine, target) list | `PlanEntry`, `PlanRef`, `RoutingTable`, `engine_plan`, `obx5_plan` | struct + class | none | none | core/parse/dispatch | - | |
| Extractor | generic message-to-columns extraction with caller-defined columns, extras and dictionaries | `PlanExtractor`, `TextDictionary` | class | `hl7c_extractor` | `Extractor` | core/parse | py `Extractor` -> `PlanExtractor` (glossary parse_plan) | R10 re-decide (Q2) |
| Session | streaming ingest driven by the site Profile; add, then take | shipped: `BedRowBuilder`, `BedOptions`; step 5e: `Session` (session.hpp) over `PlanExtractor` | class | `hl7c_session` (backed by `BedRowBuilder`) | `_core.Session`, `Session` | core/parse | 5f (ISS-235): one C++ `Session`; N3: `Bed*` -> `Session*` (Q10) | Rec. 1: rename `BedRowBuilder` -> `Session` |
| Outcome | the per-message result of a Session add, with warning counts | `BedRowBuilder::Outcome` | struct | `hl7c_outcome` (`warn[5]`, ISS-242) | `Outcome`, `Outcomes` | core/parse | - | |
| Outputs | all batches of one take | `BedOutputs` | struct | array of `hl7c_batch*` (`bed_count + HL7C_SESSION_TAKE_FIXED`) | `Outputs` | core/parse | N3 rename | |
| Batch | a columnar output table | `RecordBatch` | class | `hl7c_batch`, `hl7c_batch_*` | `_core.Batch` (numpy views); `Records` (records.py) | core/parse/records | document that `RecordBatch`, `hl7c_batch`, `Batch`, `Records` are the same table | |
| Column | one column of a batch | `Column`, `RunCol`, `TargetColumns` | struct | `hl7c_column_desc`, `hl7c_column_spec`, `hl7c_column_*` | `Batch.column_info`, `data`, `validity`, `offsets`; `Records.column` | core/parse/records | - | |
| Value type | the element type of a column | `hl7c_type` (generated, 15 values); `ValueKind` | enum | `hl7c_type` | numpy dtype; names from `_core.type_names()` | core/generated/records; engines (`ValueKind`) | - | |
| Kind / record | message kind (`kinds:` in a Profile, `KindSpec`) vs record (output layout; 7 built-in) | `KindSpec` (profile.hpp), `hl7c_record` (generated) | struct + enum | `hl7c_kind_info` (`record`, `record_id`), `hl7c_record` | `KindInfo`, `record_names` | core/parse/sites; core/generated/records | R22 done 4b8ba2e (C, Python); C++ leftover `KindSpec::output` -> `record` (N4) | R22 agreed |
| Profile | site configuration: kinds, dispatch, recipes, value_rules, zone, coding | `Profile` and sub-structs, `load_profile` | struct + fn | `hl7c_profile` | `_core.Profile`, `Profile` (profile.py) | core/parse/sites | glossary site rename: decided, apply ISS-200 pending | |
| Resolver | evaluates the Profile's recipes and rules on a message | `Resolver` (`HookRegistry` deleted, 4b8ba2e) | class | none | none | core/parse/sites | - | |
| Coding table | a site code mapping (CSV compiled to `.h7ct`) | run time: `CodingTable`, `CodingSet`, `load_coding(bytes)`; tool: `compile_coding_csv`, pin loader `load_coding` (core/tools/profile/coding_compile.hpp) | class + fn | none | none | core/parse/sites; compiler in tools | N1: run-time reader has no product caller (Q6); two functions named `load_coding` | |
| Report | counters of a run | shared `NumberCounts`, `FirstTooWide` (report.hpp); `BatchReport` (extractor), `BedReport` (session); `TimeCount` | struct | `hl7c_extractor_counter`, `hl7c_session_counter`; `hl7c_report` (superseded) | `Report` (dict) | with the owner of each report | R4 done 99c01f2; leftovers `NumberCount` alias (N17), `hl7c_report` (N5) | |

Real C++ classes: Message, RecordBatch, PlanExtractor, TextDictionary, BedRowBuilder, Session, Resolver, RoutingTable,
TimeParser, TimeResolver, CodingTable, CodingSet and the engines. Profile, Column, PlanEntry and the reports are plain data. The
C ABI wraps four opaque handles: batch, extractor, session, profile.

---

## 1. Inventory (ISS-190)

Flags: **DUP** duplicate; **BENCH-IN-PRODUCT**; **NAME** name does not match purpose (section 3); **TEST-IN-PRODUCT**;
**DETAIL-LEAK** a `detail::` symbol used from another module.

### 1.1 Plain-C ABI: hl7core_c.h (ABI 6) and schema/generated/hl7core_schema.h

ABI 6 (`HL7C_ABI_VERSION 6`), unreleased (docs/ABI_CHANGES.md: additions "within unreleased ABI 6"). 46 `HL7C_API` functions:
batch 9, extractor 15, profile 7, session 11, other 4 (`hl7c_abi_version`, `hl7c_schema_json`, `hl7c_enum_name`,
`hl7c_split_buffer`). 4 handles. Plain-C tests (core/tests/c/c_abi_test.c, conformance_client.c) call 29 of 46; the 17 not called
are marked "no C test". Users: B = `_core` (bindings.cpp), T = C/C++ tests. All rows: current location core, Proposed `cabi`
unless stated.

| Name | Header | Purpose | Users | Flags | Proposed | Review |
|---|---|---|---|---|---|---|
| `HL7C_API`, `HL7C_ABI_VERSION` (6) | hl7core_c.h | export macro (default visibility); version a client compares | B (`_check_abi`), T | - | cabi; freeze point: Q1 | |
| `hl7c_result` (`HL7C_OK`..`HL7C_E_BINDING`), `hl7c_status`, `hl7c_span`, `hl7c_column_desc` | hl7core_c.h | result code + position; buffer span; column description | B, T | - | done 4b8ba2e: `hl7c_code` -> `hl7c_result` (GLOSSARY, decided 2026-11-07; the old Review cell's `hl7c_err_code` was superseded) | rename to hl7c_err_code (2026-11-07; superseded by GLOSSARY `hl7c_result`) |
| `hl7c_abi_version`, `hl7c_schema_json`, `hl7c_enum_name`, `hl7c_enum_group` (12 groups, `HL7C_ENUM_RECORD`..`HL7C_ENUM_FAMILY`) | hl7core_c.h | version; schema JSON text; names of every ABI enumeration | B (`abi_version`, `schema_json`, `record_names`, 10 `*_names()`), T; `hl7c_schema_json`: no C test | - | done 4b8ba2e (R9): `hl7c_enum_name` replaces `hl7c_kind_count/name`, `hl7c_bed_error_count/name`, rows name calls; groups 2-11 additive (ISS-225, ISS-232, ISS-242) | |
| `hl7c_batch_create`, `hl7c_batch_create_columns`, `hl7c_batch_free` | hl7core_c.h | empty batch of an `hl7c_record`; batch with a caller column table; free | `hl7c_batch_create`: T only (not B); others B, T | - | cabi | regrouped (2026-11-07) |
| `hl7c_batch_row_count`, `hl7c_batch_column_count` | hl7core_c.h | row and column counts | B, T | NAME | N6 done ISS-287 (was `hl7c_batch_rows`) | |
| `hl7c_column_info/validity/data/offsets` | hl7core_c.h | zero-copy access to a column's bitmap, values, offsets | B, T | - | cabi | |
| `hl7c_extractor`, `hl7c_column_spec` | hl7core_c.h | extractor handle; caller column; - | B, T | - | `hl7c_report` removed (N5 done ISS-287) | |
| `hl7c_extractor_create/free` | hl7core_c.h | extractor with a profile (zone, `value_rules`) | B, T | - | cabi | |
| `hl7c_extractor_bind`, `hl7c_extractor_bind_kind`, `HL7C_ITEM_*` (9: `DICT_OBX3`..`PARTITION_KEY` 1-5, `ROW_ORDINAL`..`RECORD_LENGTH` 8-11) | hl7core_c.h | bind (segment, field) to columns; bind special items and row metadata (ISS-283) | B, T | - | cabi | |
| `hl7c_extractor_set_dictionaries/clear_dictionaries/dictionary_text` | hl7core_c.h | interning of repeated texts into uint16 indexes | B, T; `clear_dictionaries`: no C test | - | cabi | |
| `hl7c_extractor_set_extras` | hl7core_c.h | the column for every unbound field | B, T | - | cabi | |
| `hl7c_extractor_store` | hl7core_c.h | one row per message or per row segment, with `source_offset` (ISS-283) | B, T | - | `store_message`, `store_rows` removed (N5 done ISS-287) | |
| `hl7c_extractor_counter`, `hl7c_extractor_reset_report`, `hl7c_extractor_set_debug_log` | hl7core_c.h | counters by name (ISS-224); zero; fold-anomaly debug sink (ISS-269) | `counter`: T; `reset_report`, `set_debug_log`: no C test | - | `hl7c_extractor_report` removed (N5 done ISS-287) | |
| `hl7c_profile`, `hl7c_profile_error`, `HL7C_FAMILY_*` (3), `hl7c_kind_info` (`name`, `record`, `family`, `record_id`) | hl7core_c.h | site Profile handle; load error with JSON pointer; message kind info | B, T | - | done 4b8ba2e (R22: `record`/`record_id`); glossary site rename: decided, apply ISS-200 pending | |
| `hl7c_profile_load/free/name/zone/fixed_offset/kind_count/kind` | hl7core_c.h | load/validate; read name, zone, fixed offset (ISS-245), kinds | B, T; `name`, `zone`, `fixed_offset`, `kind_count`, `kind`: no C test | load validates through `check_site_profile` (N7 done ISS-288) | - | |
| `hl7c_session`, `HL7C_SESSION_NO_PATIENT_TO_BED/NO_ADT`, `hl7c_session_create/free/bed_count/bed_kind` | hl7core_c.h | streaming ingest handle (holds a `BedRowBuilder` until phase 2); output switches; bed outputs | B, T | header comment cites bed_rows.hpp (N12) | cabi; N3 | |
| `HL7C_BED_*` (6), `HL7C_WARN_COUNT`, `hl7c_outcome` | hl7core_c.h | reject/count codes; per-message result incl. `warn[5]` (ISS-242) | B, T | NAME (Bed* on the new Session, N3) | `HL7C_BED_*` / `HL7C_ENUM_BED_ERROR` -> `Session*` names while ABI 6 is unreleased (Q10) | |
| `hl7c_session_add`, `hl7c_session_add_many` | hl7core_c.h | add one / n messages with source offsets | B, T; `add`: no C test | - | done 4b8ba2e: `add_many` added (ISS-208), `hl7c_session_add_buffer` removed (R17) | |
| `HL7C_SPLIT_*` (4), `hl7c_split_buffer` | hl7core_c.h | message spans of a whole-file buffer | B (`split_buffer`, `add_buffer`), T; no C test | logic in core `hl7core::split_buffer` (framing.cpp, ISS-309) | forwarder (c_api.cpp) | owner 2026-11-06: libhl7core-c does not expose buffer splitting (superseded by R17) |
| `hl7c_session_reset_stream`, `hl7c_session_take`, `HL7C_SESSION_TAKE_FIXED` (4) | hl7core_c.h | new DST fold stream; move batches out (one form, `bed_count + 4`) | B, T; `reset_stream`: no C test | - | done 4b8ba2e (R9: one take form) | |
| `hl7c_session_counter`, `hl7c_session_reset_report`, `hl7c_session_set_debug_log` | hl7core_c.h | counters by name (one enumeration); zero; debug sink | B, T; `reset_report`, `set_debug_log`: no C test | - | done 4b8ba2e (R9): replaces `hl7c_session_report/get_report/counter_count`, `HL7C_COUNTERS_*` | |
| `hl7c_type` (15; `HL7C_T_UINT32 = 14`, ISS-212) | hl7core_schema.h | column value types | B, T | - | core/generated/records | |
| `hl7c_record` (7 + `HL7C_RECORD_COUNT`), `HL7C_SCHEMA_VERSION` (1) | hl7core_schema.h | built-in records | P, B, T | - | done 4b8ba2e (R18, R22); core/generated/records/kind | |
| Removed at ABI 6 (4b8ba2e) | - | `hl7c_rows*` (7 calls), `hl7c_extract_message`, `HL7C_ROWS_*`, `hl7c_session_add_buffer`, `hl7c_session_report/get_report/counter_count`, `HL7C_COUNTERS_*`, `hl7c_kind_count/name`, `hl7c_bed_error_count/name` | - | - | done (docs/ABI_CHANGES.md, ABI 6: 53 -> 41, then additive calls -> 46) | |

### 1.1a C ABI layer placement (ISS-207)

Owner, 2026-10-31: the C ABI gets its own top-level directory, `cabi/` (libhl7core-c). Logic still in c_api.cpp (R17, not started):

- `check_bindings` / `store` (extractor bind validation and message-to-column store): move into `PlanExtractor` (bind validation
  is core logic, CON-010).
- `split_spans`: moved to core `split_buffer` (framing.hpp, ISS-309); `hl7c_split_buffer` is a forwarder.
- `struct hl7c_session` holds a `BedRowBuilder` and profile load calls `check_site_profile` (N7 done ISS-288): the builder goes at the phase-2 switch / 5f.

Role of the C ABI: DES-008 (CAP-004, REQ-027): "schema files plus a plain C ABI plus a conformance suite"; REQ-067, REQ-069.

| Item | Now | Proposed | Review |
|---|---|---|---|
| What the C ABI is for | the one interface every language can load at run time with no compiled glue (ctypes/cffi, Julia, Go cgo, Rust FFI, Java Panama, C#, R, MATLAB); zero-copy buffers, `hl7c_status` errors with no input text, `HL7C_ABI_VERSION` check | - | |
| Languages that can use the C++ API directly | only through C++ glue built with the core's compiler and standard library | - | |
| Python route | `_core` calls only hl7core_c.h; `_bench` calls C++ directly (bench.cpp includes extract.hpp, message.hpp, text.hpp, time.hpp) | (A) keep Python on the C ABI | Owner, 2026-11-06: keep the C ABI (A). Decided (owner Q5, 2026-11-14): CON-011 stays as written; rewrite `_bench` over the C ABI (a C ABI client or a C++ executable, as R23 planned) |
| Order | - | audit first: `check_bindings`, `store` move into core (`split_spans` done, ISS-309) | still open (R17) |

### 1.2 C components outside the ABI

Unchanged since 2026-11-07 except locations by symbol (not re-verified beyond existence).

| Name | Where | Purpose | Now | Users | ABI | Flags | Proposed | Review |
|---|---|---|---|---|---|---|---|---|
| `hl7c_scan_counts`, `HL7C_SCAN_TOKENIZE/EXTRACT/TOKENIZE_PURE` | core/bench_c/include/hl7core/bench/scan_c.h | counts from a parse-only (or parse + walk) pass | bench (ISS-184) | B `_bench`, Bn | no (own lib) | NAME | eval/benches/c; prefix `hl7cb_`; modes `COUNT_VALUES`, `PARSE_ONLY`, `SUM_NUMBERS` (old strings as aliases) | |
| `hl7c_scan_messages`, `hl7c_scan_buffer` | scan_c.h, core/bench_c/src/scan.cpp | parse each message, optionally decode NM/NA OBX-5 as f32 and sum | bench | B `_bench`, Bn, T | no | DUP of runner `process()`; `hl7c_` prefix suggests core ABI | eval/benches/c; share one bench header (2(e) #4); prefix `hl7cb_`; low priority | |
| `hl7c_fixture_batch` | core/testing/include/hl7core/testing/fixtures_c.h | seeded synthetic batch of a record | test (ISS-182) | B `_testing`, T | no | exported, not installed: fine | eval/tests | |
| `fixture_batch` (2 overloads) | core/testing/include/hl7core/testing/fixtures.hpp | seeded synthetic `RecordBatch` | test | T | no | - | eval/tests | |

### 1.3 C++ public headers: core/include/hl7core/*.hpp

ABI-visible: no. Removed since 2026-11-07: `Message::emit`, `unescape` (test-only, core/tests/text_helpers.hpp), `HookRegistry`/`HookFn`,
`LegacyRowBuilder` and legacy_rows.hpp, `decode_sn` (ISS-215). Moved: `check_examples` (core/tools/profile/profile_yaml.hpp),
`compile_coding_csv` and the pin loader `load_coding` (core/tools/profile/coding_compile.hpp), `write_canonical`/`fnv1a64`/
`digest_hex` (core/testing). New: report.hpp, session.hpp, sha256.hpp; core/src/profile_loader.hpp (private).

| Name | Header | Purpose | Users | Flags | Proposed | Review |
|---|---|---|---|---|---|---|
| `Status`, `status_name`, `ParseOptions` | message.hpp | parse result; skip the escape scan | P, Bn, T | - | core/parse/parsers | |
| `detail::Scan`, `parse_as`, `scan_available` | message.hpp | force the scalar/SSE2/AVX2 tokenizer path | T, MB | DUP enum of `SimdTier`; NAME | keep as test hook; alias to `SimdTier` (2(e) #7) | |
| `Message`, `Message::generation()`, `parse`, `segment_tag` | message.hpp | one parsed message; re-parse counter; tokenize; segment id as integer | P, Bn, T | - | core/parse/parsers | |
| `Quarantine`, `BatchReport`, `parse_batch` | message.hpp | parse many records; collect failures | T; `BatchReport` also the `PlanExtractor` report | `BatchReport` mixes parse_batch and extractor-only fields (`undecoded`, `dict_full`, `bad_utf8`, `time[]`) | public batch API (D4, ISS-204); N2: split `ExtractorReport` (R28) | |
| `Separators` | separators.hpp | the five separator characters | all | - | core/parse/parsers | |
| `for_each_split`, `for_each_repetition/component/subcomponent`, `for_each_number_split` | text.hpp | call f per piece between one separator; `for_each_number_split` is a cold per-number splitter | P, Bn, T | one of five splitters (2(e) #6) | home of the consolidated token splitter | |
| `parse_double` | text.hpp | one whole token -> double | P (`number_walk` slow path, `F64::reference`), T | NAME | rename -> `parse_f64_token` | |
| `NumberCounts` (report.hpp), `NumberCount` (alias, text.hpp) | report.hpp, text.hpp | per-field counters parsed/bad/too_wide/rounded | P, Bn, T | two names, one concept (N17) | remove the alias with the text.hpp split (R28) | |
| `FirstTooWide`, `for_each_number_counter`, `time_counter_name` | report.hpp | first too_wide index/position; counter enumeration helpers | P (extract, bed_rows, session) | - | core/parse (with reports) | |
| `NumberStats`, `number_stats`, `number_stats_reset`, `HL7CORE_NSTAT` | text.hpp | kernel-shape counters, compiled out unless `HL7CORE_NUMBER_STATS=1` | Bn, T, tools/e2e_report.py | profiling code in a product header | eval/perf hook header (step 8, owner 2026-11-14) | |
| `detail::CallSink`, `detail::ArraySink` | text.hpp | callback / array target of decoded doubles | internal | NAME | `ValueCallback` / `ValueArray` | |
| `detail::number_walk`, `number_walk_as` | text.hpp | the f64 field walker | internal, MB, T | - | core/parse/parsers | |
| `for_each_number_f64`, `decode_numbers_f64` | text.hpp | walk a field: callback per double / store doubles | `for_each_number_f64`: Bn, MB, T (no production caller); `decode_numbers_f64`: P via `F64` | NAME | `for_each_f64`, `decode_f64` | |
| `decode_ints<I>` | text.hpp | walk a field into int16/uint16/int32/uint32 | P via `IntEngine`; MB, T | - | core/parse/parsers | |
| `detail::float_token`, `detail::fs_*` | text.hpp | one token -> float with ok/rounded/too_wide/bad | P: bed_rows.cpp (3 sites); dispatch_bench; T | DETAIL-LEAK; NAME | public `parse_f32_token` (+ `F32Status`); bed_rows callers go at 5f | |
| `decode_floats`, `decode_numbers(float*)` | text.hpp | walk a field into float32; alias | P via `F32` and bed_rows; bench_c; MB; T | NAME | `decode_f32`; alias removed one release later | |
| `decode_numbers(double*)`, `for_each_number` | text.hpp | forwarders to the `_f64` forms | T, runner legacy-lib build | - | done 2026-11-17: removed (ISS-344, owner Q9); callers use the `_f64` forms | |
| `TimeValue`, `TimeParser`, `TimeResolver`, `TimeBrief`, `TimeCount`, `time_err_name` | time.hpp | DTM -> UTC ns, DST fold/gap (DES-049, ISS-267/268) | P (bed_rows, extract, session), T | - | core/parse/parsers | |
| `decode_times`, `decode_times_brief`; `TodValue`, `parse_tod`, `decode_tods(_brief)`, `parse_tod_reference` | time.hpp | DTM / TM fields | P via `DtEngine`, `Tod`; MB, T | `*_reference` TEST-IN-PRODUCT | keep oracles (Engine contract); optional move later | |
| `I64Parse`, `i64_parse(_reference)`, `DecValue`, `DecParse`, `dec_parse(_reference)` | dec.hpp | int64 and exact decimal tokens | P via `I64`/`Dec`; T, MB | `*_reference` TEST-IN-PRODUCT | as above | |
| `cmp_op(_reference)`, SN code tables | cmp.hpp | SN comparator; `decode_sn` deleted (5d, ISS-215) | P via `Cmp`; T, MB | `*_reference` TEST-IN-PRODUCT | as above | |
| `CodeTableView`, `code_width`, `code_index_reference`, `tri_of`, `code_table`, `code_table_for_field`, `code_version_index` | code.hpp | closed HL7 table lookups | P (extract), T | `*_reference` TEST-IN-PRODUCT | as above | |
| `ValueKind`, `SimdTier`, `ValueCount`, `Verdict`, `EngineResult`, `EngineCaps`, `EngineContext`, `Engine`, `detail::kBuildTier` | engine.hpp | the uniform engine interface | P (extract), T, MB | `kBuildTier` overstates IntEngine/F32 tier (ISS-210) | core/parse/dispatch/engines; fix `kBuildTier` (R24) | |
| `detail::ref_int`, `detail::ref_f32` | engine.hpp | scalar oracles | `reference()` -> parity tests | TEST-IN-PRODUCT | keep (Engine contract) | |
| `IntEngine` (I16/I32/U16/U32), `F32`, `F64`, `I64`, `Dec`, `DtEngine`, `Tod`, `CodeEngine`, `Cmp`, `Engines` list | engine.hpp | one engine per value kind | P, T, MB | `U32` back with `HL7C_T_UINT32` (ISS-212, 80c5885) | core/parse/dispatch/engines | |
| `engine_name`, `engine_from_name`, `EngineOps`, `EngineList`, `engine_ops`, `engine_instantiated`, `for_each_token_at` | engine.hpp | type-erased engine table; a scalar token splitter | P, T | `for_each_token_at`: splitter #3 (2(e) #6) | core/parse/dispatch/engines | |
| `PlanEntry`, `plan_shape`, `plan_maxc`, `PlanRef`, `Routing*Spec`, `routing_key`, `RoutingTable`, `routing_version_index`, `engine_plan`, `obx5_plan`, `routing_err_name`, `build_routing` | router.hpp | the parse_plan | P, Bn, MB, T | - | core/parse/dispatch; glossary parse_plan / parse_plan_routing: decided, apply ISS-200 pending | |
| `SliceRec`, `slice_field`, `slice_into` | slicer.hpp | cut a field into the pieces a plan names | P, Bn, MB, T | - | core/parse/dispatch | |
| `TextDictionary`, `PlanExtractor` (`set_value_rules`, `has_rules`, `plan`, `obx5`, `put`, store calls) | extract.hpp (637), extract.cpp (2106) | generic extractor; also the engine under the step-5e Session | P (C ABI, `Session`), Bn, T | extract.cpp tripled since 1dc1fb4 (N15) | core/parse; split extract.cpp (R27) | |
| `Session` (`add`, `reset_stream`, `set_debug_log`, `take`, `outputs`, `report`, `reset_report`) | session.hpp (57), session.cpp (1271) | step-5e Session: site layer over `PlanExtractor` | runner `--new-session`, T | `check` is gone (N7 done ISS-288); returns `BedOutputs`/`BedReport` (N3); parses schemagen `source:` strings at run time (`parse_source`, `logic_error`, N16); helpers duplicated from bed_rows (N8) | core/parse; phase-2 switch, then 5f (ISS-235) | |
| `BedOptions`, `BedReport`, `BedOutputs` (`find`), `BedRowBuilder`, `bed_err_name` | bed_rows.hpp (402), bed_rows.cpp (1366) | shipped builder behind `hl7c_session_*` | P (C ABI), Bn (runner `full`), T | OBX-5 bypasses the parse_plan; `BedOutputs::find` tests only | delete at 5f (ISS-235); `BedOutputs::find` and duplicates in ISS-235 (owner 2026-11-14) | Rec. 1 |
| `Profile` structs, `profile_err_name`, `load_profile`, `regex_in_subset`, `KindSpec` | profile.hpp; profile.cpp (734), profile_loader.hpp (281), recipe_compile.cpp (651) | site Profile model and loader (1666 lines in all) | P, tools/profile, T | `KindSpec::output` (N4); examples parsed by the profile tool (ISS-286) | core/parse/sites; glossary site: decided, apply ISS-200 pending | |
| `Result`, `Resolver` (`begin_message`, `resolve`, `find`, memo counters), `code_name` | recipe.hpp, recipe.cpp (427) | evaluates recipes and dispatch rules | P (bed_rows, session, PlanExtractor), T | - | core/parse/sites | |
| `CodingTable`, `CodingRow`, `CodingSet`, `CodingExpect`, `load_coding(bytes)` | coding.hpp (131), coding.cpp (171) | run-time coding-table reader over a byte buffer | tools/profile, T, Bn; no product caller | N1 | move to the profile-tool library, or record as planned run-time API (REQ-038) (Q6) | |
| `Sha256`, `sha256_hex`, `sha256_digest_hex` | sha256.hpp, sha256.cpp (109) | table integrity hash | coding.cpp, tools/profile, T | N1 | as above (Q6) | |
| `fixed_width`, `is_varlen`, `TargetColumns`, `target_columns`, `Column`, `RunCol`, `ReserveHint`, `utf8_decode`, `valid_utf8`, `RecordBatch` | batch.hpp | columnar record batch and append helpers | P, B, T | `list_push_i16`: deleted (ISS-285) | core/parse/records | |
| `json::Error`, `json::Value`, `json::Document`, `json::equal`, `json::error_name` | json.hpp, json.cpp (416) | small JSON reader for the Profile | P | - | core/parse/sites | |
| `SeparatorCounts`, `RecordSplitter` | corpus.hpp | buffer separator counts (`RecordSplitter::counts()`); split into records (blank lines) | P (`hl7c_split_buffer` BLANK), Bn, MB, T | - | core/parse/framing (R17) | Rec. 3 |
| `MappedFile` | corpus.hpp | read-only memory-mapped file | coding.cpp, Bn, MB, T | N1 | tools/pipeline (R17); coding reader takes bytes (Q6) | Rec. 3 |
| generated tables (`code_tables`, `engine_ids`, `field_types`, `routing_tables`) | core/include/hl7core/generated/*.hpp | compiled HL7 spec data | P | `field_types.hpp` used by runner `--digit-stats` | core/generated/hl7 | |

### 1.4 Python binding: bindings/python

ABI-visible: no. "py API" = public Python names (`hl7core.__all__`).

| Name | Where | Purpose | Now | Users | Flags | Proposed | Review |
|---|---|---|---|---|---|---|---|
| `_core.ABI_VERSION`, `abi_version`, `schema_json`, `record_names` | src/bindings.cpp | version check, schema text, record list | binding | `_check_abi`, T | - | bindings/python | |
| `_core.*_names()` (10: bed_error, profile_error, type, item_kind, split, take, warn, sn_comparator, sn_separator, time_error) | src/bindings.cpp | enum names from `hl7c_enum_name` (R5, done 99c01f2) | binding | profile.py, records.py, session.py | - | bindings/python | |
| `Batch` (`rows`, `column_count`, `column_info(s)`, `strings`, `validity`, `data`, `offsets`), `new_batch` | src/bindings.cpp, src/batch_handle.hpp | numpy views onto a C batch; caller column table | binding | records.py, Bn, T | - | bindings/python | |
| `Extractor` (`bind`, `bind_kind`, `set_dictionaries`, `clear_dictionaries`, `dictionary_text`, `set_extras`, `store_message`, `store_rows`, `report`, `reset_report`) | src/bindings.cpp | generic plan extractor; both store methods call `hl7c_extractor_store`; `report` reads `hl7c_extractor_counter` | binding (py API) | Bn, T | NAME (minor) | py name `PlanExtractor` (glossary parse_plan); R10 re-decide (Q2) | |
| `_core.Profile`, `profile_load` | src/bindings.cpp | site Profile handle | binding | profile.py | - | bindings/python | |
| `_core.split_buffer` | src/bindings.cpp | message boundaries (one `split_spans` pass, ISS-240) | binding | testing/files.py | - | bindings/python | |
| `_core.Session` (`bed_kinds`, `add`, `add_list`, `add_buffer`, `reset_stream`, `take`, `report`, `reset_report`) | src/bindings.cpp | thin wrapper of `hl7c_session_*`; `add_list`/`add_buffer` via `hl7c_session_add_many` | binding | session.py | - | bindings/python | |
| `Error`, `ProfileError`, `MessageError`, `KindInfo`, `Profile`, `load_profile` | hl7core/profile.py (94) | exceptions; message kind info; load a site Profile (path/JSON/YAML) | binding (py API) | users, compat, T | - | bindings/python; glossary site: decided, apply ISS-200 pending | |
| `Records` (`rows`, `columns`, `schema`, `type`, `validity`, `column`, `strings`, `list_column`, `to_columns`, `to_row_dicts`, `to_arrow`, `to_pandas`) | hl7core/records.py (218) | one output table of a take(); one Arrow path (ISS-243) | binding (py API) | users, compat, Bn, T | - | done (R22: was `KindBatch`; R12) | |
| `Hl7CoreWarning`, `Outcome`, `Outcomes`, `Report`, `Outputs` (`to_arrow`) | hl7core/session.py | warning class; per-message results; counters dict; all tables of one take | binding (py API) | users, Bn, T | - | bindings/python | |
| `Session` (`bed_kinds`, `add`, `add_many`, `add_list`, `add_buffer`, `reset_stream`, `take`, `take_arrow`, `report`, `reset_report`) | hl7core/session.py | streaming ingest | binding (py API) | users, compat, Bn, T | - | bindings/python | |
| `MessageRecords`, `parse_message` | hl7core/session.py | one-message convenience; with `stream=` it **takes that stream's pending batches** | binding (py API) | compat, T | NAME (side effect on `stream`) | drop `stream` or rename `add_and_take` | |
| `format_time` | hl7core/session.py | ns -> ISO text in the profile zone; vectorized with per-hour offsets (ISS-244, bf7e0c4) | binding (py API) | compat, T | - | bindings/python | |
| `canonical_text`, `fnv1a64` | hl7core/canonical.py (88); exported in `hl7core.__all__` | Python twin of the C++ canonical dump | binding (public) | T | TEST-IN-PRODUCT | move to `hl7core.testing`; top-level aliases warn one release (open) | |
| `hl7core.bench`: `scan`, `scan_one`, `scan_buffer`, `SCAN_MODES`, `ScanCounts`, `extras_numbers`, `extras_epoch_ns`, `EqExtract`, `segment_field_table`, `HAS_*` (4) | src/bench.cpp, hl7core/bench/__init__.py | bench-only accessors (ISS-184, ISS-193/194, ISS-206, ISS-241) | bench | Bn, T | shipped in the wheel (R21) | eval/benches; mode rename `COUNT_VALUES`, `PARSE_ONLY`, `SUM_NUMBERS`; scan field `sink` -> `checksum_sum` | |
| `_testing.fixture_batch` / `hl7core.testing.fixture_batch` | src/testing.cpp; hl7core/testing/__init__.py | seeded synthetic batch | test | T | shipped in the wheel (R21) | eval/tests | |
| `testing.files` (`split_messages`, `read_hl7_file`, `convert_msg_to_json`), `testing.join` (`assign_patients`, `PATIENT_COLUMNS`), `testing.parquet` | hl7core/testing/*.py | file reading, reference patient join, parquet writers for tests | test | T, compat | `read_hl7_file` also in compat.py (different signature) | eval/tests; `files.read_outputs` | |
| compat (`install`, `HL7ORUData`/..., `read_hl7_file`, parquet loaders, ...) | tests/hl7core_py/compat.py (704); tests/hl7lite/compat.py | hl7lite-shaped functions on `Session` so tests/hl7lite run against hl7core | compat (test-only) | tests/conftest.py, tests/hl7lite (18 files), tests/differential | - | eval/tests/python (R19); removal when tests/hl7lite retire (R26) | |

Removed since 2026-11-07: `_core.Rows`, `hl7core.Rows` (R3), `KindBatch` (-> `Records`), `Batch.extras_table` and `HAS_EXTRAS_TABLE`
(-> `hl7core.bench.segment_field_table`, ISS-241), `_core.kind_names` (-> `record_names`).

### 1.5 Tools and executables

Runner: eval/benches/runners/hl7core/hl7core_runner.cpp (1351 lines); rows name functions, not lines.

| Name | Where | Purpose | Now | Users | Flags | Proposed | Review |
|---|---|---|---|---|---|---|---|
| `hl7core-profile` (`check`, `examples`, `resolve`, `table compile/verify`) | core/tools/profile (cli.cpp, profile_yaml.*, coding_compile.*) | site Profile authoring CLI; holds `check_examples`, the coding compiler, the pin loader | core tool | users, T | NAME risk ("profile" vs profiling) | tools/codegen; glossary site: decided, apply ISS-200 pending | |
| `schemagen` | core/tools/schemagen | schema/*.yaml -> hl7core_schema.h, records.hpp, schema.json, DDL | core tool | build | - | tools/codegen; emit parsed column sources (N16) | |
| `tools/gen_field_engines.py`, `tools/render_field_tables.py` | tools/ | routing/field tables from the HL7 spec (lock-checked) | core tool | build | `gen_field_engines` now writes `routing_tables.hpp` (N10) | tools/codegen; rename at step 10 | |
| `number_digest` | core/tests/number_digest.cpp | FNV-1a over decoded number bits (cross-build identity) | test + perf | ctest, tools/e2e_bench.sh | - | done a8b7962 (ISS-197) | |
| `simd_bench`, `dispatch_bench`, `floats_bench`, `ints_bench`, `doubles_bench`, `time_bench`, `engines_bench`, `router_bench` | core/bench/*.cpp (8) | micro-benchmarks | perf | developers, tools/*_report.py | - | eval/benches/micro | |
| `hl7bench::run`, `Checks`, `rss_kb`, `cpu_model`, `count_segments`, `has_*` | eval/benches/runners/cpp/harness.hpp | shared CLI, threading, timing, JSON report | bench | runners | - | eval/benches; `g_sink` -> `g_keep` | |
| runner `process` | hl7core_runner.cpp | tokenize or extract (f32 / `--f64` / `--f64-bulk`) | bench | run_bench | NAME; DUP of bench_c scan | split `process_tokenize`, `process_extract_typed`; low priority | |
| runner `process_eq` | hl7core_runner.cpp | equal-work extract/4 through `PlanExtractor::plan` (5190b3c) | bench | run_bench | - | `process_extract_equal_work` | |
| runner `process_records`, `recbench::number`, `recbench::epoch_wrap`, `recbench::Checksum` | hl7core_runner.cpp, records.hpp | equal-work records task | bench | run_bench | `recbench::number` DUP of `parse_double` | eval/benches | |
| runner `process_full`, `--new-session` (`g_new_session`, ISS-234) | hl7core_runner.cpp | Session add/take every N; `--new-session` drives the step-5e `Session` | bench | run_bench full/full-take, step-5 gate | - | `process_session` | |
| runner `process_router` / `router_slice` | hl7core_runner.cpp | OBX-5 typed by `PlanExtractor::obx5()`; f32 decoded, others sliced | bench | run_bench `--router` | `obx5()` ignores value_rules | `process_extract_routed` | |
| runner `sum_array`, `count_rep_comp`, `lexical_counts`, `column_bytes`, `batch_bytes`, `full_profile`, `print_number_stats` | hl7core_runner.cpp | sinks, untimed counts, `NumberStats` print | bench / perf | runner | `count_rep_comp` DUP of scan.cpp `rep_comp_count`; `full_profile` (glossary profiling) | eval/benches, eval/perf | |
| runner `digit_stats_mode` (`--digit-stats`) | hl7core_runner.cpp | digit survey per field type | bench | owner surveys | decided 2026-11-02: moves to a profiling tool; not moved | eval/stats | |
| runner `records_checksum_mode`, `extract_checksum_mode`, `eq_string`, `rec_string` | hl7core_runner.cpp | equal-work audit strings | bench | eval/benches/extract_audit.py, eval/benches/tests/test_bench_* | NAME ("checksum" for 3 things) | `records_audit`, `extract_audit`, `extract_audit_string` | |
| `run_bench.py`, `summarize.py`, `ledger.py`, `import_reports.py`, `group_report.py`, `gate_ab.py`, records/extract glue, `gen_corpus.py`, `gen_synth_corpus.py` | eval/benches/ | orchestrator, reports, step-5 speed gate (ISS-236), corpora | bench | users | - | eval/benches | |
| `eval/benches/glue/` (glue_bench, ISS-219) | eval/benches/glue | pybind11/nanobind/cffi overhead per call | bench | R23 | - | eval/benches | |
| `tools/perf_stage.sh`, `tools/e2e_bench.sh`, `tools/*_report.py`, `tools/test_matrix.sh` | tools/ | profiling, before/after runs, tier presets | perf | developers | not reviewed | eval/perf | |
| `tools/pipeline` | - | - | - | - | - | R20 code part (Re-decide, Q7) | |

### 1.6 Counts per recommended class

Dropped 2026-11-04; `grep` the Proposed column instead.

### 1.7 Misplaced items (summary)

Done: #1, #2 (a8b7962, ISS-193/194, ISS-241), #4 (legacy rows, 4b8ba2e), #6 moot at 5f (`float_token` callers are bed_rows only).

| # | Item | Proposed | Review |
|---|---|---|---|
| 3 | `canonical_text`, `fnv1a64` exported from `hl7core`; C++ `write_canonical`/`fnv1a64`/`digest_hex` | half done: C++ in core/testing (4b8ba2e); Python exports open | |
| 5 | `digit_stats_mode` in the runner | decided 2026-11-02: to a profiling tool; not moved | |
| 7 | Oracles (`*_reference`, `detail::ref_*`) in product headers | low priority (Engine contract) | |
| 8 | `parse_batch`/`Quarantine`: public API with test-only callers | decided (ISS-204, D4) | |
| 9 | `SeparatorCounts` | open (now the return type of `RecordSplitter::counts()`) | |
| 10 | bench_c scan extract duplicates the runner's `process()` | open | |
| 11 | Coding reader, `Sha256`, `MappedFile` in libhl7core with no product caller (N1) | Q6 | |

---

## 2. Answers to the specific questions

### (a) The number routines: unit, semantics, speed

Content unchanged since 2026-11-07 (verified: the five routines and their grammars are in text.hpp).

| | `parse_double` | `for_each_number_f64` | `decode_numbers_f64` | `decode_floats` | `detail::float_token` | Proposed | Review |
|---|---|---|---|---|---|---|---|
| Unit | one whole token | a whole field, walked | a whole field, walked | a whole field, walked | one whole token | - | |
| Output | `double&`, bool | `f(double)` per token | `double* out[cap]`, stored count | `float* out[cap]`, stored count | `float&`, status ok/rounded/too_wide/bad | - | |
| Split | none | repetition and component, empty tokens skipped | same | same | none | - | |
| Exactness | correctly rounded double | same values as `parse_double` (DES-016/017) | same | correctly rounded float, bit-equal to `from_chars<float>` | same as decode_floats | - | |
| Exponent `1e3` | **accepted** | **accepted** | **accepted** | **bad** (REQ-059) | **bad** | decided: f32 bad, f64 accepts (ISS-195) | |
| Out of range | beyond double: **bad** | bad | bad | beyond int32 or > 8 significant digits: **too_wide**, nearest float; mantissa above 2^24: **rounded** | same | decided: REQ-053 too_wide error with index+offset | |
| Sign | `-`; `+` only before a digit or `.` | same | same | `+`/`-` | same | - | |
| Counters | none | `NumberCounts{parsed, bad}` | same | `parsed, bad, too_wide, rounded` | status per token | - | |

No dynamic f32-to-f64 fallback (D1); the grammar is fixed by the static engine choice. The callback-vs-array timing note of
2026-11-07 (array rows include a serial sum pass; indicative only) stands.

### (b) Who calls them; is production float32 with an f64 fallback?

Production callers (excluding tests, micro-benchmarks and the runner):

- `decode_floats`: `F32` engine -> `PlanExtractor` (and so the step-5e `Session`); bed_rows.cpp (waveform samples).
- `detail::float_token`: bed_rows.cpp only (3 sites); the cmp.hpp caller is gone.
- `decode_numbers_f64`: only the `F64` engine. `parse_double`: f64 walker slow path and `F64::reference`.
  `for_each_number_f64`: **no production caller.**

**There is no per-token float32-to-float64 fallback in any production path** (D1 decided 2026-10-31). The engine is chosen
statically by tools/data/engine_policy.yaml and by profile `value_rules`. `too_wide` is decided inside the f32 grammar, stored as the
nearest float and counted; `PlanExtractor` reports the first index and position (`FirstTooWide`, counters
`numbers.first_too_wide_*`). The shipped Session (`BedRowBuilder`) now also reports index and position (ISS-223, `hl7c_session_counter`)
but still decodes OBX-5 by hand loops, regardless of OBX-2; the step-5e `Session` decodes OBX-5 through the engines. The shipped path
switches at phase 2 (ISS-202 decision, 5.3 step 5).

### (c) Session vs Extractor vs Batch

| Class | What it is for | State | Streaming? | Proposed | Review |
|---|---|---|---|---|---|
| `Session` (session.py; C `hl7c_session_*`) | the product ingest: the site Profile decides each message's kind; rows go to fixed tables (numeric_sample, alarm, waveform_segment, adt_event, patient_to_bed, message_unrouted, message_error) | pending batches, DST fold stream, counters | **yes**: add, then `take()` | core/parse | |
| `Extractor` (bindings.cpp; C `hl7c_extractor_*`) | generic: caller columns; values decoded by the parse_plan; the rest to extras | profile zone, dictionaries, counters; **the batch is the caller's** | yes, the caller rotates batches | py rename `PlanExtractor`; R10 re-decide (Q2) | |
| `Batch` / `Records` | a result table (numpy views); not a processor | none | n/a | - | |

`Rows` removed (4b8ba2e). `parse_message(stream=)` still takes the stream's pending batches (section 3).

### (d) legacy_rows / hl7c_rows_* and hl7core.testing.compat

Done 4b8ba2e (R3, R18, R19): `LegacyRowBuilder`, `hl7c_rows_*`, `hl7c_extract_message`, `_core.Rows`, `hl7core.Rows` and the five legacy
records removed; the bed_rows legacy differential was deleted without golden files (ISS-203 retired 2026-11-14; parity via tests/differential and the conformance digests). compat stays test-only at tests/hl7core_py/compat.py
(704 lines, built on `Session`); removal point: when tests/hl7lite (18 files) and the DV register retire (R26).

### (e) Duplicated parsing and benchmark logic in product code

Done: #1 (ISS-193), #2 (ISS-194), #3 (ISS-201/206), #5 (ISS-199).

| # | Where | Duplicates | Proposed | Review |
|---|---|---|---|---|
| 4 | bench_c scan.cpp vs runner `process` | same NM/NA walk twice; `rep_comp_count` vs `count_rep_comp` | one shared bench header, or the runner calls `hl7c_scan_*` | |
| 6 | five token splitters: `for_each_split` and `for_each_number_split` (text.hpp), `detail::for_each_token_at` (engine.hpp), `each_token` (extract.cpp), `sample_tokens` + hand loops (bed_rows.cpp) | the same rep/comp split rule | decided 2026-11-02: consolidate into one; bed_rows copies go at 5f; the rest with R24 (step 8) | |
| 7 | `detail::Scan` (message.hpp) vs `SimdTier` (engine.hpp) | same scalar/sse2/avx2 enum | keep `SimdTier`, alias the other | |
| 8 | `canonical.py` vs canonical.cpp | intentional twin | move the Python exports to `hl7core.testing` | |
| 9 | scan hooks | moved (ISS-184); keep the `hl7c_` prefix unless the owner wants `hl7cb_` | | |
| 10 | site helpers in session.cpp vs bed_rows.cpp (`TextMemo`, `Obx3`, `ObxRow`, `HdrRes`, `Disp`, `Obr`, `Tm`, `nul`, `comp`, `text_only`) (N8) | the two Session implementations | delete the bed_rows copies at 5f (ISS-235, owner 2026-11-14) | |

No number or timestamp parser in bindings/python/hl7core/*.py (records.py, session.py and compat.py only format or wrap values).

### (f) Does Session accumulate rows across add calls until take()?

**Yes.** `hl7c_session_add` / `add_many` -> `BedRowBuilder::add` append rows to pending batches; `take()` moves them to the caller and
starts fresh batches reserving the high-water capacity (`RecordBatch::reserve_like`, ISS-154). The step-5e `Session::take` keeps the
same contract. Python `Session.take` wraps it. Benchmark: `full-take` does N adds then one take per timed call (N = `--group`); `full`
one `add_list` of 512 then one take; the runner's `process_full` takes every `g_take_every` messages.

---

## 3. Naming review (ISS-191)

Only names that mislead. "py" = public Python API; "C++" = header API; "ABI" = hl7core_c.h. Glossary rows (end): decided in
docs/GLOSSARY.md, apply ISS-200 pending. Done since 2026-11-07, removed from the table: `hl7c_code` -> `hl7c_result`; `Rows` /
`hl7c_extract_message` (deleted); `Batch.extras_table` -> `hl7core.bench.segment_field_table` and `HAS_EXTRAS_TABLE` (ISS-241);
`extras_numbers` (bench, ISS-193); `KindBatch` -> `Records`; `hl7c_kind*` -> `hl7c_record*`; runner `checksum_mode` -> `number_digest`.

| Current name | What it really does | Proposed | Callers affected | Visible | Review |
|---|---|---|---|---|---|
| `parse_double` | one whole token -> double | `parse_f64_token` | F64::reference, f64 walker, tests, docs | C++ | |
| `detail::float_token` (+ `fs_*`) | one token -> float with status | `parse_f32_token` (public, + `F32Status`) | bed_rows.cpp (3; gone at 5f), tests | C++ | |
| `for_each_number_f64` / `decode_numbers_f64` / `decode_floats` | walk a field: callback per double / double array / float array | `for_each_f64` / `decode_f64` / `decode_f32` | engines, runner, micro-benches, tests | C++ | |
| `decode_numbers(float*)` | alias of decode_floats | remove one release after `decode_f32` | runner, bench_c, simd_bench, tests | C++ | |
| `for_each_number`, `decode_numbers(double*)` | forwarders to `_f64` | remove, or keep as aliases (owner) | tests, runner legacy-lib build | C++ | |
| `NumberCount` | alias of `NumberCounts` (N17) | remove with the text.hpp split | text.hpp users | C++ | |
| `BatchReport` | parse_batch report that also holds extractor-only fields (N2) | split `ExtractorReport` | message.hpp, extract | C++ | |
| `BedRowBuilder`, `BedOptions`, `BedOutputs`, `BedReport`, `BedErr`; `HL7C_BED_*`, `HL7C_ENUM_BED_ERROR`, `_core.bed_error_names` (N3) | the Session and its types | `Session*` names: C and C++ together at 5f, before the ABI 6 freeze (Q10) | c_api, bindings, session.py, tests | ABI + C++ + py | |
| `KindSpec::output` (N4) | the record a message kind fills | `record` (matches YAML `record:` and `hl7c_kind_info.record`) | profile.cpp, bed_rows, session | C++ | |
| `hl7c_batch_row_count` (N6) | row count | renamed from `hl7c_batch_rows` (done ISS-287) | bindings, tests | ABI | |
| "bed_to_observation" (hl7core_c.h, session.py) (N12) | the association output of the bed kinds | add to docs/GLOSSARY.md or rename | docs, comments | doc | |
| `detail::CallSink` / `ArraySink` | callback / array target | `ValueCallback` / `ValueArray` | text.hpp only | internal | |
| "sink" in the runner/harness (`g_sink`), scan counts (`sink`), slicer (`Sink&& sink`) | keep-alive value / per-slice callback | `g_keep` / `keep_alive`; scan field `checksum_sum`; slicer `on_slice` | runner, bench_c, `_bench`, slicer callers | bench | |
| `detail::Scan`, `parse_as(Scan, ...)` | tokenizer SIMD tier | `SimdTier` (one enum) | message tests, simd_bench | C++ | |
| `hl7c_scan_*`, `HL7C_SCAN_*`; Python scan modes | parse + count / parse only / parse + sum | prefix `hl7cb_`; modes `COUNT_VALUES`, `PARSE_ONLY`, `SUM_NUMBERS` | bench_c, `_bench`, run_bench, tests | bench lib | |
| `Extractor` (py) | generic plan extractor | `PlanExtractor` (py name only; C `hl7c_extractor_*` kept) | run_bench, records_glue, tests | py | |
| `hl7c_extractor_store_message` / `store_rows` | one row per message / per row segment | dropped (N5 done ISS-287); `hl7c_extractor_store` covers both | tests | ABI | |
| `parse_message(prof, text, stream=)` | adds to `stream` and takes its whole pending batches | drop `stream` or rename `add_and_take` | compat, tests | py | |
| `load_coding` (two functions: byte-buffer reader in coding.hpp, pin loader in coding_compile.hpp) | read a table / open and verify a pinned table file | rename the pin loader, e.g. `load_pinned_coding` | tools/profile, profile.hpp comments | C++ | done (ISS-292): `load_pinned_coding` |
| runner `process`, `process_eq`, `process_router`, `process_full` | tokenize/extract; extract/4; routed extract; Session add/take | `process_tokenize` + `process_extract_typed`; `process_extract_equal_work`; `process_extract_routed`; `process_session` | runner only | bench | |
| runner `records_checksum_mode`, `extract_checksum_mode`, `eq_string` | equal-work audit strings | `records_audit`, `extract_audit`, `extract_audit_string` | extract_audit.py, test_bench_* | bench | |
| `tools/gen_field_engines.py` (N10) | writes routing_tables.hpp | rename at step 10 | build | tool | |
| `testing.files.read_hl7_file` vs compat `read_hl7_file` | file -> Outputs vs hl7lite signature | `files.read_outputs` | tests | test | |
| `PlanEntry`, `plan_shape`, `plan_maxc`, `PlanRef`, `engine_plan`, `obx5_plan`, `PlanExtractor`, `plan()`/`obx5()`, py `Extractor` | glossary: plan -> parse_plan | decided, apply ISS-200 pending | - | - | |
| `Routing*Spec`, `RoutingTable`, `routing_key`, `build_routing`, `routing_err_name`, `routing_version_index`, runner `process_router`/`router_slice`, router.hpp | glossary: plan routing -> parse_plan_routing | decided, apply ISS-200 pending | - | - | |
| `Profile`, `ProfileError`, `load_profile`, `profile_err_name`, runner `full_profile` (returns `shared_ptr<const Profile>`), `hl7c_profile_*`, `hl7core-profile`, `set_value_rules(shared_ptr<const Profile>)`, py `Profile`/`load_profile` | glossary: site-sense "profile" -> site | decided, apply ISS-200 pending | - | - | |
| `tools/perf_stage.sh` | glossary: performance-sense "profile" -> profiling | decided, apply ISS-200 pending | - | - | |

---

## 4. Deprecation and relocation plan (ISS-192)

### 4.1 Per item

Done since 2026-11-07, removed from the table: legacy rows (4b8ba2e), `Batch.extras_table` / `HAS_EXTRAS_TABLE` (ISS-241), runner
`process_eq` number path, bed_rows double timestamp parse; earlier: `extras_numbers`, `extras_epoch_ns`, `checksum_mode`,
`epoch_mode` (a8b7962).

| Item | Proposed | Removal point / target | ABI note | Review |
|---|---|---|---|---|
| `hl7c_extractor_report`, `hl7c_report`, `hl7c_extractor_store_message`, `hl7c_extractor_store_rows` (N5) | superseded; header says "kept until ABI 7" | removed (done ISS-287; 46 -> 43) | inside unreleased ABI 6: no bump | |
| `hl7c_batch_rows` (N6) | renamed `hl7c_batch_row_count` (done ISS-287) | before the ABI 6 freeze (Q1) | as above | |
| `HL7C_BED_*`, `HL7C_ENUM_BED_ERROR` (N3) | rename to Session names | before the ABI 6 freeze (Q10) | as above | |
| `bed_rows.*`, `BedRowBuilder` | delete | 5f (ISS-235), after the phase-2 switch; N7 first | none | |
| `hl7core.testing.compat` | keep (test-only) | when tests/hl7lite retire | none | |
| scan hooks (`hl7c_scan_*`, `hl7core.bench`) | keep in bench | optional prefix rename; R21 gates `_bench` | not ABI | |
| `for_each_number`, `decode_numbers(double*)` | forwarders remain | remove or keep as aliases: owner | C++ only | |
| `for_each_number_f64`, `decode_numbers_f64`, `F64` | keep | renamed per section 3 with aliases | C++ only | |
| `decode_numbers(float*)` | deprecate alias | one release after `decode_f32` exists | C++ only | |
| `detail::float_token` | promote to public `parse_f32_token` | - | C++ only | |
| `parse_double` | keep, rename | - | C++ only | |
| `canonical_text`, `fnv1a64` (py public) | move to `hl7core.testing`; top-level aliases warn one release | next release | py | |
| `parse_batch`, `Quarantine` | keep (D4, ISS-204) | - | C++ only | |
| `SeparatorCounts` | move to tests (or delete) | - | C++ only | |
| `*_reference`, `detail::ref_*` | keep (Engine contract) | optional move later | C++ only | |
| `NumberStats` | keep (compiled out); eval/perf hook header | step 8 (owner 2026-11-14) | C++ only | |
| `RecordBatch::list_push_i16` | deleted | done (ISS-285) | C++ only | |
| runner `digit_stats_mode` | move to a profiling tool (decided 2026-11-02) | not moved | none | |
| bench_c scan extract vs runner `process` | share one bench header | low priority | none | |
| `detail::Scan` | alias to `SimdTier` | - | C++ only | |

### 4.2 Staged plan

Superseded by section 5.3 (the 2026-11-07 stages 2-5 are done or folded into 5.3 steps 3, 7, 8 and 10).

### 4.3 Existing owner decisions this plan honors (cross-references, not repeated)

- ISS-184 (scan hooks out of the ABI: done), ISS-185 (ABI surface snapshot, re-pinned at ABI 6), ISS-186 (compatibility test:
  core/tests/compat/abi6 baseline), ISS-182 (fixtures to core/testing: the pattern for canonical, applied 4b8ba2e).
- ISS-189 (batched mode): done 17114ba. ISS-193, ISS-194, ISS-197: done a8b7962.
- D1 (no dynamic f32-to-f64 fallback; Session through parse_plan_routing, ISS-202). D2 (legacy differential -> golden files,
  ISS-203: not done; retired 2026-11-14, parity via tests/differential and the conformance digests). D3 (`segment_field_table`, done ISS-241). D4 (`parse_batch`/`Quarantine` public, ISS-204).
- ISS-207 (C ABI directory; c_api.cpp audit, 1.1a). ISS-195, ISS-196 (retired), ISS-198 (done), ISS-199 (done).
- ISS-135, ISS-107 (historical), REQ-053 (too_wide is an error, never widened), REQ-059 (D2 rules).

### 4.4 Decisions needed from the owner

Migrated 2026-11-04 into the Proposed cells; the owner decides in the Review column. Open questions of this refresh: section 6.

---

## 5. Refactor and simplification plan (code-organization review, 2026-11-06/07; status 2026-11-14)

Goal (owner, 2026-11-06; OBJ-001 since ISS-209): the fastest possible sequential processor for HL7 v2 messages, driven by the HL7
specification YAML, with value, segment and message parsing and optional validation; C++ core; thin C ABI; thin Python binding;
testing, profiling and benchmarking with simple I/O.

### 5.1 Where the code stands against the goal (fb8b933)

- Goal items restated (R1, ISS-209): OBJ-001 "Fastest sequential HL7 v2 processor"; CAP-008 (spec validation) has no children yet.
- Row builders: `PlanExtractor` (extract.cpp 2106 / extract.hpp 637); `BedRowBuilder` (bed_rows.cpp 1366 / bed_rows.hpp 402), still
  live behind `hl7c_session`; new `Session` (session.cpp 1271 / session.hpp 57) on `PlanExtractor`, reached from the runner
  `--new-session` and tests only. `LegacyRowBuilder` deleted (4b8ba2e). The shipped path still skips the spec-driven dispatch for
  OBX-5 until the phase-2 switch.
- Validation against the spec does not exist: `parse()` checks framing and separators only (R15 deferred).
- C ABI: ABI 6, unreleased; 46 functions (batch 9, extractor 15, profile 7, session 11, other 4); 4 handles; 15 column types
  (`HL7C_T_UINT32 = 14`); 7 records. Plain-C tests covered 29 of 46. Superseded calls `hl7c_extractor_report`,
  `store_message`, `store_rows` removed (N5 done ISS-287, 43 functions).
- Python: bindings.cpp 585 (was 591); session.py 289 + records.py 218 + profile.py 94 = 601 (session.py alone was 593).
  One Arrow path, vectorized `format_time`, warning counts from `hl7c_outcome`, type names from `_core`.
- Reports: shared `NumberCounts`, `FirstTooWide` (report.hpp, 66 lines); `BatchReport` (message.hpp), `BedReport`
  (bed_rows.hpp); `hl7c_report` removed (N5 done ISS-287). The hot-path `std::map` is gone (99c01f2).
- Profile loading: profile.cpp 734 + profile_loader.hpp 281 + recipe_compile.cpp 651 = 1666 (was 1835); recipe.cpp 427;
  json.cpp 416.
- text.hpp 2718 lines (split 2026-11-16, ISS-087: kernels/ and engines/, text.hpp an umbrella); c_api.cpp 777.
- SIMD: compile-time selection only; Release `-march=x86-64-v3` (top-level CMakeLists.txt; every build type, Debug included; `-DHL7CORE_MARCH=x86-64` or `native` for a CPU without AVX2); scalar
  and SSE2 tiers only for tests; `kBuildTier` still overstates IntEngine/F32 (ISS-210).

### 5.2 Recommendations

Review: "agreed" = owner decision 2026-11-07; "measure" = decided after the R2 bench; "deferred" = not now. Status (2026-11-14):
done <commit/items> / partly: what is left / not started / deferred / superseded / proposed. Step-5 items are labelled
"S5-R0..S5-R6, S5-R1x" (ISS-258..265); those labels are not this document's R numbers.

| # | Area | Proposed | Items | Review | Status |
|---|---|---|---|---|---|
| R1 | Goal items | Add a CAP for optional spec validation and CON/REQs for thin C ABI, thin Python binding and simple I/O; amend OBJ-001 to "fastest sequential processor"; restate DES-008 per R20; retire ISS-009 | OBJ-001, CAP-003/004/007, DES-008, ISS-009 | agreed | done (ISS-209: 6c68fbf, ec28bc8; CAP-008, CON-010/011, REQ-071) |
| R2 | One row engine | Measure first: `dispatch_bench` (a) direct `float_token` / `decode_floats`, (b) `RoutingTable::obx5()` + engine `decode()`, (c) full `PlanExtractor::store_rows`; plus end-to-end Session vs Extractor rows; owner runs it. Rule: if (b) is within about 5% of (a), rebuild Session on `PlanExtractor` (bed kinds as `StoreBinding`s, recipe outputs via `RowFill`, OBR grouping / dispatch / patient_to_bed / ADT as a thin site layer; about 1340 -> 400 lines, one writer, one report, one router); otherwise make the plan lookup cheaper | ISS-202, ISS-199 | agreed: measure first; 2026-11-07: 5.4.5 reading accepted. Decided (owner Q9, 2026-11-14): keep the "1340 -> 400" line target as an aspiration, not a gate; the gate is speed + one engine (5f removes about 1770 lines) | partly; HELD until this document is reviewed. Done: 5.0-5d (57a92a4, eb264f0, 552fa6b, b47969d, 10b957d), 5e phase 1 (52a6681), store-path rounds 1-2 (ISS-234, 236, 237, S5 ISS-258/259), ISS-267..269, 275, 283, 284. Left: phase-2 gate + switch (`hl7c_session` still holds `BedRowBuilder`), 5f ISS-235 (incl. N7, N8), ISS-261/262/264/265, ISS-279, ISS-238; deferred ISS-263/276/278/282 |
| R3 | Legacy | Delete `LegacyRowBuilder`, `hl7c_rows_*` (7), the hand-written column tables, the second `days_from_civil` and the literal splitters at ABI 6 | ISS-192, 203, 208 | agreed | done 4b8ba2e |
| R4 | Reports | One `NumberCounts` shared by every report; counters as a fixed `std::array` by enum; remove the hot-path `std::map`; one named-counter API in the C ABI; too_wide index and position in the Session report | ISS-208 | agreed | done 99c01f2 (ISS-222..224), ISS-223. Leftovers: `NumberCount` alias (N17), `hl7c_report` / `hl7c_extractor_report` (N5) |
| R5 | Generate the hand-mirrored tables | schemagen emits per-record column indexes; engine -> target ladders from `engine_ids.yaml`; error names from one X-macro or YAML; type, item-kind and option tables exposed from `_core`; the `take()` output order spelled once | REQ-056, REQ-060 | agreed | done 99c01f2 (ISS-225..227). Minor: session.cpp `parse_source` parses `source:` strings at run time (N16, R28) |
| R6 | profile.cpp | Split: recipe DSL compiler to its own file; field-descriptor table for the section loaders; `examples` out of the runtime loader into the profile tool | REQ-019 | agreed | done 4b8ba2e (recipe_compile.cpp, profile_loader.hpp); the examples moved to the profile tool afterwards (owner 2026-11-14, ISS-286); done |
| R7 | Recipe DSL | Shrink the DSL to a fixed vocabulary (component pick, table lookup, regex capture, default); REQ-019 and REQ-021 are the acceptance tests | REQ-018, 019, 021 | agreed: okay to shrink | done 4b8ba2e at the middle option; closed (owner 2026-11-14; may revisit later) |
| R8 | Tool code in the library | coding compiler to tools, runtime keeps a table reader over a byte buffer; canonical to eval/tests; drop the unused coding include in router.cpp | ISS-207 | agreed | done 4b8ba2e (interim: core/tools/profile, core/testing; final homes at step 10). Left: N1 (reader, `Sha256`, `MappedFile` without a run-time caller, Q6) |
| R9 | Thinner C ABI | 53 -> about 28 functions at ABI 6: remove the rows handle; drop `hl7c_session_add_buffer`; fold `get_report` into the counter API; one `hl7c_enum_name(group, i)`; one `take()` form; one error style (`hl7c_status`); `hl7c_enum_name` is a value-return getter | ISS-208, ISS-155 | agreed. Decided (owner Q3, 2026-11-14): restate as "no superseded or test-only calls at release"; drop `hl7c_extractor_report`, `store_message`, `store_rows` before the freeze -> 43 | partly: 53 -> 41 (4b8ba2e), additive calls since -> 46 (ISS-224, 245, 269, 283, `add_many`); "about 28" stale; N5, N6 open |
| R10 | Extractor handle | After R2 it is either the documented generic API (keep its functions) or bench-only (move with `hl7c_scan_*`) | ISS-208 | measure (depends on R2); 2026-11-07: decide once Session runs on `PlanExtractor`. Decided (owner Q2, 2026-11-14): decide now: keep the handle public (Session is a thin preset over `PlanExtractor`, ISS-238; Python exports `Extractor`); scopes/siblings later as additive calls | not started |
| R11 | bindings.cpp | `extras_table` pivot to the bench; per-message report delta replaced by `hl7c_outcome`; one `split_buffer` call; enum tables from R5 | - | agreed | done; close-out ISS-246 done: Python A/B gate passed after ISS-294 (head/base g1 1.013-1.020, g100 1.025-1.042, full-rows 1.002-1.021): 352a26c, a2d42da, a7621e6 (and 4b8ba2e: `add_many`) |
| R12 | session.py | 593 -> under 250 lines: one Arrow path, conversions derived from Arrow, vectorized `format_time`, warning logic in the C outcome, type constants from `_core`, drop `patient_to_segment` | REQ-068 | agreed; "under 250" aspirational (owner Q6, 2026-11-09) | done; close-out ISS-246 done: Python A/B gate passed after ISS-294 (head/base g1 1.013-1.020, g100 1.025-1.042, full-rows 1.002-1.021): 11375d1, 461e15b, 5ed4f9d, bf7e0c4, a7621e6. Met by splitting: 289 + 218 + 94 = 601 (N14) |
| R13 | Dead or test-only code in product sources | Delete `HookRegistry` / `HookFn`; remove `list_push_i16`, `unescape()`, `Resolver::engine_for`, `RoutingTable::plan_narrowing` / `plan_unbuilt` / `version_name` / `bytes`, `Message::emit`, `BedOutputs::find`; `NumberStats` to eval/perf; `parse_batch` / `Quarantine` and `Scan` / `parse_as` stay | ISS-207 | agreed: delete HookRegistry | done 4b8ba2e, leftovers (owner 2026-11-14): `list_push_i16` deleted (ISS-285); `BedOutputs::find` and the duplicated helpers in ISS-235; `NumberStats` in step 8 |
| R14 | SIMD tiers and -march | Baseline `-march=x86-64-v3`; scalar and SSE2 compiled and test-forced via `Scan`; function multi-versioning on the tiered kernels when AVX-512 hardware is available; `HL7CORE_MARCH=native` for host-only benchmarks; Debug same flags; window sizes as template parameters; one `simd/` selection header | CON-007, REQ-065, REQ-069 | agreed: x86-64-v3 baseline, scalar + SSE2 + AVX2 tiers, multi-versioning; AVX-512 deferred. Decided (owner Q4, 2026-11-14): with R24 below | baseline done (every build type gets `-march`, ISS-291); multi-versioning, `simd/` header, template window sizes not started (step 8) |
| R15 | Spec validation | Deferred: a compact `required \| max_reps \| max_len \| type` table per (version, segment, field) next to `routing_tables.hpp`, walked after `parse()`; `ParseOptions` flag + `validation` counter group; off by default | CAP-008, REQ-056 | deferred until the hl7 spec YAML is updated | deferred (CAP-008 childless) |
| R16 | Docs and items | Re-word stale docs (ARCHITECTURE, PROFILES, HL7CORE_PY, about 18 docs naming old paths); apply GLOSSARY renames (ISS-200); re-word ISS-207, 182, 184, 202, 203; `docs/API_REVIEW.pdf` generated (gitignore) | ISS-200, 207, 010 | agreed | not started (step 11). Also item status drift (N13): ISS-203, 208, 212, 213, 215, 222-231 `accepted` though landed; ISS-202 superseded by ISS-234 (Q11) |
| R17 | Framing and the C ABI as a wrapper | framing (`RecordSplitter`, `split_spans`) in core/parse/framing; C ABI keeps `hl7c_split_buffer` as a forwarder, drops `hl7c_session_add_buffer`; `MappedFile` to tools; cabi holds no logic; a lint enforces it | ISS-207, 208 | agreed: C ABI is a wrapper only | partly: `add_buffer` dropped (4b8ba2e). `split_spans` moved to core `split_buffer` (ISS-309). Left: `check_bindings`, `store` in c_api.cpp (move bind validation into `PlanExtractor`, CON-010); `MappedFile` in core; no lint (step 9) |
| R18 | Legacy record layouts | Drop the five legacy records: 12 -> 7 | ISS-208, REQ-056 | agreed | done 4b8ba2e |
| R19 | Compat layer | None left after R3 and golden files; compat.py to eval/tests/python | ISS-203 (retired) | agreed | done in substance (no golden files: ISS-203 retired); tests/hl7lite (18 files) still run via compat (R26) |
| R20 | Persistence | DES-008 restated; schemagen keeps the DDL emitters (tools/pipeline/ddl); `tools/pipeline` = Python `hl7core.pipeline` (file(s) -> Session -> Parquet / HDF5 / TSDB, CLI `hl7core-pipeline`); no writers in libhl7core; ISS-009 retired | DES-008, CAP-003/004/007, ISS-009 | agreed (DDL for rapids and TSDB). Decided (owner Q7, 2026-11-14): code part "deferred: out of scope A" (TODO.md plan outline: "File/DB output is out of scope for A"); DDL emitters stay until step 10 | items done (ISS-209, ec28bc8); code not started |
| R21 | Build targets | Five: `libhl7core`, `libhl7core-c`, the Python package, `hl7core_testing`, eval/benches executables; `_bench` gated by `HL7CORE_BUILD_BENCH`; the wheel ships neither `hl7core/bench` nor `hl7core/testing` | REQ-069 | agreed | not started: `hl7core_c` static only (no shared `libhl7core-c`); `_bench` always built; wheel ships both subpackages (N11) |
| R22 | Message kinds vs records | "Kind" = message kind only; output layouts are records: YAML `output:` -> `record:`, `hl7c_kind*` -> `hl7c_record*` (except `hl7c_kind_info`, fields `record` / `record_id`), `kind_names` -> `record_names`, `KindBatch` -> a record-named class | ISS-191, 200, 208 | agreed | done 4b8ba2e (C, Python: `Records`); C++ leftover `KindSpec::output` (N4, R28) |
| R23 | Python glue and whether a C ABI is needed | Measure pybind11, nanobind, cffi over the C ABI; keep the C ABI unless (a) Python is the only non-C++ consumer, (b) rapids uses the core's compiler and library, (c) compiled glue is materially faster; otherwise every binding is a C ABI client (no C++ bypass; `_bench` becomes a C++ executable) | DES-008, REQ-068, REQ-069 | 2026-11-07: keep pybind11 over the C ABI for now, revisit nanobind later. Decided (owner Q5, 2026-11-14): `_bench` binds C++ directly, against CON-011: CON-011 stays; rewrite `_bench` over the C ABI | decided (ISS-219, a593d6c) |
| R24 | SIMD tier parity (5.4.1) | Every tiered kernel has scalar, SSE2, SSE4 and AVX2 implementations selected per call by one `SimdTier` template parameter, one parity test per kernel; add an `x86-64-v2` preset; fix `kBuildTier`; the consolidated token splitter written once with all tiers. Selection per kernel and per ISA level by a `kernel_bench`, results fixing a checked-in per-kernel table `{v2, v3}`, re-measured when a kernel changes | R14, CON-007, REQ-065 | agreed 2026-11-07; SSE4.1/4.2 + SSSE3 tier required; one machine for now. Decided (owner Q4, 2026-11-14): a table measured on one machine is a tuned literal (AGENTS rule 2): CPUID picks the highest compiled tier at load by default; a per-kernel override only when `kernel_bench` shows a consistent loss on >= 2 machines, with provenance; window sizes become template parameters (N18) | in progress: per-call `SimdTier` on every tiered kernel with parity tests, `kBuildTier` fixed (ISS-307, ISS-210, 2026-11-17); `kernel_bench` built with its `--check` parity ctest (ISS-220, 2026-11-17; a measurement record, the per-kernel selection table moves to R14, owner 2026-11-17); open: the measured record (docs/KERNEL_SELECTION.md, release v3 + an x86-64-v2 release configure, quiet machine), SSE4 tiers; the x86-64-v2 preset exists (ISS-308) |
| R25 | Data-type parity (5.4.2) | One behaviour per HL7 type, defined in `engine_policy.yaml`, executed by one row builder (R2); per-type conformance fixtures run at all three layers (R26). Rules: `""` -> null everywhere; OBX-5 routed by OBX-2 everywhere; separators from the message; escapes decided once. Clean-up: `generated/field_engines.hpp` deleted (ISS-213); `u32` engine kept and given a target: `HL7C_T_UINT32 = 14` for unsigned integer NM overrides (ISS-212, 80c5885; the 2026-11-07 text "orphan `u32` removed, id 9 reserved" was wrong); `date32` and `b64` plans get engines or the targets go; `decode_sn` gets a caller or goes; Python reassembles dt/dec/cmp/code/tod in `Records` | R2, R5, REQ-056, 060, 053 | agreed 2026-11-07. Decided (owner, 2026-11-14): Python reassembly item dropped (can return as its own item if a user needs it) | mostly done: 10b957d (ISS-232), ISS-233, ISS-211 (`""` -> null), ISS-213, ISS-215 (`decode_sn` deleted), 80c5885 (ISS-212). Left: OBX-2 routing on the shipped Session (phase 2); `date32`/`b64` still engine 255 (`unbuilt_engines`, engine_policy.yaml); Python reassembly absent |
| R26 | Layer parity: tests, perf, benchmarks (5.4.3) | One fixture-driven conformance test per feature through C++, plain C and Python, sharing canonical digests; a plain-C test covering every function; an `hl7core-c` runner contestant; micro-benches for Session, `store_rows`, `RecordBatch`, recipes, profile load; Python glue micro-benches; retire tests/hl7lite with R19; move `eval/benches/tests/test_bench_*` with the harness | R19, R23, REQ-069, CAP-006 | agreed 2026-11-07 | partly: three-layer conformance exists (core/tests/conformance/conformance_test.cpp, core/tests/c/conformance_client.c, bindings/python/tests/test_conformance.py; 20 fixtures). Left: C coverage 29/46 (cover the 17 after the R9 drops), `hl7core-c` contestant, Python micro-benches, retire tests/hl7lite, move `eval/benches/tests/test_bench_*` |
| R27 | Split extract.cpp (N15) | extract.cpp is 2106 lines (3x since 1dc1fb4): split into store program, time/dt, dictionaries/extras, row metadata, at step 10 | ISS-207 | - | agreed (owner Q12, 2026-11-14): at step 10 |
| R28 | Placement and naming leftovers | N1: coding reader, `Sha256`, `MappedFile` out of libhl7core until a run-time consumer exists (or record them as planned run-time API, REQ-038); N2: `ExtractorReport` split from `BatchReport`; N3: `Bed*` -> `Session*` (C names before the ABI 6 freeze, C++ at 5f); N4: `KindSpec::output` -> `record`; N16: schemagen emits parsed column sources (no run-time `parse_source`); N17: remove the `NumberCount` alias with the text.hpp split | ISS-207 (N1), ISS-191 (N2-N4, N17), REQ-056 (N16) | - | agreed in part (owner 2026-11-14): N1 placement decided at step 10 (Q6); Bed* -> Session* renames, C and C++, at 5f before the ABI 6 freeze (Q10) |

### 5.3 Order

Status per step (2026-11-14) in brackets. Steps 3, 6 and 7a landed together (4b8ba2e). 5f runs before steps 8-10.

1. R1 + R20: restate the goal items, retire in-core writers. [done: ISS-209, ec28bc8]
2. R2 + R23 measurement: dispatch overhead, Session vs Extractor, binding glue. [done: a593d6c, ISS-217..221]
3. R3 + R18 + R19 + R9 + R22: deletions and renames in one ABI 6 batch (ISS-208). [done 4b8ba2e; N5, N6 done ISS-287]
4. R4 + R5: reports and generated tables. [done 99c01f2]
5. R2 implementation and R10. [partly; HELD until this document is reviewed: 5.0-5e phase 1 done; phase-2 gate + switch, 5f
   (ISS-235), S5 items ISS-261/262/264/265 left; R10 re-decide Q2]
6. R6 + R7 + R13: loader split, DSL shrink, dead code. [done 4b8ba2e; leftovers done: examples to the profile tool (ISS-286), `list_push_i16` (ISS-285)]
7. R8, R11, R12: tool code out of the library, binding slimming. [7a done 4b8ba2e; 7b done; close-out ISS-246 done: Python A/B gate passed after ISS-294 (head/base g1 1.013-1.020, g100 1.025-1.042, full-rows 1.002-1.021)]
8. R14 + R24: multi-versioned kernels, `simd/` header, x86-64-v3 baseline plus an x86-64-v2 preset (the 2026-11-07 text "v2
   baseline" was wrong: R14 decided v3); token splitter consolidation; text.hpp split; `NumberStats` to eval/perf. [not started]
9. R17 + R21: framing in core, cabi lint, build targets. [not started]
10. Directory move (ISS-207), after the deletions; R27 and R28 placements; N10 rename. [not started]
11. R16: docs and item re-wording (ISS-200, ISS-010). [not started]
12. R15 when the hl7 spec YAML is updated. [waits]

R24-R26 run alongside: R26's three-layer suite exists (built before step 3); R25 landed with step 5d; R24 lands with step 8.

### 5.4 Parity assessment (2026-11-07, annotated 2026-11-14)

Evidence of 2026-11-07: two read-only surveys, spot-checked by the lead. 2026-11-14 annotations are marked [2026-11-14].

#### 5.4.1 SIMD tiers

Build default `-march=x86-64-v3` (every build type; ISS-291); presets scalar (FORCE_SCALAR) and sse2; no v2 preset; no kernel has an
SSE4/SSSE3 tier. [2026-11-14: unchanged; `kBuildTier` (engine.hpp) still unfixed, ISS-210.] [2026-11-17, ISS-307: every tiered
kernel takes `SimdTier T` (kernels/simd.hpp: `SimdTier`, `kMaxTier`, `pick`, a tier set per kernel); a forced tier the kernel lacks
runs its highest tier below it and warns at compile time; `detail::Scan` is an alias of `SimdTier`; `kBuildTier` removed, ISS-210 fixed.]

| Kernel | Scalar | SSE2 | SSE4 | AVX2 | Tier chosen | Parity test |
|---|---|---|---|---|---|---|
| message delimiter scan `parse_impl` (message.cpp) | yes | yes | - | yes | per call (`Scan`) | message_test, fuzz_test over `Scan` |
| `valid_utf8` (batch.cpp) | yes | yes | - | yes (tail via SSE2) | per call | batch_test |
| `for_each_split` / `split_mask` (kernels/split.hpp) | yes | yes | - | yes | per call (`SimdTier`) | text_test, every tier vs scalar |
| f64 `number_walk` (text.hpp) | yes | yes (w16) | - | yes (w32, lock) | per call (`NumWin`) | simd_parity_test, number_stats_test |
| `decode_ints` (engines/ints.hpp) | yes | **missing, clamps to scalar** | - | yes | per call (`SimdTier`) | decode_ints_test, every tier vs scalar |
| `decode_floats` F32 (engines/f32.hpp) | yes | **missing, clamps to scalar** | - | yes | per call (`SimdTier`) | decode_floats_test (every tier vs scalar, marked too), tiny_fields_test |
| `detail::find_boundary` (framing.cpp since ISS-309; RecordSplitter's one body) | yes | **missing, clamps to scalar** | - | yes | per call (`SimdTier`) | corpus_test terminator soup and every misalignment 0..31, every tier vs scalar (ISS-307, ISS-216) |
| slicer `delim_mask16` (slicer.hpp) | yes | yes | - | **missing, AVX2 uses SSE2** | per call (`SimdTier`) | slicer_test, every tier vs scalar |
| bed `sample_tokens` (bed_rows.cpp; gone at 5f) | yes | yes | - | **missing, AVX2 uses SSE2** | per build | none needed: the product kernel was deleted at 5f; only a frozen bench copy remains (ISS-216 closed) |
| bench_c scan (scan.cpp) | yes | yes | - | - | per build | bench only |

Findings: (a) `kBuildTier` reports sse2 whenever `HL7CORE_NUMBER_WINDOW` is set, so `IntEngine` and `F32` advertise an SSE2 tier
that runs scalar code. (b) Scalar-only splitters on the hot path: `each_token` (extract.cpp), `for_each_token_at` (engine.hpp),
bed_rows OBX-5 loops. (c) Per-call tier forcing exists for three kernels; the others only via three presets
(`tools/test_matrix.sh`). (d) No ISA error. (e) MSVC gets the SIMD message scan but scalar numbers (`__BYTE_ORDER__` gate).
(f) The highest compiled tier is always used. Plan: R24 (re-decide Q4).

#### 5.4.2 Data types

Type-to-plan mapping: tools/data/engine_policy.yaml -> generated/routing_tables.hpp; OBX-5 routed by OBX-2 (`obx5_plan`).
[2026-11-14: Legacy column removed (4b8ba2e); "Session (shipped)" is `BedRowBuilder`; the step-5e `Session` follows the Extractor
column.]

| HL7 type | Engine (engine.hpp) | Extractor | Session (shipped) | C ABI storage | Python |
|---|---|---|---|---|---|
| NM | `F32` (`nm_f32`); overrides `F64`, I16/I32, **U32** (ISS-212), `Dec`, `I64` | by plan or OBX-2 | first token as float **regardless of OBX-2**; else `value_text` | FLOAT32 / FLOAT64 / INT* / UINT32 / dec | numpy dtype |
| NA / MA / NR | `F32` list (`na_f32`) | list; bad tokens to extras | waveform when OBX-2 == `sample_value_type`; NaN placeholders | LIST<FLOAT32> | `list_column` |
| SN | `Cmp` + `F32` (`sn_cmp`); SN.3 code table (ISS-232); `decode_sn` deleted (ISS-215) | comparator + num1 + separator + num2 | `<` token is bad; null + `value_text` | u8 + f32 + u8 + f32 | raw columns; names via `sn_*_names()` |
| SI | U16 (`si_u16`) | yes | text | UINT16 | uint16 |
| DT / DTM / TS | `DtEngine` via `TimeParser` (DES-049 fold rules) | precision + zone columns | `time()` on comp 1, fold resolve | TIMESTAMP_NS (+ u8 prec + i16 zone in Extractor) | int64 / `_time_out` |
| TM | `Tod` | yes | **not handled** | INT64 + u8 + i16 | raw int64 |
| MO / CP | `Dec` | yes; > 18 digits keeps text | n/a | INT64 + INT8 | two raw columns |
| ID / IS / CE / CWE / CNE | `CodeEngine` where a table exists | yes | OBX-3 via recipe cache; OBX-5 CWE -> float bad + text | u8/u16 + STRING, DICT_* | ints + `dictionary_text` |
| ST / TX / FT / HD / PL / XPN | none | extras or text items | raw text | STRING / EXTRAS | strings |
| `""` null | - | null, counted `empty` (ISS-211) | null (`nul`) | - | - |
| escapes | `unescape` test-only (core/tests/text_helpers.hpp) | raw | raw | raw | raw |

Engines and plans [2026-11-14]: `u32` has a plan target and C type (`HL7C_T_UINT32`); `date32` and `b64` plans still have no engine
(id 255, `unbuilt_engines` in engine_policy.yaml); `field_engines.hpp` deleted (ISS-213). Plan: R25.

#### 5.4.3 Tests, profiling and benchmarks by layer

[2026-11-14 recount] C++: 33 `*_test.cpp` files in core/tests (about 450 `TEST_CASE`s), plus core/tests/conformance
(conformance_test.cpp), ctest tools (abi_surface, abi compat baselines abi5 and abi6, schemagen cases, `c_abi_<record>_<seed>` byte
parity). C: core/tests/c/c_abi_test.c + conformance_client.c call 29 of 46 functions (uncovered: section 1.1, "no C test").
Conformance fixtures: 20, run at all three layers. Python: 44 tests in bindings/python/tests, 44 in tests/hl7core_py, 221 in
tests/hl7lite (18 files, via compat), about 310 in 23 `eval/benches/tests/test_bench_*` files (incl. the untracked test_bench_gate_ab.py).
Micro-benches: 8 files in core/bench, C++ only. The runner `hl7core_runner` calls C++ directly; no Python micro-benchmarks.

The feature-by-layer table of 2026-11-07 is not re-verified row by row; rows changed since then:

| Feature | C++ | C ABI | Python | Micro-bench | Cross-library | Perf tool |
|---|---|---|---|---|---|---|
| per-type conformance (R25 matrix) | conformance_test | conformance_client.c | test_conformance | - | - | - |
| PlanExtractor store / extras / dictionaries / row metadata | extract, e2e, conformance | conformance_client.c (`clear_dictionaries`, `store`, `counter` uncovered) | test_extract, test_e2e | dispatch_bench | extract, extract-bed | - |
| Session add / take / counters / outcomes | bed_rows_test, session_diff_test | conformance_client.c (`add`, `reset_stream`, `reset_report`, `set_debug_log` uncovered) | test_session | dispatch_bench (OBX-5 only) | full, full-take, `--new-session` (C++ only) | perf_stage.sh, eval/benches/gate_ab.py |
| Profile load / validation | profile, profile_tool, json | load only (`name`, `zone`, `fixed_offset`, `kind*` uncovered) | load_profile errors | - | - | profile_parity.py |
| legacy rows | removed (4b8ba2e) | removed | removed | - | - | - |

Findings: the C ABI is still the least-tested layer (17 functions without a C test); no benchmark runs through `hl7c_*`; no Python
micro-benchmarks. Plan: R26.

#### 5.4.4 Defects to register (frugal-capture, owner approves)

1. `kBuildTier` overstates the tier for `IntEngine` and `F32`. [fixed 2026-11-17, ISS-210: `EngineCaps::simd` is the kernel's default tier]
2. Extractor had no `""` null rule. [resolved, step 5d, ISS-211]
3. Session decodes OBX-5 as float regardless of OBX-2; SN, TS, TM, CWE values become bad + text. [open on the shipped
   `BedRowBuilder`; fixed in the step-5e `Session`; closes at the phase-2 switch]
4. Orphans: `u32` engine; `date32`, `b64` plans. [partly: `u32` has a target (ISS-212); `date32`, `b64` still engine 255]
5. `generated/field_engines.hpp` stale. [resolved: deleted, ISS-213]
6. `hl7c_rows_error_name` untested; `hl7c_batch_create` untested from C and Python. [resolved: rows gone; `hl7c_batch_create` has a C
   test; untested from Python, which does not call it]
7. `decode_sn` and `unescape` have no product caller. [resolved: `decode_sn` deleted, `unescape` test-only; ISS-215]
8. Legacy rows hard-code `~ ^ &` and re-render timestamps. [resolved: removed, 4b8ba2e]
9. `sample_tokens` and `RecordSplitter::find_boundary` have no tier parity test. [done, ISS-216: find_boundary parity in ISS-307 plus a misalignment test (6496a81); `sample_tokens` deleted at 5f]

#### 5.4.5 Step 2 measurements (agent-run 2026-11-07, i7-11850H under WSL2, `taskset -c 2`, loaded machine)

Historical; unchanged. Details: `.frugal/plans/night/iss-217.md`, `iss-218.md`, `iss-219.md`; corpus `eval/benches/gen_synth_corpus.py` (ISS-221).

| Bench | Result | Reading |
|---|---|---|
| ISS-217 dispatch_bench | vitals ns/OBX: direct 102.8, engine without lookup 87.7, routed uncached 107.3 (+4%, +18% in a second run), routed cached 100.5 (-2%), `PlanExtractor::obx5` cache 89.1 (-13%); waveform ns/sample: direct 5.37, routed 4.6-4.8; full `store_rows` 30x (vitals) / 4.4x (waveform) direct | The 5% rule holds when the plan lookup is cached; the engine is faster than Session's hand loops. (c) is extras pushes, timestamp parsing and per-row re-stores, not dispatch. Design gap: OBX-5 dual binding by OBX-2 |
| ISS-218 runner `--extract-bed` | mixed corpus: `full-take` 24-27k msg/s (g1), 64k (g100); `extract --extract-bed` 9-10k; `extract --eq` 200k | End to end the extractor was 2.5-6.5x slower than Session (about 67 extras pushes per message). R2 needed string targets, no per-row re-store, OBX-5 dual binding |
| ISS-219 glue_bench (`eval/benches/glue/`) | overhead per message over C (g1/g100): pybind11 0.46/0.10 us, nanobind 0.23/0.14 us, cffi 1.95/2.49 us; `take()` ms/call nanobind 0.60 vs pybind11 0.87 | Compiled glue wins; cffi pays for a Python loop over `add` (fixed by `hl7c_session_add_many`). `hl7core_c` static only; would export 656 internal symbols without hidden visibility |

R2 decision (owner, 2026-11-07): accepted; step 5 proceeds as a design (`.frugal/plans/session-on-planextractor.md`). R23 (owner,
2026-11-07): stay on pybind11 over the C ABI, revisit nanobind later.

---

## 6. Owner decisions (2026-11-14)

The owner answered Q1-Q12 and the R25 question on 2026-11-14; the rows above carry "Decided (owner Qn, 2026-11-14)".

| Q | Question | Decision | Rows |
|---|---|---|---|
| Q1 | When does ABI 6 freeze? | At the phase-2 switch + the R10 decision; apply N5, N6 and the N3 renames before it | 1.1, R9, 4.1 |
| Q2 | R10: keep the extractor handle public? | Yes; scopes/siblings later as additive calls | R10, 0, 1.4 |
| Q3 | R9 target | "No superseded or test-only calls at release": drop `hl7c_extractor_report`, `store_message`, `store_rows` (and `hl7c_report`): 46 -> 43 | R9, 1.1, 3, 4.1 |
| Q4 | R14/R24 kernel selection | CPUID picks the highest compiled tier at load; a per-kernel override only when measured on >= 2 machines, with provenance; window sizes as template parameters (N18) | R14, R24 |
| Q5 | CON-011 vs `_bench` | CON-011 stays as written; rewrite `_bench` over the C ABI (not the recommendation to amend CON-011) | R23, 1.1a |
| Q6 | N1: coding reader, `Sha256`, `MappedFile` in libhl7core | Decide at step 10 | R28, R8, 1.3 |
| Q7 | R20 code part | Deferred: out of scope A; DDL emitters stay until step 10 | R20, 1.5 |
| Q8 | Symbol names instead of line numbers | Yes (applied in this document) | 1, 2 |
| Q9 | R2 line target ("1340 -> 400") | Keep as an aspiration, not a gate | R2 |
| Q10 | N3: `Bed*` -> `Session*` | C and C++ names together at 5f (before the ABI 6 freeze, Q1) | R28, 1.1, 3 |
| Q11 | Item status drift (N13), S5- retitles (N9) | Yes, one frugal pass (N9 retitles done bb6b1d0; N13 done 2026-11-14: ISS-208, 212, 213, 215, 217-219, 221-231 implemented; ISS-203 retired; ISS-202 stays accepted (it is the step 5 umbrella, not superseded)) | R16 |
| Q12 | R27 split extract.cpp | Yes, at step 10 | R27 |
| - | R25 Python reassembly of dt/dec/cmp/code/tod | Dropped | R25 |
