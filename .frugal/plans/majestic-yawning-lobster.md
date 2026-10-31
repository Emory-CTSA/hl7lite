# Plan: hl7lite v2 — C++ HL7 core, declarative vendor/site profiles, portable record schema

## Context
hl7lite is ~3.6k lines of Python/Cython. The review (`docs/REVIEW.md`: 8 high, 16 med, 4 low, 14 optimizations) shows the
structure itself is the problem:
- vendor/site knowledge is hard-coded across `hl7_extractor_common.py`, `hl7_extractor_obx.py`, `hl7_waveform.py`, `hl7_ds.py`;
- per-message cost is dominated by Python split cascades and one `str` per waveform sample;
- there are no lab (ORU/OBR/OBX/NTE, LOINC) paths and `HierarchicalMessage` drops EVN/PV2/DG1;
- the output schema is inconsistent (`pat_fn` vs `first_name`, etc.).

Goal (user-approved direction): a rewrite, parsing-focused, that handles waveform, vitals, alarm, ADT and (soon) lab messages; is
rapids-compatible; and whose immediate deliverable is **record serialization/deserialization with programming-language
portability** to a relational DB, a time-series DB, Parquet and HDF5. User chose: clean break (thin deprecated shim only),
typed records + C++ core with Python and other bindings, declarative mapping files + small plugin hooks, and **core library
only for now** (no rapids sink adapter yet, but the API must be shaped for one).

Rapids facts that constrain this (from exploration): rapids is C++20 / CMake>=3.25 / pybind11 / Catch2 3 / fmt>=10 / yaml-cpp / zstd,
Ubuntu 24.04. It stores raw HL7 as opaque WAL payloads and has **no** parser, task registry, or waveform/vitals/alarm schema
(only `WalRecord`, `TsdbWriter`, and a Python callback sink with `rec.payload` bytes). So hl7lite v2 plugs in as a library the
future sink calls with `payload` bytes, and it owns the parsed-record schema.

## Architecture (recommended)

```
bytes (MLLP-unframed HL7 v2) ──► hl7core::Parser (zero-copy, string_view tokenizer)
   ──► Message (segment index, lazy fields) ──► Profile (YAML: vendor/site rules + plugin hooks)
   ──► typed Records (+ extras) ──► C ABI / canonical interchange form ──► per-binding writers (Parquet/HDF5/SQL/JSON)
```

1. **`hl7core` (C++20, no required third-party deps beyond fmt + yaml-cpp)**
   - Tokenizer: single pass over the buffer, honours MSH-declared separators and escapes, yields `string_view` segment/field
     tables; no per-field heap strings. Waveform OBX.5 parsed straight into a typed sample buffer (int16/int32/float).
   - Message layer: all segments retained generically (fixes EVN/PV2/DG1 loss), typed accessors for the segments we care about.
   - Errors are values (`Status` + position), never exceptions across the API; a bad message yields a quarantine record
     (`raw`, `error`, `offset`) instead of aborting a batch.
2. **Typed records (one per kind, versioned):** `AdtEvent`, `WaveformSegment`, `NumericSample`, `Alarm`, `LabResult`, plus
   `PatientContext` / `Location` shared by all. Waveform samples are contiguous arrays + `pd_samp_ms`/`nsamp`. Lab: one row per
   OBX (fixes R-22 overwrite), with OBX.8/11/14, OBR.7/14/22, specimen, LOINC/local code, NTE linked.
3. **Portable schema as single source of truth:** `schema/*.yaml` (field name, logical type, nullability, unit, time zone,
   missing-value semantics, version). Generators emit: C++ structs, Arrow schemas, SQL DDL (Postgres/Scylla CQL flavours),
   Parquet and HDF5 layout descriptors. Missing values are explicit nulls everywhere (no sentinel magic like INT64_MIN/NaT/"").
   Cross-language contract = (a) the schema files, (b) a plain **C ABI** (`hl7core_c.h`: opaque handles, struct-of-arrays
   accessors with pointer+length, explicit null bitmaps, caller-visible ownership), and (c) a cross-language **conformance
   suite** (below). **File writing is delegated to each binding** using its language's native libraries (pyarrow/fastparquet,
   h5py, R arrow, etc.); the core does not write Parquet/HDF5. Arrow C Data Interface export is an optional later convenience
   for zero-copy handoff to Arrow-based consumers, not part of the contract.
4. **Round-trip across languages:** the core defines a canonical *record interchange form* (schema-driven, deterministic
   field order, explicit nulls, `extras` as a typed list column) with a reference reader/writer in C++ and one per binding.
   Conformance suite: a fixed set of synthetic fixtures -> records serialized by language A (Parquet, HDF5, SQL rows, JSON
   lines) -> read by language B -> compare against a canonical digest; run all pairs (C++, Python, plus one more, e.g. R or
   Java, chosen later). Raw-HL7 passthrough stays in rapids' `messages` table.
5. **Profiles (declarative, YAML, layered):** `profiles/base`, `profiles/vendor/{ge_carescape,ge_unity,philips,...}`,
   `profiles/site/emory`, with a site overlay path at runtime. Contents:
   - code maps: CAPSULE/MDC/local OBX.3 → standard code (MDC / LOINC) + semantic name + channel type + canonical unit;
   - PID code tables per vendor (replaces `_pid_codes`, fixes the key/typo/swap bugs R-21);
   - PV1.3 shape rules (component count/marker → parser) and bed/unit/hospital canonicalization, wildcard rules, special cases
     (replaces `emory/bed_location_mappings.json` + `_extract_bed_id_*`);
   - timezone policy (no process-global `TZ`; per-profile zone, explicit offset repair rules);
   - OBR.4 → message-kind dispatch (waveform/vitals/alarm/lab).
   Plugin hooks (C++ interface, Python callable via binding) only for logic that can't be declarative; loaded by name from the
   profile. Profile validation tool (`hl7core profile check`) catches unknown codes, overlapping rules, bad regexes.
6. **Bindings:** pybind11 (matches rapids) exposing `parse(payload, profile) -> Result`, batch → numpy arrays zero-copy
   (Arrow handoff optional, later); stable C ABI shim (`hl7core_c.h`) for other languages. Old `hl7lite.read_hl7_file` etc. become a thin deprecated
   shim over the new core, removed after downstream migrates.
7. **Rapids-readiness (design only now):** thread-safe immutable `Profile`, per-thread `Parser`, `parse_batch(span<Payload>)`,
   quarantine sink interface matching rapids' drop/`lowest_dropped_seq` semantics. The sink adapter itself is a later phase.

## Extensibility and lossless round-trip (design requirements)
- **Message kinds are registered, not hard-coded.** A `KindHandler` interface (`matches(Message, Profile) -> bool`,
  `extract(Message, Profile) -> Records`) plus a registry; built-in kinds (ADT, vitals, alarm, waveform, lab) use the same
  interface as third-party ones. Dispatch rules (MSH.9 / OBR.4 / profile predicates) live in the profile, so adding a kind (e.g.
  ORM, MDM, VXU) is a handler + schema file + profile rule, with no change to the tokenizer or serializers. Handlers can be C++
  or a Python callable via the binding.
- **Extra data is first-class.** Every record carries `extras`: segments/fields the handler did not map, kept as
  `(segment, set_id, field, repetition, component, subcomponent) -> raw bytes` (compact, positional), plus unmapped OBX/NTE rows.
  Nothing present in the input is dropped silently; unknown segments and Z-segments are retained verbatim.
- **Round-trip contract, two levels:**
  1. *Lossless (L1):* `Message` (generic tokenized form, offsets + separators + escapes preserved) re-serializes
     byte-identical to the input for well-formed messages (modulo a documented normalization of segment terminators).
  2. *Semantic (L2):* typed records + `extras` + a `source_ref` (control id, MSH time, raw-offset) reconstruct a message that
     re-parses to identical records. Tests: `parse -> records -> serialize -> deserialize -> records` equality for every
     serializer (Parquet/HDF5/SQL/JSON), and `bytes -> parse -> emit HL7 -> bytes` (L1) over the fixture corpus plus fuzz.
- Schema versioning: each record kind has `schema_version`; the schema generators emit additive-compatible evolution rules
  (new nullable columns only), and `extras` is stored as a nested/JSON-like column so new fields need no DDL change.

## Test corpus format and PHI-safe command-line tooling (user-run, no LLM)
- **Corpus format:** text files; each HL7 record uses `\r` between segments; records are separated by `\r\n\r\n` or `\n\n`
  (a blank line). The corpus reader is a streaming splitter (mmap, no whole-file copies), tolerant of either separator and
  of a trailing partial record, and reports record counts by separator type. Also accepts MLLP-framed input.
- **PHI never enters the repo or an LLM session.** The user holds the real corpus outside the repo and runs everything
  from the command line. I build and test the tools on synthetic data only; I will not read, open or ask for PHI files, and
  nothing in the repo may default to a path containing them (paths come from CLI args/env only).
- **CLIs (built from the core, no Python needed to run):**
  - `hl7core-check CORPUS...`: parse + profile + extract + L1/L2 round-trip; prints a summary only.
  - `hl7core-bench CORPUS...`: tokenize / extract / full-record timings per message class, throughput, p50/p99, peak RSS,
    allocations, thread scaling; optional comparison runners for the other contestants on the same corpus.
  - `hl7core-profile-check PROFILE`: validates profile files.
- **Output contract (scrubbed by construction):** reports contain only counts, sizes, timings, histograms, enums and
  identifiers that are not patient data: message/record index, byte offset, segment name, field position, error code, kind,
  profile rule id, schema version. **Never** field values, free text, names, ids, dates of service or raw bytes: error
  objects carry codes + positions and never a message excerpt; logging is level-gated and value-free; failures are located
  by record index + offset so the user can inspect the record themselves. Cardinalities may be reported only as counts
  (distinct-value counts are opt-in and bucketed). JSON + human table output, writable to a file the user can share.
- **Enforced by tests:** a canary test feeds synthetic messages containing unique marker strings in every field and
  asserts the markers never appear in stdout, stderr, reports, exception text, quarantine summaries or crash/assert
  messages (also under malformed input and fuzz). The report schema is a whitelist; adding a field requires updating it.
- **Quarantine records** (raw bytes for unparsable messages) are an *output* of the library for rapids use and contain raw
  data by design; the CLIs write them only when `--quarantine-dir` is passed explicitly, and never summarize them.

## Prior art (open-source parsers) and benchmark plan
Survey so far (web search, not yet verified against source; the landscape for C/C++ is thin):
- **C/C++:** only `cygnus718/HL7Parser` surfaced (tiny: 4 stars, no license/benchmark/API docs on its page) and a 2016 Auriga
  C++ library (hosting/license unconfirmed). **No mature, maintained, zero-copy C/C++ HL7 v2 parser was found**, which supports
  writing `hl7core` rather than adopting one. Action: a manual GitHub code search (language C/C++, "hl7") in P0b before
  closing this.
- **Other languages (benchmark references, not adoption candidates):** HAPI HL7v2 (Java, de-facto reference; heavy object
  model), Rust crates `hl7-parser` (Apache-2.0), `hl7-2`, `hl7v2`; Python `hl7` (python-hl7) and `hl7apy`; Go parsers (to be
  identified). No published head-to-head messages/s numbers exist; the only throughput claim found was a Dart package's
  self-reported "490K+ msg/s" with no hardware or message size, which is not comparable.
- **Therefore we measure.** P0b builds one benchmark harness with a shared synthetic corpus and identical tasks:
  (a) tokenize only, (b) tokenize + extract PID/PV1/OBR/OBX values, (c) full typed-record extraction (our code only);
  across message classes: small ADT (~1 KB), vitals ORU (~5-20 KB), waveform ORU (~50-200 KB, sizes to be taken from the
  synthetic fixtures), lab ORU (~2-5 KB). Metrics: messages/s, MB/s, p50/p99 latency, peak RSS, allocations/message
  (heaptrack/`/usr/bin/time -v`), single-thread and N-thread scaling (N from `hardware_concurrency`, not a tuned literal).
  Contestants: current hl7lite (Python+Cython), python-hl7, hl7apy, HAPI (JVM warm), Rust `hl7-parser`, `cygnus718/HL7Parser`
  (if it builds), and `hl7core` as it develops. Results land in `docs/BENCHMARKS.md` with machine info.

## Performance estimate (hypotheses from the design, to be confirmed by P0b/P2 measurements)
- Current Python: dominated by `str.split` cascades, one Python `str` per waveform sample, per-row `parse_time` (3-4x), vitals
  double-built (O-05), whole-file read + 2 copies. Expect hundreds to low thousands of small messages/s/core, and waveform
  messages in the tens of ms each; memory several x the message size (nested lists of str). **Baseline to be measured, not
  assumed.**
- `hl7core` target: tokenizing is memchr-style delimiter scan (GB/s class); waveform OBX.5 integer parsing is `from_chars`-style
  (hundreds of MB/s). Estimated cost for a 100 KB waveform message: ~0.1-0.5 ms single-core including index build and sample
  decode; ~1-3 us for a 1 KB ADT. Footprint: one input buffer + ~(segments+fields) x 8-16 B index + sample arrays at native
  width (2-4 B/sample vs ~50+ B per Python str). Expected speedup vs current Python: roughly 20-100x throughput and 5-20x
  lower memory. These are design estimates only; acceptance criterion is measured >=10x throughput and >=5x lower peak RSS on
  waveform messages, otherwise revisit the design.

## Phases (each ends with tests green; I never commit)
- **P0 — Safety net (Python, before rewrite):** fix packaging/test infra so the suite runs (R-03 version/deps, `test_bed_id.py`
  collection, EVN); capture synthetic golden fixtures (waveform, vitals, alarm, ADT, plus a hand-built lab message) and golden
  outputs from the current code where correct. **Only synthetic data; scrub/inspect the PHI-like comments in
  `hl7_extractor_common.py:29-38` first (user check).**
- **P0b — Baseline and competitor benchmark (first executed step):** synthetic corpus generator (parametrized sizes, with
  extras/Z-segments/escapes, in the `\r` + blank-line corpus format), benchmark harness and scrubbed-report schema per the
  sections above. I run it on synthetic data only and measure the current Python first, then the competitors; **the user runs
  the same commands on the PHI corpus and shares only the scrubbed reports.** Finish the C/C++ survey; write
  `docs/BENCHMARKS.md` (synthetic results only). Go/no-go: confirms the "build hl7core" decision and sets numeric targets.
- **P1 — Schema + records:** schema YAML, generators (C++ structs, SQL DDL, Parquet/HDF5 layout descriptors), C++ record
  structs, C ABI skeleton, Python binding skeleton.
- **P2 — Tokenizer/message core:** string_view tokenizer, separators/escapes, generic segments, error-as-value; fuzz + property
  tests; benchmark vs current Python (target: order-of-magnitude on waveform messages; derive thread counts from
  `hardware_concurrency`, no tuned literals).
- **P3 — Profiles:** loader, layering, validation; port Emory + vendor rules from the code into YAML; plugin hook ABI. Parity
  tests against P0 goldens for bed/unit canonicalization and code mapping.
- **P4 — Kind handlers + registry:** ADT, vitals, alarm, waveform (parity with P0 goldens), then lab (new), all through the
  extensible `KindHandler` registry with `extras` capture; an example third-party kind (e.g. ORM or a Z-segment-only message)
  proves extensibility; L1/L2 round-trip tests.
- **M5 — Interchange + binding writers:** canonical record interchange form + C ABI; Parquet/HDF5/SQL/JSON writers and readers
  in the Python binding (core writes no files); cross-language conformance suite (C++, Python, plus one more language).
- **M6 — Shim + docs:** deprecated Python shim, update `docs/` (ARCHITECTURE, DESIGN, TESTING), migration note.
- **Later (separate plan):** rapids sink adapter (`__call__`, `flush`, `pending_count`, `lowest_dropped_seq`), tsdb tables.

## Build/test conventions (aligned with rapids)
C++20, CMake>=3.25, Ninja, pybind11, Catch2 3, fmt>=10, yaml-cpp; Python wheels via scikit-build-core; ctest + pytest;
`frugal test`/`frugal select` for impacted-test runs. New optional deps (Arrow C++/Parquet, HDF5) are CMake features, off by
default so rapids can embed `hl7core` without them.

## Existing code to reuse
`hl7lite/hl7_waveform.py:channel_to_type` (code→type table, becomes base profile data); `emory/bed_location_mappings.json`
(→ site profile); `hl7_extractor_obx.py:_pid_codes`/`extract_signal_name`; `hl7_aecg_test.py:_verify_hl7_msg` rules;
tests under `tests/unit` as the starting spec; `docs/REVIEW.md` findings become acceptance tests.

## Trace map (to register via frugal-capture after approval; propose-and-confirm, `--by claude-code:sonnet-5-5`)
- Pending first: the 24 backfilled items (`bf-20261016-faec`) are not yet written (awaiting user yes); new items must not
  duplicate them (e.g. REQ-002 generic segments, DES-001/002 location data file).
- Proposed: OBJ "Portable HL7 → timeseries/relational ingest core"; CAP-A parse HL7 v2 (tokenizer/message); CAP-B profiles
  (vendor/site mapping); CAP-C typed records + portable schema; CAP-D serializers; CAP-E rapids integration (later). One
  `part_of` parent per item; REQs/DES per phase above; ISS items for R-01..R-08 + EVN; CON: no PHI in repo/fixtures, no
  tuned hardware literals, no process-global TZ.

## Verification
- P0: `pytest tests` collects and passes with deps installed (lz4, fastparquet); goldens recorded.
- Each phase: `ctest` + `pytest` for affected components via `frugal select`/`frugal test`; `frugal verify` at phase end;
  `frugal usage collect` then label phase.
- Parity: new core vs P0 goldens field-by-field for ADT/vitals/alarm/waveform; each REVIEW high finding has a regression test.
- Perf: benchmark script in the suite (messages/s, bytes/s, allocations) vs the Python baseline; report in `docs/`.
- Portability: write batches in C++, read in Python (pyarrow) and one other language; schema-diff check in CI.

## Risks / open items for later
- Arrow/Parquet/HDF5 as optional C++ deps vs. delegating file writing to bindings (decide in P5).
- Lab HL7 variants differ by LIS; need sample (synthetic) messages and a LOINC mapping source.
- The PHI check of the tracked comments is the user's call before any fixture work.

---

# P1 detailed plan: schema, generators, C++ records, C ABI, Python binding skeleton (ISS-005)

## Context
P0b is closed (ISS-004). The clean real-data results (`bench/results/phi_all.2.md`, 10.5 GB ADT in 88,598 files and
10.0 GB mixed in 1,440 files, 8 cores) support building `hl7core`: the C++ string_view split ceiling is 17x (ADT) and
6.5x (mixed) over hl7lite at 1 thread, and the Rust/Go/HAPI libraries are slower than hl7lite on ADT (0.4x), with Go ahead
of hl7lite only on mixed extract (1.2x at 1 thread, 1.5x at 8). Caveats: every row except the 8-thread C++ ones is a
time-budget prefix (`msgs_subset`), the C++ figure is a split lower bound and not a parser, and equivalence agreed on
everything compared (6/6 groups, 6/6 prefix checks, 0 errors). The real parser is measured in P2 against REQ-034.
P1 builds the contract layer that everything later depends on: one schema, generated artifacts, record structs, a C ABI and
a Python binding, with a cross-language proof that the C ABI returns identical data. No parser yet (P2).

## Decisions (user, 2026-10-20) and mine
- User: Python binding is a separate **scikit-build-core** package (`bindings/python`), legacy setuptools+Cython hl7lite
  untouched until M6. Generator is a **C++ tool using yaml-cpp**. Scope is **skeleton plus a canonical JSON digest**.
- Mine, to confirm at approval: generated files are **committed** under `schema/generated/` (REQ-024's acceptance),
  regenerated by a CMake target and checked by a ctest that regenerates to a temp dir and diffs; rapids can compile the
  committed files without building the generator (`HL7CORE_BUILD_SCHEMAGEN` is OFF by default for embedders).
  Timestamps are `int64` nanoseconds since the UTC epoch (rapids' `timestamp_ns`) plus a nullable `int16` source offset in
  minutes. Waveform `samples` are `list<float64>` in the logical schema now (portable and lossless for any decimal text;
  8 B per sample is still far below Python's 50+ B); packed int16/int32/float32 sample columns can be added later as
  additive columns if P2 memory targets need them.
- The generated schema JSON (`schema/generated/schema.json`) is the schema every binding reads at run time, and the C ABI
  exposes it (`hl7c_schema_json`), so bindings need no YAML parser.

## Layout (new directories; the legacy `hl7lite/`, `io_utils/`, `emory/` are not touched)
```
schema/*.yaml                  common.yaml + one per kind: adt_event, numeric_sample, waveform_segment, alarm, lab_result
schema/generated/              committed: records.hpp, hl7core_schema.h, postgres.sql, cql.cql, schema.json
                               (schema.json carries logical types and the physical Parquet/HDF5 type layout)
core/CMakeLists.txt            library hl7core (C++20, no third-party deps), hl7core_c (C ABI), options below
core/include/hl7core/          batch.hpp, canonical.hpp, fixtures.hpp, hl7core_c.h
core/src/                      batch.cpp (columnar batch), canonical.cpp, fixtures.cpp, c_api.cpp
core/tools/schemagen/          C++ generator + compat checker (yaml-cpp)
core/tests/                    Catch2 3 tests; core/tests/c/c_abi_test.c (plain C11)
bindings/python/               pyproject.toml (scikit-build-core), src/bindings.cpp (pybind11), hl7core/, tests/
CMakeLists.txt, CMakePresets.json   top level; presets add ~/.local and $CONDA_PREFIX to CMAKE_PREFIX_PATH
```
CMake follows rapids: C++20, CMake >= 3.25, Ninja, `-Wall -Wextra -Wpedantic`, Debug default, Release at `-O3
-march=${HL7CORE_MARCH:-x86-64-v3}`, options `HL7CORE_BUILD_TESTS` (ON), `HL7CORE_BUILD_SCHEMAGEN` (OFF), `HL7CORE_BUILD_PYTHON`
(OFF), `HL7CORE_ENABLE_ASAN/TSAN` (mutually exclusive). Toolchain on this machine already satisfies it: g++ 13.3, CMake
3.28, Catch2 3.5.4 and fmt (>= 10) in `~/.local`, yaml-cpp 0.8.0 in conda, pybind11 3.0.4, pyarrow 19 and fastparquet in `aecg`
(h5py is absent; only needed at M5). The core uses no fmt and no yaml-cpp, so embedding stays dependency-free.

## Schema model (`schema/*.yaml`, one source for every artifact)
- File: `schema_version`, `kind`, `record_version`, `fields: [{name, type, nullable, doc, unit?}]`, `common: [...]` included
  by reference. Logical types: `bool`, `int8/16/32/64`, `float32/64`, `string` (UTF-8), `bytes`, `timestamp_ns`, `list<T>` for a
  scalar T, and `extras` (a list of the fixed `Extra` struct: segment, set_id, field, repetition, component, subcomponent,
  raw bytes; DES-010). Missing values are nulls only (REQ-022): `nullable` fields carry a validity bit, never a sentinel.
- Shared columns on every kind (consistent names, fixing the legacy `pat_fn`/`first_name` split): `msg_time_ns`,
  `msg_tz_offset_min`, `control_id`, `hl7_type`, `profile`, `deployment`, `source_app`, `hospital`, `bed_unit`, `bed_id`,
  `bed_raw`, `patient_class`, `patient_id`, `visit_id`, `given_name`, `family_name`, `middle_initial`, `source_offset`,
  `source_length`, `extras`.
- Kind columns (from the current `hl7_ds.py` row dicts and the plan): `NumericSample` one row per OBX (`obr_start_ns`,
  `obr_end_ns`, `obx_time_ns`, `channel`, `channel_id`, `channel_type`, `value_type`, `value` double?, `value_text`, `unit`,
  `ref_range`, `abnormal_flag`); `WaveformSegment` (same time/channel columns plus `sample_period_ms`, `nsamp`, `samples`);
  `Alarm` (times, `code`, `channel_id`, `value_text`, `unit`, `ref_range`, `abnormal_flag`); `AdtEvent` (`event_code`,
  `event_time_ns`); `LabResult` one row per OBX (order id/code/name, specimen/observation/result times, code, code_system,
  name, value_type, `value_num`?, `value_text`, unit, ref_range, abnormal flag, result status, linked `notes` list<string>).
  Exact field lists are finalized in the schema files; adding columns later is additive-only.
- Evolution rules checked by `schemagen --check-compat OLD.json NEW.yaml`: new nullable columns and new kinds are allowed;
  removing, renaming, retyping or making a column non-nullable fails (REQ-024).

## Generators (`core/tools/schemagen`, C++, yaml-cpp)
Reads the YAML, validates it (unique names, known types, version rules), and writes the committed outputs above:
`records.hpp` (row structs plus a constexpr column table), `hl7core_schema.h` (C column/type enums), Postgres and CQL DDL
(one table per kind; lists as arrays/`list<>`, extras as a child table or JSON column), and `schema.json` (columns, logical
types, nullability, and each column's physical Parquet/HDF5 type and list encoding; no separate layout files). Output is deterministic (stable order, no
timestamps) so diffs are meaningful.

## Records, C ABI, canonical form
- `RecordBatch` is columnar (struct of arrays) per kind: fixed-width columns, validity bitmap per nullable column, offsets
  plus bytes for strings/bytes, offsets plus child column for lists, extras flattened into child columns. A typed builder
  per kind (generated column table, one shared implementation) appends rows; the batch owns its memory.
- `hl7core_c.h` (plain C, opaque handles): `hl7c_abi_version`, `hl7c_schema_json`, kind count/name, `hl7c_batch_create/free`,
  `hl7c_batch_rows`, `hl7c_batch_column_count`, `hl7c_column_info` (name, type, nullable, list), and pointer+length accessors
  for data, validity, offsets. Ownership: the batch owns everything until `hl7c_batch_free`; nothing is transferred. Errors
  are status codes with a position, never message text from input (CON-006). No file-format code in the core (REQ-027).
- Fixtures: `fixtures.cpp` builds seeded synthetic batches for all five kinds covering nulls, empty lists, extras, Z-style
  extras, non-ASCII UTF-8, NaN/-0/inf and boundary integers (exposed through the C ABI as `hl7c_fixture_batch(kind, seed)`).
  Synthetic only; fixed row counts are test parameters, not tuned literals (CON-007).
- Canonical JSON-lines form (deterministic, one record per line, keys in schema order, explicit `null`): integers decimal;
  floats as the 16-hex-digit IEEE-754 bit pattern with NaN canonicalized to `7ff8000000000000` and -0 kept; strings as
  JSON with every non-ASCII code point written as `\uXXXX` (surrogate pairs above the BMP); bytes as lowercase hex;
  timestamps as the int64. Three independent writers: C++ reference (`canonical.cpp`), the C test program, and the Python
  binding test, each reading only through the C ABI. The digest is FNV-1a 64 over the canonical text. The test passes when
  all three texts are byte-identical and equal the committed digest for every kind (REQ-035, proves REQ-027).

## Python binding skeleton (`bindings/python`)
pybind11 module `hl7core._core` exposing the schema JSON, `fixture_batch(kind, seed)` and read-only column views over the C
ABI (numpy arrays without copying for fixed-width columns, plus validity); pure-Python package `hl7core` with the
independent canonical writer used only by the test. Built with scikit-build-core against the top-level CMake; installs
into the `aecg` env with `pip install -e bindings/python`. Does not import or touch the legacy `hl7lite` package.

## Steps (one agent, sequential, because the stages are coupled; strongest tier for S1, mid-tier for S2-S4)
1. **S1** top-level CMake plus presets, Catch2 smoke, schema YAML (common and five kinds), `schemagen` (parse, validate,
   emit, `--check-compat`), committed outputs, regenerate-and-diff ctest, compat tests (additive passes; remove/retype fails).
2. **S2** `RecordBatch`, typed builder, fixtures, C++ canonical writer, Catch2 tests (null handling, no sentinel values,
   validity bitmaps, extras, UTF-8 and NaN edge cases).
3. **S3** C ABI plus `core/tests/c/c_abi_test.c`, digest check in ctest, ASan/UBSan run.
4. **S4** pybind11 plus scikit-build-core package, Python canonical writer, pytest digest test (three-way comparison with
   the ctest output).
5. **S5** frugal and docs: `frugal: REQ-nnn` markers on implementing symbols and tests, `.frugal/impact.json` mapping for
   `core/` and `bindings/` (ctest and pytest), `docs/ARCHITECTURE.md` and `DESIGN.md` updated, `frugal verify`, then
   `frugal usage collect --claude-dir ...` and label phase P1. Nothing is committed without the user's word.

## Traceability (register with frugal-capture after approval; propose and confirm, `--by claude-code:sonnet-5-5`)
Existing and reused: ISS-005 (P1), REQ-022, REQ-023, REQ-024, REQ-027, DES-008, DES-010, CON-006, CON-007, CON-008. New,
each with one `part_of` parent: `DES` "C++ schemagen emits committed artifacts and checks additive evolution" (implements
REQ-024, part_of CAP-003); `DES` "Canonical interchange form: IEEE-bit floats, ASCII-escaped strings, hex bytes, FNV digest"
(part_of CAP-004); `DES` "Columnar RecordBatch with validity bitmaps; timestamps int64 UTC ns plus offset" (implements
REQ-022, part_of CAP-003); `REQ-035` "C, C++ and Python canonical digests agree on all fixtures" (part_of CAP-004, needs
impl and test); `DES` "Python binding is a separate scikit-build-core package; legacy untouched until M6" (part_of
CAP-004). Housekeeping, not P1: REQ-032 is `suspect` (orchestrate changed after the last baseline) and needs
`frugal req baseline REQ-032` once reviewed.

## Verification
- `cmake --preset dev && cmake --build build && ctest --test-dir build --output-on-failure` (schemagen regenerate-diff,
  compat, batch, canonical and C ABI tests; the C test builds as C11 with no C++ headers).
- ASan/UBSan: `cmake --preset asan && ctest`. TSan is not needed in P1 (no threading yet).
- `pip install -e bindings/python && pytest bindings/python/tests` (three-way digest comparison, numpy zero-copy views).
- `frugal verify` (index, select, test) for the Python side; `frugal annotate check` for markers; `frugal tree OBJ-001` shows
  ISS-005 and the new items covered and verified.
- Negative checks: a schema edit without regeneration fails the diff test; a removed or retyped column fails `--check-compat`;
  a sentinel-valued fixture (for example INT64_MIN in a nullable column) is rejected by the builder test.

## Risks
- Writing the generator in C++ means more code than a Python script and each binding must read `schema.json` itself; the
  committed outputs and the C ABI schema export contain this.
- `list<float64>` samples cost 8 B/sample; revisit with P2 memory measurements, additively.
- Digest equality across three writers depends on the exact canonical-form rules above; they are pinned in a DES item and
  by tests with NaN, -0, surrogate pairs and empty lists.
- yaml-cpp comes from conda and fmt from `~/.local`; presets set CMAKE_PREFIX_PATH, and the core avoids both so embedders
  are unaffected.
