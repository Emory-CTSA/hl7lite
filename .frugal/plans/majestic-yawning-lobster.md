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
- **P5 — Interchange + binding writers:** canonical record interchange form + C ABI; Parquet/HDF5/SQL/JSON writers and readers
  in the Python binding (core writes no files); cross-language conformance suite (C++, Python, plus one more language).
- **P6 — Shim + docs:** deprecated Python shim, update `docs/` (ARCHITECTURE, DESIGN, TESTING), migration note.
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
