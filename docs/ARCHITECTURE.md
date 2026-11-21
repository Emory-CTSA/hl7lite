# Architecture

## Purpose

hl7core parses HL7 v2 messages (ORU waveform / vitals / alarm, ADT, and any kind a site adds) from bedside-monitor
gateways into typed columnar records. It is a C++ library with a C ABI and a Python package (`hl7core`). Vendor and site
rules are site data, not code. Python API and columns: `docs/HL7CORE_PY.md`; moving from hl7lite: `docs/MIGRATION.md`.

## hl7core

- Layout: `profiles/records/*.yaml` (logical schema, one file per record kind) -> `tools/codegen/schemagen` -> `core/generated/records/` (committed: C header, C++ row structs and column tables, schema.json) and `tools/pipeline/ddl/` (postgres.sql, cql.cql). `core/` holds the library (modules under `core/parse`); generators are in `tools/codegen`, MappedFile in `tools/io`. `bindings/python` is the pybind11 module `hl7core`.
- Data flow: input -> parser -> kind handlers (Session, site dispatch) -> `RecordBatch` (struct of arrays per kind) -> the C ABI / Python binding (zero-copy views of the batch buffers). Session and handler wiring: `docs/HL7CORE_PY.md`, `docs/EXTRACT_WIRING.md`.
- C ABI (`cabi/`: `hl7core/cabi/hl7core_c.h`, `cabi/src/c_api.cpp`; `hl7c_*`): opaque `hl7c_batch`, `hl7c_span` buffers (validity, data, offsets), `hl7c_status {code, position}` errors with no input text; the batch owns all memory until `hl7c_batch_free`.
- P2 layers (`core/parse/parsers`): `message.hpp` (`parse(string_view, Message&)` builds a flat offset index of segments and fields; `emit` reproduces the input exactly), `text.hpp` (allocation-free components, escape decoding, `for_each_number` numeric decode), `framing.hpp` (`RecordSplitter`: canonical record splitting over a byte stream, framing and BOM stripped). Data flow: bytes -> `RecordSplitter` -> `parse` -> `Message` (reused per thread). Errors are `Status{code, byte position}` with no input text.
- Include layers (ISS-402): a file includes its own module or a lower one: generated < parsers < records < engines < dispatch < sites < extract < session < cabi. The table and the check are `eval/tests/python/unit/test_include_layers.py` (`LAYERS`); the extractor never includes `session.hpp` (shared types: `site_types.hpp`).
- P3 profiles (REQ-018, DES-020..022; format and authoring guide in `docs/PROFILES.md`): vendor and site rules are data. `profiles/` (`base.yaml`, `vendors/*.yaml`, `sites/emory.yaml`, `coding/` CSV sources, `records/`, `hl7/`) is authored in YAML and compiled offline by `tools/codegen/profile` (`hl7core-profile`, yaml-cpp, optional build `HL7CORE_BUILD_PROFILE_TOOL`) into one canonical JSON; the core never links yaml-cpp. Core pieces: `json.hpp` (strict reader), `site.hpp` (`load_site` -> immutable shared `Site`, validator), `recipe.hpp` (`Resolver`: per-thread, memoized rule engine; the profile tool, not the core, parses and runs a profile's examples), `time.hpp` (`TimeParser`: UTC ns plus offset, zone and offset repair from the site, no global `TZ`), `coding.hpp` (REQ-038: immutable sorted lookup files `.h7ct`, id/version/SHA-256 pinned by the profile, mmap reader, overlay tables). Data flow: field text from `Message` -> `Resolver::resolve(set, text, separators)` -> named outputs; handlers call it, so they contain no site or vendor literal. Site and `TimeParser` are shared across threads, each thread owns a `Resolver` (REQ-033).

## v0.2.0 (legacy)

hl7lite, the pure-Python predecessor (`hl7lite/` tokenizer, `hl7_ds` message classes and `hl7_data_factory`, `hl7_io`
file driver with patient stays, Cython time and unicode helpers; `io_utils/` Parquet and WFDB writers; `emory/` bed
maps), was removed from `main` in ISS-129 (B4). Code: tag `hl7lite-v0.2.0` (`tools/hl7lite_ref.sh 0.2.0`). Its
module map, data flow, structures and error handling were described here until ISS-010
(`git show 1777eb3:docs/ARCHITECTURE.md`). Migration: `docs/MIGRATION.md`.
