# Architecture

> `hl7lite/`, `io_utils/`, `emory/`, `setup.py` and the Cython extensions described below were removed from `main`
> (B4, ISS-129); this document describes them as of tag `v0.2.0` (`tools/hl7lite_ref.sh`).

## Purpose

`hl7lite` parses HL7 v2 messages (ORU waveform / vitals / alarm, and ADT) emitted by bedside-monitor
gateways (Capsule-style), normalises them into flat row dicts / DataFrames, and persists them as
per-bed Parquet or WFDB records. Version `0.1.0` (`hl7lite/__init__.py:__version__`, `pyproject.toml`).

## Module map

| Package / file | Role |
|---|---|
| `hl7lite/hl7_tokenizer.py` | `tokenize_hl7_message`: string -> nested lists; `get_with_default` typed field access; OBX.5 conversion |
| `hl7lite/hl7_datatypes.py` | `DataType`, `missing_values`, `hl7_field_to_pandas_type`, `hl7_type_to_pandas_type`, `convert_field/column`, `fix_time`, `parse_time` |
| `hl7lite/hl7_ds.py` | `HierarchicalMessage`, `Signal`, `HL7Data` and subclasses, `hl7_data_factory` |
| `hl7lite/hl7_extractor_common.py` | `extract_pid`, `extract_bed_id` and per-format bed parsers, location canonicalisation |
| `hl7lite/hl7_extractor_obx.py` | OBX.3/4/6 helpers, `extract_pid_from_obx` (patient identity from vitals OBX) |
| `hl7lite/hl7_waveform.py` | `channel_to_type` map (MDC code -> WV_ECG / WV_BP / NUM / ...) |
| `hl7lite/hl7_io.py` | File-level driver: `read_hl7_file`, `read_hl7_file_for_segment`, `update_patient_info`, `convert_msg_to_json` |
| `hl7lite/hl7_aecg_test.py` | `_verify_hl7_msg` message sanity checks (production module despite the name; imported by `hl7_io`) |
| `hl7lite/string_utils.py` | non-ASCII sanitising, zlib/lz4+base64 string compression |
| `hl7lite/parse_time_tz.pyx`, `sanitize_unicode.pyx` | Cython extensions (time parsing, unicode sanitising) |
| `io_utils/parquet_io.py` | Parquet write (fastparquet, snappy), per-bed / direct layouts, loaders, dedup |
| `io_utils/wfdb_io.py` | `write_wfdb_segment`: WFDB record writer with ADC gain/baseline calc |
| `emory/` | Site data: `bed_location_mappings.json`, `fs_utils.get_file_list`, `update_beds.sh` (maintenance script, depends on external local tooling) |

## Dependency graph

```mermaid
graph TD
  io[hl7_io] --> tok[hl7_tokenizer]
  io --> ds[hl7_ds]
  io --> aecg[hl7_aecg_test]
  io --> dt[hl7_datatypes]
  tok --> dt
  ds --> tok
  ds --> xc[hl7_extractor_common]
  ds --> xo[hl7_extractor_obx]
  ds --> wf[hl7_waveform]
  ds --> dt
  xc --> tok
  xc --> dt
  xc --> emory[(emory/bed_location_mappings.json)]
  xo --> tok
  xo --> dt
  aecg --> ds
  aecg --> dt
  dt --> pt[[parse_time_tz.pyx]]
  su[string_utils] --> su2[[sanitize_unicode.pyx]]
  pq[io_utils.parquet_io] --> dt
  pq --> fs[emory.fs_utils]
  wfdbio[io_utils.wfdb_io]
```

Note: `hl7_tokenizer` <-> `hl7_datatypes` is one-directional (tokenizer imports datatypes). `hl7_ds` and `io_utils` are not imported by `hl7lite/__init__.py` (empty apart from version). `io_utils.wfdb_io` has no intra-repo imports.

## Data flow

```
file (*-<segid>.hl7) -> read_hl7_file (hl7_io)
  split on blank line (\n\n, after \r\n/\r -> \n)        -> message strings
  tokenize_hl7_message (level default 1000)              -> (list[list], seg_names)
  HierarchicalMessage(parsed, seg_names)                 -> msh/pid/pv1, obrs[{obr,obx[]}], all{label:[segments]}
  hl7_data_factory (OBR.4 code / MSH.9)                  -> HL7WaveformData | HL7VitalsData | HL7AlarmData | HL7ADTData
     Signal(obr) per OBR; extract_pid / extract_bed_id   -> patient + canonical (hospital, unit, bed)
  get_pid_loc_mapping() -> update_patient_info           -> patient-by-bed history/current parquet
  to_row_dicts()  (+ seg_id/dir/file)                    -> list[dict] -> DataFrame (caller)
  io_utils.parquet_io.hl7_to_parquet_bed/_direct         -> stitched/BED_<hosp>-<unit>-<bed>.parquet
  io_utils.wfdb_io.write_wfdb_segment                    -> WFDB .hea/.dat
```

`convert_msg_to_json` (hl7_io) runs the same chain for a single message and returns `to_row_json(time_as_epoch=True)`.
Orchestration scripts (`convert_hl7aecg.py`, per README) live outside this repo.

## Key data structures

- **Parsed message**: list of segments; each segment is a list of fields; a field is `str`, or nested `list` (components, repetitions, subcomponents) depending on `level` (1 segment .. 5 subcomponents) and on which separators are present. `parsed_fields[0]` is the segment label. MSH.2 is kept as a literal string.
- **`DataType`** (`hl7_datatypes.py`): class attributes, each a 1-tuple `((name, container_type, element_type),)` (trailing commas make them 1-tuples; code indexes `datatype[0][1]`). Used with `match` in `convert_field`.
- **`missing_values`**: sentinel per type (int -> int64 min, float -> NaN, datetime -> NaT, str -> `''`, list -> `[]`).
- **`hl7_field_to_pandas_type`**: `(seg_lower, index) -> DataType`; `get_with_default` raises `ValueError` for unmapped fields.
- **`hl7_type_to_pandas_type`**: OBX.2 value type (`ST`, `NM`, `NA`, `NR`, `CWE`) -> `DataType`; unknown -> `STR`.
- **`HierarchicalMessage`**: `msh`, `pid`, `pv1`, `obrs`, plus `all` (every segment by label), `pv2/evn/dg1` placeholders.
- **`Signal`**: one OBR + OBX children; `attributes[obx_name] = {valtype,type,code,channel_id,obx_time,UoM,value,ref_range}`.
- **`HL7Data` hierarchy**: `HL7Data` (ADT, base) > `HL7ORUData` > `HL7AlarmData`, `HL7WaveformData` (alias `HL7ECGData`), `HL7VitalsData`.

## Cython components and build

- `parse_time_tz.pyx`: `c_parse_time`, `c_parse_time_batch` (strptime + timegm, ns epoch), explicit-offset timestamps only; no longer used by hl7lite and no longer sets `TZ` (ISS-120). `hl7_time.py` parses legacy times in the profile zone (zoneinfo): gap shifted forward, fold resolved per stream by `TimeStream` with hl7core's `TimeResolver` rules; rows, patient stays and parquet are epoch ns UTC.
- ISS-123 fast path (`hl7_time_fast.py`, `parse_time(list)`, `TimeStream.parse_batch`): `c_scan_time_batch` (Cython, in `parse_time_tz.pyx`) scans with `parse_legacy`'s grammar (fix_time repair, fraction and range rules; no strptime, no `TZ`, no mktime) into UTC seconds (explicit offset) or local wall-clock seconds; local -> UTC is `np.searchsorted` in a per-zone table of unambiguous local intervals built from zoneinfo in lazily added ~388-day UTC chunks (hourly sampling + bisection, so a transition pair closer than 1 h that returns to the same offset would be missed; tzdata has none). Gap/fold local times, table misses, malformed input and, with a stream, any instant in a fold window go through the scalar `parse_legacy`/`TimeStream.parse` in order (plain elements between them only reset the stream, as `resolve` does), so results equal `hl7_time` element for element (`tests/unit/test_time_fast.py`). Chosen over doing the zone conversion in Cython: zoneinfo stays the only source of rules, and the scalar oracle stays authoritative for every hard case. Measured (200k, this machine): offset-less 110k/s -> 5.5M/s, explicit offset 200k/s -> 10M/s.
- `sanitize_unicode.pyx`: `c_sanitize_unicode(str, dict) -> (str, set)`.
- Build: `setup.py` (`cythonize` both .pyx, numpy include dir); `pyproject.toml` build-requires `setuptools>=61, Cython>=3.0, numpy`. README: `python setup.py build_ext --inplace`. `.pyx/.pxd` shipped as package data. Generated `.c`/`.so` are gitignored; there is no pure-Python fallback for `sanitize_unicode` at import time (`string_utils` imports it unconditionally; `hl7_datatypes` no longer imports `parse_time_tz`), though `parse_time_python` / `sanitize_nonascii_python` exist as reference implementations.

## Bed-location mapping (emory/)

`emory/bed_location_mappings.json` keys: `comments`, `bed_wildcard_to_unit`, `unit_to_canonical` (unit -> [hospital, unit]), `hospital_to_canonical`. Loaded at import of `hl7_extractor_common` via `importlib.resources.open_text("emory", ...)` (commit 1e63b87). `extract_bed_id` dispatches on PV1.3 shape (list length 11 Epic, 9 Neuron, 4/5 SJ/JC, 2 EUH, 1 or plain str `HOSP-UNIT-BED`), then `_canonicalize_location_id` maps to canonical (hospital, unit, bed); falls back to bed-id wildcard lookup when unit is missing/unknown.

## Error handling

- Tokenizer: `ValueError` if message does not start with `MSH`.
- `HierarchicalMessage`: `ValueError` if MSH/PID/PV1 missing.
- `hl7_data_factory`: `ValueError` for unknown MSH.9 / OBR.4 type; `read_hl7_file` catches it, logs, skips the message. Other exceptions propagate (no per-message isolation).
- Field typing: `get_with_default`/`convert_field` raise `ValueError`; OBX.5 conversion failures re-raised with context.
- Mapping misses (unit/bed): logged (`log.error`/`debug`), output field becomes `''`; not raised.
- Parquet write: logs and re-raises. WFDB write: logs the error and returns the file name anyway (swallows the exception).
- Logging via module-level `logging.getLogger(__name__)`; no handlers configured.

## Python versions: declared vs used

- Declared: `requires-python >=3.8`; classifiers 3.8-3.12.
- Actually required: **>=3.10**. `hl7_datatypes.convert_field` uses `match`/`case` (3.10); `string_utils` annotations `tuple[str, set[str] | None]` and `io_utils/parquet_io` `list[str]` evaluate at def time (3.10 for `X | None`); `zoneinfo` is 3.9+.
- Built/tested in this checkout with CPython 3.12 (`*.cpython-312-*.so`).
- Runtime deps declared: pandas>=2.0, numpy, wfdb, fastparquet, matplotlib (not imported in reviewed modules). Imported but **undeclared**: `lz4` (`string_utils`). `pytest` only in `dev`.

## hl7core (v2 core)

C++ core of the v2 rewrite; the legacy Python package above is unchanged.

- Layout: `schema/*.yaml` (logical schema, one file per record kind) -> `core/tools/schemagen` -> `schema/generated/` (committed: C header, C++ row structs and column tables, schema.json, SQL/Parquet/HDF5 mappings). `core/` holds the library (`include/hl7core`, `src`), tests (`tests`, `tests/c`) and tools. `bindings/python` is the pybind11 module `hl7core`.
- Data flow: input -> (parser, P2) -> handlers (P4) -> `RecordBatch` (struct of arrays per kind) -> writers (P5) or the C ABI / Python binding (zero-copy views of the batch buffers).
- C ABI (`hl7core_c.h`, `hl7c_*`): opaque `hl7c_batch`, `hl7c_span` buffers (validity, data, offsets), `hl7c_status {code, position}` errors with no input text; the batch owns all memory until `hl7c_batch_free`.
- Not done yet: handlers (P4), writers (M5). The parser (P2) and profiles (P3) exist, but today the batch is filled only by fixtures and tests.
- P2 layers (`core/include/hl7core`): `message.hpp` (`parse(string_view, Message&)` builds a flat offset index of segments and fields; `emit` reproduces the input exactly), `text.hpp` (allocation-free components, escape decoding, `for_each_number` numeric decode), `corpus.hpp` (`RecordSplitter`: canonical record splitting over a byte stream, framing and BOM stripped). Data flow: bytes -> `RecordSplitter` -> `parse` -> `Message` (reused per thread). Errors are `Status{code, byte position}` with no input text.
- Remaining after P2: profiles (P3), kind handlers filling the batch (P4), writers (M5). The "Not done yet" parser item above is now done.
- P3 profiles (REQ-018, DES-020..022; format and authoring guide in `docs/PROFILES.md`): vendor and site rules are data. `profiles/` (`base.yaml`, `vendor/*.yaml`, `site/emory.yaml`, `coding/`) is authored in YAML and compiled offline by `core/tools/profile` (`hl7core-profile`, yaml-cpp, optional build `HL7CORE_BUILD_PROFILE_TOOL`) into one canonical JSON; the core never links yaml-cpp. Core pieces: `json.hpp` (strict reader), `profile.hpp` (`load_profile` -> immutable shared `Profile`, validator), `recipe.hpp` (`Resolver`: per-thread, memoized rule engine; the profile tool, not the core, parses and runs a profile's examples), `time.hpp` (`TimeParser`: UTC ns plus offset, zone and offset repair from the profile, no global `TZ`), `coding.hpp` (REQ-038: immutable sorted lookup files `.h7ct`, id/version/SHA-256 pinned by the profile, mmap reader, overlay tables). Data flow: field text from `Message` -> `Resolver::resolve(set, text, separators)` -> named outputs; handlers (P4) will call it, so they contain no site or vendor literal. Profile and `TimeParser` are shared across threads, each thread owns a `Resolver` (REQ-033).
