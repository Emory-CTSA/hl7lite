# Design

Rationale is taken from code comments where stated; otherwise marked *(inferred)*.

## Tokenizer strategy (`hl7_tokenizer.py`)

- Hand-rolled `str.split` cascade instead of the `hl7`/`hl7apy` packages. Stated rationale (comment above `message_separator`): the `hl7` package was ~12x slower and showed segment concatenation / missing-MSH / hang problems on large data.
- Depth is controlled by `level` (1 segment, 2 fields, 3 repetitions, 4 components, 5 subcomponents); `tokenize_hl7_message` clamps to >=2. Each deeper split is guarded by an `in` check ("avoids calling split if the delimiter is not present", per comment) so most fields stay `str`. Consequence: field shape is data-dependent (`str` vs `list`), pushed onto `convert_field`/extractors.
- Segments split by replacing `\n` with `\r` then `split('\r')`; blank segments dropped. Messages are split in `hl7_io.read_hl7_file` on blank lines.
- A regex variant exists only as commented-out code ("regex is slower").
- Defect: separators are read from MSH into function *locals* in `tokenize_hl7_message`, but `_segment_to_fields` and helpers use the module-level constants (`|^~\&`). Non-default encoding characters are therefore silently ignored. Also `hl7_str[3]` etc. are read without length check.
- OBX.5 is converted at tokenize time when `convert_obx_values=True` using OBX.2 (`_convert_obx_value_type`); the default in `hl7_io` is `False`, so conversion happens inside extractors/`Signal` instead. *(inferred: kept so that scalar attributes such as the sample period can be parsed as values while waveform `NA` arrays stay lists.)*

## Generic segment storage in `HierarchicalMessage` (`hl7_ds.py`)

- Commit ea8a35f added `self.all: dict[label, list[segment]]`, filled for every segment, so segments that are not explicitly modelled (EVN, PV2, DG1, ROL, NK1, AL1, IN1, Z-segments) are retained without code changes. `msh`, `pid`, `pv1` (single) and `obrs` (`[{obr, obx[]}]`, OBX attached to the most recent OBR) remain first-class.
- Required segments: MSH, PID, PV1 (`ValueError` otherwise). `pv2`, `evn`, `dg1` attributes are initialised but never populated (defect: the constructor loop has no `EVN` branch, so `msg.evn` stays `None`; `tests/integration/test_hl7_parsing.py::test_evn_stored_for_adt` fails, verified by run. Fix: add `elif label == "EVN": self.evn = fields` (and PV2/DG1 likewise) in `HierarchicalMessage.__init__`).
- Defect: an OBX before any OBR raises `IndexError` (`self.obrs[-1]`).
- Message type dispatch is deliberately outside this class (`hl7_data_factory`) *(inferred: keeps structure and semantics separate)*.

## OBX extraction

- `Signal` keys `attributes` by OBX name, so repeated names within one OBR overwrite each other. Only OBR.4 types `MDC_OBS_WAVE_CTS`, `monitoring of patient`, `MDC_EVT_ALARM` are accepted; others log and `return` leaving `attributes` unset (later `AttributeError`; `__repr__` also references undefined `self.target`).
- OBX.3 name/code via `extract_signal_name`; channel id via `extract_signal_id` (OBX.4 / OBX.21 per comments in `hl7_ds.py`).
- Patient identity for vitals messages comes from OBX using vendor-specific code tables `_pid_codes` in `hl7_extractor_obx.py`, selected by OBR.21 source prefix (`source[:9]`), falling back to `defaultcodes`. First non-empty value wins; `""` and `U` normalised to missing.
- Typed field access is table-driven (`hl7_field_to_pandas_type`); unmapped fields raise. Comment states "all other fields are treated as strings, except explicitly defined ones".

## Waveform handling

- A waveform is an OBR whose OBR.4 code is `69121`; each OBR becomes one row with `values` (list of numbers from the OBX with value type `NA`), `pd_samp_ms` (OBX name containing `TIME_PD_SAMP`), `nsamp`, and OBR start/end times.
- `values` is always a list (scalar wrapped) because "parquet does not allow mixed types". `nsamp==1` logs a warning, `0` logs an error, row is still emitted.
- `channel_type` is `channel_to_type.get(channel, 'other_waveform')` (`WV_ECG/BP/CO2/RESP/PPG`, `NUM`, `DEV`, `PID`, `POC`).
- WFDB export (`io_utils/wfdb_io.py`): default format `16` (comment: ~64K levels is enough for 3-4 significant digits); `get_format_for_array` picks smaller integer formats for integer data; ADC gain/baseline computed per channel (`calc_adc_gain_baseline`, handles min==max); `samples_per_frame` path uses expanded signals for multi-rate channels. File name `<prefix>_<unix start>`; start time converted to naive UTC.
- Defect: `write_wfdb_segment` catches write exceptions, logs, and still returns the name (caller cannot detect failure).

## Time and timezone parsing

- Goal: nanosecond-precision UTC `datetime64[ns]` / int64 epoch ns. Comments weigh pandas/datetime options and settle on batch conversion of strings, with a C implementation (`parse_time_tz.pyx`) as the fast path; `parse_time_python` is the reference *(inferred)*.
- `c_parse_time`: `YYYYMMDDHHMMSS[.frac][+/-ZZZZ]`; fraction padded to 9 digits; with offset uses `timegm - offset`; without offset uses `mktime` under process `TZ` = `America/New_York` (set at import, global state). Timestamps without zone are therefore assumed Eastern.
- `fix_time` repairs offsets off by one minute (`-0359`, `-0401` -> `-0400`; `-0459`, `-0501` -> `-0500`), presumably an upstream device clock/rounding artefact *(inferred)*. Offsets ending in `00`/`30` pass through.
- Defects: the `timezone` argument of `_c_parse_time_as_epoch_ns` is never used; `src_frac_str2` (truncation to 9 digits) is computed but not applied, so >9 fraction digits make `int()` exceed ns scale; offset detection `ts[-5] in '+-'` may misfire on date-only strings with a trailing sign. Times are kept as strings until output (`HL7Data._get_time_repr`) so rows can serialise as `''` for JSON.
- Naming: the string `msh_time`/`start_t` columns are `datetime64[ns]` or epoch ns depending on `time_as_epoch`; JSON path uses epoch ns.

## Canonicalisation of bed ids (`hl7_extractor_common.py`)

- Problem: PV1.3 arrives in at least five shapes (Epic 11-component, Neuron 9, SJ/JC 4-5, EUH 2, and `HOSP-UNIT-BED` string) with inconsistent unit/bed spellings across hospitals.
- Strategy: per-format parser -> `(hospital, unit, bed)` -> `_canonicalize_location_id` using the JSON maps. ADT-sourced units (starting with a canonical hospital name or `V `) are taken as already canonical; otherwise `unit_to_canonical` then, if unknown, bed-wildcard -> unit (`_bed_id_to_wildcard`, `_lookup_unit_from_bed`). Per-site bed normalisers add `-01` suffix (`_canonicalize_bed_id_euh`, `_canonicalize_bed_id_sj`).
- Unknown units yield `''` plus a logged error, never an exception. Mapping data is site-specific (Emory); regenerate with `emory/update_beds.sh` (relies on external scripts and local paths).
- Maintenance note: `log.info("Missing bed unit,  looking up by bed_id {bed_id}")` lacks the `f` prefix.

## Parquet schema and compression (`io_utils/parquet_io.py`)

- Engine: fastparquet; codec `snappy` (comments: fastparquet.write ~2x faster than `to_parquet` for the 1-hour workload). File scheme `simple`; subsequent writes use `append=True`.
- Schema is enforced by `object_encoding` (column -> pandas dtype): string columns as `string`; `msh_time,start_t,end_t,obx_start_t,obx_end_t` as `datetime64[ns, UTC]` (stored UTC to avoid DST ambiguity); `values` as object list; `pd_samp_ms` float; `nsamp`, `seg_id` `Int64`. `category` was tried and rejected (commented block: no space savings with this engine).
- Layouts: per bed `stitched/BED_<hosp>-<unit>-<bed>.parquet` (spaces and `-` -> `_`; comment: ~20x slower than direct) or direct `stitched/<dirname>-<i>.parquet`. Loaders dedupe on all columns except `values`/`index`.
- Defect (schema/row mismatch): the schema lists `pat_fn`, `pat_ln`, `msh_send_app`, `obx_end_t`, while `to_row_dicts` emits `first_name`, `last_name`, `middle_initial`, `hl7_type`, `deployment` (and no `msh_send_app`). Only `read_hl7_file` writes `pat_fn/pat_ln` (via lookup, and only if the keys already exist in `ddict`; `ddict['pat_fn']` is not produced by `to_row_dicts`, so this path can raise `KeyError`). Unlisted columns are written with inferred dtypes.
- `string_utils.compress_string` (zlib level 1 / lz4 + base64) is for compact storage of raw message text; benchmarks in comments (zlib level 1 ~116 MB vs 437 MB raw).

## Constraints

- Python >=3.10 in practice; needs a C toolchain, Cython>=3.0, numpy at build time.
- POSIX-only time path (`setenv`, `tzset`, `timegm`); not portable to Windows *(inferred)*.
- Process-global `TZ` mutation affects the host process.
- Files expected to be named `...-<segid>.hl7` (`read_hl7_file` parses trailing `-N`).
- Patient names/IDs are carried in rows; downstream handling of protected data is the caller's responsibility.

## Extension points

- New message type: add a `HL7Data` subclass and a branch in `hl7_data_factory`.
- New field: add `(seg, idx)` to `hl7_field_to_pandas_type`.
- New OBX value type: `hl7_type_to_pandas_type` (unmapped types become strings).
- New channel: `channel_to_type`. New vendor identity codes: `_pid_codes`. New site/unit: edit `emory/bed_location_mappings.json` and add a PV1.3 parser branch in `extract_bed_id`.
- New Cython module: add to `cythonize([...])` in `setup.py`.
- New sinks: follow `parquet_io` / `wfdb_io` function signatures.

## Known limitations

- Items marked "Defect" above (separator globals, OBX before OBR, unknown OBR type leaves `Signal` half-built, `Signal.__repr__`, `timezone` arg unused, fraction truncation, schema/row column mismatch, WFDB errors swallowed).
- `read_hl7_file` rewrites the history/current patient parquet files for every input file (I/O heavy) and `hl7_aecg_test.py` (verification) is imported at runtime from production code.
- `HL7AlarmData` has no distinct extraction; it reuses ORU defaults.
- Vitals identity uses only `obrs[0]`.
- `matplotlib` declared but unused; `lz4` used but undeclared; `requires-python` understates the true minimum.
- Escape sequences (`\F\`, `\S\`...) are not decoded.

## Schema, batch and canonical form (hl7core)

- Generated files (`schema/generated/`) are committed so consumers need no generator; `schemagen_regen` rebuilds them and a check mode rejects breaking changes.
- Timestamps are int64 nanoseconds since the UTC epoch, with a separate nullable source offset.
- Missing values are tracked by validity bitmaps (bit set = present), never sentinels. Offsets are int64, one arena per string/bytes column; the common schema has a non-null `seq` and primary key [control_id, seq]; kinds are ordered alphabetically.
- Canonical form (DES-012): JSON lines in schema order; every code point outside 0x20..0x7e is `\uXXXX` (surrogate pairs above the BMP) plus `\"` and `\\`; floats (float32 widened) are quoted 16-hex IEEE bits, NaN -> 7ff8000000000000, -0 kept; bytes lowercase hex; FNV-1a 64 digest.
- Three-way digest proof: the C++ reference writer, the plain-C writer over the C ABI and the Python binding produce byte-identical canonical text for seeded fixtures, compared against committed digests.

## Message index, lazy decoding and numeric fast path (hl7core)

- DES-015: `parse` is a pure function filling flat uint32 offset arrays in a caller-owned `Message`, reusing capacity (no steady-state allocation, safe per thread). A segment terminator is stored as the CR/LF run length, so empty segments never appear and `emit` is byte-exact. HL7 numbering: MSH-1 is the separator, MSH-2 the encoding characters (whole); other segments count from the first token after the name. BOM and MLLP framing are stripped.
- DES-016: only segments and fields are indexed eagerly; repetitions, components, subcomponents and escapes are decoded on demand. `for_each_number` walks OBX.5 repetitions/components with an exact-in-double fast path (at most 15 significant digits, bounded exponent) and `std::from_chars` otherwise. Samples are double (list<float64>). Scalar byte-class loops plus memchr at first (the delimiter scan and number loop were later optimized, see DES-017).
- DES-017: headroom optimizations from profiling (parse was 47-85% of runtime, instruction-bound). `parse` counts then writes the index with a vector delimiter scan (AVX2 32 bytes, else SSE2 16, else scalar; scalar tail, no over-read, exact-size arrays written through raw pointers) and produces a bit-identical index; the original byte loop stays as `detail::parse_as(Scan::scalar, ...)` (reference and `HL7CORE_FORCE_SCALAR` / `-DHL7CORE_FORCE_SCALAR=ON` fallback). `for_each_number` scans digits straight to the next separator in one pass (slow tokens fall back to `parse_double`; a separator that is itself a number character uses the split-then-parse reference). Small `Message` accessors are inline, and a per-segment 4-byte name tag, built at parse, replaces string compares (`tag`, `is_segment`, `segment_tag("OBX")`; the MSH test is the tag plus the name length, same results as before for every segment). Effect on 1 thread tokenize/extract: roughly 1.7-2.3x tokenize, 1.1-2x extract, waveform most.
- DES-018: second profile round, each change kept only if it beat noise (CON-009). Kept: a 16-byte separator window in `for_each_number` (fields of 16+ bytes, SSE2, little-endian) that walks the separator mask and converts plain `[+-]digits` tokens of 1-8 digits with SWAR (32-bit lanes up to 4 digits), anything else going to the general path (waveform extract about +12%); `Message::for_each_field` (sequential field walk with a running offset, same numbering as `field`; adt/alarm/mixed extract +5-7%). Reverted as no gain or slower: branchless fixed-batch offset flattening of the field/terminator masks (GCC splits the batch into a mask-zero branch unless hidden with an empty asm; with it the extra stores cost more than the mispredicts saved, -4 to -14%), and computing segment tags in the main scan instead of `build_tags` (-1 to -5%). Retried on a quieter host with `perf stat` user cycles per byte as the metric (adt tokenize 2.56, mixed 2.4, waveform 0.79 cycles/byte, IPC 2.4): a table-driven offset expansion cost +66% instructions per byte on waveform, 64-byte blocks with one continuation branch cut branch misses about 0.5 points on adt but not cycles, and the in-scan tag was +11% instructions per byte on adt; all three were reverted. The scan is bound by instruction count per delimiter, not by mispredicts, so further gains need a different structure (for example indexing fields lazily per segment), not a different bit-walk.
- DES-019: third profile round (adt tokenize: index zero-fill ~11%, MLLP trailer probe ~6%, counting pass 7-9%, build_tags ~4%); 4 MB slices of adt/mixed/waveform, 1 thread, per-byte `perf stat` ratios vs HEAD. Kept: raw uninitialised index storage grown geometrically and reused (`detail::IndexBuf`, no zero-fill); single-pass parse with one capacity check per vector block (no counting pass); lazy tags (`tag()`/`is_segment()` do one masked 4-byte load, no build pass). Combined effect, tokenize adt/mixed/waveform: instructions/byte 0.80/0.82/0.95, cycles/byte 0.82/0.87/0.80, MB/s +27/+17/+29%; extract adt/mixed/waveform: instr 0.81/0.89/0.97, cycles 0.83/0.92/0.98, MB/s +25/+9/+2%. Per-change split was not measured (one combined A/B). Reverted: deferring the MLLP trailer probe until after the scan (re-parse when a trailer is present): no measurable change in cycles or MB/s on the synthetic slices (instructions +0.4%), so the original up-front probe stays; real cold-cache records may differ. Full corpus (1 thread, tokenize, MB/s, HEAD -> now): adt 1151 -> 1475, vitals 1019 -> 1192, alarm 945 -> 1100, waveform 3808 -> 5126, lab 890 -> 1061, mixed 1141 -> 1365.
- DES-024 (plan dynamic-dazzling-rivest S2; REQ-043/044/045): SIMD integer decode in `for_each_number`, measured with `hl7core_simd_bench` (ns/token, warm 4 MB, median of 11, two runs; table in `docs/SIMD_BASELINE.md`). Kept (AVX2 + little-endian, `HL7CORE_NUMBER_WINDOW32`; the 16-byte SSE2 window and the scalar walk stay as fallbacks): a 32-byte window with one whole-window validity test (digits | separators | signs at token starts, sign followed by a digit, no 9+ digit run); the valid prefix up to the first offending byte is converted and the offending token goes to the general path. Conversion per window by shape: equal-length tokens (separators every L+1 bytes, one compare with a per-L mask) use constant offsets and shift (`stride_groups<L>`); other plain integers walk the separator mask four tokens per step; both load each token with its sign, shift it to the top of a 64-bit word and convert 4 tokens per 256-bit register (`subs_epu8 '0'` makes sign and zero bytes leading zeros, `maddubs`/`madd`/`mul_epu32`, `cvtdq2pd`, sign from a byte compare, xor), taking only whole groups of 4 when a window has 4+ tokens. Windows with empty tokens, a sign + 8 digit token or under 40 bytes left convert per token (SWAR, branch-free sign). The shape is re-sniffed at every window, so a field whose shape changes mid-way loses at most the one deviating token to the general path; windows that fail at once back off 9..72 general tokens (thrash guard). Bulk API `decode_numbers` (array sink, 4-double stores, counts the whole text, stores min(parsed, cap)). Result vs HEAD (same bench source, AVX2): integers -28% (L4) to -68% (signed 1-5), mixed 1-5 -60%, decimals -2 to -8%, short fields -3%. Tried and dropped: (a) the 32-byte window alone with per-token SWAR (L1 6.3, mixed 7.3, signed 7.8 ns vs 7.0/12.2/16.0 for the 16-byte path): superseded by batching; (b) batching through a stack array carried across windows: GCC merged the four 8-byte loads into one 32-byte load, a store-forwarding stall (L6 9.6 vs 7.8 per-token); (c) batching in a register with lane-masked inserts, carried across windows: L1 5.1 vs 6.4 but superseded by whole groups in lockstep (L1 3.3); (d) partial groups sent per window: L5 7.2 vs 6.3 with whole groups only; (e) reduction depth chosen from the batch's longest token (1-3 steps): mixed 8.4 vs 6.7, signed 8.7 vs 6.9 (mispredicts), uniform L1 5.4 vs 5.1: no gain; (f) a fixed 9-token cool-down after a failed window: dec_fixed2 +5%, replaced by the backoff; (g) branch-free sign in the 16-byte path: signed -12% but unsigned +15% (SSE2 build), reverted. The stride path over the mask walk: L1-L7 -20 to -26%, mixed shapes -10%, signed -5%, mixed -3.5%, L8 and decimals equal. Fixes found on the way: GCC stopped inlining `swar_int` once the walk grew (a call per token, accumulator spilled; -20%), so the hot helpers are `always_inline` (`HL7CORE_HOT`), and `swar_int`'s `bad ? ctz : 4` became `countr_zero` (defined for 0) because GCC laid that branch out as cold although short tokens always take it. SSE2-only build (`-march=x86-64`) vs HEAD: -9% (L1) to +3% (L2, signed), within noise. Not done: a fixed-fraction decimal kernel (S3 adds it at the same per-window dispatch point); runtime CPU dispatch (compile-time only, measured on one i7-11850H).
- REQ-034 result (1 thread, extract, MB/s, synthetic; `bench/results/hl7core.json` merged into `docs/BENCHMARKS.md`; after DES-017, DES-018 and DES-019, measured with the host load at about 2). Real-data confirmation is the data owner's run (`docs/BENCHMARKS_REALDATA.md`). The first measurement, before the optimization rounds, was 533, 388, 383, 362, 324 and 194 MB/s for adt, vitals, alarm, lab, mixed and waveform (8x to 18x hl7lite).

| class | hl7core | hl7lite | x hl7lite (bar) | best third party | x third party (bar) | RSS MB hl7core vs hl7lite |
|---|---|---|---|---|---|---|
| adt | 1348 | 33.75 | 39.9 (5) | 17.81 Rust | 75.7 (2) | 44 vs 150 |
| vitals | 995 | 22.84 | 43.6 | 21.91 Go | 45.4 | 26 vs 149 |
| alarm | 930 | 27.62 | 33.7 | 16.54 Go | 56.2 | 30 vs 149 |
| lab | 874 | 20.19 | 43.3 | 13.71 Go | 63.8 | 30 vs 149 |
| mixed | 822 | 23.42 | 35.1 | 17.26 Go | 47.6 | 29 vs 149 |
| waveform | 518 | 23.82 | 21.7 (4) | 56.50 Go | 9.2 (2) | 25 vs 149 |

Memory bar: at least 3x lower RSS, achieved about 6x on waveform (25 vs 149 MB). All bars met; the runner has 0 errors and its checks equal the baseline on every class.

## Profiles, recipes, time and coding tables (hl7core, P3)

- DES-020: YAML is the authoring format, compiled offline to one canonical JSON that the core loads with a strict dependency-free reader; yaml-cpp exists only in the offline `hl7core-profile` tool (and `schemagen`). Layers (base, vendor, site, overlay) merge tables by key and rule lists by stable ids (replace, disable, insert before); a vendor layer is chosen per message by a content match (OBR.21 prefix). The loaded `Profile` is immutable and shared by threads.
- DES-021: one recipe engine (ordered `when`/`take`/transform rules) serves PV1.3, PID.3/5/18, OBX.3/6 and vendor code tables. Regexes are an RE2-compatible subset checked at load, run with `std::regex`; each thread's `Resolver` memoizes by raw input (bounded, FIFO), so a hit allocates nothing. Anything inexpressible is a named C++ hook; an unknown hook fails validation. Errors are values. The Emory rules (`profiles/site/emory.yaml`) reproduce the legacy Python exactly on generated goldens (REQ-021); the few deliberate differences are listed in `docs/PROFILES.md`.
- DES-022: `TimeParser` yields int64 UTC ns plus offset minutes, with the zone and offset repair taken from the profile instead of process `TZ`. Real offsets are multiples of 15 minutes: an on-grid offset is used as is, an off-grid one within `snap_offset_minutes` (1..7; Emory 1) of the nearest multiple snaps to it (`-0359` -> `-0400`, `+0544` -> `+0545`), any other is `bad_offset` (also with no repair block). Local-time conversion uses a transition table copied from the tzdb in the constructor, because libstdc++ 13's lazy `get_info` cache is a data race under TSan when shared; the table makes the parser read-only after construction. Gap and fold local times are error values, and timestamps under 14 digits return `too_short` where the legacy parser raised.
- REQ-038: large coding tables are sorted-CSV sources compiled to immutable `.h7ct` files (header with format version, row count, SHA-256 of the body), pinned in a profile by id, version and hash, never edited in place; institutions change them only through an overlay table. The shipped HL7 value-coding table is empty; location tables stay inline in the Emory profile.
