# C ABI change log (hl7core_c.h)

Stability is not yet declared (owner decision 2026-10-30): ABI 5 may still change without a version bump. Once declared, any
removal or layout change needs a bump, and additive items are recorded here (see ISS-185 surface snapshot, ISS-186 compatibility test).

## Surface lock (ISS-185)
`core/tests/abi_surface.txt` records the surface of `hl7core_c.h` (and the `hl7c_type`/`hl7c_kind` enums of `hl7core_schema.h`):
function signatures, struct fields/sizes/offsets, enumerators, `#define` values, `HL7C_ABI_VERSION`; ctest `abi_surface` also
checks the library's exported `hl7c_*` symbols (nm). Any difference fails and says ADDITIVE, BREAKING (removed/changed item, no
version bump) or VERSION CHANGED. Intended change: `cmake --build <dir> --target abi_surface_update`, review the diff of
`abi_surface.txt`, and add an entry here. Breaking changes need a version bump first (or, while stability is undeclared,
`--target abi_surface_update_breaking`). `abi_surface_detects_drift` is the in-process negative test.

## Compatibility test (ISS-186)
Proves that additive ABI changes do not break existing clients, and that a new client can cope with an older library.
Baseline: `core/tests/compat/abi5/` holds the frozen `hl7core_c.h` / `hl7core_schema.h` of ABI 5 (README there). ctest entries:
- `abi_compat_abi5`: `compat_client` (C11, include path = the pinned dir only; a `__has_include` guard fails the build if the live
  dir is visible; linked `LINK_ONLY` to the current `hl7core_c`) runs the old-client flows on `tests/fixtures` (identity, error
  codes, empty batch, profile load/free, session create/add/add_buffer/take/counters/resets, batch info/data/offsets/validity,
  split_buffer, extractor bind/store_message/store_rows/report/dictionaries, legacy rows) and asserts the same values as the live
  `c abi` tests. It does not use `hl7core_testing` or `hl7core_bench_c`.
- `abi_compat_abi5_surface`: `abi_surface_test compat` compares the pinned header (functions, structs, enumerators, defines, and
  struct sizes/offsets compiled into the client) with the live header and library exports. New items are ADDITIVE (pass, listed);
  a removed or changed item, a grown or moved struct, or a version change is a COMPAT BREAK (fail). `abi_compat_abi5_detects_break`
  is its in-process negative test.
- `abi_compat_older_library_detection`: a client on the live header against stand-in older libraries (`older_lib_shim.c`: ABI 4;
  ABI 5 without the newer additions; ABI 5 current; and a non-hl7core module). Detection order: (1) `hl7c_abi_version` missing or
  too low -> refuse/fall back; (2) an item added without a bump -> `dlsym` presence before use; (3) a behavior added to an existing
  call (e.g. `hl7c_session_take` with `bed_count + 4`) -> the documented `HL7C_E_RANGE`, retry the old form.
- Python: `bindings/python/tests/test_abi.py` (older library refused by `abi_version`; bench/testing extensions optional) and
  `tests/test_bench_tokenize_pure.py` (bench harness on an install without `SCAN_MODES` or `hl7core.bench`).
When to pin: at each ABI bump, add `compat/abi<N+1>/` as its README says. A baseline of another ABI version is skipped, since a bump
may break. Inside one ABI the baseline stays untouched: if `abi_compat_*` fails, the change is not additive; revert it or bump.

## ABI 5 (current, `HL7C_ABI_VERSION` 5)
- Added (ABI 4 -> 5): bed-centric sessions `hl7c_session_*`, `hl7c_profile_*`, `hl7c_bed_error_*` (ISS-132, REQ-068).
- Added, additive items kept in ABI 5 without a bump: `patient_to_bed` and counters (ISS-145), unrouted/error outputs (ISS-146),
  scan calls `hl7c_scan_messages`/`hl7c_scan_buffer` (ISS-157) and the pure tokenize mode `HL7C_SCAN_TOKENIZE_PURE` (ISS-180).
- Removed, no version bump (ABI 5 not declared stable):
  - `hl7c_fixture_batch` (ISS-182): test support, now `hl7core_testing` (`hl7core/testing/fixtures_c.h`), Python `hl7core.testing.fixture_batch`.
  - `hl7c_scan_messages`, `hl7c_scan_buffer`, the `HL7C_SCAN_*` modes and the counts struct (ISS-184): benchmark component
    `hl7core_bench_c` (`hl7core/bench/scan_c.h`), Python `hl7core.bench`; same names and behavior, only the header and library moved.

- ISS-201 (run C step 1): no signature or struct change; `hl7c_extractor_create(profile_json)` now also routes plans by the profile's
  `value_rules` (none: behavior unchanged). Behavior-only, additive; `HL7C_ABI_VERSION` not bumped (owner decision 2026-10-31).
- ISS-181: no C ABI change. `Batch.extras_table` / `Batch.extras_numbers` / `Batch.extras_epoch_ns` are pybind-only (bulk selection / numeric decode over the existing
  `hl7c_column_*` accessors of an extras column); surface snapshot unchanged, no version bump.
- ISS-193 / ISS-194: no C ABI change. `Batch.extras_numbers`, `Batch.extras_epoch_ns` and `HAS_EXTRAS_EPOCH` left `hl7core._core` / `hl7core` (removed; the
  benchmark number rule `decimal_token` and epoch rule `epoch_token` are deleted); the benchmark wrappers are `hl7core.bench.extras_numbers` (core
  `decode_numbers_f64`) and `hl7core.bench.extras_epoch_ns` (core `TimeParser`), with `HAS_EXTRAS_NUMBERS` / `HAS_EXTRAS_EPOCH` there; `hl7core.HAS_EXTRAS_TABLE` now covers `extras_table` only.

## ABI 4
- Legacy rows `hl7c_rows_*` (ISS-107, REQ-068).
