# Step 3: the ABI 6 batch (R3 + R18 + R19 + R9 + R22; ISS-208) - handoff

Branch phase-d, uncommitted (nothing staged except the `git rm` / `git mv` entries those commands stage). Build dir
build/a-abi6 (now also `-DHL7CORE_BUILD_PROFILE_TOOL=ON`). Full entry: docs/ABI_CHANGES.md "ABI 6". 53 -> 41 C functions.

## Per sub-step

1. R3/R19 legacy rows: `git rm` core/src/legacy_rows.cpp, core/include/hl7core/legacy_rows.hpp, core/tests/legacy_rows_test.cpp;
   `hl7c_rows*`, `hl7c_extract_message`, `HL7C_ROWS_*` out of hl7core_c.h / c_api.cpp; `_core.Rows` / `hl7core.Rows` out of
   bindings.cpp / `__init__.py`; the legacy differential TEST_CASE in bed_rows_test.cpp deleted (it compared against
   LegacyRowBuilder). `git mv bindings/python/hl7core/testing/compat.py tests/hl7core_py/compat.py` (imports made absolute);
   importers updated: tests/conftest.py, tests/differential/test_app_parity.py, test_baseline_dv.py (4). tests/hl7lite and
   tests/differential pass through the moved module (below), so no suite was dropped. conformance_client.c used
   `hl7c_rows_error_name` (ISS-214): now covers `hl7c_enum_name` instead.
2. R18 records: `git rm` schema/{adt_event,alarm,lab_result,numeric_sample,waveform_segment}.yaml (the `common` group);
   `git mv` bed_numeric_sample -> numeric_sample, bed_alarm -> alarm, bed_waveform_segment -> waveform_segment,
   patient_adt_event -> adt_event (kind: lines edited); schema/generated regenerated (schemagen_regen). New ids (group, then
   name): adt_event 0, alarm 1, numeric_sample 2, waveform_segment 3, patient_to_bed 4, message_error 5, message_unrouted 6.
   Consumers: bed_rows.cpp/hpp (bed_schema_kind, layout() no longer skips ids < 5), batch_test, bed_rows_test, capi_test,
   canonical_test (edge-case coverage of extras/bytes/float64 now from a custom table: no record has them), perf_hash_test +
   perf_hashes.txt (label), core/tests/digests.txt (all 14 fixture digests regenerated with canon_dump: ids moved), session.py,
   test_session.py. Profile `output` values were already the new names (numeric_sample, ...): no profile value changed.
3. R22 kind -> record: schemagen emits `hl7c_record` / `HL7C_RECORD_*` / `HL7C_RECORD_COUNT`; every C/C++ user renamed.
   `hl7c_kind_info` keeps its name (it describes a profile message kind) with fields `record` (was `output`) and `record_id`
   (was `schema_kind`). Python: `record_names` (was `kind_names`), `Records` (was `KindBatch`; `KindBatch = Records` alias),
   `Records.record` (`schema_kind` kept as a deprecated property), `KindInfo.record` (`output` deprecated property). YAML/JSON
   key `kinds.<k>.output` -> `record` - done LAST: profile.cpp `kKindOutputKey` (one string, re-read right before the edit),
   profiles/vendor/ihe_pcd.yaml (4), profiles/site/emory.yaml (comment), profiles/site/emory.profile.json RECOMPILED with
   `hl7core-profile compile` (byte-identical to the tool output; only the 4 keys changed), profile_test/profile_tool_test/
   bed_rows_test/tests/hl7core_py/conftest.py inline profiles, docs/PROFILES.md, docs/HL7CORE_PY.md section 2.
4. R9: `hl7c_code` -> `hl7c_result`; one `take()` form (`n = bed_count + HL7C_SESSION_TAKE_FIXED`, 4); `hl7c_enum_name(group,
   index, &name)` with `HL7C_ENUM_RECORD` / `HL7C_ENUM_BED_ERROR` replaces kind_count/kind_name/bed_error_count/bed_error_name;
   one counter enumeration `hl7c_session_counter(s, i, &name, &value)` ("group.key"; messages, numbers.*, rows.*, errors.*,
   time.*, patient_to_bed.*), get_report / session_report / counter_count / HL7C_COUNTERS_* removed; `hl7c_session_bed_kind`
   -> status form; `hl7c_session_add_buffer` removed (pybind `add_buffer` = split_buffer + add); `hl7c_session_add_many` added;
   `hl7c_outcome.patient_to_bed` added (add_list reads it instead of a per-message report). bench/glue (c_ref.c, cffi_glue.py,
   nb/core_nb.cpp) ported; built against build/a-abi6 in build/glue-abi6: pybind/nanobind/cffi give equal add_list/take/report
   on bench/data/synth/mixed.hl7 (scratch check, not a suite).
5. Re-pin: `HL7C_ABI_VERSION` 6 (`/* frugal: ISS-208 */` on the define), abi_surface.txt regenerated (abi_surface_update),
   `core/tests/compat/abi6/` pinned (headers + its own compat_client.c, older_lib_shim.c, detect_client.c, stand_ins.cmake,
   README.md); the ABI 5 client/shim/detect files moved into `compat/abi5/` with a `stand_ins.cmake`, so the pinned ABI 5
   client stays as written (skipped at ABI 6). docs/ABI_CHANGES.md ABI 6 entry + compatibility-test section, GLOSSARY rows,
   HL7CORE_PY.md section 3 naming note, PROFILES.md, EXTRACT_WIRING.md, README.md.

## Conformance expected files (tests/fixtures/conformance/expected)
- session.canon line 33: `# take patient_adt_event rows=2` -> `# take adt_event rows=2` (the record rename; the label is
  printed by all three runners). Nothing else in session.canon changed (checked against the 02:18 build/a-suite C output).
- extract.canon: no change from this work; the regenerated file equals the C client output of build/a-misc (06:51). It differs
  from the older build/a-suite output (02:18) in obx2_code/obx3_dict/value lines: that is the concurrent extract.cpp work,
  not ABI 6 - the lead should confirm with that agent that their change is intended.
- digests.txt: session e660d76c30ab4aee, extract 224194af34c18c55.

## Tests
- ctest build/a-abi6 (with the profile tool): 403/403 pass (conformance, conformance_c, c_abi_* digests, abi_surface,
  abi_compat_abi6, _surface, _detects_break, abi_compat_older_library_detection, schemagen_*, profile tool tests).
- hl7core_tests: 339 test cases pass.
- Python (.venv python on the .venv-agent editable build): bindings/python/tests + tests/hl7core_py 55 passed / 55 skipped;
  tests/hl7lite --backend=hl7core 96 passed, 31 skipped, 12 xfailed; tests/differential 256 passed, 4 deselected.
- `.venv-agent/bin/python -m pytest bindings/python/tests tests/hl7core_py`: 1 failure, test_arrow_and_pandas_views, because
  .venv-agent has no pandas (pre-existing environment gap, not this change).
- `frugal test --changed` (full selection): 313 failures, all from the STALE non-editable hl7core in .venv
  (.venv/lib/python3.12/site-packages/hl7core, ABI 5): its loader rejects the ABI 6 profile key `record`
  (`ProfileError: unknown_key at /kinds/[0]/[1]`). Not a code failure: the same suites pass against the ABI 6 build (above).
  Fix: reinstall the binding into .venv (`.venv/bin/pip install --no-build-isolation -e bindings/python`), then re-run; left
  to the owner because .venv is the owner's environment.

## For the owner / lead
- BUG (fixed here, pre-existing): core/tests/CMakeLists.txt read the ABI version with `string(REGEX MATCH "[0-9]+")`, which
  matched the 7 of `HL7C`, so the compat baseline skip never triggered (every baseline looked current). Now reads the number
  after the name. Regression check: configure logs `compat baseline abi5 (ABI 5) skipped: live ABI is 6` at STATUS level
  (CMAKE_MESSAGE_LOG_LEVEL defaults to NOTICE here, so it is hidden by default). Proposed regression test: a configure-time
  assert that HL7C_LIVE_ABI equals hl7c_abi_version() of the built library (a ctest running a 3-line C program).
- BUG (fixed, someone else's in-flight R13): bed_rows.cpp still passed `HookRegistry{}` to `Resolver` after HookRegistry was
  deleted from recipe.hpp/extract.hpp; changed to `res_(prof_)` so the tree builds. The R13 agent should know.
- Design gap: the owner's `hl7c_session_add_many(s, msgs, lens, n, out)` has no source offsets, so message i gets
  source_offset i. Callers with real offsets (Python `add_list(..., source_offsets/base)`, chunked corpora in the glue bench)
  cannot use it; pybind `add_list` still loops `hl7c_session_add`, cffi uses add_many only when base == 0. Option: add
  `const int64_t* offsets` (NULL = index) at the next bump, or now while ABI 6 is undeclared.
- Judgement calls: (a) `hl7c_kind_info` kept its name (the review row R22 lists it as `hl7c_record_info`, but it is the
  profile message kind's info: name, family, record) - only its fields were renamed; (b) "one error style": plain getters that
  cannot fail on a valid handle keep value returns; everything fallible returns `hl7c_status`, `hl7c_profile_error` stays as
  the detail of an `HL7C_E_PROFILE` status; (c) `hl7c_enum_name` takes `(group, index, const char** name)` and returns a
  status (owner wrote `(group, index)`; the status form follows the one-error-style decision); (d) the C++ internal
  `schema::kinds` / `KindDesc` (records.hpp) and `RecordBatch::kind()` keep "kind" (not ABI; heavy overlap with the
  canonical/R5 work) - rename with R5 if wanted; (e) `common` / `trailer` stay in schema/common.yaml with no record using them.
- Profile format: `kinds.<k>.output` is now `unknown_key` with `profile_format` still 1; any external compiled profile must be
  recompiled (only emory.profile.json is in the repo).
- `KindBatch` alias and the `schema_kind` / `KindInfo.output` properties are deprecated without a warning; drop them next release.
- Suggested commit trailer lines: `Renamed: hl7c_kind -> hl7c_record`, `Renamed: kind_names -> record_names`,
  `Renamed: KindBatch -> Records`, `Renamed: hl7c_code -> hl7c_result`, `Renamed: bed_numeric_sample -> numeric_sample`,
  `Renamed: bed_alarm -> alarm`, `Renamed: bed_waveform_segment -> waveform_segment`, `Renamed: patient_adt_event -> adt_event`.
- Not done (out of this step): R4/R5 counters as arrays and generated name tables; `HL7C_ENUM_*` could later cover
  hl7c_type names and profile error names (R5).

## Fixes after review
1. `hl7c_session_add_many(s, msgs, lens, offsets, n, out)`: `offsets` NULL -> source_offset i, else `offsets[i]` (as
   `hl7c_session_add`). Callers: c_api.cpp, pybind `add_list` (now one add_many call with its real offsets / base), nb glue
   `add_list` (add_many), cffi glue (add_many for every base; per-message fallback removed), c_ref.c, conformance_client.c,
   compat/abi6 (header re-copied from the live one, compat_client adds a caller-offsets session, shim, detect_client).
   New TEST_CASE "c abi 6: session add_many source offsets" (capi_test.cpp: offsets {1000, 2500, 7} land in
   message_unrouted.source_offset; NULL -> 0, 1, 2).
2. `const char* hl7c_enum_name(hl7c_enum_group group, uint32_t index)`: NULL for an unknown group or index out of range; a
   value-return getter, exempt from the one-status-style rule (header comment, ABI_CHANGES.md). Callers: bindings.cpp,
   testing.cpp, capi_test.cpp, c_abi_test.c, conformance_client.c, compat/abi6. API_REVIEW R22 (hl7c_kind_info stays,
   fields record / record_id) and R9 (value-return getter) rows updated (table check: bad rows 0).
   abi_surface.txt regenerated with `abi_surface_update_breaking` (both changes are signature changes inside the undeclared
   ABI 6; no version bump).
3. extract.canon review: only `obx3_dict`, the OBX-3 extras, `# report` typed/extras/undecoded and `# dict_obx3` changed
   (20 rows); `obx2_code` and `value` are unchanged (they only appear in a plain `diff` as context on the same JSON line).
   Fully explained by the row-mode kind-item fix; no bug. Write-up: tests/fixtures/conformance/README.md "Expected-file
   history" (also fixed two stale lines there: `patient_adt_event` label, "`dict_obx3` stays null").
4. ctest `abi_version_configured_matches_library` (core/tests/c/abi_version_check.c, `# frugal: verifies REQ-069`): the
   HL7C_LIVE_ABI CMake parsed is passed as argv[1] and compared with `hl7c_abi_version()`; fails with "7" (the old bug).
- Tests: ctest build/a-abi6 405/405; `.venv-agent` pytest bindings/python/tests + tests/hl7core_py 92 passed, 18 skipped;
  glue rebuilt in build/glue-abi6, nb == cffi add_list on 300 mixed.hl7 messages for base 0 and 1000 (scratch check).
