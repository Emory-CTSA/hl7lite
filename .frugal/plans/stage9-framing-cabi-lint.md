# Stage 9: R17 + R21 - framing in core, cabi lint, build targets

Draft 2026-11-16, read-only survey (API_REVIEW_2026-11-14 R17, R21, 1.1a, 5.3 step 9). No items yet; proposal in -items.json.

## What the code shows
- c_api.cpp:196-241 `split_spans`: MLLP/MSH/blank framing and trimming, logic in the C ABI. Forwarder users: bindings.cpp:202-216
  (Python, through hl7c_split_buffer), capi_test.cpp, tests/hl7core_py/test_session.py.
- c_api.cpp:126-145 `check_bindings`; :156-158 record_length range check; :163-169 plan/text kind choice (ISS-229): bind decisions
  in the C ABI (CON-010 says no logic). c_api.cpp:24 includes `batch_internal.hpp` (the C handle layout, cabi-owned, shared with
  core/testing/src/fixtures_c.cpp).
- RecordSplitter/SeparatorCounts corpus.hpp:11-33, corpus.cpp:21-138. MappedFile corpus.hpp:35 is used by CodingTable coding.hpp:98;
  its placement is decided at step 10 (R28 N1, Q6), so it is not in this stage.
- Build: core/CMakeLists.txt:18 `add_library(hl7core_c ...)` (static in practice; no shared libhl7core-c); PIC already on
  (CMakeLists.txt:13); HL7C_API visibility hl7core_c.h:32-34. bindings/python/CMakeLists.txt:21-23 builds `_bench` always.
  pyproject.toml:18 `wheel.packages = ["hl7core"]` ships hl7core/bench (needs `_bench`, not installed) and hl7core/testing
  (fixture_batch needs `_testing`, not built). HL7CORE_BUILD_BENCH exists (CMakeLists.txt:21, bench runner); the dev preset lacks it.
- CON-010 has no verifying test.

## Design
1. Framing (ISS-309): new `framing.hpp`/`framing.cpp` hold SeparatorCounts, RecordSplitter (moved) and
   `split_buffer(buf, SplitMode, spans)` (one term with hl7c_split_buffer; `hl7core.testing.split_messages` is a different
   file-level helper). c_api.cpp: static_assert HL7C_SPLIT_* == SplitMode, argument checks, then forward. corpus.hpp keeps
   MappedFile and includes framing.hpp, so its includers need no edits (step 10 moves both).
2. Bind check (ISS-310): one PlanExtractor member validates a StoreBinding against a RecordBatch (coverage, extras column,
   row-metadata types, record_length range) and resolves text items; it returns {error kind, column}; c_api.cpp maps it to
   HL7C_E_BINDING/HL7C_E_RANGE. The parse -> begin -> store -> counters sequence also moves into core (owner Q2, see decisions below).
   `have_extras` moves into StoreBinding (or is passed in).
3. Lint (ISS-311): `tests/test_cabi_wrapper.py`, fast suite: every function in c_api.cpp is an hl7c_* export or on a helper
   allowlist with a reason each (ok, err, create, resolve, make_extractor, pack_tag, store, build_counters, fill_outcome); no
   character-literal compares, memchr, string_view::find/compare or RecordSplitter; includes = hl7core_c.h, public hl7core headers,
   batch_internal.hpp, std. Includes a self-test on a synthetic snippet. Path updated at step 10 (cabi/).
4. Shared libhl7core-c (ISS-312): a SHARED target beside the static one (OUTPUT_NAME hl7core-c; SOVERSION read from
   HL7C_ABI_VERSION in hl7core_c.h by CMake, not a literal), links hl7core privately, hidden visibility, installed and exported.
5. _bench and wheel (ISS-313): `_bench` and its staging only `if(HL7CORE_BUILD_BENCH)`; dev preset sets it; pyproject
   `wheel.exclude` for hl7core/bench and hl7core/testing; Python tests importing hl7core.bench skip with a reason when absent.

## Edit scope
`core/include/hl7core/framing.hpp`, `core/src/framing.cpp`, `core/include/hl7core/corpus.hpp`, `core/src/corpus.cpp`,
`core/src/c_api.cpp`, `core/include/hl7core/extract.hpp`, `core/src/extract.cpp`, `core/CMakeLists.txt`, `core/tests/CMakeLists.txt`,
`core/tests/corpus_test.cpp`, `core/tests/extract_test.cpp`, `core/tests/capi_test.cpp`, `tests/test_cabi_wrapper.py`,
`bindings/python/CMakeLists.txt`, `bindings/python/pyproject.toml`, `CMakePresets.json`, `tests/packaging/CMakeLists.txt`,
`tests/packaging/consumer.c`, `tests/packaging/clean_install_test.py`, `docs/API_REVIEW_2026-11-14.md`, `docs/TESTING.md`.

## Sequence
ISS-307 (stage 8, edits corpus.cpp) -> ISS-309 -> ISS-310 (after the current extract.* work lands) -> ISS-311 -> ISS-312, ISS-313
(independent of the R17 items; can go first).

## Tests
corpus_test: split_buffer per mode (auto, blank, mllp, msh, trimming, unknown mode), same vectors as capi_test (which keeps the
forwarder cases). extract_test: bind-check errors (column gap, overlap, missing extras, wrong row-metadata type, record_length
range) and text-item resolution. test_cabi_wrapper.py (`verifies CON-010`). abi_surface ctest also on the shared library (nm -D:
hl7c_* only). Packaging: the consumer links and runs on the shared library; the wheel holds neither hl7core/bench nor hl7core/testing.

## Gates
`frugal test` (CMake edits: expect `full`); conformance and abi_surface unchanged (no ABI change); packaging test by hand
(install rules, pyproject); ASan at phase close. Timing: the store path is hot -> symhash of the release libraries; if they differ,
G-keep best of 9 (Python glue bench); split_buffer runs once per buffer -> best of 5 interleaved.

## Risks
extract.hpp/.cpp and CMakePresets.json have uncommitted edits from other work (coordinate). The step-10 move touches the same
files again. scikit-build-core `wheel.exclude`: confirm the pinned version (>=0.10) supports it. Dropping hl7core.testing from the
wheel removes ISS-132's helpers (assign_patients, parquet writers, read_hl7_file) for wheel users.

## Owner questions (recommendation in brackets)
Q1 framing.hpp now, or keep framing in corpus.hpp until step 10? [now; step 10 is then a pure move]
Q2 "store to core": move only the decisions (validation, kind choice), cabi keeps the call sequence? [yes]
Q3 Lint rules: helper allowlist + forbidden patterns + include list, or a per-function line limit? [the first]
Q4 libhl7core-c: shared beside static (static stays for _core/tests, no rpath in the wheel), or switch to shared? [beside]
Q5 Dev preset turns HL7CORE_BUILD_BENCH on (also builds the bench runner), or a separate Python-bench flag? [on; R21 named it]
Q6 Confirm hl7core.testing leaves the wheel even though ISS-132 shipped user helpers in it. [confirm per R21; they go to eval at
   step 10]
Q7 MappedFile stays in core until step 10 (R28/Q6)? [yes]

## Trace map
Stage 9 (api-review-stages.md row 9). R17 -> CON-010 > CAP-004 > OBJ-001 (also ISS-207, ISS-208, CON-011, REQ-016, ISS-229, ISS-132);
R21 -> REQ-069 > CAP-007 > OBJ-001. Proposed: $framing, $bindcheck, $lint part_of CON-010 ($lint depends_on $framing, $bindcheck);
$sharedc, $benchwheel part_of REQ-069. Markers: `frugal: ISS-309` on split_buffer/SplitMode, `ISS-310` on the bind check,
`verifies ISS-309/310/311/312/313` and `verifies CON-010` on the tests above. Update row 9 of api-review-stages.md with the IDs.

## Owner decisions 2026-11-16
Q1 framing.hpp now. Q2 (changed from the draft): move the whole store sequence into core too, not only the bind decisions: one
PlanExtractor (or core store) entry point runs validate -> resolve -> parse -> begin -> store -> counters and returns an error kind
and column; c_api.cpp only checks arguments, forwards, and maps the error kind to HL7C_E_*. Q3 allowlist + patterns. Q4 shared beside
static. Q5 HL7CORE_BUILD_BENCH in the dev preset gates _bench. Q6 confirmed: the wheel ships neither hl7core/bench nor hl7core/testing.
Q7 MappedFile waits for step 10.
