# R26 three-layer conformance suite (handoff, 2026-11-07)

Scope: docs/API_REVIEW.md R26 (5.2 table, 5.4.3), first suite = a subset of the R25 type matrix. Built before the ABI 6
batch so that batch is checked at the C++, plain-C and Python layers on identical fixtures. Nothing committed or staged.

## Layout
- `tests/fixtures/conformance/*.hl7` (12, synthetic, LF in the file -> CR at load): NM plain / `""` / `abc` / `80~81` /
  negative; SN `<^5`, SI, TS with offset, DTM without, TM, CWE, CE, ST with `\F\`; NA with a bad token (vitals);
  alarm ST with `\F\`; waveform (period OBX + NA with `x`); ADT A01 / A08; ADT without PID (reject); vitals without PID
  (dropped_no_pid); duplicate MSH (reject); unknown OBR-4 (message_unrouted); not HL7 (parse reject).
- `tests/fixtures/conformance/expected/{session,extract}.canon` + `digests.txt`; `README.md` = the protocol, what the
  files show today, how to regenerate.
- Runners (same fixture dir, same expected dir, first differing line on a mismatch):
  - C++: `core/tests/conformance/conformance_test.cpp` (in `hl7core_tests`, `[conformance]`; also the only writer).
  - C: `core/tests/c/conformance_client.c` + `core/tests/c/canon_writer.h` (header-only C canonical writer), ctest
    `conformance_c` via `core/tests/c/conformance.cmake` (globs fixtures, client compares + checks digests).
    Also exercises `hl7c_batch_create` (empty message_error batch = the session's layout; range / arg errors) and
    `hl7c_rows_error_name` (0.. non-empty, -1 NULL) -> ISS-214 (C part).
  - Python: `bindings/python/tests/test_conformance.py` (Session / Extractor / canonical_text; env overrides
    `HL7CORE_CONFORMANCE_FIXTURES`, `HL7CORE_CONFORMANCE_EXPECTED`).
- `core/tests/CMakeLists.txt`: conformance_test.cpp in hl7core_tests; `conformance_client` target + `conformance_c` test
  (`# frugal: verifies REQ-069`).

## Regenerate expected
    HL7CORE_CONFORMANCE_UPDATE=1 build/a-suite/core/tests/hl7core_tests "[conformance]"
then review `git diff tests/fixtures/conformance/expected` and rerun the three layers.

## Results
- Build clean (Release, tests + Python). `ctest -R conformance`: 4/4 pass (incl. `conformance: ...` and `conformance_c`).
- C output byte-identical to the C++ reference on first run; negative check (edited expected line) prints the first
  differing line.
- Python: `.venv-agent/bin/python -m pytest bindings/python/tests/test_conformance.py`: 2 passed (module from
  .venv-agent site-packages, not build/a-suite; no product code changed so the same sources).
- `frugal test --changed`: selection fell back to the whole ctest + pytest suite; 1 failure, unrelated and pre-existing
  at HEAD (bench/runners/java/Runner.java is unmodified): tests/test_bench_tokenize_untimed.py:66
  test_java_tokenize_counts_values_after_the_clock.

## Findings / caveats
- BUG (product, not fixed: core/src is read-only here): `dict_obx3` / `dict_obx6` items are never filled in
  `store_rows(..., "OBX")`. core/src/extract.cpp store_segment line 576: a kind item has `tag == 0`, so
  `(it.tag == row_tag) != row_items` skips it for OBX row segments; OBX-3 goes whole to extras and the column is null
  (visible in extract.canon: `obx3_dict` null, `# dict_obx3` empty). Fix: use the kind's segment for that check
  (`const uint32_t itag = it.kind ? segment_tag(msh ? "MSH" : "OBX") : it.tag;`, computing `msh` first). Affects
  core/src/extract.cpp; regression test in core/tests/extract_test.cpp (row-mode dict_obx3), then regenerate extract.canon.
- Current-behaviour parity gaps the suite now pins (R25 input): Extractor `bad` includes NM `""` (ISS-211) while the Session
  nulls it (`empty`); Session gives DTM, TM, CWE, CE a numeric `value` but not TS; NA in a vitals row takes the first
  value; the Extractor accepts a duplicate-MSH message the Session rejects (multiple_msh); waveform period OBX before the
  samples gives `no_period` (by design, ISS-143).
- ISS-214 Python part stays open: no Python wrapper calls `hl7c_batch_create` (`new_batch` uses `hl7c_batch_create_columns`);
  closing it needs a binding addition (product code).
- `c_abi_test.c` still has its own copy of the C writer; switching it to `canon_writer.h` is a small follow-up (not in my
  allowed file set).
- The extractor run uses one binding set (OBX-5 float32), so NA/SN/TS/TM OBX-5 go to extras; R25 should add binding sets
  (list, cmp, dt, tod groups) per type.
