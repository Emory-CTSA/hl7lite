# Step 7: R8 and fixes (agent a-misc)

## A. REQ-067 dictionary items in row mode
- Bug: `PlanExtractor::store_segment` (core/src/extract.cpp) skipped kind items (dict_obx3/6, tag 0) in `store_rows(..., OBX)`.
- Fix: effective tag of a kind item (MSH kinds -> MSH, OBX kinds -> OBX) is compared with row_tag.
- Test: core/tests/extract_test.cpp "store_rows: a dict_obx3 item with tag 0 ...".
- tests/fixtures/conformance/expected/* regenerated (dir is untracked, so `git diff` shows nothing; extract.canon now has
  non-null `obx3_dict`).

## B. ISS-221 persisted check
- tests/test_gen_synth_corpus.py (5 tests, `.venv-agent/bin/python -m pytest tests/test_gen_synth_corpus.py -q`).
- Mixed tolerance: each kind within 0.2 absolute of RATIO (40 messages, seeded).

## C. R8 (ISS-207)
- canonical.cpp/.hpp -> core/testing (hl7core_testing); header path `hl7core/canonical.hpp` unchanged (testing include dir).
- SHA-256 stays in core: router.cpp (H7FE2 hash) is a product caller. New core/include/hl7core/sha256.hpp + core/src/sha256.cpp;
  router.cpp include coding.hpp -> sha256.hpp.
- coding.hpp/.cpp: run-time reader only (CodingTable/CodingSet, new `CodingTable::load(ptr,size,expect)` view over a buffer,
  free `load_coding(ptr,size,table,expect)`).
- core/tools/profile/coding_compile.{hpp,cpp}: CsvErr/CsvError, compile_coding_csv, LoadedCoding, profile `load_coding`.
  Library `hl7core_coding_compile` (no yaml-cpp), built with tests or the tool; linked by hl7core_profile_yaml and hl7core_tests.
- Includes updated: cli.cpp, profile_yaml.cpp, coding_test.cpp, profile_tool_test.cpp.
- profile.hpp comments still say "load_coding() in coding.hpp" (not my file): update to coding_compile.hpp.
