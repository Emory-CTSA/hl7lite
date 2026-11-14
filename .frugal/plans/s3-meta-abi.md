# S3b: row-metadata kinds in the C ABI and Python

Trace: OBJ-001 > CAP-004 > REQ-067 (C ABI and Python expose the plan extractor). Builds on ISS-275 (C++ only, implemented)
and ISS-225 (enum names from one source). Planner draft 2026-11-14; owner answers at the end.

Proposed items:
- ISS-new "S3b: C ABI and Python bind the row-metadata kinds (row_ordinal, row_segment, record_offset, record_length) and
  pass a source offset to the extractor's store call"; part_of REQ-067; depends_on ISS-275.
- ISS-new2 (bug) "Session casts the message length to int32 unchecked (source_length wrong above 2 GiB)"; part_of ISS-234.

## 0. Today
- C++: `StoreBinding::Kind` row_ordinal=8, row_segment=9, record_offset=10, record_length=11 (`extract.hpp:300-301`; 6 text,
  7 fill). Values from `RowMeta{ordinal, length, offset}` (`extract.hpp:74`) to store_message / store_rows. `prepare_rows`
  needs ncols == 1 (`extract.cpp:1706`); `write_meta` (`extract.cpp:1855`): int32 for ordinal, segment, length; any integer
  for offset; a wrong type throws (`batch.cpp:155`).
- Session already writes them (seq, obx_seg, source_offset, source_length; `session.cpp:478-481`, `:935-938`); no gap.
  Bug: `session.cpp:938` casts the length to int32 unchecked.
- C ABI gap: `hl7c_extractor_bind_kind` accepts 1..5 (`c_api.cpp:413`); `HL7C_ITEM_*` stop at 5 (`hl7core_c.h:152-156`);
  `kItemKindNames` has 6 entries (`c_api.cpp:230-232`); internal `store()` passes no RowMeta (`c_api.cpp:163,165`); store
  calls take no source offset (`hl7core_c.h:165,167`).
- Python: `Extractor.bind_kind` looks names up in the ABI table (`bindings.cpp:387-394`); store_message / store_rows
  (`bindings.cpp:411-420`) take no source_offset.
- Enum contract: every group contiguous except TIME (`hl7core_c.h:86-87`); 6 item-kind names asserted in
  `capi_test.cpp:644`, `core/tests/c/conformance_client.c:103`.
- Comment bug: `extract.hpp:296` says the row-metadata kinds are "store_rows only"; store_message (`:338`) writes them too.

## 1. API additions (additive in ABI 6)
- `HL7C_ITEM_ROW_ORDINAL 8`, `HL7C_ITEM_ROW_SEGMENT 9`, `HL7C_ITEM_RECORD_OFFSET 10`, `HL7C_ITEM_RECORD_LENGTH 11`
  (static_asserts against `StoreBinding::Kind`). `HL7C_ENUM_ITEM_KIND` names 0..11; 6 text and 7 fill listed, not bindable
  (`HL7C_E_RANGE`, position = kind).
- `bind_kind` accepts 8..11 with ncols == 1.
- `hl7c_status hl7c_extractor_store(hl7c_extractor*, hl7c_batch*, const char* msg, int64_t len, const char* row_segment,
  int64_t source_offset)`: row_segment NULL = one row per message; row_ordinal 0.. per call; row_segment = segment index
  (-1 none); record_offset = source_offset; record_length = len. store_message / store_rows = source_offset 0.
- Column types: int32 for row_ordinal, row_segment, record_length; int64 for record_offset; else `HL7C_E_BINDING` at the
  column (`check_bindings`).
- len > INT32_MAX with record_length bound: `HL7C_E_RANGE` position 3.
- Python: `store_message(batch, message, source_offset=0)`, `store_rows(batch, message, row_segment="OBX",
  source_offset=0)`; `item_kind_names()` 12 names.

## 2. Edit scope
- `core/include/hl7core/hl7core_c.h`, `core/src/c_api.cpp`, `core/tests/abi_surface.txt`, `core/tests/capi_test.cpp`,
  `core/tests/c/conformance_client.c`
- `bindings/python/src/bindings.cpp`, `bindings/python/tests/test_extract.py`
- `docs/ABI_CHANGES.md`, `docs/EXTRACT_WIRING.md`
- Bug fixes: `core/src/session.cpp`, `core/include/hl7core/extract.hpp` (comment), `core/tests/extract_test.cpp`
- Unchanged: `core/tests/compat/abi6/*`, canon fixtures.

## 3. Tests
- `capi_test.cpp`: bind the four kinds plus plan items; `hl7c_extractor_store(..., "OBX", 1234)` on a 3-OBX message:
  ordinal 0,1,2, segment indexes, offset 1234, length len; one row per message: segment -1; equal to C++ store_rows with
  the same RowMeta; kinds 6, 7 `HL7C_E_RANGE`; int64 row_ordinal column `HL7C_E_BINDING`; store_message offset 0.
- `test_extract.py`: bind by name, store with source_offset, check the numpy columns; `bind_kind("fill", 0)` raises.
- Session length check (bug): a length above INT32_MAX rejected or counted (fake length).
- No canon or digest change expected; only the enum count assertions change.

## 4. Steps
1. Header. 2. c_api.cpp. 3. abi_surface.txt (additive only). 4. C++ test and C client count. 5. Python binding and test.
6. Docs. 7. Session length bug and comment. 8. `frugal index`, `frugal annotate check`, `frugal test`.

## 5. Risks
Callers hard-coding 6 item-kind names (only our tests) see 12; text and fill exposed as names (not bindable).

## 6. Owner questions
Q1 kind numbering: 8..11 = C++ kinds, 6 text and 7 fill listed not bindable. Recommend yes.
Q2 one `hl7c_extractor_store(..., row_segment, source_offset)` (like hl7c_session_add) instead of "_at" variants or a
setter. Recommend yes.
Q3 row_ordinal starts at 0 per call, no caller start. Recommend yes.
Q4 wrong column type -> `HL7C_E_BINDING` at the column in check_bindings. Recommend yes.
Q5 len > INT32_MAX with record_length -> `HL7C_E_RANGE` position 3; fix Session's unchecked cast too. Recommend yes.
Q6 names: keep C++ kind names record_offset / record_length (one source, ISS-225), document the mapping to Session's
source_offset / source_length; a rename is a separate offer. Recommend keep.

Owner answers 2026-11-14: all recommendations accepted (Q1-Q6). Session length above INT32_MAX: count it (not reject).
Fix the extract.hpp:296 comment.
