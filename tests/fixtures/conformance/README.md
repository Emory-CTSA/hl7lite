# Conformance fixtures (R26, docs/API_REVIEW.md 5.4.3)

One fixture set and one expected-output set, consumed by three runners that must all produce the same text byte for byte:

| Layer | Runner | Run |
|---|---|---|
| C++ (reference) | `core/tests/conformance/conformance_test.cpp` (in `hl7core_tests`, tag `[conformance]`) | `ctest -R conformance` |
| plain C | `core/tests/c/conformance_client.c` (only `hl7core_c.h`; writer `core/tests/c/canon_writer.h`) | ctest `conformance_c` (`core/tests/c/conformance.cmake`) |
| Python | `bindings/python/tests/test_conformance.py` (`hl7core.Session`, `Extractor`, `canonical_text`) | `pytest bindings/python/tests/test_conformance.py` |

`*.hl7` here are small synthetic messages (no real data), one message per file, LF segment ends in the file. Every runner
reads them in file-name order and turns CRLF / LF into CR, dropping trailing CRs.

## Expected output (`expected/`)

- `session.canon`: a Session over the profile `profiles/site/emory.profile.json` (all bed kinds, patient_to_bed and ADT on):
  one `# add <file> kind= error= rows= cid=` line per fixture (source_offset = file index), then every batch of `take()`
  as `# take <label> rows=<n>` + its canonical JSON lines (DES-012; bed kinds in profile order, adt_event,
  patient_to_bed, message_unrouted, message_error), then `# report ...` and one `# <group> k=v ...` line per counter
  group (rows, errors, time, patient_to_bed; keys sorted).
- `extract.canon`: one PlanExtractor (UTC profile = `hl7c_extractor_create(NULL)`), fixed binding set: MSH-7 -> dt group
  (timestamp_ns, uint8, int16), OBX-2 -> code group (uint8, string), OBX-3 -> `dict_obx3` (uint16, dictionaries on),
  OBX-5 -> float32 (routed by OBX-2), extras. Per fixture `store_rows(..., "OBX")` into a fresh batch:
  `# store <file> code=<C status> rows=<n>` + canonical lines; then `# report ...` and `# dict_obx3 <i>=<text> ...`.
- `digests.txt`: FNV-1a 64 of each `.canon` file (every runner checks both the file and its digest).

**These files record the current behaviour, not the R25 rules.** Examples visible in them today: the Extractor counts an
NM `""` as `bad` while the Session nulls it (counted `empty`; ISS-211); DTM, TM, CWE and CE OBX-5 values get a numeric
`value` in the Session while TS does not; the Extractor stores a duplicate-MSH message the Session rejects; with this binding
set NA/SN/TS/TM OBX-5 values go to extras as text. When R25 (or any deliberate behaviour change) lands, regenerate and
review the diff, and add an entry under "Expected-file history".

## Expected-file history

- ISS-223 (step 4): `session.canon` `# report` line gains `first_too_wide_index=1 first_too_wide_pos=534` (the Session now records
  the first too_wide value: index = message ordinal since reset_report, pos = byte offset of its OBX-5 field in that message;
  all three printers print `numbers.first_too_wide_index/_pos`, -1 when none). `digests.txt`: the `session` digest follows
  (e660d76c30ab4aee -> d46e772776121de5). Nothing else changed; `extract.canon` untouched.

- ABI 6 (ISS-208): `session.canon` label `# take patient_adt_event` -> `# take adt_event` (record rename, R18). Nothing else.
- REQ-067 row-mode dictionaries (step 7 Task A, core/src/extract.cpp `PlanExtractor::store_segment`, now line 579):
  `extract.canon` vs the 02:18 build/a-suite output (build/a-suite/core/tests/conformance/extract.canon). Root cause of the
  old output: kind items (`dict_obx3`, `dict_obx6`, `dict_msh3`, `dict_msh4`, `partition_key`) are bound with `tag == 0`, and
  the old row filter `(it.tag == row_tag) != row_items` therefore skipped them for every OBX row segment; the fix compares
  the kind's own segment (OBX for `dict_obx*`, MSH for the rest) with `row_tag`. Compared column by column (a plain `diff`
  shows whole JSON rows, so it lists `obx2_code` and `value` only as unchanged context on the same line):
  - `obx3_dict`: null -> the dictionary index on all 20 OBX rows (fixtures 01-05, 09-11); the only typed column that changed.
  - `extras`: exactly the 20 `OBX`/field 3 entries removed (OBX-3 is now consumed by the dictionary item); nothing added.
  - `obx2_code`, `obx2_raw`, `value`, `msh7_*`: unchanged on every row. OBX-2 and OBX-5 are plain (segment, field)
    bindings with a non-zero tag, which the fix does not touch (line 592 filter), so no change was expected there.
  - `# report`: typed 39 -> 59, extras 389 -> 369, undecoded 387 -> 367 (the 20 OBX-3 fields, typed instead of extras).
  - `# dict_obx3`: empty -> the 13 OBX-3 texts in first-seen order (indices 2..14).

## Regenerating

    cmake --build build/a-suite --target hl7core_tests
    HL7CORE_CONFORMANCE_UPDATE=1 build/a-suite/core/tests/hl7core_tests "[conformance]"
    git diff tests/fixtures/conformance/expected      # review: every changed line is a behaviour change
    ctest --test-dir build/a-suite -R conformance && pytest bindings/python/tests/test_conformance.py

The C++ runner is the only writer; the C and Python runners never rewrite the expected files. Adding a fixture changes
both `.canon` files (regenerate; keep the file-name prefix order).
