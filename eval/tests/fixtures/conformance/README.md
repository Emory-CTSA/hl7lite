# Conformance fixtures (R26, docs/API_REVIEW.md 5.4.3)

One fixture set and one expected-output set, consumed by three runners that must all produce the same text byte for byte:

| Layer | Runner | Run |
|---|---|---|
| C++ (reference) | `eval/tests/core/conformance/conformance_test.cpp` (in `hl7core_cabi_tests`, tag `[conformance]`) | `ctest -R conformance` |
| plain C | `eval/tests/core/c/conformance_client.c` (only `hl7core_c.h`; writer `eval/tests/core/c/canon_writer.h`) | ctest `conformance_c` (`eval/tests/core/c/conformance.cmake`) |
| Python | `eval/tests/bindings/python/test_conformance.py` (`hl7core.Session`, `ParsePlanExtractor`, `hl7core_testing.canonical_text`) | `pytest eval/tests/bindings/python/test_conformance.py` |

`*.hl7` here are small synthetic messages (no real data), one message per file, LF segment ends in the file. Every runner
reads them in file-name order and turns CRLF / LF into CR, dropping trailing CRs.

## Expected output (`expected/`)

- `session.canon`: a Session over the profile `profiles/sites/emory.profile.json` (all bed kinds, visit_to_bed and ADT on):
  one `# add <file> kind= error= rows= cid=` line per fixture (source_offset = file index), then every batch of `take()`
  as `# take <label> rows=<n>` + its canonical JSON lines (DES-012; bed kinds in profile order, adt_event,
  visit_to_bed, message_unrouted, message_error), then `# report ...` and one `# <group> k=v ...` line per counter
  group (rows, errors, time, visit_to_bed; keys sorted).
- `extract.canon`: one ParsePlanExtractor (UTC profile = `hl7c_parse_plan_extractor_create(NULL)`), fixed binding set: MSH-7 -> dt group
  (timestamp_ns, uint8, int16), OBX-2 -> code group (uint8, string), OBX-3 -> `dict_obx3` (uint16, dictionaries on),
  OBX-5 -> float32 (routed by OBX-2), extras. Per fixture `store_rows(..., "OBX")` into a fresh batch:
  `# store <file> code=<C status> rows=<n>` + canonical lines; then `# report ...` and `# dict_obx3 <i>=<text> ...`.
- `digests.txt`: FNV-1a 64 of each `.canon` file (every runner checks both the file and its digest).

**These files record the current behaviour, not the R25 rules.** Since step 5d the ParsePlanExtractor follows the R25 null, list and
conversion rules; the Session follows them from step 5e. Examples visible in them today: DTM, TM, CWE and CE OBX-5 values get a numeric
`value` in the Session while TS does not; the ParsePlanExtractor stores a duplicate-MSH message the Session rejects; with this binding
set NA/SN/TS/TM OBX-5 values go to extras as text. When R25 (or any deliberate behaviour change) lands, regenerate and
review the diff, and add an entry under "Expected-file history".

## Expected-file history

- Step 5d (ISS-232: ISS-211 `""` -> null, ISS-233 list positions, Q3 everywhere; owner review of build/5d-expected/*.diff before
  regenerating). `extract.canon`, compared column by column: 01_vitals_nm OBX 2 NM `""`: `value` stays null, its extras entry (`""`) is
  gone, counted `empty` instead of `bad`; 02_vitals_types OBX 2 SI `3`: `value` null -> 3.0 (Q3: an integer converts into the float32
  column), its extras entry gone. `# report`: bad 2 -> 1, typed +1, extras -2, undecoded -1 on the old fixtures. New fixtures (additions,
  both files): 13_types_numeric (NM / SI / CQ x value, `""` field / repetition / component, empty, bad, escape, rounded, u16 range),
  14_types_sn (comparator, num1, separator/suffix, num2, `""`, bad comparator / number, repetitions), 15_types_list (NA / NR / MA:
  bad token, empty token, `""` token, `""` field), 16_types_time (DTM / TS / DT / TM / DR: `""`, bad, TS.2), 17_types_coded_text
  (CWE / CNE / ID / IS / ST / TX / FT / MO / CP: `""`, `""` component, repetition, escapes stored raw), 18_waveform_nan (NA samples
  `1^^3^""^5` and `""` in a waveform). `session.canon` (Session unchanged until 5e): only the new fixtures' lines and the summed
  counters. With this binding set NA, DTM/TM and coded `""` fields have no column and stay text in extras.
  SN.3 column (ISS-232, owner 2026-11-08; reviewed as build/5d-expected -> build/5d-expected2): `sn_cmp` gains the SN.3 entry
  (target `sn_sep`, a uint8 SnSep code; the cmp group is comparator, SN.2, SN.3, SN.4). This binding set has no cmp group, so SN.3
  stays text: `extract.canon` 14_types_sn OBX 1/2/4 list their SN.3 and SN.4 extras in component order (SN.3 is now a plan entry,
  sliced in order, instead of an unplanned part appended last); two new rows, OBX 10 `^1^.^5` and OBX 11 `^1^x^2` (bad separator).
  `# report`: rows 73 -> 75, typed 179 -> 185, extras 801 -> 815, undecoded 795 -> 809. `session.canon`: fixture 14 rows 9 -> 11
  (`source_length` of its rows follows the longer message), `take vitals` 62 -> 64, report bad 24 -> 26 (the Session counts the two
  new SN fields bad until 5e). Digests follow.

- ISS-223 (step 4): `session.canon` `# report` line gains `first_too_wide_index=1 first_too_wide_pos=534` (the Session now records
  the first too_wide value: index = message ordinal since reset_report, pos = byte offset of its OBX-5 field in that message;
  all three printers print `numbers.first_too_wide_index/_pos`, -1 when none). `digests.txt`: the `session` digest follows
  (e660d76c30ab4aee -> d46e772776121de5). Nothing else changed; `extract.canon` untouched.

- ABI 6 (ISS-208): `session.canon` label `# take patient_adt_event` -> `# take adt_event` (record rename, R18). Nothing else.
- Step 5 A (ISS-234, owner review 2026-11-16): `session.canon` now comes from the Session on ParsePlanExtractor (`hl7c_session_*` and
  the C++ writer both), OBX-5 typed by OBX-2. Every changed line is one of the R25 rules listed in eval/tests/core/session_diff_test.cpp;
  `extract.canon` untouched. Rows (23):
  - `q2_value_null`: OBX-2 with no float target -> `value` null, OBX-5 kept in `value_text`: 02 DTM/TM/CWE/CE, 03 NA,
    15 NA (3 rows)/NR/MA, 16 DTM/TS/DT/TM/DR, 17 CWE (2 rows) and MO (`mo_dec`, an exact decimal; `12.50^USD` was 12.5).
  - `q2_value_text`: `value_text` = OBX-5 whole where the old Session had a single exact token (02 TM `120500.25`, 16 TM `25`).
  - `r25_null_token` / `r25_empty_tokens`: a `""` token is no value and an exact value has no `value_text` (13 NM `""~73` -> 73;
    `74~""`, `75^""`: no `value_text`); 18 waveform `1^^3^""^5`: same samples, `samples_text` null (a `""` sample is a NaN
    placeholder counted empty, not bad: ISS-233).
  - `r25_si_range`: SI -> `si_u16`; 13 SI `70000` is out of range: `value` null, `value_text` "70000".
  - `q2_numbers`, `# report`: rounded 4 -> 1, too_wide 2 -> 0, first_too_wide_* -> -1 (no float attempt on 02 DTM/TM/CWE/CE,
    16 time types), bad 26 -> 6, empty 13 -> 10. Empty, traced per message (old -> new): 13 +4 (OBX 1 `""~73` bad -> empty and
    OBX 2/3 `74~""`/`75^""` +1 each: r25_null_token, every token counted; OBX 13 CQ `""^bpm` bad -> empty: R25 `""` -> null),
    14 -1 (SN `""`), 15 -1 (NA `""` in a numeric row), 16 -2 (DTM/TM `""`), 17 -4 (CWE/IS/ST/MO `""`): no float attempt on a
    non-numeric OBX-2 (q2_numbers); 18 +1 (the waveform `""` sample, r25_null_token). 13 OBX 11 SI `70000` is bad (r25_si_range).
- REQ-067 row-mode dictionaries (step 7 Task A, core/parse/extract.cpp `ParsePlanExtractor::store_segment`, now line 579):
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
- ABI 9 (ISS-506..513): `session.canon` label `# take patient_to_bed` -> `# take visit_to_bed` (record rename); its 3 rows gain the
  two appended columns `start_time_ns` and `prior_visit_id` (both null: no closing or renaming row here); the counter line
  `# patient_to_bed ...` -> `# visit_to_bed ...` with the new keys `end_by_bed=0` and `unit_displaced=0`. No other line;
  `extract.canon` untouched. `digests.txt`: the `session` digest follows (652f134082b10db0 -> 9d81f3cb640e83af).

## Regenerating

    cmake --build build/a-suite --target hl7core_cabi_tests
    HL7CORE_CONFORMANCE_UPDATE=1 build/a-suite/core/tests/hl7core_cabi_tests "[conformance]"
    git diff eval/tests/fixtures/conformance/expected      # review: every changed line is a behaviour change
    ctest --test-dir build/a-suite -R conformance && pytest eval/tests/bindings/python/test_conformance.py

The C++ runner is the only writer; the C and Python runners never rewrite the expected files. Adding a fixture changes
both `.canon` files (regenerate; keep the file-name prefix order).
