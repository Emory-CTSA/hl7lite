# ISS-382: Message::find_segment over a compact segment-tag array (plan 2026-11-18, owner approved the approach)

Trace: ISS-382 > DES-054 > REQ-032 > CAP-006 > OBJ-001 (benchmark finding); the API serves REQ-068's Message access.

Cause (investigation, build/meas/iss382/): hl7-2-large messages have 602 segments and no PV1, so the runner's `first_seg(m, "PV1")`
(`bench/runners/hl7core/hl7core_runner.cpp` ~555) scans every segment; each step reads `seg_begin_`, `first_`, `field_begin_` and
the segment bytes; with parse reuse the message is cold (L3). get: 430K msg/s (p50 2.17 us) vs rust-hl7-parser 714K (name map
built in its parse). Not a harness artifact; the `exact_tag` scan alone gives nothing.

Change:
- `core/include/hl7core/message.hpp`: `detail::IndexBuf seg_tag_` (the `exact_tag` of each segment; 0 for names over 4 bytes);
  `std::size_t find_segment(std::uint32_t tag, std::size_t from = 0) const` (linear scan of `seg_tag_`, `SIZE_MAX` if none);
  `exact_tag()` may read `seg_tag_` in O(1).
- `core/src/message.cpp` `parse_impl`: one 4-byte store per segment in the existing loop; cleared with the other index arrays.
- `bench/runners/hl7core/hl7core_runner.cpp`: `first_seg` uses `m.find_segment(hl7core::segment_tag(...))` (library API).
- `bench/SPEC.md` hl7core row: mention the segment find. `docs/ARCHITECTURE.md` or the Message doc: the new call.
Tests: `core/tests/message_test.cpp` (or the file that tests exact_tag): first match, `SIZE_MAX` for a missing name in a 600+ segment
message, `from` honoured, names over 4 bytes never match, `seg_tag_` equals `exact_tag(i)` for every segment (fuzz corpus).
Gates: `tools/gate.py reg --rows auto` (parse/full-take rows: the extra store per segment must stay within the limit; layout
verdict applies) and the get rows of the runner; the expected effect is hl7-2-large get ~430K -> ~1.5M msg/s.
Not done: precomputed indices in the runner (benchmark-specific shortcut, owner rule).
