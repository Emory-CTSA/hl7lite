# Code review 2026-11-19 (Fable): owner decisions, finding by finding

Source: `docs/reviews/2026-11-19-code-review.md`. Walkthrough with the owner 2026-11-19; implement after stage 11 (ISS-361..364)
closes. Each decided finding becomes an item (frugal-capture) when the walkthrough ends.

| id | decision | notes |
|---|---|---|
| S1 | linear-time matcher for the DES-021 regex subset (replace std::regex) | also resolves D1 (<regex> out of public headers); no stopgap (owner); regression test: 1 MiB field through `.*` under ASan |

| S2 | defer to ISS-390 (nanobind rewrite designs view lifetimes); document the hazard in docs/HL7CORE_PY.md meanwhile | confirmed: bindings.cpp:49 view() base = Batch, stores at :405-453 can reallocate |
| S3 | validate elem_type in hl7c_batch_create_columns (fixed-width/string/bytes only, in range; else HL7C_E_RANGE at the column) AND guard make_column in core against nested LIST | tests: capi_test + Python new_batch raise |
| S4 | per-message first-index cache for dispatch ref tags (resolved once per message), every dispatch() call reads it | gate: instruction screen on normal rows; test: many OBRs + no PV1 grows linearly. Mind S5 note on extract_site.cpp inlining (ISS-238 S5) |
| S5 | per-process random seed in text_hash (first verify no output order/ID depends on the hash) + entry cap applied inside obx3() too | gate: canon/digest tests unchanged, instruction screen |
| S6 | all three: opt-in max_message_bytes (reject too_large, counted; default no limit); shrink index/batch capacity after an outlier (threshold derived from the running typical size, no literal); zero BatchPool spare buffers on give (PHI hygiene) | gate: instruction screen + gate.py (memset cost on give), tests per part |
| S7 | one inline guard() for every hl7c_* entry (bad_alloc -> NOMEM, else INTERNAL); cabi lint checks each entry uses it | verify: c_ref instruction count 1.000; injected-throw test |
| S8 | debug line prints the segment name only when it is exactly [A-Z0-9]{3}, else '?' | test: malformed name never in debug output |
| S9 | MappedFile read() retries EINTR; CodingTable::load always verifies body hash + key order (load-time only, ~ms even for MB tables); .h7ct read with read() not mapped; MappedFile documents the no-truncation contract (corpora stay mapped) | tests: damaged/unsorted .h7ct rejected |
| S10 | fx_.text backed by a reused member std::string (no dangling view; one allocation less per rejected message) | gate: instruction screen (inlining-sensitive TU) |
| D1 | resolved by S1 (matcher behind an opaque handle; <regex> out of site.hpp) | |
| D2 | untangle: Outcome/SessionOptions/SessionOutputs to an extractor-owned site-types header (Session aliases), BatchReport + parse_batch out of message.hpp, TimeParser takes the zone; add an include-layer check test | no forwarding headers; ABI 7 unaffected; gate: symhash or instruction screen |
| D3 | pins are tool-time only (hl7core-profile checks them); document; remove unused runtime coding_* errors from the core loader (keep any C enum names, ABI 7 frozen); revisit with the code engine | |
| D4 | per-batch epoch bumped on trim/discard/copy/move-assign; runs valid only for (batch, epoch) | test: move-assign case reopens; gate: instruction screen |
| D5 | defer: ABI 8 candidate (binding without extras through the C store call) | record in docs/ABI_CHANGES.md "ABI 8 candidates" |
| D6 | runtime ISA check (level from the compile flags, __builtin_cpu_supports) at Python module init and C handle creation; clear "needs x86-64-v3 (AVX2)" error instead of SIGILL | no ABI change |
| D7 | Session::bed_kinds() (no trim) for counts/names; hl7c_session_bed_count uses it (also O7) | |
| D8 | builtin routing-table load failure fails loudly; trailer documented as a checksum | test: corrupted builtin bytes fail |
| I1 | PlanRoutingTable::spec() returns an empty spec when b_ is null | test on a default table |
| D9 | owner question 2026-11-19: core processes one message at a time; MLLP stripping and message splitting belong outside core (test code; production has its own MLLP layer) -> see framing decision below | |
| Framing | move buffer splitting + MLLP out of libhl7core into test/bench support (C/C++ split function stays available there for tests and benchmarks; tools/io next to MappedFile); hl7c_split_buffer deprecated now, removed in ABI 8; Python add_buffer/split_buffer move to hl7core_testing; D9 resync/counters apply to the moved helper. parse() keeps its single-frame MLLP/BOM tolerance | reverses R17 (ISS-309) for splitting; owner 2026-11-19 |
| D10 | spec/profile-driven: units, version fallback, code tables from generated spec tables or the site profile; memo size and error cap become site/Session options with data-derived defaults or documented policy constants; one commit per literal + test (kJump leaves with framing) | |
| I2 | drop the has_escape whole-message fallback in slice_field if the parity tests (with escapes) agree; = O2 | gate: parity + instruction screen |
| I3 | remove trusted_ and its dead branches | gate: instruction screen |
| I4 | OpenRowsGuard on the lean path (store_message) | test: injected mid-row throw leaves the batch usable |
| I5 | site keeps one Outcome; add() returns a reference valid until the next add (= O3) | gate: instruction screen + allocation count |
| I6 | versioned binding: bump sb.version in bind/bind_kind/set_extras; cache the check per (version, batch) (= O4) | gate: C-ABI instruction screen (c_ref) |
| I7 | fold into ISS-390 (= O6) | |
| I8 | one tag packer, one UTF-8 validator (the fast one), one hash mix/entry-size definition; drop unused n_ and the stale comment | gate: symhash / instruction screen |
| I9 | limit routing tables to 255 plans (generator + loader reject a 256th) | boundary test |
| I10 | hl7c_session_take allocates handles first, then takes | test: injected allocation failure keeps rows |
| I11 | ASCII-only lower-case for unit matching | test under a non-C locale |
| I12 | no change: ruff F821 false positive (closure variable) | |
| I13 | fix in the moved split helper: memchr line ends then 'MSH'; spans written straight to the caller; one Python call | bench corpus loading only |
| O1 | try: non-ASCII accumulator in parse()'s block scan, valid_utf8 pass only when a byte >= 0x80 was seen; keep only if instruction screen + durability + gate.py pass (ISS-382 method) | |
| O2-O7 | = I2, I5, I6, S4, I7 (ISS-390), D7 | |
| TU note | short section in docs/DESIGN.md listing .cpp splits kept for GCC inlining (ISS-238 S5, ISS-290 numbers) | doc only |

## Items and order (owner 2026-11-19)
One item per finding, under one umbrella task. Order after stage 11: (1) security S3-S10, I1, D6; (2) S1 matcher (+D1); (3) correctness I3, I4, I8-I11;
(4) framing move (D9, I13, hl7c_split_buffer deprecation); (5) design D2 (last: it moves code the others edit), D3, D4, D7, D8, D10; (6) speed I2, I5, I6, O1,
each gated on a quiet machine; (7) docs (S2 warning in HL7CORE_PY.md, D5 ABI 8 candidate, TU note). Then the I/O follow-ups, validate, ISS-390.

## Owner decisions 2026-11-19 (after the walkthrough)
- ABI 8: one bump bundling D5 (no-extras store), hl7c_split_buffer removal (D9), hl7c_validate_* (REQ-076) and ISS-390's needs; timed with ISS-390, planned once validate's C++ API exists.
- hl7c_split_buffer in ABI 7: mark `[[deprecated]]` in the header (binary unchanged; abi_surface/abi_compat must stay green).
- Stage 12 / spec lock: wait for the hl7 spec update; profiles/hl7/hl7_spec.lock stays.
- ISS-388, ISS-300: revisit now.
- phase-d: merge to main after the close-out record (main is an ancestor: fast-forward).
- bench/: phi files moved by the owner; the rest removed 2026-11-19.
- Batched answers (owner 2026-11-19): S6(c) zeroing kept even above the 0.2% limit on g1 rows (cost reported); S7 test-only
  fault-injection hook under HL7CORE_BUILD_TESTS; S5 seed only the lookup memos if any output depends on the hash; three agents
  (sec-a, sec-b, docs-c) at once; S1 next; I8 after S1; agents commit on branches, the lead cherry-picks after tests/gates.
- S1 matcher design (owner 2026-11-19): a lazily built DFA for match-only patterns, a Pike VM for rewrites (captures for $n). Plans
  for S1 (ISS-392), framing move (ISS-409), D2 untangle (ISS-402) and validate (REQ-076) by planner agents, owner reviews each.
- ISS-388: runner flag to skip the lexical check in gate.py/pstat runs (benchmark runs keep it); note in DES-053 that earlier gate history isn't comparable.
- ISS-300: keep deferred; planner designs the "open only the rows the call needs" contract change (ISS-273) for owner review, scheduled after I2/I5/I6/O1.
- Stage-11 leftovers: reword site-sense "profile" in C++ comments (comment-only, symhash identical); fix render_field_tables.py wording and regenerate FIELD_ENGINES.md/FIELD_PLANS.md; ISS-100/ISS-105 titles name the benchmark's --router mode.
- I/O review follow-ups (owner: minimal test/bench code, not a production reader/writer): Parquet docstring drops the extras claim; round-trip test covers list columns, nulls and CRLF; docs/API_REVIEW.md R20 says tools/pipeline holds only DDL.

## Stage-11 leftovers (ISS-364 report)
- C++ comments in core/, cabi/, bindings/python/src still say "profile" in the site sense.
- docs/FIELD_ENGINES.md, docs/FIELD_PLANS.md are generated (tools/codegen/render_field_tables.py): emitter wording + regenerate.
- ISS-100, ISS-105 titles say "parse_plan_routing on/off" where the bench mode is `--router`.
- Batch-B/S1 follow-ups (owner 2026-11-19): S1 rewrite quadratic case -> prune dead (state, position) pairs within one replace_all (bitmap program x field bits), step-ratio regression test; S6(b) cost accepted (vitals g100 +0.22%, g1 +0.36%); S6(b) kOutlier=8, kWindow=16, kMinRows=64 become named, documented policy constants (the running average is the derived part); S5 deviation accepted (past the cap a new OBX-3 text gets an entry but no lookup slot; memo clears at message start).
- S1 rewrite pruning memory (owner 2026-11-20): bitmap cap derived from max_message_bytes when set (else a named, documented policy constant); release the bitmap after a call that grew it past the typical size (S6b outlier rule). After batch E and the framing move land (plumbing touches session/extract files).
- Phase E scope (owner 2026-11-20): plan ABI 8 + nanobind now and implement everything tonight (ABI 8 bundle, ISS-390/432/433/434 included); owner reviews and revises the ABI 8 and nanobind design and issues in the morning. Overnight timing: speed gate since 3cd6768, gated speed items, ISS-220 kernel record, --cpp-map, plus hl7core validate speed and hl7core-py get/validate speeds. ISS-403: remove the runtime coding_* site errors in ABI 8. Fallback: a speed item failing its gate is dropped; an undecided design point is deferred to phase F; both reported.
