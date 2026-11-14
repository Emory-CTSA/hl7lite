# API_REVIEW.md refresh (read-only review 2026-11-14, phase-d @ fb8b933)

Scope: docs/API_REVIEW.md (last full update 1dc1fb4, 2026-11-07) vs the current code. R11/R12 row wording is left to the
ISS-246 close-out. Evidence: frugal outline/refs, ranged reads, `wc -l`. S = stale, T = still true, W = wrong.
Lead spot-checked: 46 `HL7C_API` functions; `U32` back (engine.hpp:212-213); `hl7c_session` holds a `BedRowBuilder`
(c_api.cpp:48-52); `Session::check` delegates to `BedRowBuilder::check` (session.hpp:32); extract.cpp 2106, text.hpp 2718.

## Current figures (replace every figure in 5.1, 1.1 and table counts)
- C ABI: `HL7C_ABI_VERSION 6` (hl7core_c.h:37), unreleased (ABI_CHANGES.md:41, :117-139). 46 functions: batch 9,
  extractor 15, profile 7, session 11, other 4 (abi_version, schema_json, enum_name, split_buffer). 4 handles. 15 column
  types (`HL7C_T_UINT32 = 14`), 7 records (hl7core_schema.h:9-35).
- Plain-C tests (c_abi_test.c + conformance_client.c) cover 29 of 46. Not covered: extractor_{clear_dictionaries, counter,
  reset_report, set_debug_log, store, store_message}, profile_{fixed_offset, kind, kind_count, name, zone}, schema_json,
  session_{add, reset_report, reset_stream, set_debug_log}, split_buffer.
- Python: bindings.cpp 585 (was 591); session.py 289 + records.py 218 + profile.py 94 = 601 (session.py alone was 593).
- Row builders: extract.cpp 2106 / extract.hpp 637 (PlanExtractor); bed_rows.cpp 1366 / bed_rows.hpp 402 (BedRowBuilder,
  live behind `hl7c_session`); session.cpp 1271 / session.hpp 57 (new Session: runner `--new-session` and tests only).
- Profile loader: profile.cpp 734 + profile_loader.hpp 281 + recipe_compile.cpp 651 = 1666; recipe.cpp 427; json.cpp 416.
- Reports: shared `NumberCounts`, `FirstTooWide` (report.hpp, 66); `BatchReport` (message.hpp:361), `BedReport`
  (bed_rows.hpp:120), `hl7c_report` (hl7core_c.h:136, superseded by `hl7c_extractor_counter`). Hot-path `std::map` gone.
- text.hpp 2718 (not split); c_api.cpp 777.

## 1. Section by section
- Header (:3-7): S (branch p0-hl7core-plan; "no proposal applied" — many are: R3/R18/R22, R8).
- Directory layout (:9-51): Proposed/Review T (step 10 not run). Today column S: core/parse has bed_rows + session;
  core/parse/sites gains recipe_compile.cpp, profile_loader.hpp, sha256.*; coding compiler in core/tools/profile/
  coding_compile.*; canonical in core/testing; compat.py in tests/hl7core_py/compat.py. "session.py under 250" met only by
  the split.
- Call graph (:61-173): S. Drop `hl7c_rows`/legacy, HookRegistry, `hl7c_session_add_buffer`, `KindBatch` (now `Records`),
  "ABI 5 / 5 handles". Add Session site layer -> PlanExtractor -> engines. `hl7c_session` -> BedRowBuilder until phase 2.
  `_bench` C++ bypass T (bench.cpp:17-22).
- 0 Concepts (:177-206): S. Session: C++ `Session` (session.hpp:28) + `BedRowBuilder`; Bed* names remain. Kind: R22
  applied; leftover `KindSpec::output` (profile.hpp:218). Resolver: HookRegistry gone. Coding: compiler in tools/profile.
  Rows (legacy): delete. Handles: 4.
- 1.1 (:216-254): S. Regenerate from hl7core_c.h. Removed: rows/extract_message, session_add_buffer, session_report/
  get_report/counter_count, `HL7C_COUNTERS_*`, kind_count/name, bed_error_count/name. Added: enum_name (12 groups),
  session_add_many, extractor_store, extractor_counter, two set_debug_log, profile_fixed_offset, outcome.warn,
  `HL7C_ITEM_*` to record_length. `hl7c_code` -> `hl7c_result` (Review cell's `hl7c_err_code` W; GLOSSARY:19 decided
  `hl7c_result`). `hl7c_batch_rows` -> `row_count` not applied (:114).
- 1.1a: T. check_bindings (c_api.cpp:126), store (:148), split_spans (:196) still in cabi (R17 open).
- 1.2: T (re-verify lines).
- 1.3 (:284-339): S. Gone: Message::emit, unescape (test-only), HookRegistry/HookFn, check_examples (tool),
  LegacyRowBuilder, decode_sn. Moved: Sha256 (sha256.hpp), compile_coding_csv/load_coding (tool), write_canonical
  (core/testing). `NumberCount` alias of `NumberCounts` (text.hpp:220). float_token callers: bed_rows.cpp, dispatch_bench.
  U32 back. New headers without rows: session.hpp, report.hpp, sha256.hpp, profile_loader.hpp.
- 1.4 (:341-376): S. `KindBatch` -> `Records` (records.py); Profile/exceptions in profile.py; `Rows` removed; `_core.*_names()`;
  add_buffer via add_many (ISS-240); compat.py at tests/hl7core_py (704 lines); `canonical_text`/`fnv1a64` still top-level
  exports (`__init__.py:3`, open).
- 1.5: runner 1351 lines; lines S; digit_stats_mode, process_*, recbench::number present (open); `--new-session` no row.
- 1.7: #1 #2 #4 done; #3 half (C++ in core/testing, Python exports open); #6 moot at 5f; #5 #7 #9 #10 open.
- 2(a): T content, lines S. 2(b): S (Session too_wide index/position ISS-223; new Session decodes OBX-5 via engines, shipped
  path not yet; cmp.hpp caller gone). 2(c): S. 2(d): S, collapse (legacy removed 4b8ba2e). 2(e): #4 #6 #7 #8 open; #6 now 5
  splitters: for_each_split, for_each_number_split (text.hpp:325), for_each_token_at (engine.hpp:264), each_token
  (extract.cpp:141), sample_tokens (bed_rows.cpp:48). 2(f): T, lines S.
- 3: S. Last four rows say "glossary rename (D5), not decided"; GLOSSARY:12-15 says decided (apply = ISS-200): W. Collapse
  done rows: hl7c_code, Rows, extras_table, HAS_EXTRAS_TABLE, KindBatch.
- 4.1/4.2: S; 4.2 superseded by 5.3 (collapse to a pointer). 4.4: T.
- 5.1: S (figures above). Spec validation still absent (CAP-008 childless): T. SIMD statement T.
- 5.2: needs Status column. W: R25 "orphan u32 engine removed" (back, ISS-212).
- 5.3: S status. W: step 8 says "v2 baseline"; R14 decided x86-64-v3 + v2 preset. Steps 6 and 7a landed with step 3 (4b8ba2e).
- 5.4.1: T (`kBuildTier` unfixed engine.hpp:104-111, ISS-210; no v2 preset). 5.4.2: annotate SN (decode_sn gone), u32
  back, `""` fixed, legacy gone. 5.4.3: recount (three-layer conformance exists: conformance_test, conformance_client.c,
  test_conformance.py, 20 fixtures; C coverage 29/46; tests/hl7lite 18 files). 5.4.4: #2 #5 #6 #7 #8 resolved; #4 partly;
  #1 #3 #9 open. 5.4.5: T (historical).

## 2. Status per R
| R | Status | Evidence / left |
|---|---|---|
| R1 | done | ISS-209; OBJ-001 "Fastest sequential HL7 v2 processor"; CAP-008, CON-010/011, REQ-071 |
| R2 | partly | 5.0-5d, 5e phase 1 (52a6681), rounds 1-2, ISS-267..269, ISS-275/283/284. Left: phase-2 gate + switch (c_api.cpp:50), 5f ISS-235, ISS-261/262/264/265, ISS-279, deferred ISS-263/276/278/282, ISS-238 |
| R3 | done | 4b8ba2e |
| R4 | done | 99c01f2; report.hpp; too_wide index. Leftovers: NumberCount alias, hl7c_extractor_report |
| R5 | done | ISS-225..227; minor N16 |
| R6 | done, deviation | examples in runtime loader (step6-refresh Q3) |
| R7 | done (middle option) | step6-refresh Q1/Q2/Q4 |
| R8 | done (interim location) | final homes at step 10; see N1 |
| R9 | partly; target stale | 53 -> 46, not ~28; N5, N6 |
| R10 | not started | waits for 5f; section 3 |
| R11/R12 | done except close-out | ISS-240..244 implemented; ISS-246 open |
| R13 | done, leftovers | list_push_i16; BedOutputs::find (ISS-235); NumberStats (step 8) |
| R14 | baseline only | v3 floor pre-existed (CMakeLists.txt:38-42); multi-versioning, simd/ header, window template params not started |
| R15 | deferred | CAP-008 childless |
| R16 | not started | step 11 |
| R17 | not started | split_spans/check_bindings/store in c_api.cpp; MappedFile in core (corpus.cpp:160) |
| R18 | done | 7 records |
| R19 | done in substance | tests/hl7lite (18 files) still via compat |
| R20 | items done; code not started | ISS-009 retired; TODO.md:14: file/DB output out of scope A |
| R21 | not started | hl7core_c static (core/CMakeLists.txt:18); _bench always built (bindings/python/CMakeLists.txt:21); wheel ships hl7core/bench, hl7core/testing (pyproject.toml:18) |
| R22 | done (C, Python); C++ leftover | KindSpec::output (profile.hpp:218, profile.cpp:397) |
| R23 | decided | ISS-219; pybind11 over the C ABI |
| R24 | not started | ISS-210, ISS-216, ISS-220; no kernel_bench, no v2 preset |
| R25 | mostly done | ISS-232/233/211; left: OBX-2 routing on shipped Session (phase 2); Python dt/dec/cmp/tod reassembly (absent) |
| R26 | partly | left: C coverage 29/46, hl7core-c runner contestant, Python micro-benches, retire tests/hl7lite, move tests/test_bench_* |

5.3 steps: done 1, 2, 3, 4, 6 (leftovers), 7a; partly 5, 7b (ISS-246); not started 8-11; 12 waits for the spec YAML.

## 3. Is each open R still right?
- R9: re-decide. "~28" predates ABI 6's justified additions. Restate as "no superseded or test-only calls at release";
  drop hl7c_extractor_report, store_message, store_rows before the freeze (Python uses only hl7c_extractor_store,
  bindings.cpp:373, :378) -> 43.
- R10: re-decide now in principle: with Session a thin preset over PlanExtractor (ISS-238), keep the extractor handle public
  (Python exports `Extractor`, __init__.py:2); scopes/siblings later as additive calls.
- R14/R24: keep, one change: a per-kernel table measured on one machine and checked in is a tuned literal (AGENTS rule 2).
  CPUID picks the highest compiled tier at load by default; a per-kernel override only when kernel_bench shows a
  consistent loss on >= 2 machines, with provenance. Window sizes become template parameters. Fix 5.3 step 8 to v3.
- R15: still right (deferred).
- R17: still right; also move check_bindings/store into PlanExtractor (bind validation is core logic, CON-010).
- R20 code part: mark "deferred: out of scope A (TODO.md:14)"; DDL emitters stay until step 10.
- R21: still right, more urgent (no shared libhl7core-c; wheel ships bench/testing subpackages).
- R23 / CON-011: `_bench` binds C++ directly (bench.cpp:17-22), against CON-011 as worded. Amend CON-011 to shipped
  bindings; gate `_bench` behind HL7CORE_BUILD_BENCH (R21).
- R25: still right; drop the Python reassembly item unless a user needs it.
- R26: still right; cover the 17 uncovered C calls after the R9 drops.
- R2 line target ("1340 -> 400"): drop; the gate is speed + one engine; 5f removes ~1770 lines.
- Rec. 4 (split text.hpp, 2718 lines): still right, step 8.

## 4. New findings (candidate R rows / issues)
- N1. Coding reader (CodingTable/CodingSet, coding.hpp:66, :110), sha256.cpp and MappedFile (only coding.cpp:87, tests,
  bench) are in libhl7core (core/CMakeLists.txt:4-6) with no product caller: move to the profile-tool library, or record
  them as planned run-time API (REQ-038).
- N2. `BatchReport` (message.hpp:361) shared by parse_batch and PlanExtractor with extractor-only fields (undecoded,
  dict_full, bad_utf8, time[]): split out an ExtractorReport.
- N3. Bed* names on the new Session (BedOptions/BedOutputs/BedReport/BedErr/HL7C_BED_*/HL7C_ENUM_BED_ERROR; also ADT
  rejects): rename to Session*; C names cheap only while ABI 6 is unreleased.
- N4. `KindSpec::output` vs YAML `record:` / `hl7c_kind_info.record` (R22 leftover).
- N5. Superseded calls kept in unreleased ABI 6: hl7c_extractor_report (hl7core_c.h:185 "kept until ABI 7"),
  store_message, store_rows.
- N6. `hl7c_batch_rows` -> `hl7c_batch_row_count` (owner review in 1.1) not applied (hl7core_c.h:114).
- N7. 5f blocker: `Session::check` delegates to `BedRowBuilder::check` (session.hpp:32), called at profile load
  (c_api.cpp:571): move profile validation into the loader before deleting bed_rows; add to ISS-235.
- N8. Duplicated site helpers session.cpp vs bed_rows (TextMemo, Obx3, ObxRow, HdrRes, Disp, Obr, Tm, nul, comp,
  text_only): ISS-235; state it in the doc.
- N9. Labels ISS-261..265 "R1/R6/R5/R4/R1x" collide with API_REVIEW R numbers: "S5-" prefix (step6-refresh Q5).
- N10. tools/gen_field_engines.py writes routing_tables.hpp (field_engines.hpp gone, ISS-213): rename at step 10.
- N11. CON-011 vs `_bench`; wheel ships hl7core/bench and hl7core/testing (R21).
- N12. Stale header comments: hl7core_c.h:203 cites bed_rows.hpp; "bed_to_observation" (hl7core_c.h:208, session.py)
  not in GLOSSARY.
- N13. Item status drift: `accepted` though landed: ISS-203, 208, 212, 213, 215, 222-231; ISS-202 superseded by ISS-234;
  ISS-210 (kBuildTier) and ISS-216 genuinely open.
- N14. R12 "under 250" met by splitting; total Python 601 vs 593 (ISS-246).
- N15. extract.cpp 2106 lines (3x since 1dc1fb4): candidate R27, split (store program, time/dt, dictionaries/extras, row
  metadata) at step 10.
- N16. session.cpp:245-262 parses schemagen `source:` strings at run time (logic_error): emit parsed structs (R5). Low.
- N17. `NumberCount` alias (text.hpp:220): two names, one concept; remove with the text.hpp split.
- N18. R24 machine-dependent table (section 3).
- No output-changing bug found. N7 breaks the build at 5f unless moved first; existing profile_test/capi_test cover it.

## 5. Proposed edits to API_REVIEW.md
1. Header: 2026-11-14, phase-d, base commit; "applied rows marked done <commit>".
2. 5.2: Status column (section 2); fix R25 u32; restate R9 (Q3); add R27 (N15) and R28 "placement and naming leftovers"
   (N1-N4, N16-N17).
3. 5.3: per-step status; step 8 -> v3; steps 3/6/7a landed together; "5f before 8-10".
4. 5.1: rewrite from the figures above.
5. 5.4: annotate resolved defects; recount 5.4.3.
6. Call graph and section 0: redraw / update rows.
7. 1.1 regenerated from hl7core_c.h by symbol (no line numbers); 1.3/1.4: drop removed symbols, add new headers and
   modules; symbol names + `frugal symbol` instead of line numbers.
8. 1.7, 2(d), 3, 4.1, 4.2: collapse done rows; glossary rows "decided, ISS-200 pending".
9. Directory layout: Today column only.

## Owner questions (recommendation first)
- Q1 When does ABI 6 freeze? At the phase-2 switch + R10 decision; apply N5, N6, C part of N3 before it.
- Q2 R10: keep the extractor handle public? Yes.
- Q3 R9: restate as "no superseded or test-only calls"? Yes (43 after N5).
- Q4 R24: CPUID default, overrides measured on >= 2 machines? Yes.
- Q5 CON-011: amend to shipped bindings, gate `_bench`? Yes.
- Q6 N1: move coding reader, SHA-256, MappedFile out of libhl7core until a run-time consumer exists? Yes.
- Q7 R20 code part: deferred, out of scope A? Yes.
- Q8 Symbol names instead of line numbers in sections 1-2? Yes.
- Q9 Drop the R2 line-count target? Yes.
- Q10 Bed* -> Session* (N3)? Yes: C names now, C++ at 5f.
- Q11 Fix item status (N13) and retitle ISS-261..265 (N9) in one frugal pass? Yes.
- Q12 Add R27 (split extract.cpp) at step 10? Yes.

## Trace map
- OBJ-001 > CAP-001 (ISS-190/191/192 this document; ISS-207 relocation); CAP-008 (R15).
- Constraints: CON-010 (R17), CON-011 (R23, N11).
- Requirements: REQ-018/019/021 (R6/R7); REQ-027/067/069 (C ABI, R9/R10/R21); REQ-053/066 (reports); REQ-056/060
  (R5/R25); REQ-065 (R14/R24); REQ-068 (Session, R12); REQ-071 (R20); REQ-038 (N1).
- Designs: DES-008, DES-046, DES-049.
- Issues: ISS-200, 203, 208; ISS-210, 212, 213, 215, 216, 220; ISS-222..238; ISS-239..246; ISS-261..265, 276, 278, 279,
  282, 283, 284 (ISS-284 currently suspect: Session::State changed since baseline).
- Proposed new items (one part_of each): N5+N6 (ISS-208); N7 (ISS-235); N1 (ISS-207); N2+N3+N4+N17 naming (ISS-191);
  R27/N15 (ISS-207); CON-011 amendment (Q5).
- Verification after the doc edit: `frugal refs` for every symbol named in 1.1/1.3/1.4; `grep -c '^HL7C_API'
  core/include/hl7core/hl7core_c.h` = 46. Docs only: no tests.
