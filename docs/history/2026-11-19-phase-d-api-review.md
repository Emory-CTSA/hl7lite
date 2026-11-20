# Phase D API-review refactor: record (closed 2026-11-19)

Branch `phase-d`, commits `main..5cecd2b` (444 commits since main, 2026-10-16 .. 2026-11-19; the API-review stages ran
2026-11-14 .. 2026-11-19). Plan file: `.frugal/plans/api-review-stages.md` (cleaned after this record); review source:
`docs/API_REVIEW_2026-11-14.md` section 5.3. frugal usage phase label: `phase-d-api-review` (432 tasks from 2026-11-08).

## What the phase delivered
- Steps 1-7, 9: goal items, dispatch/glue measurements, ABI 6 deletions and renames, reports and generated tables, loader split,
  tool code out of the binding, framing/store sequence in core, cabi lint, shared libhl7core-c.
- Step 5: Session on PlanExtractor (now ParsePlanExtractor), switched at the measured ratios (owner alternative A).
- ISS-238: site layer into the engine; ABI 7 (multi-output extractor calls, hl7c_site_* renames) frozen at S6 (967d408).
- Step 10: directory move into module directories with mirrored include spellings (no forwarding headers), extract.cpp and
  engine.hpp splits, eval/ tree (tests, benches, perf, stats, parity), tools/codegen and tools/io, profiles/ data layout, shared
  test fixtures.
- Stage 11: renames PlanRouting* / ParsePlan* / Site (no aliases) and docs/titles (ISS-361..364, ISS-200).
- Competitor benchmarks: 13 contestants, five operations, pinned per-class runs (t1, t2), parse/get fixes (ISS-382).
- Fast development loop: selected tests, gate.py (instruction screen, layout band, quiet checks), base trees, timing lock.

## Close-out (2026-11-19)
| check | result |
|---|---|
| eval/perf/test_matrix.sh (7 presets) | scalar, sse2, x86-64-v2, asan, asan-avx2, tsan PASS 569; test-avx2 PASS 555 |
| slow tests (`-m slow`) | PASS (151 s) |
| bench-harness tests (`-m bench`) | PASS (508 s) |
| packaging | PASS (107 s) |
| stage-11 speed gate vs e64555e | instructions 1.0000 on all 9 rows |
| cumulative gate vs 4231b5b (pre-ISS-238) | vitals Session rows +1.5..2.2% instructions (accepted S4 cost, partly offset by ISS-382); other rows -1.7..+0.05% |

## Open at close (carried into the next plan)
Stage 8 ISS-220 (kernel record, quiet-machine slot); stage 12 (waits for the hl7 spec update); deferred ISS-300, ISS-388;
code review 2026-11-19 (ISS-391..423, ISS-428..430) and ISS-390; operations review (REQ-076, DES-058, ISS-424..427).
Reviews: `docs/reviews/2026-11-19-*.md`; decisions: `.frugal/plans/review-2026-11-19-{code,ops}.md`.

## `frugal plan status` at close
```
API review refactor: stages (docs/API_REVIEW_2026-11-14.md section 5.3)

Order of work from the 2026-11-14 review, with the items each step closes. Step 5's plan was
approved part by part on 2026-11-15.

┌──────────────────────────┬───────────────────────────────────────────────────────────────────────┐
│ Stage                    │ Status                                                                │
├──────────────────────────┼───────────────────────────────────────────────────────────────────────┤
│ 1. R1 + R20: goal items, │ ✅ closed (ISS-209). ec28bc8                                          │
│ in-core writers retired  │                                                                       │
├──────────────────────────┼───────────────────────────────────────────────────────────────────────┤
│ 2. R2 + R23: dispatch    │ ✅ closed (ISS-217, ISS-218, ISS-219, ISS-221). a593d6c; ISS-220 (R24 │
│ and glue measurements    │ selection table) moved to step 8                                      │
├──────────────────────────┼───────────────────────────────────────────────────────────────────────┤
│ 3. R3/R18/R19/R9/R22:    │ ✅ closed (ISS-208, ISS-287). 4b8ba2e; ISS-287 (N5, N6) before the    │
│ ABI 6 deletions and      │ ABI 6 freeze                                                          │
│ renames                  │                                                                       │
├──────────────────────────┼───────────────────────────────────────────────────────────────────────┤
│ 4. R4 + R5: reports and  │ ✅ closed (ISS-222, ISS-223, ISS-224, ISS-225, ISS-226, ISS-227).     │
│ generated tables         │ 99c01f2                                                               │
├──────────────────────────┼───────────────────────────────────────────────────────────────────────┤
│ 7. R8/R11/R12: tool code │ ✅ closed (ISS-239, ISS-246, ISS-294, ISS-295). 7a 4b8ba2e; 7b done;  │
│ out, binding slimming    │ Python A/B gate passed (cb6936d)                                      │
├──────────────────────────┼───────────────────────────────────────────────────────────────────────┤
│ Environment: one Python, │ ✅ closed (ISS-293). d08f5a1; all build trees reconfigured without    │
│ the repo .venv           │ conda                                                                 │
├──────────────────────────┼───────────────────────────────────────────────────────────────────────┤
│ Pre-refactor throughput  │ ✅ closed (ISS-296, ISS-297). plan pre-refactor-baseline.md; harness  │
│ baseline                 │ 3e53d5c; run 2026-11-15 (N=5, 465 ledger rows + 6 bridge rows);       │
│                          │ bench/results/pre_refactor_baseline.md                                │
├──────────────────────────┼───────────────────────────────────────────────────────────────────────┤
│ 5. R2 implementation and │ ✅ closed (ISS-202, ISS-234, ISS-288, ISS-235, ISS-261, ISS-262 and   │
│ R10: Session on          │ 11 more). plan step5-refactor.md approved part by part 2026-11-15;    │
│ PlanExtractor            │ ISS-298 test port done; post-round gate FAILED 2026-11-16 (new/old    │
│                          │ 0.90-0.97, 8f9f4f7): no switch; row program before the switch (owner  │
│                          │ 2026-11-16, compiled-store-program.md: S1 ISS-304, S2 ISS-300, S3     │
│                          │ ISS-305 + ISS-306; gate on median of 9); S1 kept, S2 and S3 not kept; │
│                          │ owner chose alternative A 2026-11-16: switch at the measured ratios   │
│                          │ (A ISS-234, B ISS-235, D after-run); ISS-351 done (17b64eb);          │
│                          │ ISS-353/354 done (f10d615, S0); step D closed 2026-11-18 (ISS-383,    │
│                          │ two rows waived as noise); ISS-202 implemented                        │
├──────────────────────────┼───────────────────────────────────────────────────────────────────────┤
│ 5-opt. Optimization      │ ✅ closed (ISS-301, ISS-237, ISS-264, ISS-303). plan iss237-reuse.md; │
│ round before the switch  │ pstat fix 2bd3bda; batch reuse f24f5cf (g1 -51.-65%, both engines);   │
│                          │ ISS-264 kept d3901f9 (new -0.8.-2.7%); ISS-300 and ISS-303 deferred   │
│                          │ (failed G-keep); round done, gate failed (see step 5)                 │
├──────────────────────────┼───────────────────────────────────────────────────────────────────────┤
│ 6. R6/R7/R13: loader     │ ✅ closed (ISS-285, ISS-286). done (leftovers of 4b8ba2e: examples to │
│ split, DSL shrink, dead  │ the profile tool, list_push_i16)                                      │
│ code                     │                                                                       │
├──────────────────────────┼───────────────────────────────────────────────────────────────────────┤
│ 8. R14 + R24:            │ 🔄 5 of 6 done; open: ISS-220. ISS-291 done (2ec81bf); ISS-087 done   │
│ multi-versioned kernels, │ (4c9543b, identical disassembly); ISS-307 SimdTier plan               │
│ simd/, text.hpp split    │ iss307-simd-tier.md approved (before ISS-309); ISS-220: kernel_bench  │
│                          │ --check in (0144bce), the measured record waits for the benchmark     │
│                          │ slot; ISS-302 profile first, retire under 1%; ISS-308 v2 preset;      │
│                          │ ISS-302 retired 2026-11-18 (column growth < 1% on every row,          │
│                          │ frame-pointer profile); kernel record docs/KERNEL_SELECTION.md        │
│                          │ (631adef)                                                             │
├──────────────────────────┼───────────────────────────────────────────────────────────────────────┤
│ 9. R17 + R21: framing in │ ✅ closed (ISS-309, ISS-310, ISS-311, ISS-312, ISS-313). plan         │
│ core, cabi lint, build   │ stage9-framing-cabi-lint.md approved 2026-11-16 (Q2: whole store      │
│ targets                  │ sequence to core); ISS-310 done (671df9a, gate_ab --python            │
│                          │ 0.993.1.015); ISS-307 before ISS-309 (corpus.cpp); ISS-312/313 any    │
│                          │ time; ISS-309 done (5f62813, instructions identical; bed-row layout   │
│                          │ effect accepted, ISS-367)                                             │
├──────────────────────────┼───────────────────────────────────────────────────────────────────────┤
│ 10. Directory move, R27, │ ✅ closed (ISS-207, ISS-289, ISS-290, ISS-292, DES-055, ISS-338 and   │
│ R28                      │ 11 more). ISS-292 done (ec750d4); ISS-289 plan accepted (bench C      │
│                          │ entry points); ISS-207 plan iss207-relocation.md approved 2026-11-16  │
│                          │ (B: include paths mirror dirs; decoders/ with dec; Python             │
│                          │ testing/bench to eval; dev-loop scripts to eval; engine.hpp split     │
│                          │ here; forwarders removed); S1-S10 = ISS-338.348; ISS-290 depends on   │
│                          │ S5 (ISS-342); revision 2026-11-17 in iss207-relocation.md: S2 can go  │
│                          │ now; owner Q10 C header spellings mirror dirs, so S4 (cabi) runs      │
│                          │ before ISS-238 S5; S2 done (310df7d, ISS-339); S4 cabi done           │
│                          │ (c840896); S3 bench -> eval/benches (ISS-340) done (f18f874,          │
│                          │ 2f0c55d); S8 eval/perf + eval/stats (ISS-346) done (bdade3e); S1      │
│                          │ eval/tests (ISS-338) done (0a445ff); S5 modules (ISS-342) done        │
│                          │ (962d40b.88712dc, no forwarding headers); ISS-343 done (e27e7b0);     │
│                          │ ISS-290 done (bb97f6a); S7 tools/codegen (ISS-345) done (51cc827); S9 │
│                          │ Python suites (ISS-347) done (8e703eb); S10 profiles data (ISS-348)   │
│                          │ done (f579cc6); ISS-389 fixtures (b507b2a); step 10 closed 2026-11-19 │
│                          │ (ISS-207, DES-055 implemented)                                        │
├──────────────────────────┼───────────────────────────────────────────────────────────────────────┤
│ 11. R16: docs and item   │ ✅ closed (ISS-200, ISS-010, ISS-359, ISS-360, ISS-361, ISS-362 and 2 │
│ rewording                │ more). ISS-010 done (0144bce: docs/MIGRATION.md, no shim; owner       │
│                          │ 2026-11-17); ISS-200 not started; owner 2026-11-17:                   │
│                          │ ParsePlan*/PlanRouting* identifiers, Python Site without alias, tool  │
│                          │ and profiles/ keep names; B0 ISS-359 + B1 ISS-360 before step 10,     │
│                          │ B2-B5 after (ISS-207 depends on ISS-359/360); stage 11 done           │
│                          │ 2026-11-19: ISS-363 7270962, ISS-362 d3451c6, ISS-361 08d3095, single │
│                          │ entry point fbffb42, ISS-364 c45983a; gate reg instructions 1.0000,   │
│                          │ asan PASS 569                                                         │
├──────────────────────────┼───────────────────────────────────────────────────────────────────────┤
│ 12. R15: spec YAML       │ ⏳ no items listed. waits for the hl7 spec update                     │
│ update                   │                                                                       │
├──────────────────────────┼───────────────────────────────────────────────────────────────────────┤
│ Competitor benchmarks    │ ✅ closed (ISS-314, ISS-315, ISS-316, ISS-317, ISS-318, ISS-319 and   │
│ (critical): 13 new       │ 17 more). owner 2026-11-16: critical, one stage. Plans                │
│ contestants and the five │ bench-contestants.md and bench-operations.md approved; runners        │
│ operations               │ 636a407, operations harness ce10678 (parse/get/tree/validate/render,  │
│                          │ minimal-glue rule); per-class run done on corrected samples with the  │
│                          │ wall cap (bench/results/operations_class_t1.md, methods + discussion, │
│                          │ 480dc10); ISS-337 done (hl7-2 Criterion 157K msg/s here, harness      │
│                          │ 123K, LTO +7%); harness-footprint fixes in progress (owner            │
│                          │ 2026-11-17: minimal footprint, direct tool functions), then rerun of  │
│                          │ changed rows only; owner 2026-11-17: Python per-row wall cap +        │
│                          │ prefix-check fix; ISS-352/366 done (5685c92), ISS-365 analysis        │
│                          │ (5acd4fe), ISS-371 (stale t1 data; tests f653c18), ISS-372 parse      │
│                          │ reuse (866a17f, tags get/3 tree/3 render/3 validate/2); ISS-373 cap   │
│                          │ k=3 done (4ca4f4b); full pinned rerun t2 done overnight 2026-11-18    │
│                          │ (47 min, bench/results/operations_class_t2.md); ISS-381 Python op     │
│                          │ rate fix + hl7apy rerun (c196392); ISS-382 hl7core get on hl7-2-large │
│                          │ fixed (find_segment + parse loop in registers, 487e7f5/473702d),      │
│                          │ hl7core rows rerun (a492a11: parse 1.10-1.32x)                        │
├──────────────────────────┼───────────────────────────────────────────────────────────────────────┤
│ Fast development loop    │ ✅ closed (REQ-075, DES-053, ISS-323, ISS-324, ISS-325, ISS-326 and   │
│ (critical)               │ 15 more). plan fast-dev-loop.md approved 2026-11-16 (B8: phase2.py    │
│                          │ retired 2026-11-18, owner); quick wins first: busy check, bench       │
│                          │ budgets, presets, -O1, gate.py; ccache when installed; owner          │
│                          │ 2026-11-17: ISS-349 gate --rows auto and ISS-350 suite trim (4 min)   │
│                          │ now; closed 2026-11-17 (2b64276): edit+selected 35 s, full suite      │
│                          │ 4:08, stage ASan ~1 min warm (6:48 cold), gate 1-3 min vs 30-60       │
│                          │ before; ISS-367 layout review (alignment, link order) later; ISS-374  │
│                          │ bench tests only when named or -m bench (default suite 56 s,          │
│                          │ f54876a); ISS-376 gates take the timing lock, base trees per commit,  │
│                          │ equal paths (e4d7d66); all items done 2026-11-18: ISS-367 layout      │
│                          │ band, ISS-374.380; frugal 0.3.6 [tests] lock on the timing lock       │
│                          │ (0c537ec)                                                             │
├──────────────────────────┼───────────────────────────────────────────────────────────────────────┤
│ ISS-238 site layer into  │ ✅ closed (ISS-238, DES-056, DES-057, ISS-355, ISS-356, ISS-357 and 5 │
│ the engine + ABI 7       │ more). plan iss238-site-layer.md; owner 2026-11-17: Q1 header +       │
│                          │ rejects keys, test-only differential reference, ABI 7 now             │
│                          │ (multi-output extractor calls + hl7c_site_* in one bump); ABI 7       │
│                          │ replan done (ee0f454: C renames incl. hl7c_parse_plan_extractor_*,    │
│                          │ caller batches); before step-10 S5/S6; S1 ISS-355 done (ed2f7d1);     │
│                          │ S3/S4 designed (owner: rejects multiple_msh/missing_pid only, Site in │
│                          │ S3a, `source:` in schema yaml, stop with numbers if ADT rows fail the │
│                          │ screen); S2 DES-056 done (3c54a87); S3 (ISS-356) done (abc40ec); S4   │
│                          │ (ISS-357) done (c7192c4); S5 ABI 7 (ISS-358, ISS-368, ISS-369,        │
│                          │ ISS-384) done (02d3398); S6 (ISS-370) done (967d408), ABI 7 frozen;   │
│                          │ ISS-384 schema include spelling with the ABI 7 header change          │
├──────────────────────────┼───────────────────────────────────────────────────────────────────────┤
│ Deferred (owner          │ ⏳ approved, not started (ISS-300, ISS-388). ISS-300 deferred from    │
│ 2026-11-19)              │ step 5 (open runs on an empty batch); ISS-388 runner lexical_counts   │
│                          │ in gate rows, decide later; ISS-303/305 retired (Session code         │
│                          │ replaced by ISS-238)                                                  │
├──────────────────────────┼───────────────────────────────────────────────────────────────────────┤
│ Code review 2026-11-19   │ ⏳ approved, not started (ISS-391, ISS-392, ISS-393, ISS-394,         │
│ (Fable): security,       │ ISS-395, ISS-396 and 28 more). plan review-2026-11-19-code.md (owner  │
│ correctness, design,     │ walkthrough 2026-11-19); order: security, S1 matcher, correctness,    │
│ speed                    │ framing out of core (D9), design (D2 last), speed (gated), docs;      │
│                          │ ISS-390 nanobind C-ABI binding (S2, I7) after                         │
├──────────────────────────┼───────────────────────────────────────────────────────────────────────┤
│ Operations review        │ ⏳ approved, not started (REQ-076, DES-058, ISS-424, ISS-425,         │
│ 2026-11-19: validate     │ ISS-426, ISS-427). plan review-2026-11-19-ops.md: validate opt-in C++ │
│                          │ (field rules + datatypes, bytes/warning), C/Python in ABI 8; tree no, │
│                          │ render deferred                                                       │
└──────────────────────────┴───────────────────────────────────────────────────────────────────────┘

Queued and approved:
1. DES-058: Validate uses a generated, SHA-pinned field-rule table from profiles/hl7/hl7_structures,
   a sibling of the routing tables
2. ISS-220: kernel_bench: per-kernel x tier measurement record (R24); selection table later under
   R14
3. ISS-388: Bench: the runner's lexical_counts check dilutes gate rows (9-21%, parse 48-76%)
4. ISS-390: Python binding: rewrite _core as a C-ABI-only client in nanobind, with view lifetimes
   (S2)
5. ISS-391: Code review 2026-11-19 (Fable) fixes: owner-decided findings
6. ISS-392: S1: Regex: linear-time matcher for the DES-021 subset replaces std::regex on message
   text (also D1: <regex> out of site.hpp)
7. ISS-393: Document the Batch view / later store hazard in docs/HL7CORE_PY.md until ISS-390
8. ISS-394: S3: Validate elem_type in hl7c_batch_create_columns and guard make_column against nested
   LIST
9. ISS-395: S4: Dispatch: per-message first-index cache for dispatch ref tags
10. ISS-396: S5: OBX-3 memo: per-process hash seed and in-message entry cap
11. ISS-397: S6: Memory: opt-in max_message_bytes, shrink after outliers (derived threshold), zero
    BatchPool spares on give
12. ISS-398: S7: C ABI: one inline guard() for every hl7c_* entry; cabi lint checks it
13. ISS-399: S8: Fold debug line prints the segment name only when it is [A-Z0-9]{3}
14. ISS-400: S9: Tools: MappedFile EINTR retry, no-truncation contract; .h7ct read not mapped,
    always hash + key-order verified
15. ISS-401: S10: extract_site: fx_.text backed by a reused member string
16. ISS-402: D2: Untangle header cycles: site-types header for
    Outcome/SessionOptions/SessionOutputs, BatchReport out of message.hpp, TimeParser takes the
    zone; include-layer test
17. ISS-403: D3: Coding-table pins are tool-time only: document; drop unused runtime coding_* errors
    from the core loader
18. ISS-404: D4: Per-batch epoch for open-run validity
19. ISS-405: D5: Record ABI 8 candidate: binding without extras through the C store call
20. ISS-406: D6: Runtime ISA check (level from compile flags) at Python init and C handle creation,
    clear error instead of SIGILL
21. ISS-407: D7: Session::bed_kinds() without trimming; hl7c_session_bed_count uses it
22. ISS-408: D8: Builtin routing-table load failure fails loudly; trailer documented as a checksum
23. ISS-409: D9: Move buffer splitting and MLLP out of libhl7core into test/bench support (C/C++
    split function kept there); deprecate hl7c_split_buffer for ABI 8; Python
    add_buffer/split_buffer to hl7core_testing; resync + counters in the moved helper
24. ISS-410: D10: Core literals spec/profile-driven: units, version fallback, code tables from
    spec/profile; memo size and error cap as options with derived defaults
25. ISS-411: I1: PlanRoutingTable::spec() returns empty for a null table
26. ISS-412: I2: slice_field: drop the has_escape whole-message fallback if slicer parity holds (O2)
27. ISS-413: I3: Remove Site::trusted_ and its dead branches
28. ISS-414: I4: OpenRowsGuard on the lean store path
29. ISS-415: I5: Reuse one Session::Outcome per site (O3)
30. ISS-416: I6: Versioned binding in the C store path; cache the check per (version, batch) (O4)
31. ISS-417: I8: One tag packer, one UTF-8 validator, one hash mix/entry size; drop unused n_ and
    stale comment
32. ISS-418: I9: Routing tables limited to 255 plans
33. ISS-419: I10: hl7c_session_take allocates handles before taking
34. ISS-420: I11: ASCII-only lower-case for unit matching
35. ISS-421: I13: Moved split helper: memchr line ends, spans written to the caller, one Python call
36. ISS-422: O1: Try: skip the valid_utf8 pass for ASCII-only messages via a non-ASCII flag from
    parse()'s scan; keep only if gated
37. ISS-423: docs/DESIGN.md: list .cpp splits kept for GCC inlining with their measurements
38. ISS-424: Validate: field-rule table generator and pin test
39. ISS-425: Validate: Validator in core/parse with validate_test.cpp
40. ISS-426: Validate: benchmark runner hook, manifest task and SPEC.md row
41. ISS-427: SPEC.md: hl7core tree/render unsupported note; fix stale message.hpp citations
42. REQ-076: hl7core validates a parsed message against the HL7 structures (opt-in, C++)

Not in any stage (add them to the plan):
- ISS-428 [accepted]: Reword site-sense 'profile' in C++ comments (core/, cabi/,
  bindings/python/src)
- ISS-429 [accepted]: render_field_tables.py: parse_plan / parse_plan_routing wording; regenerate
  FIELD_ENGINES.md and FIELD_PLANS.md
- ISS-430 [accepted]: I/O review follow-ups: Parquet docstring, round-trip test (lists, nulls,
  CRLF), R20 tools/pipeline doc line
```
