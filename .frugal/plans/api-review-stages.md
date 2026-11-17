# API review refactor: stages (docs/API_REVIEW_2026-11-14.md section 5.3)

Order of work from the 2026-11-14 review, with the items each step closes. Step 5's plan was approved part by part on 2026-11-15.

## Stages

| Stage | Items | Note |
| --- | --- | --- |
| 1. R1 + R20: goal items, in-core writers retired | ISS-209 | ec28bc8 |
| 2. R2 + R23: dispatch and glue measurements | ISS-217..219, ISS-221 | a593d6c; ISS-220 (R24 selection table) moved to step 8 |
| 3. R3/R18/R19/R9/R22: ABI 6 deletions and renames | ISS-208, ISS-287 | 4b8ba2e; ISS-287 (N5, N6) before the ABI 6 freeze |
| 4. R4 + R5: reports and generated tables | ISS-222..227 | 99c01f2 |
| 7. R8/R11/R12: tool code out, binding slimming | ISS-239, ISS-246, ISS-294, ISS-295 | 7a 4b8ba2e; 7b done; Python A/B gate passed (cb6936d) |
| Environment: one Python, the repo .venv | ISS-293 | d08f5a1; all build trees reconfigured without conda |
| Pre-refactor throughput baseline | ISS-296, ISS-297 | plan pre-refactor-baseline.md; harness 3e53d5c; run 2026-11-15 (N=5, 465 ledger rows + 6 bridge rows); bench/results/pre_refactor_baseline.md |
| 5. R2 implementation and R10: Session on PlanExtractor | ISS-202, ISS-234, ISS-288, ISS-235, ISS-261, ISS-262, ISS-265, ISS-298, ISS-299, ISS-304, ISS-300, ISS-305, ISS-306, ISS-321, ISS-322 | plan step5-refactor.md approved part by part 2026-11-15; ISS-298 test port done; post-round gate FAILED 2026-11-16 (new/old 0.90-0.97, 8f9f4f7): no switch; row program before the switch (owner 2026-11-16, compiled-store-program.md: S1 ISS-304, S2 ISS-300, S3 ISS-305 + ISS-306; gate on median of 9); S1 kept, S2 and S3 not kept; owner chose alternative A 2026-11-16: switch at the measured ratios (A ISS-234, B ISS-235, D after-run) |
| 5-opt. Optimization round before the switch | ISS-301, ISS-237, ISS-300, ISS-264, ISS-303 | plan iss237-reuse.md; pstat fix 2bd3bda; batch reuse f24f5cf (g1 -51..-65%, both engines); ISS-264 kept d3901f9 (new -0.8..-2.7%); ISS-300 and ISS-303 deferred (failed G-keep); round done, gate failed (see step 5) |
| 6. R6/R7/R13: loader split, DSL shrink, dead code | ISS-285, ISS-286 | done (leftovers of 4b8ba2e: examples to the profile tool, list_push_i16) |
| 8. R14 + R24: multi-versioned kernels, simd/, text.hpp split | ISS-291, ISS-220, ISS-087, ISS-302, ISS-307, ISS-308 | ISS-291 done (2ec81bf); ISS-087 done (4c9543b, identical disassembly); ISS-307 SimdTier plan iss307-simd-tier.md approved (before ISS-309); ISS-220: kernel_bench --check in (0144bce), the measured record waits for the benchmark slot; ISS-302 profile first, retire under 1%; ISS-308 v2 preset |
| 9. R17 + R21: framing in core, cabi lint, build targets | ISS-309, ISS-310, ISS-311, ISS-312, ISS-313 | plan stage9-framing-cabi-lint.md approved 2026-11-16 (Q2: whole store sequence to core); ISS-310 done (671df9a, gate_ab --python 0.993..1.015); ISS-307 before ISS-309 (corpus.cpp); ISS-312/313 any time |
| 10. Directory move, R27, R28 | ISS-207, ISS-289, ISS-290, ISS-292, DES-055, ISS-338, ISS-339, ISS-340, ISS-341, ISS-342, ISS-343, ISS-344, ISS-345, ISS-346, ISS-347, ISS-348 | ISS-292 done (ec750d4); ISS-289 plan accepted (bench C entry points); ISS-207 plan iss207-relocation.md approved 2026-11-16 (B: include paths mirror dirs; decoders/ with dec; Python testing/bench to eval; dev-loop scripts to eval; engine.hpp split here; forwarders removed); S1-S10 = ISS-338..348; ISS-290 depends on S5 (ISS-342) |
| 11. R16: docs and item rewording | ISS-200, ISS-010 | ISS-010 done (0144bce: docs/MIGRATION.md, no shim; owner 2026-11-17); ISS-200 not started |
| 12. R15: spec YAML update | | waits for the hl7 spec update |
| Competitor benchmarks (critical): 13 new contestants and the five operations | ISS-314, ISS-315, ISS-316, ISS-317, ISS-318, ISS-319, ISS-320, DES-054, ISS-332, ISS-333, ISS-334, ISS-335, ISS-336, ISS-337 | owner 2026-11-16: critical, one stage. Plans bench-contestants.md and bench-operations.md approved; runners 636a407, operations harness ce10678 (parse/get/tree/validate/render, minimal-glue rule); per-class run done on corrected samples with the wall cap (bench/results/operations_class_t1.md, methods + discussion, 480dc10); ISS-337 done (hl7-2 Criterion 157K msg/s here, harness 123K, LTO +7%); harness-footprint fixes in progress (owner 2026-11-17: minimal footprint, direct tool functions), then rerun of changed rows only |
| Fast development loop (critical) | REQ-075, DES-053, ISS-323, ISS-324, ISS-325, ISS-326, ISS-327, ISS-328, ISS-329, ISS-330, ISS-331, ISS-349, ISS-350 | plan fast-dev-loop.md approved 2026-11-16 (B8: retire phase2.py after D); quick wins first: busy check, bench budgets, presets, -O1, gate.py; ccache when installed; owner 2026-11-17: ISS-349 gate --rows auto and ISS-350 suite trim (4 min) now; closed 2026-11-17 (2b64276): edit+selected 35 s, full suite 4:08, stage ASan ~1 min warm (6:48 cold), gate 1-3 min vs 30-60 before |
