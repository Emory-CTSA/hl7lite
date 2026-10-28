# Overnight run 2026-10-28 (approved by user 2026-10-28 before sleep)

Rules: commit per task on p0-hl7core-plan after its tests pass (Co-Authored-By trailer); a failed or
timing-gate-failing task is reverted (git revert of its own commit only), logged, and skipped.
One agent at a time during timing tasks (machine quiet; pin to core 5); otherwise at most two.
Skipped: ISS-101/102 (hl7spec), ISS-022/023, ISS-067, ISS-088/089, ISS-083, legacy R-01..R-08 (superseded by ISS-093).
Log: .frugal/plans/overnight-log.md (one line per task: result, commit, numbers).

## Order
0. Commit pending text.hpp + tiny_fields_test.cpp (tests green 519/519) and AGENTS.md.
1. Verify "likely done" issues with evidence -> items proposal JSON (.frugal/plans/overnight-done-items.json) for frugal-capture dry run. Read-only.
2. QUIET-MACHINE BLOCK (serial, nothing else running): ISS-100 router on/off per class (gate 0.98) + store_message/store_rows cost;
   ISS-091 f32 gates (waveform 2.0, mixed 1.2); ISS-073 per-engine regimes; ISS-027 fast bench tier timing. Results to bench/results + docs/SIMD_BASELINE.md.
3. ISS-085 P7 separator dispatch (timing-gated, revert on fail).
4. ISS-087 P9 split text.hpp into kernels/ and engines/ (only if step 2 settled the f32 gates; full timing gate after; revert on fail).
5. ISS-103 avx2 -Warray-bounds; ISS-104 asan/asan-avx2/tsan over P5/P6 code.
6. ISS-092 bindings (C ABI + Python) for the plan extractor (REQ-067).
7. ISS-093 replace Python extraction with hl7core, Python kept as oracle (REQ-068).
8. ISS-095 e2e tests on hand-made 2.3 and 2.6 messages (REQ-070).
9. ISS-098 money/wide-int storage form (choice recorded with reasons), ISS-099 code columns, MSH.9 key, dictionaries.
10. ISS-094 packaging (ABI version, CMake install/export, wheel/sdist, clean-install test).
11. ISS-096 docs (DESIGN, ENGINES, EXTRACT_WIRING).
Each step ends: frugal index, annotate check, status, frugal test.
