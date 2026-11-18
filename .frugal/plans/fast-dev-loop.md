# Plan: fast development loop (fast-dev-loop)

Status: draft 2026-11-16 (planner, read-only; nothing built, run or timed). Owner (critical): "running for hours or even tens of minutes
lengthens the development cycle too much." Builds on test-modules.md (REQ-074, DES-048, ISS-248..257 implemented): selection policy stays;
this plan covers the gates, build cost, test runtime, the stage ASan run and frugal selection bugs.
Main finding: the speed gates mostly wait, not measure (est. compute pstat best of 9 ~4-5 min vs 30-60 min wall; phase2 <1 min vs 1-2 h).

## 1. Time budget now (measured on disk unless marked est.)
| Step | Now | Source |
|---|---|---|
| Dev build, clean | 1472 CPU s; core/tests 924 s; microbench+python 293 s | build/.ninja_log |
| One test-file edit | bed_rows_test 16 s, extract_test 41 s + 2.6 s link | ninja |
| Small test file x86-64-v3 vs x86-64 | deprecated_api_test (59 lines) 56-68 s vs 3-4 s; tiny_fields 64-115 vs 7-10 s | ninja, 5 trees |
| Stop gate `--changed`, C++ edit | 33-40 s, always the whole ctest suite (585) | runs 1685-1690 |
| `--changed` with pytest | 89-263 s (ctest 116 s beside 8 pytest procs) | runs 1682-1684 |
| Full `frugal test` | 325-330 s: pytest 292 s serial (bench 254 s), ctest 34 s wall (208 CPU s, -O0) | run 1680, CostData |
| ctest at -O3 (avx2 tree) | 45 CPU s, longest 7 s (vs 208 / 21 s Debug) | build/avx2 CostData |
| ASan, one preset | build 905 CPU s + ctest 917 CPU s (longest 85 s); tsan ctest 1011 s | ninja, CostData |
| pstat.py best of 9 (270 runs) | 30-60 min wall; compute ~4-5 min (est.) | msgs/s x corpus sizes |
| phase2.py (108 runs) | 1-2 h wall; compute <1 min (est.) | same |
| G-keep base build (build/cmp/SHA) | release 794 CPU s from scratch | build/release ninja |
Bench pytest (253 s): corpus_heads 63.8, canonical 31.4, forms/error_field 18.1, budget_zero 15.7, test_bench_report ~50, other 47.5.

## 2. Proposals ranked (saving per effort)
1. ISS-323 gate wait (small): pstat/phase2 poll the 1-min load average every 20 s; it lags 1-3 min, counts the gate's own runs and cannot
   see Windows load on WSL2. Instant busy check of the other allowed CPUs (/proc/stat), bounded wait, busy share per row.
   pstat 30-60 -> ~5-8 min; phase2 1-2 h -> ~2 min.
2. DES-053 / ISS-324 `tools/gate.py` (medium): symhash identical -> PASS; one instructions:u pass per row (~1 min); cycles in A/B pairs,
   min 3, stop when each row's ratio interval clears its threshold, max N (5/9; switch fixed 9, median). Exit 0 PASS / 1 FAIL / 2 noisy.
3. Frugal ISS-364 (frugal repo, small): ctest name resolution misses `::` template suffixes and C-escaped names -> every narrow C++ run
   falls back to all 585 tests. 10-25 s per Stop gate.
4. Frugal ISS-365 (small): ctest -j + pytest shards oversubscribe the CPUs. Up to 80 s per mixed run.
5. ISS-327 budget 0 where a bench test asserts no timing; ISS-326 corpus heads written once per session. ~40-70 s of 254 s (est.).
6. ISS-329 (owner): Debug -O1 -g, asserts kept; sanitizer presets -O1. ctest 34 -> ~10 s; ASan/TSan ~2-3x faster (est.).
7. ISS-330 (small): matrix presets drop microbench and Python; per-stage ASan = asan-avx2 only.
8. ISS-328 (profile first): x86-64-v3 header compile cost (59-line file ~60 s). If fixed: dev core/tests 924 -> ~300 CPU s.
   -ftime-report first; any kernel move out of headers needs owner review against REQ-065.
9. ISS-331 (owner installs): ccache as launcher when found; base dir = repo root + -ffile-prefix-map so gate base builds hit.
10. ISS-325: gate corpora sized by measured pass time (gate_ab calibrate_prefix pattern); vitals20 ~60% of pstat compute.
Not proposed: splitting extract_test.cpp, unity build or PCH before ISS-328 is profiled.
Suspected, unconfirmed: build/Testing/Temporary/CTestCostData.txt is 1.8 MB / 112k lines (`core:bed 0 0` x12,754): ctest may mis-parse
Catch names with spaces, losing longest-first scheduling; check after ISS-329.

## 3. Targets (quiet host)
Edit one .cpp + build + Stop gate ~1 min; full default suite ~3.5 -> ~2.5 min; stage ASan ~4-5 min; instruction screen ~1 min;
G-keep decision 5-15 min incl. base build; matrix at phase close-out only.

## 4. Edit scope
`tools/gate.py`, `tests/test_tools_gate.py`, `tools/pstat.py`, `tools/phase2.py`, `tests/test_tools_pstat.py`, `bench/gate_ab.py`,
`tests/bench_support.py`, `tests/test_bench_report.py`, `tests/test_bench_runtime.py`, `CMakeLists.txt`, `CMakePresets.json`,
`tools/test_matrix.sh`, `docs/TESTING.md`, `.frugal/impact.json`, `TODO.md`. ISS-328 gets its own plan once profiled.
Frugal repo (owner reports): `src/frugal/testing/ctest.py`, the C++ test-name indexer, `src/frugal/testing/run.py`.

## 5. Sequence
ISS-323 -> frugal ISS-364/365 (owner) -> ISS-327, ISS-326 -> ISS-330, ISS-329 -> DES-053/ISS-324 gate.py + ISS-325 -> ISS-328 profile ->
ISS-331 after ccache is installed.

## 6. Hardware-dependent values (derived)
Busy threshold = owner fraction x allowed CPUs; pinned core = pin_core; corpus size = measured pass rate x PASS_S; ctest -j and pytest
processes share the allowed CPUs; stopping thresholds are the gate rules; ccache size = its default.

## 7. Tests to persist
tests/test_tools_gate.py (fake perf output: screen pass/fail, stop on clear rows, cap at N, noisy -> 2, symhash identical -> PASS);
tests/test_tools_pstat.py (busy check from affinity, bounded wait); bench changes keep checksums and node-id counts; frugal repo:
name_matches on `core:x - std::int16_t` and an escaped-quote name; planned parallelism <= allowed CPUs.

## 8. Owner questions (recommendation)
B1 Debug -O1 -g, asserts kept (keep a plain -O0 preset for debugging)? [yes]  B2 Stage ASan = asan-avx2? [yes]
B3 Adaptive stopping for G-keep (min 3, max 5/9), switch gate fixed 9 median? [yes]  B4 "Busy host" = instant share of other CPUs? [yes]
B5 Install ccache? [yes]  B6 ISS-328 may move kernel code out of headers if instructions are equal? [decide after profiling]
B7 Confirm the REQ-075 budgets in section 3. B8 Retire phase2.py after step D? [yes]  B9 Rebase gate numbers once for new corpus sizes? [yes]

## Trace map
CAP-006 > REQ-075 (new, loop budgets) > DES-053 (gate procedure); ISS-323, ISS-324 (implements DES-053, depends_on ISS-323), ISS-325
(implements DES-053), ISS-328, ISS-329, ISS-330, ISS-331 part_of REQ-075. REQ-042 > ISS-326, ISS-327. Frugal repo: CAP-005 > ISS-364,
ISS-365; REQ-004 > ISS-366 (owner files those). IDs provisional until applied.

## Owner decisions 2026-11-16
B1-B4 approved (Debug -O1 -g + an -O0 preset; sanitizers -O1; stage ASan = asan-avx2; adaptive stopping; instant busy check).
B5: owner installs ccache. B6 profile first. B7 budgets accepted. B9 rebase once. B8 open: the owner asked what replaces phase2.py's
gating after step D (answer in the session: phase2 is only the old-vs-new engine switch gate; after B there is no old engine, so later
speed changes are gated by gate.py keep/reg against the commit before, and releases by the baseline compare, ISS-299).

B8 confirmed (owner 2026-11-16; retired directly 2026-11-18, owner: needs a two-engine runner, old engine gone, ISS-235; D's record is bench/step5_baseline.py + bench/baseline_report.py): retire tools/phase2.py after step D (its last run is the record at D); later speed changes use gate.py keep|reg, releases the baseline compare (ISS-299).
