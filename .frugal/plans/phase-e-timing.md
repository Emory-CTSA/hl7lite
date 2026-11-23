# Phase E quiet-machine timing block (plan only; the lead runs it unattended)

HEAD at planning: 944f12d (Q6, ISS-402) on phase-e; ISS-435 rows in e708511. Replace <..> SHAs with git rev-parse --short output.
Names: PY = .venv/bin/python; RUNNER = eval/benches/runners/hl7core/hl7core_runner; head runner = build/release/RUNNER; a base tree's
runner = build/cmp/<SHA>/build/RUNNER. Run from the main checkout, one command per Bash call, one heavy job at a time. Synthetic data only.
Night rule: a speed item that fails its gate is reverted (by the lead on phase-e, after the block) and reported; an undecided design
point is deferred and listed. gate.py exit codes: 0 PASS/layout, 1 FAIL, 2 inconclusive/noisy (rerun once with --max 9, then report).

## 0. Prerequisites (not timed; finish before step 1)
- Committed first: Q6 (done, 944f12d), ISS-435 (done), item updates and every other source change. git status shows no source change
  (build/release must equal HEAD). The untracked docs/history file and eval/benches/results/*.equiv.json are fine.
- No agents, builds, tests or worktree jobs running (check with ps by name; no pgrep -f); build/meas/timing.lock free. The gate takes
  the lock EXCLUSIVE itself: never wrap it in flock. Builds take it shared, so all builds finish in 0b.
- Quiet check: uptime 1-min load below pstat.busy_limit = 0.25 x (CPUs - 1) (2.0 on this 8-CPU host); derive it from nproc, no literal.
  The gate also waits (<=120 s, printed) before each pair and flags noisy; abort the block if two steps end noisy.
- 0a Measurement build setting. build/release has HL7CORE_CALIBRATE=ON now. Median-of-5 (80fdb91) makes the picks agree more often but
  each tree still measures kJump/kLinearMax at its own configure, so two trees can compile different constants (different symhash and
  instructions: an A/B artifact). OFF is still needed for gates and base trees: cmake --preset release -DHL7CORE_CALIBRATE=OFF, then
  cmake --build build/release. Base trees copy the HL7CORE_* cache entries of build/release, so they inherit OFF; trees built with ON
  rebuild by themselves (options differ). About 5-10 min with ccache.
- 0b Prebuild every base tree (builds; ~25-40 min in all). One call per SHA:
  PY -c "import sys; sys.path.insert(0,'eval/perf'); import gate_base; gate_base.base_tree('<SHA>')"
  SHAs: 1485b2b 460ed7d 4419b97 772061f d8aa045 ef994f4 a274391 361a1c6 2c3a4fe 1c6358a 3cd6768 e708511 and I6B (step 4a).
  Python tree: base_tree('f1e5bcf', python=True) (step 9); the head python tree is build/release (HL7CORE_BUILD_PYTHON ON, build it).
  Also build the benchmark contestants (manifest.json build entries: hl7core runner, hl7core-py, and the Rust/Go/Node/Java/.NET runners
  ISS-437 changed) and check run_bench.py --plan shows no missing_runner.
- 0c Log the head SHA, uname -r, CPU model and uptime to build/meas/phase-e-timing.log; pipe each step through tee to
  build/meas/phase-e-<step>.log (| tail -40 for the console).

## 1. Calibrate the ISS-435 operation rows (decision: are the rows usable?)
- Purpose: A/A noise of every row. PY eval/perf/pstat.py build/release/RUNNER build/release/RUNNER 9
  (rows: extraction x mixed/vitals20/waveform; parse/get/validate/store x hl7-2-large/mixed; reuse rows get --min-passes from
  op_passes so the operation is 75% of the run).
- Pass: each row B/A instructions within 1 +- 0.002 (REG_INSTR), cycles within 1 +- 0.005 (NO_ROW), busy below the limit.
- Fail: that row cannot gate; skip its class in the steps below and keep ISS-435 not implemented, naming the row. ~6-10 min.
- Steps 3 and 4 are positive controls: store after I6 and get/hl7-2-large after ISS-436 must move, proving the rows see a real change.

## 2. Instruction-identical claims (cheap when identical)
- PY eval/perf/gate.py reg build/cmp/d8aa045/build/RUNNER build/cmp/ef994f4/build/RUNNER   (rewrite-memory cap ef994f4)
- PY eval/perf/gate.py reg build/cmp/a274391/build/RUNNER build/cmp/361a1c6/build/RUNNER   (D2 header untangle 361a1c6)
- Step 0 of gate.py runs eval/perf/symhash.sh over core/*.a, core/cabi/*.a and runner objects. Pass: "PASS: identical code".
  Not identical: it screens instructions (limit 1.002) and times cycles on all rows (1.005, layout band). PASS/layout = claim holds in
  effect; FAIL = claim false: report the rows (no revert; refactor/correctness items). ~1 min identical, ~10-15 min when timed.

## 3. ISS-436 get fix (772061f vs 4419b97); get/parse rows on hl7-2-large
- PY eval/perf/gate.py keep build/cmp/4419b97/build/RUNNER build/cmp/772061f/build/RUNNER --target hl7-2-large/get --rows auto --changed core/parse/parsers/message.cpp core/parse/parsers/include/hl7core/parse/parsers/message.hpp
  (message.cpp maps to "all": every row is timed, incl. parse/get on hl7-2-large and mixed; extraction rows = no-regression check.)
- Pass: target instructions fall and cycles <= 0.99; every other row <= 1.005. Fail: revert 772061f, report. ~10-15 min.

## 4. I6 ISS-416 (3d806af): HEAD vs HEAD with 3d806af reverted (store row)
- Bases older than e708511 lack --c-store, so the base is a scratch commit. Needs sandbox off (git worktree) and approval:
  4a. git worktree add -b scratch/i6-base .claude/worktrees/i6-base 944f12d ; git -C .claude/worktrees/i6-base revert --no-commit 3d806af
      (3d806af touched cabi/src/c_api.cpp, extract.cpp, extract.hpp, batch_internal.hpp; 361a1c6 and fb9faf9 edited c_api.cpp/extract.hpp
      since, so expect at most a mechanical conflict; resolve in the scratch worktree only; if not mechanical, defer I6 and report) ;
      git -C .claude/worktrees/i6-base commit -m "scratch: revert ISS-416 (gate base only)" ; I6B = its short SHA. Never on phase-e.
      Build its tree in 0b (git archive reads the shared object store).
  4b. PY eval/perf/gate.py keep --base-sha <I6B> build/release/RUNNER --target store --rows auto --changed cabi/src/c_api.cpp core/parse/extract.cpp core/parse/include/hl7core/parse/extract.hpp
      (rows new, bed, store; store runs --c-store --group 100 on hl7-2-large and mixed).
  4c. Pass: store instructions fall, cycles <= 0.99; new/bed <= 1.005. Fail: revert 3d806af on phase-e, report. ~8-12 min.
  4d. After the block: git worktree remove the scratch worktree, git branch -D scratch/i6-base (both need approval).

## 5. I5 ISS-415 (460ed7d vs 1485b2b)
- PY eval/perf/gate.py keep build/cmp/1485b2b/build/RUNNER build/cmp/460ed7d/build/RUNNER --target "new g1" "new g100" --rows auto --changed cabi/src/c_api.cpp core/parse/extract_named.cpp core/parse/extract_site.cpp core/parse/include/hl7core/parse/extract.hpp core/parse/include/hl7core/parse/session.hpp core/parse/session.cpp
  (the runner edit is omitted from --changed: both sides carry their own adapter. Store row skipped: neither runner has --c-store.)
- AMBIGUOUS: the target rows are an assumption (ISS-415 says only "instruction screen + allocation count"). If it is a correctness item
  use reg and no --target. Pass/fail as step 3 (fail: revert 460ed7d). ~8-12 min.

## 6. Q6 cold-function move (944f12d vs e708511)
- PY eval/perf/gate.py reg build/cmp/e708511/build/RUNNER build/release/RUNNER   (no --rows: session_cold.cpp is unlisted in rowmap = all
  rows; both runners have --c-store so the store row runs). Pass: PASS or layout (link order moves). Instruction FAIL: revert 944f12d,
  report. ~10-15 min.

## 7. L1 memo size (1c6358a vs 2c3a4fe)
- PY eval/perf/gate.py keep build/cmp/2c3a4fe/build/RUNNER build/cmp/1c6358a/build/RUNNER --target "new g1" "new g100" --rows auto --changed core/parse/extract_site.cpp core/parse/include/hl7core/parse/session.hpp
  (Emory memo 4096 -> about 353 entries; outputs identical; "speed to re-time").
- AMBIGUOUS: the gate's Session rows may not load a site profile that reaches the memo. If instructions stay equal (0.2%), the gate cannot
  show the effect: time hl7core extract (step 11e, adt and mixed) against operations_class_t2. Regression > 1%: defer the design point
  (owner decides; no automatic revert of the derivation). ~8-12 min.

## 8. Full gate since 3cd6768 (informational: 111 commits: ABI 8, nanobind, validate, ISS-410, I5-I8, D2, 436, Q6)
- PY eval/perf/gate.py reg --base-sha 3cd6768 build/release/RUNNER --max 9   (git log --oneline 3cd6768..HEAD lists the span)
- Expect a screen FAIL on some extraction rows (build/meas/cumulative_gate.log: vitals new +2.2% instructions). Not a revert trigger
  (spans features; steps 3-7 gate the items). Flag rows > +0.2% instructions or > +0.5% cycles; bisect only if the owner asks. The store
  row is skipped (3cd6768 has no flag). ~15-25 min.

## 9. nanobind vs pybind11 (ISS-390)
- Base = f1e5bcf (parent of f66dd9e; items-only commit after d782cb3, so the last pybind11 code).
  PY eval/benches/gate_ab.py --python --base-sha f1e5bcf build/release --repeats 9
  (rows full-take g1, full-take g100, full-rows on mixed/vitals/waveform; PYTHONPATH=<tree>/python; equal-length copies.)
- Pass (gate_ab docs): g100 not slower, g1 faster, full-rows within noise. The span also holds ABI 8 and Message/Validator, so a miss is
  not attributable to nanobind alone: report, do not revert (owner-reviewed migration). The base needs pybind11 in the build env; if
  absent, report and skip. ~15-25 min.

## 10. REQ-034 targets (REQ-034: >=5x adt/vitals/alarm/lab/mixed, >=4x waveform vs hl7lite extract; >=2x fastest third party; RSS >=3x lower on waveform)
- PY eval/benches/run_bench.py --task extract --call-modes 1 100 --contestants hl7lite hl7core hl7core-py cpp-split-baseline <third-party names from manifest.json> --group adt eval/benches/corpus/adt.hl7 --group alarm eval/benches/corpus/alarm.hl7 --group lab eval/benches/corpus/lab.hl7 --group mixed eval/benches/corpus/mixed.hl7 --group vitals eval/benches/corpus/vitals.hl7 --group waveform eval/benches/corpus/waveform.hl7 --threads 1 --budget 3 --no-ledger --out eval/benches/results/req034_2026-11-21.json
  Run with --plan first. Report ratios and peak RSS per class against each bound (old table: docs/BENCHMARKS.md). A missed bound ("revisit the
  design") is an owner decision: report only. ~20-40 min. AMBIGUOUS: no hl7core-bench report command was found
  (eval/benches/hl7core_bench holds only __init__.py); run_bench.py is used.

## 11. Benchmark rows to rerun (owner: only changed rows; precedent t2: separate report files, tables merged in RESULTS_NOTES.md)
Flags as t2 (operations_class_t2.md "Run conditions"): --all --threads 1 --call-modes 1 --budget 3 --no-ledger. Classes: adt vitals waveform
mixed = eval/benches/corpus_sample/<c>.hl7; hl7-2-small/large = eval/benches/corpus_repro/repro-hl7-2-{small,large}.hl7. --plan first. Out:
eval/benches/results/operations_class_t3_<name>.json (+ .equiv.json, must show 0 mismatches).
- 11a tree/4, all contestants (ISS-437; older tree rows superseded): --task tree, six classes. ~20-35 min (longest).
- 11b validate: --task validate --contestants hl7core hl7core-py. ~3-5 min.   11c get: --task get --contestants hl7core-py. ~2-3 min.
- 11d hl7core get on hl7-2-large only (ISS-436): --task get --contestants hl7core --group hl7-2-large <repro-hl7-2-large.hl7>. ~1 min.
- 11e (only if step 7 needs it) hl7core extract on adt and mixed.
- Decided (owner 2026-11-22): publish the rows as measured, calibration OFF (the head runner is the OFF release tree of 0a; the product default is ON; the report says so).

## 12. ISS-220 kernel record (ISS-220, plan iss220-kernel-bench.md, docs/KERNEL_SELECTION.md)
- A record exists (2026-11-17, a207a66, this CPU, v2 and v3). By Q4 a second run on the same machine adds no selection entry. Re-measure
  only if the owner wants a fresh date or kernel code changed (git diff --stat a207a66 HEAD on kernel files; tools/io moved, so read it).
  hl7core_kernel_bench --check, then --reps=11 > eval/benches/results/kernel_2026-11-21_v3.jsonl (binary under build/release; microbench
  ON in the preset); v2 from a separate release configure with -DHL7CORE_MARCH=x86-64-v2 (build/v2-rel). Defer if undecided. ~10 min + build.

## Order (decisions first) and total
0 setup+prebuild (45-70 min, not timed) -> 1 calibrate (6-10) -> 2 identical (2-15) -> 4 I6 (8-12) -> 3 ISS-436 (10-15) -> 5 I5 (8-12)
-> 6 Q6 (10-15) -> 7 L1 (8-12) -> 9 nanobind (15-25) -> 8 full gate (15-25) -> 11b-d (7-10) -> 11a tree/4 (20-35) -> 10 REQ-034 (20-40)
-> 12 ISS-220 (0-15). Timed gates 1-9: about 1.5-2.5 h; benchmarks 10-12: about 1-1.5 h; with step 0: about 3.5-5.5 h.
All durations are ESTIMATES (0.25 s/pass sizing, 3-9 pairs, ~17 rows); none was measured. Revert decisions fall in the first ~2 h.
After the block: frugal usage collect, remove the scratch worktree, then the phase close-out (test_matrix, slow, bench tests) per AGENTS.
