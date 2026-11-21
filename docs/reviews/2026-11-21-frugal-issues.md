# frugal issues seen in hl7lite, 2026-11-20/21 (frugal 0.3.7)

Observed while running phase E with several agents in git worktrees. Each entry: what happened, how to reproduce, the
expected behaviour. "Unverified" marks a cause inferred from config, not reproduced.

## Bugs

### 1. `set-status` with several id/status groups fails
- Seen: `frugal issue set-status ISS-410 implemented ISS-422 retired` -> `Error: no such item: implemented (nothing written)`.
  The help shows `ID... STATUS [ID... STATUS ...]`. Two single-group calls worked.
- Expected: repeated groups accepted, or the help shows one group only.

### 2. Trace links still point into removed worktrees
- Seen: after the 0.3.7 index exclusion of `.claude/worktrees`, `frugal trace-req ISS-269` / `ISS-275` list tests under
  `.claude/worktrees/i6/eval/tests/core/extract_test.cpp` (a copy of the real file; the worktree has since been removed);
  ISS-275's copy shows as unbound.
- Expected: worktree paths never become link targets, and links to paths that no longer exist are dropped on `frugal index`.

### 3. The test lock path resolves per checkout (unverified)
- Config: `.frugal/config.toml` `[tests] lock = "build/meas/timing.lock"` (relative).
- Likely effect: `frugal test` inside a linked worktree takes `<worktree>/build/meas/timing.lock`, so it does not wait for a speed
  gate holding the main checkout's lock. The project's own scripts (`tools/build.sh`, `eval/perf/gate_base.py`) now resolve the
  lock root from `git rev-parse --git-common-dir`.
- Expected: frugal resolves a relative lock path against the main checkout (git common dir), or accepts an absolute path.

### 4. Missing build in a worktree runs the whole ctest suite
- Seen: in a worktree whose `build/` was not built yet, `frugal test --changed` printed "selected test names not found in
  ctest -N" and ran every ctest.
- Expected: a clear "build missing or stale" error instead of widening to everything.

## Gaps that cost time

### 5. The commit gate needs one green full run
- Seen: when a commit's paths select the full suite, a failing run followed by a green rerun of only the failing file does not
  satisfy the gate; a second full run is needed. Three times in one night (about 2-4 min each).
- Wish: accept the latest result of every selected test on an unchanged tree.

### 6. The commit hook judges the whole command line
- Seen: `frugal test --all ...; git commit ...` in one call is refused before the test runs (the gate checks the commit first).
- Wish: say so in the hook's message ("run the tests in a separate call").

### 7. Only one ctest label can be excluded
- `[tests.slow]` names one ctest label. To keep a 2-minute micro-benchmark build out of dev runs, the project had to put it under
  the `slow` label (with `slow_default = "exclude"`), which also moves the packaging test and `pytest -m slow` out of dev runs.
- Wish: a list of excluded labels, or per-label defaults.

### 8. `[tests] jobs` accepts only a literal
- Unset already derives the shard count from the CPUs (`auto_jobs()`), but there is no explicit `auto`, so the intent cannot be
  written down. Wish: `jobs = "auto"` (and `"auto/2"`-style fractions for shared machines).

### 9. No pre-step or test ordering
- The most frequent repeat failures are cheap checks that fail only after a full run (impact-policy classification of new files,
  ABI snapshot, generated files). The project added `eval/perf/precheck.cmd` (about 1 s).
- Wish: a configured set of tests that runs first and stops the run on failure.

### 10. cmd-file runs report no counts
- Seen: `frugal test --cmd-file eval/perf/bench_tests.cmd` -> `test: PASS exit 0 in 536.8s [raw; ...]` with no passed/skipped
  counts, and the note "slow tests: the slow tag is not applied to raw runs".
- Wish: parse pytest/ctest summaries from raw runs when present.

### 11. Selection source "raw" is undocumented
- 30 runs since 2026-11-18 are recorded as `full:raw`; neither the help nor the run record says what "raw" means.

## Open from earlier
- frugal issue 3 of the earlier review is still untested here.
