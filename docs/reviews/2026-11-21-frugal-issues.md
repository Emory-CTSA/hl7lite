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
- Seen too: a green full run stops counting once HEAD moves. After committing change A, change B (other files, same green
  tree) needed a new full run, twice in one night.
- Wish: accept the latest result of every selected test on an unchanged tree, keyed by the content of the files the
  selection reads, not by HEAD.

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
- Wish: a configured pre-step that runs first and stops the run on failure, e.g. `[tests] precheck = "eval/perf/precheck.cmd"`
  (or a list of test ids), run by `frugal test` and by the commit gate before the selection.

### 10. cmd-file runs report no counts
- Seen: `frugal test --cmd-file eval/perf/bench_tests.cmd` -> `test: PASS exit 0 in 536.8s [raw; ...]` with no passed/skipped
  counts, and the note "slow tests: the slow tag is not applied to raw runs".
- Wish: parse pytest/ctest summaries from raw runs when present.

### 11. Selection source "raw" is undocumented
- 30 runs since 2026-11-18 are recorded as `full:raw`; neither the help nor the run record says what "raw" means.

## Agent workflow (frugal installs the Claude Code settings, hooks, agents and instruction block, so it can govern this)

Observed with 3 parallel agents in manually created git worktrees (`git worktree add` + a project script):
- An agent's Bash cwd resets to the main checkout after every call. Relative paths and heredoc edits then land in the main
  checkout: twice in one night an agent edited core files of the main checkout while another agent was testing there.
- Agents restarted after a machine sleep started duplicate builds in one build dir (4 concurrent ninja; load 41 on 8 cores).
- A refused second hand-back (one report per result), a sleep, or an owner resuming the agent lost or repeated reports.

### 12. Agent worktree isolation as an installed default
- Claude Code can start an agent in its own worktree with its cwd pinned there (Agent `isolation: "worktree"`), which removes
  the cwd-reset cause; its base ref is the setting `worktree.baseRef` (`fresh` = origin/default branch, `head` = current HEAD).
- Proposed: `frugal install` writes `"worktree": {"baseRef": "head"}` into `.claude/settings.json` (a phase branch is the base,
  not origin/main), and the frugal instruction block tells the lead to start code agents with worktree isolation.
- A per-project setup step for a fresh agent worktree (links to data/venv, configure with the main build's options, shared
  ccache) belongs to the project; frugal could call a configured hook, e.g. `[agents] setup = "tools/agent_worktree.sh"`.

### 13. Write guard for agents (PreToolUse)
- Proposed: the installed PreToolUse hook denies Edit/Write/NotebookEdit (and Bash write patterns it already screens) whose
  target is outside the hook input's `cwd` worktree when that cwd is a linked worktree under `.claude/worktrees/`. With
  isolation (12) the cwd is reliable; without it the guard cannot know the agent's worktree.

### 14. Agent report file enforced at SubagentStop
- Proposed: a policy `[agents] report = "build/agent-report.md"`; the installed SubagentStop hook (frugal already installs one)
  blocks the stop until the agent's worktree has that file newer than its last edit. The lead then reads the file, so a refused
  or interrupted hand-back loses nothing.

### 15. Agent rules as an installed, versioned template
- The rules the lead repeats in every agent prompt (worktree, absolute paths, derived `-j`, one heavy job at a time,
  classify new files, precheck then `frugal test --changed`, stage don't commit, report format, command rules) now live in the
  project's `docs/AGENT_PROMPT.md`. Most are frugal rules, not project rules.
- Proposed: frugal ships the generic template (installed with `--items instructions` or rendered by a command such as
  `frugal agent prompt --task FILE`), with project fields from `.frugal/config.toml` (`[agents]`: setup command, build-jobs
  fraction, report path, precheck cmd-file, max agents); the project keeps only its specifics.
- Also proposed: a rule in the frugal instruction block that major code tasks run through agents in separate worktrees with
  report files, the lead keeping to coordination (owner, 2026-11-21), as an opt-in policy (`[agents] delegate = true`), since
  small projects may not want it.

### 16. A new worktree has no index, so every selection is full
- Seen: in a fresh agent worktree `frugal test --changed` reports "no usable index" and selects `full` (the `.frugal` index
  files are untracked, so `git worktree add` does not carry them). Every agent test run tonight was probably a full run.
- Project workaround: the worktree setup script builds the index. Wish: frugal seeds a worktree's index from the main
  checkout's (same content hashes) and refreshes it incrementally, or reads the main checkout's index for unchanged files.

### 17. frugal 0.4.0 refuses `frugal test --all` from an agent without a lead override (2026-11-29)
- Seen: an agent that had changed the C ABI table got "the edit reaches 155 test(s) and 93 test file(s); run `frugal test
  --changed` instead" for `--all`. The lead's run of the same command was allowed and passed (2281).
- Fine as a default (it saves agent time), but a lead that asks an agent for a full run has no way to grant it. Wish: a
  documented override, e.g. an allow line the lead puts in the prompt or `[tests] agent_full = "ask"`.

### 18. The coverage build tree keeps the old machine's paths after a move (2026-11-29)
- Seen: `frugal test --remap-due` failed: `.frugal/cov-build/CMakeCache.txt` was created under `/home/tpan/src/hl7lite`
  (the previous machine), and ninja then tried to stat that user's Catch2 files. Moving the tree aside fixed it (frugal made a
  new one).
- Wish: frugal compares `CMAKE_HOME_DIRECTORY` in cov-build's cache with the root and rebuilds the tree when they differ, as
  it does for a stale `build/` ("rebuilt stale build tree").

### 19. frugal 0.4.0 writes files as mode 755 (2026-11-29)
- Seen: `frugal install` and `frugal <type> edit` left `.frugal/items/*.md` and the install records at 100755 (were 100644),
  so git reports a mode change on every edited item. Wish: keep the existing mode, and create new files 0644.

## Open from earlier
- frugal issue 3 of the earlier review is still untested here.
