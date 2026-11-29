# Agent prompt template

Paste into every agent prompt; fill the `<...>` fields. Repeat the rules; an agent does not inherit them.

## Task
<goal, acceptance criterion in one line, files in scope (backticked paths), items/IDs>

## Worktree (one per code agent; a read-only agent needs none)
- The lead starts code agents with worktree isolation (Agent `isolation: "worktree"`; `.claude/settings.local.json` sets
  `worktree.baseRef = "head"`, so the worktree branches from the current phase branch). The agent's cwd is its worktree.
- First step in the worktree: `~/src/hl7lite/tools/agent_worktree.sh` (the main checkout's copy, no arguments, run
  from the worktree; it reuses the existing worktree: links `.venv`, `eval/benches/data`, `eval/benches/corpus`, configures `build/` with the main build's options and
  the shared ccache, builds with a derived `-j`).
- Without isolation (fallback): `git worktree add -b <NAME> .claude/worktrees/<NAME> <BASE>` (sandbox disabled), then the
  script; the shell cwd then resets to the main checkout between calls, so every path must be absolute.
- Never build in or touch the main checkout's `build/`. Rebuild with `cmake --build <WT>/build -j <J>`: J = nproc / number of
  building agents (derive it, no literal).
- `git add <paths>` runs with the sandbox disabled. Stage; never commit. The lead commits.

## Jobs
- One heavy job at a time (build, `frugal test`, measurement); never start a second build while one of yours runs. After a sleep or resume, check that the earlier job finished.
- First `frugal test --cmd-file eval/perf/precheck.cmd` (policy, generated files, ABI snapshot; fails fast), then `frugal test --changed 2>&1 | tail -8` from the worktree root.
  Agents never run `frugal test --all`: frugal 0.4.0 refuses it from an agent when the edit reaches many tests ("run `frugal
  test --changed` instead"); the lead runs the full suite before committing (2026-11-29).
- Sanitizers in agent runs (owner 2026-11-29; the slow corpus tests under TSan took 20+ min per run):
  - ASan only (`eval/perf/test_matrix.sh asan-avx2`). Add TSan only when the change touches threads, shared state across
    sessions, or the ADT store adapters (`tools/store/`, `cabi/src/adt_store_adapter.cpp`).
  - Skip the slow corpus tests under sanitizers: `/usr/bin/env HL7_MATRIX_SLOW=0 HL7_TEST_JOBS=<J> taskset -c 0-3 sh
    eval/perf/test_matrix.sh asan-avx2`. The slow tests still run once without sanitizers (`ctest --test-dir build -L slow`),
    and the stage-end matrix (the lead's run) keeps them under ASan and TSan.
- Instruction screen in agent runs (owner 2026-11-29): while iterating, screen only the rows the change targets (for ADT work
  `eval/perf/adt_screen.py BASE_RUNNER HEAD_RUNNER 5`); run the full `eval/perf/pstat.py BASE HEAD 5 nog1` once, at the end.
- Classify every new test/script/doc file in `.frugal/impact.json`; if another agent owns that file, report the line instead of editing.
- Regenerate generated files and `eval/tests/core/abi_surface.txt` (`--target abi_surface_update`) when you change their inputs.

## Report (terse)
One line per item: files, what changed, test result, new impact.json lines, anything unexpected.
Also write the same report to `<WT>/build/agent-report.md` (overwrite it on every update): the lead reads that file when a
hand-back is refused or cut off (one hand-back per result; a sleep can interrupt the agent).

## Command rules (mandatory)
- No `git commit`, merge, push, stash, checkout, reset, restore, clean. Never wrap git in a subprocess to bypass a hook; if a hook blocks, stop and report.
- No `rm`, `rm -rf`, `rmdir`.
- Never read or write `phi_*` files; never print patient data.
- No `sed -i`, `echo >`, python or shell heredoc edits: use Edit/Write with absolute worktree paths only (relative paths in
  Bash land in the main checkout after a cwd reset; this happened twice on 2026-11-21). Read/Grep/Glob, not `cat`/`find`.
- Run `.venv/bin/frugal` from the worktree root: no `cd DIR &&` chains, no env-var prefixes, no `$(...)`, one command per call.
  Where a variable is required, use `/usr/bin/env X=... cmd`: a bare `env X=... cmd` printed nothing and ran nothing in agent
  shells on 2026-11-28/29.
- No `pgrep -f`, `pkill -f`, sleep loops; use `frugal wait` or a completion notification.
- Short output (`| tail -N`). No bare `pytest`, no xdist, no `-n`; use `frugal test`.
