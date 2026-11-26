<!-- frugal:agents-md:begin -->
## Workflow

- Surface bugs and issues immediately, whatever their relevance or severity; never auto-defer as out of scope.
  State what/where/impact tersely, with a fix plan: root cause, the specific fix, affected files.
- Commit on a branch, never on the default branch, once the selected tests are green; never push, tag or merge. Commit messages: subject ≤ 72 chars, imperative, finding IDs in parentheses; body
  optional, ≤ 5 short bullets of what/why not obvious from the diff; keep required trailers (e.g. Co-Authored-By).
- Report terse status: one line per intermediate step, more only on unexpected output or an error; don't narrate
  diffs. Keep console output of generated code and tests terse but readable.
- Delegate by need: a cheap, fast model for decided or mechanical work, checks and lookups; a mid-tier model for
  root-cause fixes, features, tests and refactors; the strongest for planning, cross-cutting design, reviews and
  ambiguous debugging. The lead edits directly only a decided change of about 10 lines in files it has in
  context, and verifies delegated results.
- Prefer fresh subagents with self-contained prompts (restate the lookup rule) over forks (a fork re-reads the
  conversation on every tool call); everyone runs only the tests a change reaches (full suite only when selection says
  `full`, is empty or ambiguous, or before a release); at most two agents in flight. When a phase ends:
  `frugal usage collect`, then `frugal usage phase set NAME ...` or a `Phase: NAME` commit trailer.
- Start code-editing agents with `isolation: "worktree"` (Agent tool; `worktree.baseRef = "head"` branches from your HEAD),
  give them absolute worktree paths, then review and commit their staged work.
- Do not commit generated caches, build trees, or secrets.
- Hand off with `frugal handoff --write --plan --todos --memory-dir --session`.
- Don't overbuild: no unasked options, layers or generality; offer additions instead.
- Keep explanations simple; use one term per concept, everywhere, with no synonyms.

## Agent rules (frugal)

Checkable commands (Claude Code's permission check cannot verify quoted text, heredocs, `$VAR`, `$(...)` or
backticks, so it prompts regardless of allow rules):
- Inline scripts (`python -c`, heredocs) and shell loops are fine when they are the simplest way; prefer a frugal
  multi-ID or selector form (`frugal req baseline ID ID ...`, `--suspect`) where one exists.
- Shell edits (`sed -i`, `awk` rewrites, `echo > file`) and shell reads (`cat`, `head file`, `find`, quoted `grep`):
  use Edit/Write, Read/Grep/Glob or frugal queries.
- `$(...)`, `$VAR`, quoted structured input (`--title "..."`, heredoc JSON): write the value out, or use file inputs
  (`--title-file`, `--body-file`, `frugal items apply FILE`, `frugal annotate apply FILE`).
- Waiting for a run: `frugal wait`, or a command that prints a marker line, watched with Monitor; never `pgrep -f` or
  `pkill -f` your own command text, never `sleep` loops.
- Run `.venv/bin/frugal` or `frugal` from the project root (no `cd DIR &&`, no absolute path to the binary; `--root DIR`
  for another project). Filter with frugal flags (`--only`, `--ids`, `--limit N`, `--json` read with Read), not a
  quoted `grep`; an unquoted `| head -N` or `| tail -N` is fine.

Deletions and git state:
- `rm -rf`, `rmdir` and `git stash|checkout|reset|restore|clean` first need what is affected, why, how to
  recover, and the user's explicit approval (a delegated agent stops and reports). Read-only
  alternatives (`git show HEAD:path`, `git diff`, `git rm` for tracked deletions) need none.

Plans, items and approval:
- Plan in plan mode, execute in acceptEdits: before a non-trivial change enter plan mode (EnterPlanMode; opencode:
  the `plan` agent) and, on approval, recommend the "accept edits" option (opencode: the `build` agent). Save the
  plan as `.frugal/plans/<topic>.md` and its item proposal as `.frugal/plans/<topic>-items.json`.
- Every plan carries a trace map: the goals/capabilities/requirements it serves (`frugal tree`, `trace-req`) and
  the proposed items, each with ONE `part_of` parent. Before implementing, register it with the `frugal-capture`
  skill (`frugal items apply` dry run, the user confirms, then `--apply`); accepted bug reports and feature
  requests too. Propose and confirm; never create items silently.
- The plan's backticked paths are the edit scope: list every file you will change; an unlisted one asks
  (`frugal plan reconcile --apply` adds it).
- Approval is the human's yes in the permission prompt of `frugal <type> approve ID ...`. Run it yourself (no `--by`,
  never `--by <agent>`) so the prompt appears; don't hand the user a command to type;
  never approve your own items without that prompt.
- A batch has no one to answer: never wait on a prompt or retry a denied command in another form; report it and do other
  work. Leave `set-status` and `approve` to the human and list the ids, unless `[permit] agent_status_branches` names this
  branch (then an accepted item whose tests pass may be set implemented).

Hooks enforce (gates are the user's): Stop runs `frugal test --changed`, blocks on failure; agent `git commit`/
bare `pytest` denied; unplanned edits ask; `~/.claude` writes denied.

## Code index (frugal)

Look things up with frugal before reading files. Pick by what you have:
a name, identifier or path -> `symbol`/`refs`/`outline`/`deps`/`callers`; only concept words -> `find`.
  frugal symbol <name>        # where a symbol is defined
  frugal refs <name>          # text occurrences of a name across the repo (--lsp: exact)
  frugal outline <path>       # symbols in one file, with line ranges: read this, then a ranged Read
  frugal deps <path>          # a file's imports/includes (--reverse: who imports it)
  frugal callers <name>       # who calls this function/method (heuristic; --lsp: exact)
  frugal find <words>         # concept words only (no known name): matching directories (~9 KB); then `outline` and a ranged Read
  frugal map [PATH]           # directory overview instead of ls/tree; PATH expands one
  frugal status               # is the index fresh? `frugal index` after edits
  frugal analyze              # ranked static-analysis findings, instead of eyeballing
  frugal affected <file>...   # transitive dependents of a changed file: what to retest
Read a file or line range directly only once you know where to look.

## Test selection and reuse (frugal)

  frugal select --policy .frugal/impact.json   # which tests a change needs: `narrow`, `full` or `none` plus the reason
  frugal test                 # run them; failures come back as file:line, symbol, first error (raw log: .frugal/runs/last.log)
  frugal verify               # index -> select -> test [--analyze] -> PASS/FAIL
  frugal reuse  --policy .frugal/impact.json   # tests the change already reaches: extend one, don't copy it
- Narrow only on `narrow`; on `full` run everything, and on `none` say why nothing is needed.
- Use `frugal test` (selection, failure summary); a bare `pytest` also records outcomes but selects nothing. Run a build log through `frugal log-summary -` before reading it.
- Propose a regression test whenever a bug is found; the user decides whether to add it. A refactor or
  rename gets no test unless it adds a new function or logic path; check a rename for completeness
  (code, tests, docs, shipped assets) and report what was found and fixed.

## Requirements, design and issues (frugal)

If `.frugal/items/` exists, work is tracked as items (`OBJ-nnn` goals, `CAP-nnn` capabilities,
`CON-nnn` constraints, `REQ-nnn` requirements, `DES-nnn` designs, `ISS-nnn` issues). Cite their IDs in plans and reviews.
  frugal tree [ID]            # goal > capability > requirement hierarchy with roll-ups (uncovered, suspect, unapproved)
  frugal impact <item|file|symbol>  # what a change reaches (declared + 1 hop; --full)
  frugal trace-req REQ-012    # an item's links, implementing symbols, tests, suspects
- Put a comment `frugal: REQ-012` on or above each implementing symbol (`frugal: verifies REQ-012` on a test);
  `frugal index` records it, `frugal annotate check` validates it.
- Pass `--by <your-tool>:<model>` when creating items; agent-authored items start `proposed` until a
  human approves: run `frugal req approve <ID>` (no `--by`) so the permission prompt is the human's yes.
  Never approve your own without it.
- A `suspect` or `broken` item in `frugal status` means linked code changed or vanished: re-check it,
  then `frugal req baseline <ID>`.
- An existing project with few or no items: offer the `frugal-backfill` skill (estimates the cost,
  creates `proposed` items with verbatim quotes; wait for confirmation, never approve backfilled items).
- Plans, bug reports and feature requests become items through the `frugal-capture` skill.

Everything else (`rename`, `history`, `bisect`, `coverage`, `handoff`, `usage`, `scaffold`, `stack`,
item authoring) is listed by `frugal --help` and `frugal <command> --help`.

## Token Efficiency

- Never Read a whole source file (`outline`, then a ranged Read), an unchanged file twice, or a raw build/test log
  (`frugal log-summary FILE`, `frugal test`). Use minimal diffs and short command output (`| tail -N`, `--quiet`).
- Before an exploratory task, state the acceptance criterion in one line; stop once met. Correctness beats
  brevity: read what is needed to verify, and say why.
- If `frugal status` shows a file stale or a query returns nothing, read the file directly instead of re-querying.
<!-- frugal:agents-md:end -->

## hl7lite rules (owner; outside the frugal-managed block)

- Before `frugal test --changed` and before reporting done: `frugal test --cmd-file eval/perf/precheck.cmd` (about 1 s:
  impact-policy classification, generated engine tables/docs, ABI snapshot; needs a built `build/`); fix its failure first.
  Agent prompts start from `docs/AGENT_PROMPT.md` (owner 2026-11-21).
- Phase review (owner 2026-11-21): before a phase's stage-end ASan run and timing block, a Fable-model review of the whole code
  base (correctness, security, design, speed; as the 2026-11-19 review, `docs/reviews/2026-11-19-code-review.md`), saved under
  `docs/reviews/`; its findings are walked through with the owner and filed as items before the phase closes.
- Stage end (owner 2026-11-16, ISS-330): `eval/perf/test_matrix.sh stage` (asan-avx2 only, ASan+UBSan full suite), once per
  stage, not per item. Also the slow ctests (`frugal test --cmd-file eval/perf/slow_ctest.cmd`, i.e. `ctest -L slow`: SIMD
  micro-benchmark build/smoke, glue core tree, packaging), which dev runs skip (owner 2026-11-21, `slow_default = "exclude"`).
- Phase close-out, after `frugal usage collect` and the phase label: `eval/perf/test_matrix.sh` (all seven presets; owner
  2026-11-10/16; a CI job takes this over once a CI service exists, ISS-247) and the slow tests
  (`frugal test --cmd-file eval/perf/slow_tests.cmd`, i.e. `pytest -m slow`; `eval/perf/slow_ctest.cmd`, i.e. `ctest -L slow`) and the benchmark-harness tests
  (`frugal test --cmd-file eval/perf/bench_tests.cmd`, i.e. `pytest -m bench`; also before a benchmark run; owner 2026-11-17, ISS-374).
- Packaging (`frugal test --cmd-file eval/perf/packaging_test.cmd`) runs at release, at phase close-out and when a packaging
  input changes (`cmake/*`, `bindings/python/{pyproject.toml,CMakeLists.txt}`, `eval/tests/python/packaging/*`, install rules). It is
  also `ctest --test-dir build -L packaging` (registered in the dev tree, skips itself unless selected); frugal's
  `packaging` component runs it on `cmake/*`, `pyproject.toml` and `eval/tests/python/packaging/*` edits; run it by hand after
  `bindings/python/CMakeLists.txt` or install-rule edits.
- One heavy job at a time: never start a `frugal test`, build or measurement while another is still running, including
  one Bash moved to the background (after 3 minutes); wait for its completion notification, never rerun or poll it.
