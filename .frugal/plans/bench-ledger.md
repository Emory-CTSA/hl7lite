# Plan: shorter benchmark runs, a JSONL results ledger, and a clean `bench/results`

## Context
A full synthetic benchmark run costs about 49 minutes (214 rows, all sequential), and the real-data runs about 2 hours at a
60 s budget (up to 18 hours at 600 s) because 55 of 74 real-data rows hit the time budget. The estimates come from report
rows as `(passes + 1) x seconds per pass`; the orchestrator does not log wall time. About 81% of the synthetic time is three
contestants that never change: HAPI (20.5 min), hl7apy (10.8), python-hl7 (8.5). The thing under development, hl7core, takes
about 25 s for all 12 runs. The bench correctness tests take 281 s because the harness insists on at least 2 s of timed work
per task even when a test only checks correctness. `bench/results` has grown to 27 JSON files, 6 Markdown summaries and 2
logs with no provenance, so it is unclear which rows are current. User decisions (2026-10-21): freeze unchanged contestants
and supersede old rows; cap slow tools by data size; skip warm-up for pure-Python tools; stop slow runs after one pass; drop
`extract-np` from defaults; keep builds, correctness tests and benchmarks in separate tiers; 50 MB (or one-file-per-thread)
prefix for slow tools on real data; log elapsed seconds per run; run frozen tools in parallel; **store results as a JSONL
ledger (not DuckDB)**; consolidate `bench/results`, dropping the `.md` files; `summarize.py` reads the ledger automatically.

## Findings that shape the plan
- **Why HAPI looks fast but is slow.** Its throughput is decent only on classes of small messages: 11.1 (adt), 8.1 (vitals),
  8.8 (alarm), 7.8 (lab) MB/s at 1 thread on the synthetic corpus. On `mixed`, which contains 100 KB waveform messages, it
  collapses to 0.28 MB/s, and it times out on pure waveform. On real mixed data its p50 is 316 us but p99 is 68.7 ms, so a
  heavy tail of large messages dominates the byte-weighted rate (the per-message cause inside HAPI is not profiled). Wall time
  per pass is bytes divided by throughput (22 MB / 0.28 MB/s = 79 s), and the minimum of 3 passes plus a warm-up pass turns
  that into 313 s per run. Fix: cap the bytes it processes and relax the pass minimum for slow runs.
- **`full` task.** hl7lite only: `hl7_data_factory` plus `to_row_dicts`, the legacy full typed-record conversion. It is the
  baseline the future hl7core record handlers (P4) are compared against. Keep it as a frozen row set measured once.
- **Storage today (confirmed).** Nothing in the repo uses DuckDB or any database; all run data is JSON in `bench/results`
  (27 JSON files, 6 Markdown summaries, 2 logs, no `.db`). The whole history is 440 rows and 256 KB (about 580 bytes per row);
  100 full runs would be about 17 MB. A database buys nothing at this size, so the store is an append-only JSON Lines file.
- **What existing rows can be reused**, checked against today's corpus identity (messages and bytes per class): `external.json`
  (Rust, Go, HAPI, split baseline) has 46 one-thread full-pass rows matching today's corpus exactly: reusable as the first
  frozen set. `python.json` (hl7lite, python-hl7, hl7apy) has 13 full-pass rows whose counts differ (older record counting) and
  23 budget-cut rows: not comparable, re-measure (hl7lite is cheap; python-hl7 and hl7apy run capped). `hl7lite_np.json` holds
  `extract-np` history. Old multi-thread synthetic rows used record-level parallelism and cannot be reproduced, so they are
  superseded by definition. Real-data reports: `phi_adt.json`, `phi_adt.2.json`, `phi_euh.json`, `phi_euh.2.json`,
  `phi_euh_2.json` (28 rows each, 7 contestants, stream identity on 8 rows or none), `phi_run.json` (all skipped),
  `phi_debug.json` and `phi_simd.4.json` (hl7core only), and `phi_all.2.json` (now only the 12 hl7core rows). The clean
  7-contestant run's original `phi_all.2.json` was overwritten; its numbers survive only in `phi_all.2.md`.

## The ledger
- `bench/results/ledger.jsonl` (synthetic, tracked) and `bench/results/phi_ledger.jsonl` (real data, git-ignored by the existing
  `phi_*` rule, numbers only, no file names). One JSON object per line = one finished combination: all hl7bench/1 row fields
  plus `run_id`, `ts`, `git_commit`, `git_dirty`, `harness_version`, `corpus_id` (hash of class label, stream files and bytes),
  `capped_bytes`, `warmup_skipped`, `source` (`run`, `import:<file>`, `md_rescue`), `corpus_verified`.
- **Append-only.** Each combination is appended and flushed as it finishes (crash-safe: a torn last line is detected and
  ignored on read). Rows are never edited or deleted.
- **Supersession is derived.** The current row for key (corpus_id, contestant, task, class, threads, host) is the latest one;
  everything earlier for that key is history. An optional `supersedes` run id records an explicit replacement.
- `bench/ledger.py` (about 100 lines, stdlib only): `append(path, row)`, `read(path)` (skips a torn last line), `current(rows)`,
  `history(rows, key)`, `export_csv/parquet` (Parquet only if pyarrow is importable).
- **`harness_version`** is an integer in `run_bench.py` bumped when comparability changes (record split rule, `values` definition,
  parallel model, pass rule). Rows are comparable only with equal `harness_version` and `corpus_id`. Imports are `legacy`.
- **summarize.py reads the ledger automatically.** With no arguments it reads `bench/results/ledger.jsonl`, renders the current
  rows and writes `docs/BENCHMARKS.md`. `--real` reads `phi_ledger.jsonl` and writes to stdout (or `--out`). `--ledger PATH` picks
  another file. Explicit report JSON paths still work (existing tests and flows). The `.equiv.json` sidecars go away: equivalence
  and prefix-check mismatches are recomputed from the rows with the existing `compare()`.
- Orchestrator: `--ledger PATH` (default `bench/results/ledger.jsonl`, or `phi_ledger.jsonl` when real-data groups are given)
  appends every finished combination; `--resume` runs only combinations with no current row; `--refresh CONTESTANT...` reruns and
  thereby supersedes. `--out` (JSON report) remains for compatibility; `--rerun-from` keeps working on JSON reports.

## Cleanup of `bench/results` (exact list; nothing is deleted before the import is verified)
1. **Import everything importable** into the two ledgers with `bench/import_reports.py --dry-run` first (counts per file by the
   corpus-identity check above), then for real: tracked synthetic reports (`external.json`, `python.json`, `hl7lite_np.json`,
   `hl7core.json`) into `ledger.jsonl`; all `phi_*.json` run reports into `phi_ledger.jsonl` with `corpus_verified=false`
   (you promote the ones that describe the clean `.hl7`-only stream). Verify: row counts and a value checksum per source file
   equal before and after.
2. **Rescue the clean run from Markdown:** `phi_all.2.md` and `phi_hl7core.md` are parsed back into partial rows
   (`source=md_rescue`: contestant, version, class, task, threads, msgs/s, MB/s, p50, p99, RSS, budget-cut note and message
   count; no checks, passes or seconds), so dropping the `.md` files does not lose the only copy of the clean 7-contestant numbers.
3. **Archive then delete originals.** Synthetic tracked originals (8 files: the four reports and four `.equiv.json`) are removed
   with `git rm` (recoverable from git history). The untracked `phi_*` JSON, `.equiv.json` and `.md` files (about 24 files) are
   first packed into `bench/results/phi_archive.tar.gz` (git-ignored by the `phi_*` rule, so it is not committed) and then
   removed. The two logs (`python.log`, `external.log`, untracked, rows already hold the same information) are removed.
   The four orphan files in `bench/results/fixtures/` (per-runner sample outputs, untracked, referenced by no code, test or doc,
   verified by grep) are removed.
4. **Left alone:** `phi_failed.hl7` and `phi_failed.hl7.index.json` (your extracted raw records and file paths; private, not mine
   to touch), and the new ledgers.
5. Result: `bench/results` holds `ledger.jsonl`, `phi_ledger.jsonl`, `phi_archive.tar.gz`, and your two private `phi_failed.*` files.
   Docs (`docs/BENCHMARKS.md`, the numbers in `docs/BENCHMARKS_REALDATA.md`) are regenerated from the ledgers. Approving this plan
   approves deleting exactly the files listed here after the verified import; each deletion is by name, never a directory wipe.

## Run-time reductions (orchestrator-level, so external runners stay untouched)
1. **Frozen tier.** Manifest and the Python contestant table gain `tier: measured | frozen`. Frozen: HAPI, hl7apy, python-hl7, Go,
   Rust, split baseline. Measured: hl7core, hl7lite. A normal run executes measured contestants plus any frozen contestant with no
   current row; `--refresh` or `--all` reruns frozen ones. `full` is a frozen task.
2. **Cap slow tools by data size.** Contestants flagged `max_bytes` (hl7apy, python-hl7, HAPI): synthetic prefix 2 MB (the
   orchestrator writes a record-aligned slice file into the run's temp dir and passes it as a one-file list); real data the first
   files until at least 50 MB and at least as many files as the thread count. Rows are marked `capped_bytes`; docs say their
   rates are prefix rates over homogeneous data.
3. **Warm-up.** `warmup: false` for pure-Python contestants; skipped for any run whose first pass is cut by the budget. HAPI keeps
   its warm-up (JIT).
4. **Pass minimum.** `--min-passes N` (default 3) in `child_run` and the Java runner; the orchestrator passes 1 for runs
   estimated slow (from the capped size and a prior current row).
5. **Task defaults.** Defaults are `tokenize extract`; `extract-np` stays selectable but is not a default.
6. **Parallel frozen phase.** Single-thread rows of frozen contestants run up to N at a time (`--parallel N`, default from
   `os.cpu_count()` minus one, no tuned literal), each pinned to its own core with `os.sched_setaffinity`; measured contestants and
   all multi-thread rows then run alone, sequentially. The parent process is the only ledger writer.
7. **Progress.** Each finished combination prints elapsed seconds and a running total (log line only; the row schema is unchanged),
   and the last line prints total wall time.

## Test and run tiers (separate commands, separate failure modes)
- **Build:** configure and compile only (cmake presets, existing).
- **Correctness:** `ctest` (core) and fast pytest. The bench tests use a tiny `--budget` (0.2 s) and small corpora, assert checks and
  structure, never throughput. Tests still slower than 10 s carry `@pytest.mark.slow` (registered in `pyproject.toml`);
  `frugal verify` and the default `frugal test` selection exclude `slow`, which runs on request (`-m slow`) and before release.
- **Benchmarks:** only `bench/run_bench.py` and your real-data runs. No correctness tier launches a benchmark longer than a couple
  of seconds. The three tiers and their commands are documented in `docs/TESTING.md`.
- Slowest bench tests today: 53 s, 28 s (fixture setup), 27 s, 13 s and 12 s.

## Items (register after approval; proposed, `--by claude-code:sonnet-5-5`, you approve at the prompt)
Parent CAP-006. New: REQ "Benchmark results are kept in an append-only ledger with provenance; newer rows supersede older ones";
REQ "Benchmark wall time is bounded: slow contestants run a capped prefix and frozen contestants are not rerun"; REQ "Builds,
correctness tests and benchmarks are separate tiers; correctness tests make no timing claims"; DES "JSONL ledger: row fields,
corpus_id, harness_version, derived supersession, torn-line tolerance". Reused: REQ-030, REQ-031, REQ-032, CON-006, CON-009.

## Steps (one agent each, sequential)
1. **S1** `ledger.py`, `import_reports.py` (JSON reports and the Markdown rescue, `--dry-run`), tests on tiny fixtures; run the dry
   run and show you the per-file reuse table before anything is imported or deleted.
2. **S2** orchestrator integration (`--ledger`, append per combination, `--resume`, `--refresh`), `summarize.py` ledger default,
   regenerated `docs/BENCHMARKS.md`; tests (supersession, torn line, resume, whitelist).
3. **S3** run-time reductions 1 to 7, with tests for slice creation, warm-up skip, min-passes (Python child and Java runner), the
   parallel phase and core pinning, and the progress line.
4. **S4** test tiers: tiny budgets, `slow` marker, `frugal` selection excludes `slow`.
5. **S5** the verified import and cleanup of `bench/results` per the list above (after you see the dry run), docs, and a
   before/after timing table. Decisions recorded 2026-10-21: (a) `corpus_verified` is true only for the `.hl7`-only stream
   (88,596 adt files / 10,484,133,098 B and 1,438 mixed files / 10,005,896,738 B): `phi_all.2.json` (hl7core rows),
   `phi_simd.4.json` and the `phi_hl7core.md` rescue; (b) rows whose stream identity differs from it by a few files and under
   0.1% of bytes (`phi_all.2.md`, `phi_debug.json`, `phi_euh.2.json`, `phi_euh_2.json`: +2 files, +0.014% adt, +0.002% mixed)
   get the new optional provenance key `corpus_note` (for example `near: +2 files, +0.014% bytes`), stay `corpus_verified=false`,
   and `summarize.py` shows them as current rows with the note while keeping them out of full-stream equivalence totals;
   (c) rows with no stream identity (`phi_adt*.json`, `phi_euh.json`, `phi_run.json`) stay unverified with no note; (d) a clean
   rerun of the competitors on the `.hl7`-only stream (capped, frozen tier) supersedes the near rows.

## Verification
- Full synthetic remeasure of every contestant at most 10 minutes wall (from about 49); an hl7core-only refresh at most 1 minute;
  a repeat run without `--refresh` executes nothing. Wall times come from the new progress lines.
- Fast correctness tier at most about 100 s (from 281 s) with `slow` excluded; the slow tier still passes.
- Import: row counts and value checksums per source file equal before and after; the current view has one row per key; a new row
  supersedes exactly the older one for its key; a file with a torn last line still reads; summaries from the ledger equal the
  summaries from the original JSON for the same rows.
- `frugal verify`, `frugal annotate check`, `frugal tree OBJ-001`.

## Risks
- A capped prefix gives a rate for the first 2 MB (or 50 MB), comparable with full-stream rates only where the data is
  homogeneous; rows are flagged and docs say so. HAPI's mixed-class number changes meaning (prefix rate).
- The Markdown rescue reconstructs partial rows (no checks, passes or seconds); they are flagged `md_rescue` and excluded from
  equivalence comparisons.
- Deleting untracked `phi_*` originals is irreversible except through the archive tarball: the archive is written and its
  contents verified before any deletion.
- Pinned parallel runs add some timing noise on hyperthreaded cores: confined to frozen contestants and never overlapping
  measured runs.
- Bumping `harness_version` later deliberately invalidates comparisons; the plan treats that as correct behaviour.
