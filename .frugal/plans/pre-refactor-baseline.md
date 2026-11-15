# Pre-refactor throughput baseline (stage before step 5)

Owner 2026-11-14: hl7core layers (C++ runner, C ABI, Python), full-take / full-rows / extract-bed, groups 1/8/64/512,
synthetic corpora bench/data/synth/{mixed,vitals,waveform}.hl7, one pinned core, best and median of N, ledger rows tagged as
the pre-refactor baseline, compared with earlier ledger runs and ISS-228. Planner draft 2026-11-14; owner review pending.

## Findings
1. Bug: `default_ledger()` (`bench/run_bench.py`:1521) treats only bench/corpus as synthetic, so bench/data/synth rows without
   `--ledger` go to phi_ledger.jsonl. Fix: both directories count as synthetic. Regression test in `tests/test_bench_ledger_run.py`.
   Checked: no phi_ledger row names bench/data/synth (count only).
2. `bench/step5_baseline.py` `--core` defaults to the literal 2: derive `max(os.sched_getaffinity(0))` as gate_ab does.
3. The ledger key (corpus_id, contestant, task, class, threads, host, group) cannot tell extract-bed store_unbound 0 from 1.
   A: a row field `store_unbound` in ROW_KEYS and `ledger.key()` (old rows None; amends DES-023). B: two task names.
4. extract-bed exists in C++ only (the C ABI and hl7core.Extractor have no scopes/siblings/store_unbound): n/a for C ABI and Python.
5. full-rows exists in Python only (row dicts); fixed take every 512 today; becomes groupable.
6. `build/glue` dates from 2026-11-07 (before ABI 6): rebuild, check cffi declarations against hl7core_c.h, glue_bench parity.
7. ISS-293 must be committed first (else rows record git_dirty).
8. No earlier row matches the new matrix (different corpus_id): a bridge cell, task `full` on bench/corpus/*.hl7, compares with
   the 2026-10-29 hv1 rows.

## Matrix
| layer | full-take | full-rows | extract-bed u0/u1 |
|---|---|---|---|
| C++ hl7core_runner | exists | n/a | exists (task label + finding 3) |
| C ABI cffi (hl7core-cffi) | new run_bench contestant (shared full-take helper) | n/a | n/a |
| C ABI nanobind (hl7core-nb) | same, if the glue rebuilds on ABI 6, else a skipped row | n/a | n/a |
| Python hl7core-py | exists | grouping added | n/a |
| bridge: hl7core, hl7core-py `full` on bench/corpus | exists | | |

## Design
Extend `bench/step5_baseline.py` (the ISS-228 script), no new script:
- C++ rows: the runner directly, `--threads 1`, rows relabelled (task extract-bed + store_unbound, class, group, stream identity),
  `run_bench.clean_row` + `stamp`.
- Python and C ABI rows: `run_bench.py --contestants X --task T --group-size g --threads 1 --budget 0 --min-passes 1 --no-ledger --out`,
  pinned with taskset as `gate_ab.command()`, PYTHONPATH as `gate_ab.run_env`.
- g1 for Python and C ABI on a prefix: `gate_ab.calibrate_prefix`/`write_prefix` (ISS-295), calibrated once per corpus on
  hl7core-py so every layer uses the same N; `--g1-messages CORPUS=N` replays it after the refactor.
- `--repeats N` (default 5) as the outer loop; all rows stored; best/median computed.
- `--ledger PATH` (default bench/results/ledger.jsonl; refuses phi_*), `--note TEXT` into `corpus_note`; append via
  `run_bench.ledger_context` + `append_ledger`.
- Groups from `run_bench.GROUP_SWEEP`; printed per-corpus tables with an "earlier" column.
- run_bench: factor `make_full_take`'s batch into a helper (add -> error, take -> touch); glue contestants touch every returned
  view; not in DEFAULT_PY; `SEMANTICS["extract-bed"] = "extract-bed/1"`, LAYER app.

Edit scope: `bench/step5_baseline.py`, `bench/run_bench.py`, `bench/ledger.py`, `bench/SPEC.md`, `bench/glue/glue_bench.py`
(docstring .venv), `tests/test_bench_step5_baseline.py` (new), `tests/test_bench_group.py`, `tests/test_bench_hl7core_py.py`,
`tests/test_bench_ledger.py`, `tests/test_bench_ledger_run.py`, `.frugal/impact.json`, outputs `bench/results/ledger.jsonl`,
`bench/results/pre_refactor_baseline.md` (new).

## Order
1. Commit ISS-293; owner decisions below.
2. ledger key + ROW_KEYS, run_bench tasks/contestants/grouping, default_ledger fix, tests.
3. Driver and tests. 4. Build release, rebuild build/glue, glue_bench parity. 5. Run. 6. Comparison md, SPEC notes.

Command: `.venv/bin/python bench/step5_baseline.py --repeats 5 --note "pre-refactor baseline 2026-11-14 (step 5, API review 5.3)"`.
Run time: about 5-6 min per repeat (C++ 36 cells, Python 24, glues 24, dispatch_bench), N=5 about 30 min, N=9 about 50 min; bridge +3 min.

## Comparability
Compared only when contestant, task + semantics, group, store_unbound, corpus_id (same bytes, same prefix N), threads=1, host and
harness_version match; median vs median; otherwise "not comparable: <reason>".
- 10-17: no hl7core rows. 10-21: hl7core tokenize/extract on bench/corpus: not in the matrix.
- 10-29: core_after_schema (hv1) rows compare with the bridge only; baselines_and_core hl7core full rows are hv0: not comparable.
- ISS-228 (night/step5-bench.md, by hand): C++ full-take g1 comparable; g100 has no counterpart unless added; extract-bed vs 5.0/5a/5b
  not comparable (binding changed); vs 5c ratio only (5c ran at load ~12).

## Owner decisions (2026-11-14)
Answered: 1 A (store_unbound row field; DES-023 amended); 2 add g100 to the C++ rows; 3 bridge as a separate run_bench
command (default); 4 N = 5; 5 C ABI = cffi and nanobind glue (default). Plan approved.

## Questions asked
1. Finding 3: store_unbound row field (A, amends DES-023) or two task names (B).
2. Add g100 to the C++ rows for a direct ISS-228 comparison (+1 min per repeat)?
3. Bridge inside the script (`--bridge`) or a separate run_bench command.
4. N = 5 or 9.
5. "C ABI" = the cffi and nanobind glue (not the c_ref C loop).

## Trace map
OBJ-001 > CAP-001 > REQ-068 > ISS-202 > ISS-228; baseline issue part_of ISS-202. OBJ-001 > CAP-006 > REQ-032, REQ-040 (DES-023 key);
the ledger bug part_of REQ-040. Markers: `frugal: <base>` on the driver, glue makers, full-take helper, full-rows grouping,
SEMANTICS extract-bed, ledger.key; `frugal: <bug>` on default_ledger; `verifies` on the tests.
