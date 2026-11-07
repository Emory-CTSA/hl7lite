# Night of 2026-11-07: what happened, what is next

Branch `phase-d` (from `p0-hl7core-plan`). Commits: `a593d6c` step 2; the steps 3/6/7a commit follows this note. Plan and
order: `docs/API_REVIEW.md` section 5 (5.3 order, 5.4.5 measurements). Per-task handoffs in this directory.

## Done
- Step 2: synthetic corpus (ISS-221, `bench/gen_synth_corpus.py`, `bench/data/synth/` gitignored), dispatch_bench (ISS-217),
  runner `--extract-bed` (ISS-218), glue bench pybind11/nanobind/cffi (ISS-219). Results: API_REVIEW.md 5.4.5. kernel_bench
  (ISS-220) waits for step 8's per-call `SimdTier`.
- Step 3: ABI 6 batch (`step3-abi6.md`): legacy rows/records/compat removed, records renamed, `hl7c_result`, counter
  enumeration, `hl7c_enum_name` (value getter), `hl7c_session_add_many(msgs, lens, offsets, n, out)`, `hl7c_session_add_buffer`
  removed, `hl7c_split_buffer` kept; surface and abi6 compat re-pinned; ABI_CHANGES.md. `hl7c_kind_info` keeps its name
  (message kind).
- R26 three-layer conformance suite (`r26-suite.md`; `tests/fixtures/conformance`); dict_obx3 bug fixed (REQ-067) with a
  regression test; expected-file history in the suite README.
- Step 6 (`step6.md`): HookRegistry deleted; profile.cpp 1835 -> 733 (recipe_compile.cpp, profile_loader.hpp, descriptor
  table); DSL shrunk to take_before/regex_rewrite/table_lookup/recipe (compiler+interpreter about 849 lines, not the 620 the
  proposal estimated); dead code out; PROFILES.md updated.
- Step 7a (`step7-r8-and-fixes.md`): coding compiler to core/tools/profile (`hl7core_coding_compile`), sha256 split out,
  canonical to core/testing, corpus generator test.
- Pre-existing test fixes: `tests/test_bench_tokenize_untimed.py` regexes (ISS-189 batched loop shape; Java/Go/Rust) plus the
  ISS-218 `g_bed` condition.

## Environment facts learned
- `_bench`/`_testing` must come from the same build as `_core`; the editable build dir is
  `bindings/python/build/cp312-cp312-linux_x86_64/bindings/python/` (shared by `.venv` and `.venv-agent` editable installs).
  After any C ABI or binding change: `.venv/bin/pip install --no-build-isolation -e bindings/python` then copy `_bench` from
  that dir into `.venv/lib/python3.12/site-packages/hl7core/`.
- `.venv-agent/` is the agents' venv (gitignored): numpy, pyarrow, pandas, hl7apy, hl7, fastparquet, cffi, nanobind, pytest.
  It has no `hl7lite` legacy package, so the `*-hl7lite` contestant tests fail there (pass in `.venv`).
- `frugal test` uses `.venv` for pytest and `build/` for ctest; rebuild `build/` after C++ changes or ctest runs stale binaries.
- The commit hook needs `frugal test --changed` run as its own command first.

## Owner decisions still open
- Decided 2026-11-07: R2 accepted (Session on PlanExtractor after the three store_rows costs are removed); R23 pybind11 now,
  nanobind revisited later; R24 table from the owner's one machine, re-measured on a second v3 machine later.
- R10 waits for R2 to land.
- Step 10 (directory move) prepared only after steps 4-9; not started.

## Next steps (5.3 order)
4. R4 reports + R5 generated tables (no items yet; plan `r4-r5-reports-tables.md`). 5. Session-on-PlanExtractor design
(`session-on-planextractor.md`) + R25 parity rules (ISS-211, ISS-212, ISS-213, ISS-215). ISS-210 belongs to step 8 (R24). 7b. R11/R12 binding slimming (pybind11; nanobind revisited later). 8. R14/R24
SIMD tiers (ISS-216, ISS-220). 9. R17/R21 framing and targets. 10. ISS-207 move. 11. R16 docs.
