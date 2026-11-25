# Bench harness: stale objects from empty ninja deps; cut pass as the row sample; non-site extractor getters

Three bugs found 2026-11-25 by the bench_tests run before the phase-E timing block. Owner: all three fixed now. No code
becomes parallel; the bench harness runs contestants in parallel and must stay correct there.

## A. Empty ninja dependency record leaves a stale object (REQ-032)
`build/release`'s hl7core_runner.o had `#deps 0` (depfile likely removed by a concurrent ninja in the same tree), so a
`SessionReport` layout change (a44486a) never recompiled it; the runner read visit_to_bed.rows at the old offset (0).
Fix in `eval/benches/tests/bench_trees.py` (`rebuild_bench_trees`): before building a tree, clean objects whose
`ninja -t deps` record is `#deps 0`; hold an `fcntl.flock` on `<tree>/.bench_rebuild.lock` during each build. Add the
`bench_trees` fixture to the build/release tests in `eval/benches/tests/test_bench_runtime.py`.
Test: `eval/benches/tests/test_bench_trees.py`: a scratch ninja tree whose rule writes no depfile; the helper finds the
object; `rebuild_bench_trees` (injected run) cleans it before building.

## B. A deadline-cut pass can be the reported sample (REQ-032)
`_child_run` in `eval/benches/run_bench.py` keeps the pass cut by the row deadline among the samples; the median is
sometimes that pass (threads=4: 87 of 99 messages). Fix: when the deadline cuts a pass and a whole measured pass exists,
drop the cut pass and stop (median of whole passes, `wall_capped` true, `msgs_subset` false); report a cut pass only
when no whole pass exists. Update `eval/benches/SPEC.md` (~line 222) to match.
Test: `eval/benches/tests/test_bench_report.py`: fast in-process `_child_run` test (4 whole passes of 99 + a cut pass
of 87 at the median: messages 99, msgs_subset false, wall_capped true); the slow parallelism test also asserts
`not msgs_subset`.

## C. Site getters dereference a null site_ (REQ-079, follows ISS-535)
`site()`, `site_report()`, `site_bed_names()`, `site_bed_specs()` (reference returns): assert `site_` and document
"site extractors only" in `core/parse/include/hl7core/parse/extract.hpp`; `site_debug_log()`, `release_parse_index()`:
return early when `site_` is null. In `core/parse/extract_site.cpp`.
Test: extend the ISS-535 case in `eval/tests/core/extract_test.cpp` to call the two early-return methods.

## Trace map
- CAP-006 > REQ-032 > A (bug), B (bug)
- REQ-079 > C (bug)
