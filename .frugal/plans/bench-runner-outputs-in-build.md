# Bench runner build outputs under build/; phase-E measurement reports promoted

Owner 2026-11-25: build outputs belong in `build/`, not next to the sources. The bench runners wrote build outputs to
`eval/benches/runners/{cpp,go,java}/build/`, `eval/benches/runners/dotnet/{build,obj}/` and the Rust target dir
`eval/benches/third_party/rust-target`. They now write to `build/bench-runners/<lang>/` (dotnet: `out/` and `obj/`).
Downloaded toolchains and dependency caches stay in `eval/benches/third_party/` (not build output).
`.frugal/cov-build` stays (set by frugal); `build/meas` stays as scratch; its keeper reports are copied into the
tracked results directory.

## Scope
- `eval/benches/runners/manifest.json` (build, cmd and requires paths)
- `eval/benches/runners/dotnet/Directory.Build.props` (new: BaseIntermediateOutputPath under build/)
- `.gitignore` (drop the per-runner output lines)
- `eval/benches/tests/bench_support.py` and any `eval/benches/tests/test_bench_*.py` or `eval/benches/*.py` that hard-code a runner output path
- `eval/benches/results/phase-e-timing.md` (new, copy of build/meas/phase-e-timing/results.md)
- `eval/benches/results/adt-prototype.md` (new, copy of build/meas/adt-proto2/prototype-report.md)

Test: the bench-marked tests (`eval/perf/bench_tests.cmd`), which build and run both runners.

## Trace map
- CAP-006 > REQ-032 (benchmark harness); no new item (layout change, no new logic)

## Files
- `.gitignore`
- `eval/benches/RESULTS_NOTES.md`
- `eval/benches/results/phase-e-timing.md`
- `eval/benches/runners/manifest.json`
- `eval/benches/runners/dotnet/Directory.Build.props`
