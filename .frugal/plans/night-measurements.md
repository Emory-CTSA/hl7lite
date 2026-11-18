# Quiet-machine measurement session (plan 2026-11-18; owner answers recorded)

Run only with no agents, VS Code closed, mains power, load < 0.5. Everything is timed from `git archive` trees under
`build/night/`, never the working tree. Timed steps take `flock -x build/meas/timing.lock`; no gate.py runs here.

Trees: head = a207a66 (just before ISS-372's harness change; library identical to HEAD); ISS-289 base = 17b64eb (b5351a9^).
Corpora: absolute `bench/data/synth/{mixed,vitals,waveform}.hl7` (untracked, not in the archives). Ledger: tracked
`bench/results/ledger.jsonl`, passed explicitly.

1. Builds (untimed, ~25 min): release trees for both SHAs (BENCH, MICROBENCH, PYTHON on, TESTS off); a207a66 x86-64-v2 release
   for hl7core_kernel_bench; a207a66 C glue for step D's glue rows.
2. Step D after-run (~30-45 min): `bench/step5_baseline.py --repeats 5 --note "step D after 2026-11-17 (a207a66)" --ledger ...
   --g1-messages mixed=4077 --g1-messages vitals=4363 --g1-messages waveform=4172`, then `bench/baseline_report.py` against
   "pre-refactor baseline 2026-11-15 (step 5, API review 5.3)" -> `bench/results/step5_after_2026-11-17.md`. Pass: no G-reg
   regression row. tools/phase2.py is retired (owner 2026-11-18), not run.
3. ISS-289 Python check (~15 min): 5 alternating base/head rounds of `run_bench.py --contestants hl7core-py --task extract
   --threads 1 --budget 5` per corpus, pinned to the highest allowed CPU. Pass (owner): head median within base min..max.
4. ISS-220 kernel record (~10 min): `--check` must exit 0, then `--reps=11` for v3 and v2 ->
   `bench/results/kernel_2026-11-17_{v3,v2}.jsonl`; morning: render `docs/KERNEL_SELECTION.md`.
5. ISS-302 profile (~10 min): `perf record --call-graph dwarf` on full-take g100/g1 x 3 corpora; growth share = inclusive time in
   vector growth and Column/BufVec malloc/free/memmove. If dwarf unwinding fails under WSL2, flat self-time counts as an upper
   bound (owner). Under 1% everywhere: retire ISS-302.
Wrapper prints `NIGHT START|QUIET|DONE <step>` and `NIGHT ALL DONE fails=<n>`; one failed step does not stop the rest.
