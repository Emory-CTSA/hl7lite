# ISS-372: parse once per row, reuse across passes (plan 2026-11-17; owner: keep re-parse for go-bugs5382 and hl7apy; reuse by default (cold message, tags bump); reuse unverified tools now; AMP measured once per contestant into the manifest)

Trace: ISS-372 > DES-054 > REQ-032 > CAP-006 > OBJ-001; blocks ISS-373 (cap k=3).

## Eligibility (per contestant x op)
- Safe: hl7core get (const views); java-hapi and dotnet-nhapi get/tree/validate/render (read-only model); node-hl7 render;
  python-hl7 get/render; hl7lite 0.1.0 tree.
- Safe by signature, source unchecked: Rust (`Parsed::op(&self)`; crate internals may cache: hl7-2 tree/validate highest risk);
  dotnet-hl7-v2 / hl7-dotnetcore (SerializeMessage storage unknown); pinned hl7lite 0.1.5/0.2.0.
- Reuse would time a warm cache: go-bugs5382 (lazy node split), hl7apy get/validate (proxies filled on first access) -> keep
  re-parse; hl7apy render gains nothing (1 pass).
- Unaffected: tree for tree_in_parse libraries, raw-record validate (.NET hl7-v2, hl7-dotnetcore).
- Every reused row changes from a cache-hot just-parsed message to a cold one: semantics tags bump.

## Harness
Orchestrator passes `--reuse-parsed` when the contestant is eligible (manifest `reuse_parsed`, PY_META for Python) and the stream
fits stream_bytes x copies x AMP <= MemAvailable / 2 (copies = threads for Python/Node, else 1). Runners keep per-file records and
parse results (null = rejected), filled on first need; errors/checks/messages/bytes/error_positions unchanged; wall cap from
loop_t0. Row records `reuse_parsed`. Tags: get/2 -> get/3, tree/2 -> tree/3, render/2 -> render/3, validate/1 -> validate/2.
SPEC: "Parse outside the timer", "Wall cap", "Streaming contract", contestants table.
Edit scope: `bench/run_bench.py`, `bench/SPEC.md`, `bench/RESULTS_NOTES.md`, `bench/runners/manifest.json`,
`bench/runners/cpp/harness.hpp`, `bench/runners/rust/src/lib.rs`, `bench/runners/go/main.go`, `bench/runners/java/Runner.java`,
`bench/runners/dotnet/Program.cs`, `bench/runners/node/runner.cjs`, `tests/test_bench_operations.py`.
Order: SPEC + tags; Python (contract) + tests; runners .NET, Rust, Java, C++, Node, Go (flag only).
Tests: `--op-checksum --reuse` second-run checksum = oracle; with/without reuse rows equal counts at threads 1 and 2 with a rejected
record; orchestrator eligibility + memory rule with stubbed MemAvailable.
Saving: t1 ~81 -> ~60 min (cap-bound rows to about a third); then ISS-373.
