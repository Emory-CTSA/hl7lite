# Bench operations: parse, get, tree, validate, render per contestant

Planner draft 2026-11-16 (read-only research; nothing built or timed). Owner request: measure each operation type that hl7-2 0.3.2
defines (benches/parse.rs: parse, get, tree, validate, render), keep an operation-support table in bench/SPEC.md, and explain
rust-hl7-2's claimed ~350K msg/s against our 4,008 msg/s.

## Glossary (one term per concept; hl7-2's definitions, benches/parse.rs:1-14, 47-125)
- **parse**: text in, the library's message object out; nothing read afterwards (= our `tokenize/4`).
- **get**: read field/component values by path (or by index) from an already parsed message; time per read.
- **tree**: build the library's navigable named/typed tree of the whole message from a parsed message, and visit every leaf.
- **validate**: check a parsed message against the library's own dictionary/profile/structure rules; output = diagnostics.
- **render**: write a parsed, unmodified message back to ER7 text.
- **scenario**: a fixed mix of operations: `extract` = parse + get (all PID/PV1/OBR fields, OBX-2, OBX-5 tokens) + number decode;
  `records` = parse + get + time/number decode; `full*` = hl7core application layer (non-comparable, unchanged).

## Tasks (harness)
| task | timed work | parse in timer? | equivalence check (untimed, `--op-checksum TASK FILE...`, lexical oracle in `tests/`) |
|---|---|---|---|
| `parse` (was `tokenize`) | parse + drop | yes | segments, obx, values (unchanged) |
| `get` | 6 reads: MSH-10, PID-3.1, PID-5.1, PV1-3, OBR-4.1, OBX[n]-5 with n = last OBX (n counted untimed) | no | found count + summed raw (escaped) length; an unescaping library rebuilds raw with its own escape fn (as extract) |
| `tree` | build tree (hl7-2 `tree()`, hl7apy/HAPI model) + visit every leaf; where parse already yields the tree only the visit is timed (row note `tree_in_parse`) | no | non-empty leaf count + leaf text length |
| `validate` | the library's validate call (hl7-2 `validate()`, hl7apy STRICT, HAPI/NHapi DefaultValidation, HL7-V2 ParseMessage minus bypass) | no | NON-COMPARABLE across libraries (own rule sets): error/warning counts reported, compared only within a contestant |
| `render` | serialize to ER7 | no | exact round-trip count (input after canonical split, `\r` terminators) + output bytes; trailing-empty droppers (HAPI, NHapi) flagged |
`extract`, `records` stay scenarios (`layer` lib+accessors). Each task gets a `semantics` tag (`parse/1` = `tokenize/4` work; `get/1`,
`tree/1`, `validate/1`, `render/1`). Untimed parse for get/tree/validate/render: the harness parses a group untimed, then one clock
pair per group for the operation (group 1 and 100 as today; `get` primary row is group 100: one read is ~50-200 ns).

## Who runs what (from the operation table in the report): ✓ and partial cells run; ✗ is a `skipped` row, reason `unsupported_op`
parse: all. get: all but node-hl7, node-hl7-parser (stub), cpp-split-baseline. tree: libraries with ✓ tree. validate: hl7-2, hl7v2
(feature `profile` off in our build: Q4), hl7apy, HAPI, NHapi, HL7-V2, HL7.Dotnetcore, hl7core (profile checks, partial). render: ✓ rows.

## Runner protocol
- `bench/SPEC.md`: task list, glossary, operation table (the report's table), per-task rows of the Tasks table, `unsupported_op`.
- manifest `tasks` per contestant lists the operations it runs; `run_bench.py` writes `skipped` rows for the rest.
- Each runner: `--task parse|get|tree|validate|render`; `--op-checksum`. Rust: `Lib` gains optional `get/tree/validate/render` fn
  pointers (adapters/*.rs), lib.rs keeps one timing loop with an untimed pre-parse step. Go/Node/.NET/Java/hl7core/Python: same shape.
- `tokenize` accepted as an alias of `parse` for one release (ledger rows re-labelled by `semantics`), then removed (Q1).

## Reporting (`bench/summarize.py`)
One table per operation (never mixed): msgs/s, MB/s, ns/op (get: ns per read), bytes/msg and B/delimiter per class. Classes: the six
corpus files as separate classes (adt 1.1 KB, alarm 2.7, lab 2.5, mixed 3.2, vitals 8.5, waveform 72 KB per canonical split) plus
the repro classes below, so a small-message claim (350K msg/s at 177 B = 62 MB/s) is compared at its own size.

## Library's own benchmark reproduction
`bench/gen_repro_corpus.py` writes synthetic `bench/corpus_repro/` (gitignored, regenerated): hl7-2 small (177 B ADT^A08) and large
(29,104 B ORU, 200 OBR/OBX/NTE), esequiel378 simple/multi/repetitions (benchmark_test.go:10-20), hl7-parser 0.3 ADT^A08 (bin
profiled-parse.rs) when its asset is vendored. Each file = the message repeated to >= 1 MiB. Every contestant runs every repro class
and operation it supports (class `repro-<lib>-<case>`). Optional (Q3): the crate's own criterion run on the same machine.

## Timing rules
Quiet machine only; every timed run under `flock build/meas/timing.lock` (as `tools/gate.py`) with the busy-CPU check of
`tools/pstat.py` before each row; no builds while timing; single-thread rows pinned to one core; one heavy job at a time;
two rows of the same contestant/task/class differing > 20 % are flagged `noisy` (the iss314 file has rust-er7 extract 2,314 vs 3,822).

## hl7-2 gap: measurement to confirm (later, quiet machine)
M1 `hl7bench-rust --lib rust-hl7-2 --task tokenize --threads 1` on repro hl7-2 small/large (and rust-er7): harness vs claim.
M2 same per corpus class (adt ... waveform): MB/s vs bytes/msg. M3 `cargo bench --bench parse -- parse/small` in the vendored crate
(criterion fetch, Q3). M4 rebuild in a separate target dir with LTO fat, codegen-units 1, target-cpu native; rerun M1/M2.
M5 `perf stat`/`perf record` on M2 waveform: share of malloc/free/drop.

## Edit scope
`bench/SPEC.md`, `bench/RESULTS_NOTES.md`, `bench/runners/manifest.json`, `bench/run_bench.py`, `bench/summarize.py`,
`bench/gen_repro_corpus.py`, `.gitignore`, `bench/runners/rust/src/lib.rs`, `bench/runners/rust/src/adapters/mod.rs`,
`bench/runners/rust/src/adapters/er7_tree.rs`, `bench/runners/rust/src/adapters/hl7_parser_02.rs`,
`bench/runners/rust/src/adapters/hl7_parser_03.rs`, `bench/runners/rust/src/adapters/rust_hl7.rs`,
`bench/runners/rust/src/adapters/hl7v2.rs`, `bench/runners/go/main.go`, `bench/runners/go/bugs5382.go`,
`bench/runners/node/runner.cjs`, `bench/runners/dotnet/Program.cs`, `bench/runners/java/Runner.java`,
`bench/runners/hl7core/hl7core_runner.cpp`, `tests/bench_support.py`, `tests/test_bench_operations.py`,
`tests/test_bench_semantics.py`, `tests/test_bench_ext_rust.py`, `tests/test_bench_ext_go.py`, `tests/test_bench_ext_node.py`,
`tests/test_bench_ext_dotnet.py`, `tests/test_bench_ext_java.py`, `tests/test_bench_ext_python.py`, `.frugal/impact.json`.

## Sequence
1 SPEC glossary + operation table (owner inserts now). 2 oracle + `--op-checksum` + `tests/test_bench_operations.py` (oracle vs
fixtures). 3 Rust runner (hl7-2 is the reference: all five ops), then Python, Java, .NET, Go, Node, hl7core. 4 summarize tables,
size classes, `noisy` flag. 5 repro corpus. 6 hl7-2 M1-M5 on a quiet machine; RESULTS_NOTES entry.

## Tests to persist
`tests/test_bench_operations.py`: lexical oracle for get/tree/render checksums on fixtures; every runner's `--op-checksum` equals
the oracle (skip when not built); SPEC operation table vs manifest `tasks` (a run task must be ✓/partial); `unsupported_op` skip
row; repro generator sizes/counts. `test_bench_semantics.py`: new tags, `tokenize` alias maps to `parse/1`.

## Owner questions (recommendation first)
Q1 Rename `tokenize` to `parse`? Yes, alias one release, ledger keyed by `semantics`. Q2 `get` path set: the 6 above (MRN,
name, control id, location, order code, late OBX like hl7-2 `OBX[200]-5`). Q3 Fetch criterion to run hl7-2's own bench? Yes, once,
offline after. Q4 hl7v2 `profile` feature (needs a profile file): leave validate skipped. Q5 validate stays NON-COMPARABLE
(reported per contestant only)? Yes. Q6 where did the 350K figure come from (not in vendored README/spec/benches)? Need the URL.

## Trace map
REQ-032 (harness reports throughput) > DES (this plan, part_of REQ-032) > issues: ops tasks, validate task, reporting, repro corpus,
SPEC table (each part_of the DES). hl7-2 gap investigation: part_of ISS-314 (the contestant). DES-052 unchanged (one runner per
language; the ops extend its adapter shape).

## Owner decisions 2026-11-16
Plan approved. Q1 rename tokenize -> parse with a one-release alias; Q2 the 6 get paths; Q3 fetch Criterion once so hl7-2's own
`cargo bench` runs here (M3); Q4 (changed from the draft) enable hl7v2's `profile` feature in the AGPL binary so it runs validate;
Q5 validate stays per-library (not compared); Q6 the 350K source is not needed: hl7-2's parse/small (177 B ADT, in-cache) explains it,
confirm by M1/M3 on a quiet machine. Operation table inserted into bench/SPEC.md (636a407).
