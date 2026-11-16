# Bench contestants: 13 new libraries (Rust, Node, Go, .NET)

Planner draft 2026-11-16 (read-only; nothing fetched, built or run). Owner request 2026-11-16. Library APIs other than hl7-parser 0.3
and Bugs5382/go-hl7 are unverified offline: a read-only API survey follows the fetch; a library that cannot meet extract goes under
Skipped (like cygnus718).

## What the code shows
- Runners: `bench/runners/manifest.json` (name, version, build, cmd, tasks, tier). `run_bench.run_external` (run_bench.py:1161) skips a
  missing runner only when cmd[0] contains `/`. The runner writes the contestant name; `stamp` (run_bench.py:79) keeps it.
- Rust: one package, one binary; main.rs mixes harness (split, timing, report) with hl7-parser-0.2 calls (`process`, L80). Cargo.lock
  tracked; sources from bench/third_party/rust-vendor via cargo-home/config.toml. Toolchain is already rustc 1.99 (main.rs:12,
  RESULTS_NOTES.md:148-153); RESULTS_NOTES.md:145 still says 1.75 (stale); VERSION's rustc string is hand-typed (main.rs:12).
- Go: one library via `replace` to a patched module copy (go line 1.22). go-hl7 v1.1.1 declares go 1.26 and needs
  golang.org/x/text v0.40.0 (not cached); RESULTS_NOTES.md:14 lists it as rejected for that reason. API: `builder.NewMessage(
  builder.MessageOptions{Text: rec})` (message.go:44) + Get/ForEach/Raw; rejects a record with more than one MSH.
- Tests: bodies in `tests/bench_support.py`, thin `tests/test_bench_ext_{rust,go,java,...}.py`; tables RUNNERS/TAG/MANIFEST (L237-239),
  CONF_EXT, VERSIONS, EXPECT (L560-620); `runner_cmd` (L785) treats only java* as path-less; oracle via `--extract-checksum`
  (`_checksums`, L252). Selection: bench-ext-* components in `.frugal/impact.json:30-36,55-67`.

## Contestants (tier frozen; tasks tokenize + extract; manifest name = `--lib` value = checksum tag)
- Rust (one package): `rust-hl7-parser-0.3` beside the existing `rust-hl7-parser` (0.2.0 keeps its ledger identity; renamed dependency),
  `rust-hl7-2`, `rust-hl7v2-parser`, `rust-rusthl7` (crate rust-hl7), `rust-er7`; `rust-hl7v2` (AGPL) is an optional dependency behind
  feature `agpl`, linked only into bin `hl7bench-rust-agpl` (required-features).
- Node `bench/runners/node/runner.cjs`: `node-hl7` (amida-tech), `node-hl7-parser`, `node-health-level-seven-parser`; createRequire from
  bench/third_party/node; worker_threads with an Atomics counter. No records task.
- Go: `go-bugs5382-hl7` as `--lib` in the existing module; patched module copy `bench/third_party/bugs5382-go-hl7` (go 1.22, cmd/ and
  server/ dropped) + x/text. Tree is lazy: tokenize = NewMessage + counting segments through the library.
- .NET `bench/runners/dotnet` (one project): `dotnet-nhapi`, `dotnet-hl7-v2` (Efferent.HL7.V2), `dotnet-hl7-dotnetcore`. NHapi: generic
  model if it has one (matches HAPI's generic parser), else typed by MSH-12 (documented). InvariantCulture; warm-up pass covers JIT.
- One adapter shape: parse(record) -> message or error; segments in order; raw text of field n; OBX-5 repetitions/components.
  tokenize = parse + the library's segment count, `values` from raw text after the timer (ISS-173). extract = extract/4; waveform NA via
  f32 (`parse::<f32>`, `Math.fround(Number(t))`, `float.Parse`). A library that re-encodes text or drops trailing empties: documented.

## Vendoring and toolchains (one owner-approved fetch, then offline; all under gitignored bench/third_party; lockfiles tracked)
- Rust: `cargo vendor` into rust-vendor; Cargo.toml `rust-version` = highest MSRV of the crates; edition 2021; build.rs stamps `rustc -V`.
- Node: tracked package.json + package-lock.json; `npm ci --offline --ignore-scripts --cache bench/third_party/npm-cache`.
- .NET: SDK pinned in global.json (rollForward disable), installed by dotnet-install.sh into bench/third_party/dotnet; packages.lock.json
  --locked-mode; nuget.config clears sources, local feed bench/third_party/nuget-feed; NUGET_PACKAGES, DOTNET_CLI_HOME under
  bench/third_party; telemetry off.
- Go: x/text fetched; patched go line + an x/text version whose go line <= 1.22 (Q4).
- No hardware constants: threads from the orchestrator's --threads; no worker/GC heap counts set.

## Equivalence and tests
bench_support.py: RUNNERS/TAG/MANIFEST rows per contestant from the manifest cmd; CONF_EXT/VERSIONS/EXPECT rows derived by
`python tests/bench_support.py`; runner_cmd accepts a PATH command (node). Extend test_bench_ext_rust.py and _go.py; new
test_bench_ext_node.py and _dotnet.py. Per contestant: oracle checksums on fixtures and corpus heads, extract/tokenize row counts, forms
matrix and error format, canonical split at threads 1 and 4, batched = per-message, budget 0; skip when not built. Existing
rust-hl7-parser tests unchanged = the refactor guard. run_external: manifest key `requires` (paths); missing -> `missing_runner`.

## Edit scope
`bench/runners/rust/Cargo.toml`, `bench/runners/rust/Cargo.lock`, `bench/runners/rust/build.rs`, `bench/runners/rust/src/main.rs`,
`bench/runners/rust/src/lib.rs`, `bench/runners/rust/src/records.rs`, `bench/runners/rust/src/adapters/*.rs`,
`bench/runners/rust/src/bin/hl7bench-rust-agpl.rs`, `bench/runners/go/go.mod`, `bench/runners/go/main.go`, `bench/runners/go/bugs5382.go`,
`bench/runners/node/runner.cjs`, `bench/runners/node/package.json`, `bench/runners/node/package-lock.json`,
`bench/runners/dotnet/Hl7Bench.csproj`, `bench/runners/dotnet/Program.cs`, `bench/runners/dotnet/global.json`,
`bench/runners/dotnet/nuget.config`, `bench/runners/dotnet/packages.lock.json`, `bench/runners/manifest.json`, `bench/run_bench.py`,
`tests/bench_support.py`, `tests/test_bench_ext_rust.py`, `tests/test_bench_ext_go.py`, `tests/test_bench_ext_node.py`,
`tests/test_bench_ext_dotnet.py`, `.frugal/impact.json`, `bench/RESULTS_NOTES.md`, `bench/SPEC.md`, `bench/summarize.py`.

## Sequence
Owner Q1-Q7 -> fetch (ISS-315) -> API survey (go/no-go per library) -> Rust (harness to lib.rs, prove rust-hl7-parser unchanged, then
adapters) -> Go -> Node -> .NET (independent after the fetch) -> manifest, requires, tests, impact.json -> docs (incl. the stale 1.75 line).

## Gates (no product code)
Each manifest build succeeds offline; `frugal test` on bench-harness and bench-ext-{rust,go,node,dotnet}; then one competitor run
(`run_bench.py --contestants <13> --task tokenize extract --corpus bench/corpus`, synthetic, ledger) and `summarize.py`.

## Risks
API cannot expose raw field text -> Skipped. One Cargo.lock across 7 crates may conflict -> separate package for that crate. NHapi without
a generic model differs from HAPI. go-hl7 may use Go 1.23+ language features. Slow libraries may need capped/slow tiers after the smoke run.

## Owner questions (recommendation in brackets)
Q1 hl7v2 is AGPL-3.0-or-later, linked only into a bench binary never distributed or served; only numbers published. Confirm. [yes, own
binary behind a feature]. Q2 One-time fetch (crates.io, npm, nuget.org, .NET SDK, Go x/text). [yes]. Q3 .NET SDK location/version
[bench/third_party/dotnet, .NET 10 LTS exact in global.json]. Q4 Go: patch go-hl7's go line + older x/text, or fetch go1.26 [patch].
Q5 hl7-parser 0.3 beside 0.2.0 [beside]. Q6 no records task for new contestants [yes]. Q7 hl7-2: depend directly, record the umbrella
version [yes]. Extra: regression test that a Rust row's version string matches `rustc -V` [owner].

## Trace map
REQ-032 (CAP-006 > OBJ-001); predecessor ISS-004. Proposed: $design part_of REQ-032; $feature part_of REQ-032, implements $design;
$fetch, $rust, $go, $node, $dotnet, $tests part_of $feature ($rust..$dotnet depend_on $fetch; $tests verifies $feature).
Markers: `frugal: ISS-314` on runners and run_external `requires`; `frugal: verifies ISS-314` on the tests.

## Owner decisions 2026-11-16
Q1 yes (hl7v2 in its own feature-gated binary). Q2 fetch approved; Q3 .NET 10 LTS SDK in bench/third_party/dotnet, exact version in
global.json. Q4 (changed from the draft): fetch a go1.26 toolchain (pinned, under bench/third_party, GOTOOLCHAIN=local pointing at it)
instead of patching go-hl7's go line; the fetch needs the Go download host. Q5 beside 0.2.0, Q6 tokenize + extract only, Q7 hl7-2 direct.
Add the regression test: a Rust row's version string matches `rustc -V` of the toolchain that built it (build.rs stamps it).
