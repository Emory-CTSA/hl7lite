# Benchmark contestant notes (external runners, ISS-004 / P0b)

Synthetic fixtures only. Reports: `eval/benches/results/<name>.json` (hl7bench/1).

## Built and run
- `rust-hl7-parser`: crate hl7-parser (Apache-2.0) pinned to **0.2.0**. 0.3.0 does not compile on rustc 1.75
  (E0716 in parser/subcomponent.rs); transitive pins: thiserror 2.0.12, serde 1.0.210, indexmap 2.5.0, syn 2.x
  (newer ones need rustc >= 1.77 or edition2024). Parsed with `lenient_segment_separators=true` (accepts \r, \n, \r\n).
  Locked in `eval/benches/runners/rust/Cargo.lock`. Target dir: `build/bench-runners/rust-target`.
- `go-esequiel378-hl7`: `github.com/esequiel378/hl7` v0.1.0 (MIT, schema-less `ParseGeneric` per record). It declares
  `go 1.24`; only go 1.22 is installed and the toolchain download host (storage.googleapis.com) is outside the allowed
  list, so a copy of the module is kept in `eval/benches/third_party/esequiel378-hl7` with only the go.mod `go` line changed
  to 1.22 (and cmd/, examples/ removed) and used via `replace`. It compiled and passed the fixtures unmodified otherwise.
  Rejected: lenaten/hl7 forks (last updated 2018/2022), senojj/hl7 (needs go 1.23). Bugs5382/go-hl7 was rejected for needing go 1.26
  until ISS-314 (below): the Go runner is now built with the pinned go1.26.11 toolchain, this library included.
  Library cost note: ParseGeneric allocates a 1 MiB bufio.Scanner buffer per message, which dominates small messages.
- `cpp-split-baseline`: string_view split, g++ -O2. NOT an HL7 library; native lower-bound reference only.

- `java-hapi-hl7v2`: HAPI hapi-base 2.3 + slf4j-api 1.7.36 (jars supplied by the user), generic parser
  (`GenericModelClassFactory`, validation off), one parser per thread, JDK 21, warm-up pass covers JIT. Records are
  normalised to `\r` separators at load (outside timing) because HAPI needs `\r`. Checks match the others (29/7/7).
  SLF4J NOP warning on stderr is harmless.

## New contestants (ISS-314, owner request 2026-11-16; plan .frugal/plans/bench-contestants.md)
Tasks tokenize + extract only (owner Q6); tier frozen; manifest name = `--lib` value = `--extract-checksum` tag. One owner-approved fetch
(ISS-315), then offline builds; everything fetched lives under the ignored `eval/benches/third_party/`; lockfiles are tracked. Each adapter reads
raw field text through the library, `values` for tokenize is the lexical count after the timer (ISS-173). Oracle checksums
(`--extract-checksum`) equal the independent oracle on every committed fixture for all 13, except `dotnet-nhapi` on records_edge (below).
No library was skipped.

| contestant | library (license) | API used | limits / notes |
|---|---|---|---|
| rust-hl7-parser-0.3 | hl7-parser 0.3.0 (Apache-2.0), beside the pinned 0.2.0 (owner Q5; renamed dependency `hl7-parser-03`) | `Message::parse_with_lenient_newlines(rec, true)`, `raw_value()` | borrowed tree; accepts `mshx` |
| rust-hl7-2 | hl7-2 0.3.2 (MIT/Apache/BSD-3/GPL, multi) direct dependency (owner Q7), generic mode | `hl7_2::parse` (normalize + er7 parse + release lookup), walk of `raw()` (the er7 tree) | rejects `mshx` and `bad_enc` (header check) |
| rust-er7 | er7 0.2.2 (same multi-license) | `er7::parse`, the owned tree; raw length summed from the subcomponents as sent (no unescape) | skips blank and whitespace-only segment lines |
| rust-rusthl7 | rust-hl7 0.5.0 (MIT/Apache; lib `rusthl7`) | `Message::try_from`, `Field::source`, `Field::components` | splits segments on `\r` only; **panics** on a header shorter than its separators (`separators.rs:53` unwrap, form `truncated`): caught with `catch_unwind` and counted as that record's parse error |
| rust-hl7v2 | hl7v2 1.5.0 (**AGPL-3.0-or-later**), default features off | `hl7v2::parse(bytes)` | linked only into bin `hl7bench-rust-agpl` behind feature `agpl` (owner Q1; never distributed or served, only numbers published). Splits on `\r` only, rejects LF-only records (`bare_lf`); the tree is **unescaped** (`""` -> Null): raw field length rebuilt with the library's `escape_text` where `needs_escaping` (2 for a null): exact for `\\F\\ \\S\\ \\T\\ \\R\\ \\E\\`, longer for hex and formatting escapes (`\\X0D\\`, `\\.br\\`, `\\H\\`: +4 each), so `touched` on the alarm/mixed corpus heads exceeds the oracle's; numeric, sum and errors are exact |
| rust-hl7v2-parser | hl7v2-parser 1.2.0 (**AGPL-3.0-or-later**; the plan listed only hl7v2 as AGPL: found at the fetch, same project) | `hl7v2_parser::parse(bytes)`, hl7v2-model tree, hl7v2-escape re-escape | in the AGPL bin too (lead/owner: pending confirmation); same limits as hl7v2 |
| go-bugs5382-hl7 | Bugs5382/go-hl7 v1.1.1 (MIT) + golang.org/x/text v0.40.0 | `builder.NewMessage(MessageOptions{Text})`, lazy tree, `ToArray()`/`Raw()` | needs go 1.26: pinned go1.26.11 toolchain in `eval/benches/third_party/go1.26.11` (owner Q4, GOTOOLCHAIN=local), module copies `eval/benches/third_party/{bugs5382-go-hl7,x-text}` via `replace` (no go.sum); rejects >1 MSH; a library panic is recovered as a parse error. The esequiel378 contestant is now built with go1.26.11 too (its row version names the Go release) |
| node-hl7 | hl7 1.1.1 (amida-tech, Apache-2.0) | `parseString` nested arrays; raw = the tree joined with the message's separators (no unescape) | null unless the text starts with `MSH`; splits on `\r` only |
| node-hl7-parser | hl7-parser 0.2.1 (dugword, MIT) | `parse(msg).raw` (segments keyed by name, order kept within a name) | never throws (no rejected form); an empty line between CRs is a segment named `''` |
| node-health-level-seven-parser | health-level-seven-parser 1.2.2 (MIT) | `Hl7Parser.getHl7Model`, element tree | splits segments on `\n` only: the adapter converts CR -> LF **inside the timer**; lines of <= 3 chars or without `|` are dropped; never throws. Library bug: `dist/data/fieldDefinitions.js` requires `../models/FieldDefinition` but the file is `fieldDefinition.js` (fails on a case-sensitive file system); the runner redirects that one request at load time (parse behaviour untouched) |
| dotnet-nhapi | NHapi.Base 3.2.3 (MPL-2.0), no model packages | `PipeParser.Parse` -> `GenericMessage.Vnn` by MSH-12 (the generic model, as HAPI's), `PipeParser.Encode` of `GetField(n)` joined with `~` | as HAPI: rejects a message without MSH-12 (records_edge E3: 1 error, checksum 9:81 vs oracle 9:129 over the other messages) and drops trailing empty fields/components/repetitions on re-encode; parser per thread |
| dotnet-hl7-v2 | HL7-V2 3.8.1 (Efferent, MIT) | `new Message(s).ParseMessage(true)`, `Segments()`, `UndecodedValue` | keeps trailing empties; accepts non-MSH input |
| dotnet-hl7-dotnetcore | HL7-dotnetcore 2.39.1 (MIT) | same shape as HL7-V2 | as HL7-V2 |

Toolchains: rustc 1.99.0 (stamped), go1.26.11, Node v22 (system), .NET SDK 10.0.404 (`eval/benches/third_party/dotnet`, pinned by
`eval/benches/runners/dotnet/global.json`, rollForward disable; NuGet from the local feed `eval/benches/third_party/nuget-feed`, `packages.lock.json`,
RestoreLockedMode). npm: `npm ci --offline --ignore-scripts` from `eval/benches/third_party/npm-cache` into `eval/benches/third_party/node`.
Runners without a path cmd[0] (node, the dotnet host) list their files in the manifest key `requires`; a missing one skips the row
as `missing_runner` (run_bench.run_external).

## Skipped
- `cpp-cygnus718` (cygnus718/HL7Parser): cloned to `eval/benches/third_party/cygnus718/src` and read; not built. Reasons:
  Windows/MSVC console app (`_tmain`, stdafx.h, cin menu); no parse API usable from a driver: the `HL7(string)` constructor
  prints progress to stdout, reads and appends `messageDB.txt` in the CWD (file side effects), locates segments by the
  first substring "PID"/"PV1"/"OBX" (one segment each, no \r splitting, so segment/OBX counts cannot match), and keeps only
  the last OBX; fixed-size arrays (OBXfields[19]) are indexed up to 19 (out of bounds). Equivalence checks cannot be met.
## Equivalence caveats
- Segment/OBX/value counts agree across the three runners on both fixtures (29/7/7). The fixtures contain no
  `~`-repeated OBX.5; repetition/component counting was checked on a synthetic file with `~`, `^`, escapes, empty OBX.5.
- `values` is lexical: 0 if the raw OBX.5 text is empty, else 1 + (#`~` + #`^` characters in it). Every external runner
  counts it from the raw field text (java: from the raw record, not HAPI's re-encoded structure), so all agree by
  construction; numeric parsing for `extract` is unchanged. Each runner also writes `prefix_checks` (first records of
  the stream until 100 records or 1,048,576 record bytes, per SPEC.md; computed untimed before the passes).
- `segments`: non-empty segments after splitting on \r/\n; libraries use their own segment parser (rust: lenient separators;
  go: normalises \r\n and \r to \n; blank line inside a record would be an error there).
- `extract` (`extract/4` work, tagged `extract/5` since the 2026-11-17 timer footprint rule: cpp-split-baseline counts `values` after the timer; ISS-169, ISS-206, see "`extract` audit" below): every field of every PID/PV1/OBR is read (raw text length) and every OBX.5
  repetition/component that is a number by the shared rule (eval/benches/records.py) of an OBX whose OBX-2 is `NM` or `NA` is converted and summed
  (float32 for `NA` in the waveform class, double otherwise; SPEC "extract"); other OBX-2 values convert nothing. **Rows tagged `extract/2` or
  `extract/3` are NOT comparable with `extract/4`** (`extract/3` had no OBX-2 gate: an ST `12` was numeric; `extract/2` was the older per-type rule).
  hl7core (C++ runner) runs `extract/4` through its parse_plan routing (benchmark profile `eval/benches/profiles/extract4.profile.json`, ISS-201/206): rows from before this change are `extract/3`. hl7core-py also runs `extract/4` (ISS-206): one `hl7core_bench.EqExtract.run` call per message wraps the same core route as the C++ runner (PlanExtractor::plan with the benchmark profile per OBX, the plan's f32 / f64 engine), the glue only sums the returned float32 / float64 arrays in order; rows from before are `extract/3`. Its former scan engine is the non-comparable task `extract-scan` (`extract-scan/1`). The baseline derives the same via split; libraries via their field/repeat/component API.
- Streaming (SPEC "Streaming contract"): runners take `--corpus-list LISTFILE` (one path per line) or `--corpus FILE`;
  one row per stream (class = list/file stem; orchestrator overrides). File-level parallelism: `--threads N` starts
  min(N, files) workers once per run (reused across passes); files are handed out in stream order via a shared atomic
  counter; each worker reads its file (untimed), splits, processes every record (timed), drops it, takes the next. No
  parallelism inside a file; N=1 reads strictly one file at a time. Pass time = max over workers of summed timed
  processing (reads and startup excluded), so uneven file sizes understate idle time. Peak RSS ~ workers x one file
  (+ retained per-message latencies). Optional `--budget SECS` (the manifest passes it) follows the Python child: per-pass wall deadline (pass start + budget, warm-up too; reads count) cuts the pass at record granularity (>= 1 record always processed); a cut pass ends the run and sets `msgs_subset`, with messages/bytes/checks/latencies covering processed records only; otherwise stop when total >= budget or (>= 3 passes and >= 2 s).
  `threads` in rows = min(N, files). Checked 1 file (threads 1), 50 and 400 tiny copies: messages/checks identical for N=1,4,8.
- Record splitting is done by each runner outside the timed region (timing covers parse+extract per record) and follows
  SPEC.md "Record splitting (canonical)" exactly: separator = run of >= 2 line terminators (`\n`/`\r\n`, regex
  `(?:\r?\n){2,}`), each piece trimmed of leading/trailing `\r`/`\n` only, pieces empty after trimming dropped, everything
  else (spaces-only, `\xa0`, BOM, trailing piece without separator) kept. Same scan in all four runners (rust, go, java,
  cpp); `record_index`, `bytes`, the prefix selection and the record handed to the library all use these records. Java
  normalises to `\r` only after `bytes` is taken. (Earlier versions kept a trailing `\r` after `\r\n\n`, treated 3+
  newline runs differently and kept junk pieces; rows from before this change are not comparable on messages/bytes.)

## Error locator (runners)
Rust, Go and Java rows with `errors > 0` carry `error_positions` `[file_index, record_index, bytes, segments]` (SPEC.md
"Error locator"): first measured pass only, per-worker lists capped at 20 then merged, sorted, cut at 20. `errors` is still the
median pass's count (equal to the total when the count is stable across passes). The C++ split baseline never fails
(`errors` is a literal 0) and omits the field. Rust: records that are not valid UTF-8 are decoded lossily per record (also in the untimed prefix). Positions follow the canonical split above; verified against an independent regex reference on synthetic separator/junk streams (threads 1 and 4, out-of-order file completion).
Synthetic probe (one malformed record between two good ones, tokenize), what each library rejects:

| malformed form | Rust hl7-parser | Go esequiel378 | Java HAPI generic |
|---|---|---|---|
| first segment not MSH | reject | accept | reject |
| truncated `MSH\|^~` / `MSH\|^~\&\|` | reject | accept | reject |
| bad encoding chars `MSH\|^\|&\|` | reject | accept | reject |
| missing encoding field `MSH\|\|A` | accept | accept | reject |
| `MSHX^~\&` (no `\|` after MSH) | reject | accept | reject |
| lowercase `msh\|` | reject | accept | reject |
| empty segment (`\r\r`) | accept | reject | reject |
| bare `\n` segment separators | accept | accept | accept (normalised to `\r`) |
| NUL/0xFF byte inside MSH | accept | accept | reject |

## `records` task glue (ISS-167, Q3; definition: eval/benches/SPEC.md, shared code: eval/benches/records.py)
Shared: `eval/benches/records.py` (number rule, checksum accumulation, `timestamp_ns` = Python datetime; the golden table moved to `eval/tests/fixtures/profile/time_utc_table.json`, run by eval/tests/core/time_test.cpp and eval/tests/bindings/python/test_bench_extras.py; ISS-194). Glue: `eval/benches/records_glue.py`, one `make_*` per contestant; the definition's
per-message work (required-field check, `timestamp_ns`, `number`, accumulation) is one shared function, only parse and field access differ. Required MSH fields (all contestants, `records.check_required`): MSH-7 (a timestamp), MSH-10 and MSH-12 non-empty; a message missing one is one error (owner decision: MSH-12 is required, so E3 of `records_edge.hl7` is an error everywhere).
The row carries `records_checksum {prefix, full}` (canonical strings, computed untimed in the child; `full` is null for a cut pass);
`run_bench.compare` reports any disagreement (same class, same message count, not capped/subset; prefix across all). Quick check:
`python eval/benches/records_glue.py CONTESTANT [--limit N] FILE...` (hl7lite: set PYTHONPATH and HL7LITE_REF to the pinned checkout).
Review against the definition (a field absent from a short segment is ""; PV1/PID absent -> ""; first PV1/PID only; every OBX):

| contestant | parse + access | meets the definition | limits (what its checksum cannot see or a message it rejects) |
|---|---|---|---|
| hl7lite 0.1.0 / 0.1.5 / 0.2.0 | own `tokenize_hl7_message`, `HierarchicalMessage` (.msh .pid .pv1 .all["OBX"]) | yes, on messages with PID, PV1 and an OBR before any OBX | the tokenizer drops separators: raw text is rebuilt (`^` between components, `&` inside), so `~` repetitions and `&` vs `^` are not recoverable; lengths still agree, but a PID-3 first component containing `&` loses its tail (`ID1&x` -> `ID1`); `HierarchicalMessage` raises without PID, PV1 or an OBR before the OBX (its `extract` has the same limit), which makes those messages errors here and accepted elsewhere (row differs in `messages`: not comparable, as intended) |
| python-hl7 | `hl7.parse`, one pass over segments; `str(field)` returns the field as written | yes | none found (exact raw text) |
| hl7apy | `parse_message(find_groups=False, validation_level=2)`, typed accessors | yes, with glue repairs | `Field.to_er7()` re-escapes unknown escapes (`\X0D\` -> `\E\X0D\E\`) and cannot be inverted, so text is rebuilt from the stored subcomponent values; interior empty components are put back from the component names; trailing empty components are dropped by the library (`u^v^` -> `u^v`), a field written that way has a shorter length than the others (none in the synthetic corpora) |
| hl7core-py | generic `hl7core.Extractor` (existing binding, no profile = UTC, no bindings, extras column only): `store_rows(msg, batch, "OBX")` stores every non-empty field whole and byte-identical with (segment, set_id, field no.); the raw texts are read back with `Batch.strings/data` of the extras children and fed to the shared helpers. One new batch per message. Not the Session (profile-mapped typed columns) nor `scan` (counts only) | yes | only non-empty fields are stored: an entirely empty OBX is a row only when the message has another OBX (a message whose single OBX is empty counts 0 rows, others 1); PID-3's first component is cut from the raw text at the MSH-2 separators; OBX-5 stays raw text (an unbound field has no typed decode), so the number rule is the shared one, as for every contestant. Work is hl7core tokenizing + building all extras + a Python read-back loop, i.e. per-message Python cost comparable to hl7lite's; not a measurement of the C++ core (Q4) |

Per-message cost seen in the smoke run (fixtures only, not a measurement): hl7lite about 20k msg/s, python-hl7 about 2k, hl7apy about 80.

## `extract` audit (ISS-169, Q5; definition: eval/benches/SPEC.md "extract", tag `extract/4`; hl7core-py via `hl7core_bench.EqExtract`, ISS-206)
extract/4 for the hl7core C++ runner (ISS-201/206, 2026-10-31): `--extract-checksum` equals the oracle and Go/Rust/Java on every committed fixture
(incl. extract_edge, extract4_lf_edge) and on the first 300 messages of adt/alarm/lab/vitals/waveform/mixed. One-run cost check (p50 per
message, before = extract/3 `recbench::number` loop, after = plan routing): adt 0.77 -> 0.80 us, alarm 3.02 -> 2.56, lab 2.97 -> 6.66,
vitals 8.93 -> 22.72, waveform 397.5 -> 96.1 (f32 bulk engine). The lab/vitals slowdown is the per-OBX `Resolver::plan_for` (rules re-tested,
MSH/OBR searched and split per OBX). REQ-055 per-message cache (`Resolver::begin_message`, called by `PlanExtractor::begin`: tests on other segments evaluated once per message), one run: lab 6.66 -> 4.51 us, vitals 22.72 -> 14.39 us; sum_bits unchanged; not tuned further.
extract/4 class effect (ISS-206): on the committed fixtures only `extract_edge` changes (the ST `12` no longer counts: 11 -> 10 converted tokens, 37.75 -> 25.75); all other fixtures and the generated corpus classes (adt, vitals NM, lab NM, alarm ST non-numeric text, waveform NA integers) keep their counts and checksums, because every numeric token of the corpus is NM or NA and the waveform samples are float32-exact integers. Contestant types: Python (hl7lite 0.1.0/0.1.5/0.2.0, python-hl7, hl7apy) `np.float32` for waveform NA else `float`; Go `float32(strconv.ParseFloat(t, 32))`; Rust `parse::<f32>()`; Java `Float.parseFloat`; all widen to double for the sum.
Audit of every contestant against the definition (tokenize + read every field of every PID/PV1/OBR + every OBX-5 token number-tested by
the shared rule + one sequential double sum; error = message the library cannot parse; per message, group 1; file read and equivalence
counting outside the timer). Cross-check: `python eval/benches/extract_audit.py CONTESTANT` / `<runner> --extract-checksum` print `numeric:touched:sum_bits`;
all nine agreed bit for bit on the 10 committed fixtures (incl. `extract_edge.hl7`: NM `abc`, `1x3`, ` 5`, ST `12`, `5.`, `.5`, `+3`, `-0`, a waveform with a
non-number and a trailing empty sample, repetitions, short OBX) and on the first 100 messages of eval/benches/corpus adt/alarm/lab/mixed/vitals (8 of waveform), except the
library limits below (hl7core-py now agrees, ISS-172). Persisted in `eval/benches/tests/test_bench_extract_equal_work.py` (independent lexical oracle).

| contestant | result |
|---|---|
| hl7lite 0.1.0 / 0.1.5 / 0.2.0 | gap fixed: `float()` on NM/NA/SN text raised (message counted as an error) for a non-number, a short OBX (no field 5) raised IndexError, only PID-3/PV1-3/OBR-4 were read; now all fields of every PID/PV1/OBR (`h.all`) and the shared rule. Limit unchanged: `HierarchicalMessage` raises without PID, PV1 or an OBR before an OBX (3 of 7 `records_edge.hl7` messages are errors) |
| python-hl7 | gap fixed: same `float()` / IndexError / one-field read as hl7lite |
| hl7apy | gap fixed: same; PID/PV1/OBR text rebuilt with the `records` helper (`records_glue.hl7apy_text`), repetitions' `~` counted |
| hl7core-py | **extract/4 (ISS-206, current): `hl7core_bench.EqExtract(profile).run(msg)` runs the core route of the C++ runner (parse, PlanExtractor::plan per OBX with `eval/benches/profiles/extract4.profile.json`, f32 decode_numbers for waveform NA / f64 for_each_number_f64 otherwise, OBX-2 NM/NA gate) and returns (touched, tokens, float32/float64 arrays); the glue only sums them in order (np.cumsum from the running total, float32 widened exactly) and keeps `touched`. Checksums equal the oracle on all fixtures and the first 300 messages of every corpus class (`eval/benches/tests/test_bench_extract_equal_work.py`). The text below describes the retired extract/3 Extractor read-back (ISS-172/179/181) and is kept as history.** Equal work through the existing binding (ISS-172, owner: "make it equal"): the generic `hl7core.Extractor` as for `records` (no profile, extras column only): `store_rows(msg, batch, "OBX")` stores every non-empty field whole; the glue reads the raw texts back (`Batch.strings`/`data`), adds the length of every PID/PV1/OBR field to `touched`, splits OBX-5 at the message's MSH-2 component/repetition separators and tests/sums each token with the shared helpers (`run_bench._numbers/_commit`); one call per message (group 1); segments/obx counted lexically after the timer, `values` by the glue; no C ABI or C++ change. **What the row measures: C++ tokenize + extras build + Python read-back, not the C++ engine alone.** Smoke split per message (corpus heads, us; ISS-179 re-measured before -> after the read-back rewrite): adt 28 total / 14 C++ store / 7.5 strings out / Python loop 7 -> 7; vitals 447 / 243 / 58 / 146 -> 93; lab 159 / 84 / 25 / 50 -> 30; mixed 178 / 59 / 19 / 100 -> 51; waveform 8779 / 76 / 34 / 8670 -> 2900 (about 16 600 numeric tokens per message, not 600: 73 KB messages). Totals after (same runs): adt 28, vitals 374, lab 123, mixed 129, waveform 3000. ISS-179 (owner objection: the read-back was 47-99% of the row) changed only Python in eval/benches/: the `Extractor` batch is read once per message (field numbers as the numpy view, `strings` for segment/raw), OBX-5 entries are selected with a numpy field mask instead of a per-entry Python loop, PID/PV1/OBR lengths summed with compress/map, MSH-2 read once, and ALL OBX-5 texts of the message go through ONE shared helper pass (`records.numbers_in_texts`: for pure digit/sign/point text one split + `float` + sequential `reduce(add)`, otherwise one regex pass; never `sum()`, whose 3.12 compensated float sum would change the bits); a message with other than exactly one MSH-2 before its OBX-5 uses the old per-entry loop. The same helper family (`records.numbers_sum` for token lists, and a faster `records.epoch_ns` for `records`) is shared by python-hl7, hl7apy and hl7lite (equal treatment): it is the definition token by token, pinned by tests against a reference loop. Effect (A/B in one process, us per message old -> new, noisy WSL host): hl7core-py extract adt 30 -> 31, vitals 433 -> 390, lab 133 -> 124, mixed 228 -> 147, waveform 8900 -> 2970; records vitals 1030 -> 880, lab 282 -> 238, mixed 220 -> 191. hl7lite extract waveform 10000 -> 4800, other classes within noise; records vitals 1065 -> 887, lab 328 -> 245 (epoch). python-hl7 extract waveform 80 ms -> 70 ms, other classes within noise (library parse dominates: 0.5-8 ms). hl7apy: dominated by the library (13-200 ms per message), the helper change is below noise. Remaining overhead share of hl7core-py extract after the change: adt 25% (7 of 28 us Python loop + 7.5 strings out), vitals 40% (93 + 58 of 374), lab 49%, mixed 54%, waveform 98% (the floor is `float()` on 16 600 tokens, about 110 ns each: the definition requires a Python double per token). What is left is mostly the C++ -> Python string materialization and the per-token conversion; ISS-181 then did the owner-approved additive accessor (pybind only, no C ABI change): `Batch.extras_table` (bulk (segment, field) selection pivoted per segment instance) and `Batch.extras_numbers` (OBX-5 tokens split at the MSH-2 separators, float64 values + is-number mask by the shared rule, std::from_chars with CPython `PyOS_string_to_double` as the out-of-range fallback; fuzz-proved bit-identical to `float(text)`). The sequential left-to-right double sum stays benchmark-side (`np.cumsum` of [total, *values], strictly sequential; not sum(), not add.reduce); touched = sum of lengths of the PID/PV1/OBR table cells. Profile before the change (us/msg, smoke): C++ store dominates the small classes (adt 24 of 29, lab 107 of 125, vitals 233 of 370, mixed 67 of 128) so selection alone sufficed for them, while waveform was 98% per-token `float()` (83 of 3107 us C++), which needed the C++ number decode too. Extract before -> after (smoke, us/msg, same host): adt 29 -> 26, vitals 370 -> 283, lab 125 -> 99, mixed 128 -> 85, waveform 3107 -> 737; records adt 34 -> 29, vitals 735 -> 656, lab 225 -> 195, mixed 182 -> 164 (second step, `Batch.extras_epoch_ns`: OBX-14 timestamps decoded in C++ by the records rule, no profile/tz database, exact against all golden cases and a 6500-text fuzz, status 2 = beyond int64 returned modulo 2^64 which the checksum's mod-2^64 epoch sum needs; MSH-7 stays `records.epoch_ns` via `check_required`): records adt 34 -> 32, vitals 735 -> 446, lab 225 -> 142, mixed 182 -> 141, waveform 88 -> 86. The waveform records row is NOT an error path (an earlier note said so wrongly): 0 errors, checksum equal to python-hl7, the row is cheap because records keeps OBX-5 as a string and never number-tests the 16 600 samples (only C++ store 83 us); pinned by a test.) Checksums unchanged (numeric:touched:sum_bits and the records checksum, all fixtures incl. extract_edge/records_edge and the first 100 messages of every eval/benches/corpus file, fast path vs ISS-179 path). An install without the accessor (the older read-only one) takes the ISS-179 path unchanged (`hl7core.HAS_EXTRAS_TABLE` absent/False). The unchanged conclusion: this row measures C++ tokenize + extras build + Python read-back, not the C++ core alone. The row is comparable with the other contestants' extract/3 numbers (checksums agree bit for bit on all fixtures incl. `extract_edge`/`records_edge` and the first 100 messages of every eval/benches/corpus file, vs python-hl7, hl7lite and the C++ runner), but it says little about the C++ core. Limits: an empty field is absent from the extras list (adds nothing, as the definition); `strings` yields characters, so `touched` counts characters (equal to bytes on the ASCII fixtures). The old type-gated float32 `hc.scan` engine stays as the separate NON-COMPARABLE task `extract-scan` (tag `extract-scan/1`; same corpus 165k msg/s vs 5k msg/s for `extract` on mixed, smoke) |
| C++ hl7core | gap fixed: the default `extract` was the library-native f32 `decode_numbers`, type-gated; the equal-work path is `--eq` (shared scanner `recbench::number` + `from_chars`, no gate), now passed by the manifest command. Without `--eq` the f32/`--f64`/`--f64-bulk`/`--router` engines of the SIMD experiments are unchanged and are NOT this definition. `values` is a by-product of the token split |
| Go esequiel378 | gap fixed: `ParseFloat` (accepts exponent/inf/nan/hex) gated on NM/NA, other types added their length; lexical `values` counted inside the timer; now the shared rule, no gate, `values` after the timer |
| Rust hl7-parser | gap fixed: `parse::<f64>` (exponent/inf/nan) gated on NM/NA, other types added length, lexical count in the timer; now the shared rule, `values` = components counted by the loop |
| Java HAPI | gap fixed: `parseDouble` (exponent, `d`/`f` suffix, NaN, hex) gated on NM/NA (non-numbers added 0), lexical count in the timer, PID/PV1/OBR repetitions summed without their `~`; now the shared rule on `^` tokens of each repetition, `~` counted. Limits: HAPI rejects a message without MSH-12 (`records_edge` E3: 1 error, the other 6 equal); it drops trailing empty components (`x^` -> `x`) so `touched` differs on such input |

Fixed (ISS-173, `tokenize/3`): `tokenize` of Go, Rust, Java and C++ hl7core no longer counts the lexical `values` inside the timer (the
count is taken after it, from the raw text, as for extract). hl7core-py `tokenize` counted values in C++ inside the timer (`HL7C_SCAN_TOKENIZE`); fixed by ISS-180 (below). The per-row checks still carry only
`segments/obx/values`, the numeric/touched/sum audit is a test and CLI, not a ledger field.

Fixed (ISS-180, `tokenize/4`): the C ABI got an additive scan mode `HL7C_SCAN_TOKENIZE_PURE` (2; Python `"tokenize-pure"`): parse and count
segments only, no walk, no value counting (ABI stays 5: additive items of ABI 5 do not bump it, as ISS-145/146/157; detect with
`"tokenize-pure" in hl7core_bench.SCAN_MODES` (ISS-184: the scan hooks moved out of the C ABI to the bench component hl7core_bench_c / `hl7core_bench`; an older install's `hl7core.scan*` is still used when `hl7core_bench` is missing)). hl7core-py `tokenize` uses it, its segments/OBX are lexical after the timer, tag `tokenize/4` (the
global tag was bumped so that rows of every contestant compare: until each contestant's tokenize is re-run, its `tokenize/3` rows show as
"other semantics"). The old mode is the non-comparable task `tokenize-scan` (`tokenize-scan/1`). **Fallback:** an installed hl7core without the
mode (the ABI-5 build before ISS-180, until `pip install ./bindings/python`) makes the child run the old scan and label the row `tokenize-scan`,
never `tokenize`. Smoke before -> after (us per message, per-message `scan_one`, min of 5 passes over the corpus head, noisy WSL host): vitals 11.2 -> 8.7, waveform 23.0 -> 16.4 (parse dominates; the value walk was 2.5 and 6.5 us).

## `records` task, native runners (ISS-168, Q4; same definition and checksum as above)
Each runner re-implements the number rule and checksum of `eval/benches/records.py` in its language (C++ `eval/benches/runners/hl7core/records.hpp`,
Go `eval/benches/runners/go/records.go`, Rust `eval/benches/runners/rust/src/records.rs`, Java nested in `eval/benches/runners/java/Runner.java`) and is validated against
the Python reference by `eval/benches/tests/test_bench_records_runners.py` (`--records-checksum [--limit N] FILE...` gives the `records_glue.py`-format line). Calls are per message (group 1); the timed region is
parse + field access + conversions + accumulation into the worker's checksum; file read, the untimed prefix and whole-stream checksums
(`records_checksum {prefix, full}`; `full` is null for a cut pass) and the lexical segment/OBX counts (accepted records only, in the prefix and in the passes) are outside it.
`checks.values` is null (not defined for the task). An integer epoch sum wraps modulo 2^64 (year 9999 does not fit int64); the sum wraps per term. All four agree with python-hl7 (exact raw text) on every committed fixture
(Java: except the documented trailing-empty limit below) and on the first 300 records of each eval/benches/corpus file (hl7core also by `eval/benches/run_bench`-style smoke rows).

| runner | parse + access | meets the definition | favouring / hampering, limits |
|---|---|---|---|
| hl7core (C++) | `hl7core::parse` (`ParseOptions{escape_flag}` as extract), one walk over segments (`tag`/`is_segment`), raw text from `Message::field` (views, no copy) | yes | favours: raw views, no per-field allocation; number test is the shared scanner + `std::from_chars` (strtod only on out-of-range). The `full` task (Session::add, columnar) is untouched and stays non-comparable; `records` is deliberately not a Session read-back. PID-3's first component is cut at the message's own component/repetition separators |
| go-esequiel378-hl7 | `hl7.ParseGeneric`, `GenericField.Value` (raw field text), PID-3 via the library's `Repeats[0].Components[0]` | yes | none found. The library eagerly splits every field into repetitions/components (and allocates a 1 MiB scanner buffer per message, see above); that cost is the library's own and is in the timed region. `Fields[n-1]` is field n for MSH too |
| rust-hl7-parser | `ParsedMessage::parse(rec, true)`, `Field::source` (raw), `segments` IndexMap grouped by name (OBX in message order), PID-3 via `repeats[0].components[0]` | yes | the record is decoded lossily to UTF-8 per record when it is not valid UTF-8 (lengths then differ from latin-1; synthetic corpora are ASCII). |
| java-hapi-hl7v2 | `PipeParser.parse` (generic model, validation off), `Segment.getField(n)` repetitions each `PipeParser.encode`d and joined with `~`; first PID-3 repetition cut at its first `^` | yes, except: | HAPI (a) drops trailing empty components and repetitions at parse (`trail~` -> `trail`, `x^` -> `x`, `^` -> empty), so those fields are shorter: `repeats.hl7` differs by 3 in `str_len`, everything else equal (library limit); (b) re-encodes escapes (round trip exact for the standard `\S\ \F\ \R\ \T\ \E\`; not checked for others). `Segment.getField` allocates a `Type[]` per access and parsing builds a full object tree: HAPI is slowest by design (capped, slow, warm-up) |

Rust build: `/snap/bin/cargo` refuses to start in this sandbox and the rustup cargo 1.99 cannot read the old 1.75-era index layout in `cargo-home`, so the
manifest `cargo build --release --offline` needs the rustup toolchain first on PATH (`~/.rustup/toolchains/stable-x86_64-unknown-linux-gnu/bin`) and a vendored
source: `eval/benches/third_party/rust-vendor` (copies of `cargo-home/registry/src/*` per Cargo.lock, each with a `.cargo-checksum.json` carrying the lock checksum, plus an
empty `serde_derive` stub for resolution only; serde's derive feature is off) selected by `eval/benches/third_party/cargo-home/config.toml` (source replacement). Rebuilt
this way on 2026-10-30 with rustc 1.99 (VERSION string updated; the BENCHMARKS.md rows measured with the 1.75 build keep that string). ISS-314 (2026-11-16): the new crates were added with `cargo vendor --versioned-dirs
--no-delete` into the same `rust-vendor` (Cargo.lock now lock format 4; serde moved 1.0.210 -> 1.0.229, the hl7-parser 0.2.0 checksums are unchanged); `build.rs`
stamps `rustc -V` into every Rust row's version string (no hand-typed toolchain string any more; a test checks it against `rustc -V`). Rust tests run without
`HL7BENCH_RUST_BIN`. Both directories are untracked build state under the ignored `eval/benches/third_party/`.

## Timestamps in `records` (ISS-194, owner 2026-10-31)
Benchmark data always carries explicit offsets (`YYYYMMDDHHMMSS[.F]+/-HHMM`; `eval/benches/tests/test_bench_records.py::test_benchmark_data_has_no_offset_less_timestamps`); there is no benchmark epoch routine. Offset-less/local/short forms are tested in core (`eval/tests/core/time_test.cpp`, table `eval/tests/fixtures/profile/time_utc_table.json`), not benchmarked. Each contestant uses its language's own facility: Python `datetime.strptime` + timedelta, Go `time.Parse("20060102150405-0700")` + `UnixNano`, Java `OffsetDateTime.parse` with a `DateTimeFormatter`, C++ hl7core `TimeParser`, hl7core-py `hl7core_bench.extras_epoch_ns` (TimeParser; MSH-7 by Python datetime). Rust: no datetime crate is vendored offline (std has none), so `eval/benches/runners/rust/src/records.rs` still holds a hand routine (OPEN: replace with chrono/time once vendored).
Fractional seconds on explicit-offset text, verified 2026-10-31 over 0..10 digits x offsets -0500/+0530/+0000 against core (`eval/benches/tests/test_bench_records_runners.py::test_fraction_seconds_up_to_6_digits_agree_with_python` pins 0..6 digits for every runner): core and Go agree for 0..10 (core truncates beyond 9, Go reads any count); Java agrees for 0..9 and rejects 10; Rust (hand routine) agrees for 0..9 and rejects 10; Python datetime holds microseconds, so 7..10 digits are null (message rejected / OBX-14 adds nothing). Benchmark data has no fractions, so no checksum is affected. Owner decisions 2026-10-31: (a) the benchmark timestamp rule caps fractional seconds at 6 digits (benchmark data has none; core and Go accept 0-10, Java and Rust 0-9, Python datetime 6, so 7+ digits are outside the rule); (b) instants after year 2262 are undefined for the benchmark (core returns `out_of_range` = null; Python, Java and Go differ: Python/Java wrap or keep the value, Go `UnixNano` undefined); not in benchmark data, left alone; (c) Rust keeps its hand-written `epoch_parts` (no offline datetime facility): the one accepted exception to "no epoch routine copy".

## Operation tasks (DES-054, ISS-332..335, ISS-337; definition: eval/benches/SPEC.md "Operation tasks")
Owner rule (2026-11-16): adapters are minimal glue around the library's own API (its get/query, a walk of its own tree, its writer,
its validator); an operation that would need our own logic is `unsupported_op`. Owner rule (2026-11-17, eval/benches/SPEC.md "Timer
footprint"): the timer holds the library's function for the operation (with its parse when the function parses) and as little harness
work as possible; re-escaping and text rendering for the checksum run after the clock. Where the library's parse call builds
its tree (`tree_in_parse`: rust-er7, rust-hl7-parser 0.2/0.3, rust-rusthl7, rust-hl7v2, rust-hl7v2-parser, node-hl7, node-hl7-parser,
node-health-level-seven-parser, go-esequiel378-hl7, python-hl7, hl7apy) the tree row times parse + visit together; HL7-V2 /
HL7.Dotnetcore validate times `ParseMessage(false)` (eval/benches/SPEC.md "Parse inside the timer"). ISS-437 (owner 2026-11-21): tree rows before `tree/4` are superseded; `tree/4` times parse + visit for every contestant. Timed results: one quiet run per size class,
`eval/benches/results/operations_class_t1.md` (2026-11-17; its "Rerun list" names the rows this rule changed), `operations_class_t2.md` (2026-11-17/18) and `operations_class_t3.md` (2026-11-22, changed rows only). The checksums are untimed
(`--op-checksum`, `run_bench.op_checksum`) and are compared with the lexical oracle by `eval/benches/tests/test_bench_operations.py`.
Tags: this rule bumped `parse/1`, `get/1`, `tree/1`, `render/1`, `tokenize/4` and `extract/4` to `parse/2`, `get/2`, `tree/2`, `render/2`,
`tokenize/5` and `extract/5` (`validate/1` kept); rows measured before it keep the old tag and show as superseded until rerun.
ISS-372 (parse reuse, SPEC.md "Parse reuse") then bumped `get/2`, `tree/2`, `render/2` and `validate/1` to `get/3`, `tree/3`, `render/3` and
`validate/2`: a row parses once and every pass runs the operation on the cold parsed message (rows record `reuse_parsed`); `go-bugs5382-hl7`
and `hl7apy` parse again every pass (reuse would time a warm cache). Rows of the older tags show as superseded until rerun. The measured
parse amplification (`amp`, eval/benches/measure_amp.py) of each contestant is in `eval/benches/runners/manifest.json` / `PY_META`.

### Operation results t3 (2026-11-22; full report `eval/benches/results/operations_class_t3.md`)
Phase E timing round 1: only changed rows rerun; a t3 row supersedes the t2 row of the same (contestant, class, operation) and nothing else.
Release head c7f329c, `HL7CORE_CALIBRATE=OFF` (the product default is ON; owner 2026-11-22: published as measured). msg/s; `w` = wall_capped,
`p` = prefix of the class sample. hl7core rows predate ISS-481 (91b02a5, store rows -11% on hl7-2-large/store), ISS-300 (6e97056) and ADT/MRG (a293b8a).
Equivalence: `.equiv.json` 0 mismatches except tree (4, the known hl7lite hl7-2-large PV1 rejection, as t2).
- tree/4, all contestants, six classes (ISS-437; 126 measured rows): per-class tables in `operations_class_t3.md` (source `operations_class_t3_tree.json`).
- validate (source `operations_class_t3_validate.json`, `validate/2`; non-comparable):

| class | hl7core | hl7core-py |
|---|--:|--:|
| adt | 468,085 | 309,959 w p |
| vitals | 32,638 | 32,084 w p |
| waveform | 343,342 | 231,657 w p |
| mixed | 132,770 | 117,555 w p |
| hl7-2-small | 1,297,765 | 578,591 w p |
| hl7-2-large | 12,625 | 12,803 w p |

- get, hl7core-py (source `operations_class_t3_get_py.json`, `get/3`): adt 397,298; vitals 337,251; waveform 265,616; mixed 364,896; hl7-2-small 402,092; hl7-2-large 303,376 (all w p).
- get, hl7core hl7-2-large (source `operations_class_t3_get_large.json`, ISS-436): 2,289,887 (t2 774,691).
- extract, hl7core (source `operations_class_t3_extract_l1.json`, L1): adt 1,366,419 (t2 1,350,140); mixed 207,735 (t2 208,035).
- req034 Python rows: separate report, `req034_py_2026-11-22.json`.

### Operation results t4 (2026-11-29; full report `eval/benches/results/operations_class_t4.md`)
Phase E timing round 2: the t3 row set rerun at HEAD dcab1a8, `HL7CORE_CALIBRATE=OFF`, on a **new machine** (Xeon E3-1230 v5, lxc, gcc 15.2;
t1-t3: i7-11850H). Numbers are not comparable with t1-t3; ratios within t4 are. The host's 1-min load was 1.6-2.4 during the runs
(busy limit 1.75; load from outside the container), so differences under about 10% are noise. Marks as t3. Equivalence: 0 mismatches
except tree (4, the known hl7lite hl7-2-large PV1 rejection, as t2/t3).
- tree/4, all contestants, six classes (126 measured rows): per-class tables in `operations_class_t4.md` (source `operations_class_t4_tree.json`).
- validate (source `operations_class_t4_validate.json`, `validate/2`; non-comparable):

| class | hl7core | hl7core-py |
|---|--:|--:|
| adt | 564,092 | 404,412 w |
| vitals | 37,224 | 34,792 w |
| waveform | 452,136 | 279,725 w |
| mixed | 148,730 | 132,349 w |
| hl7-2-small | 1,494,447 | 743,740 w |
| hl7-2-large | 12,996 | 12,880 w |

- get, hl7core-py (source `operations_class_t4_get_py.json`, `get/3`): adt 550,368; vitals 458,521; waveform 358,235; mixed 513,869; hl7-2-small 569,962; hl7-2-large 427,064 (all w).
- get, hl7core hl7-2-large (source `operations_class_t4_get_large.json`, ISS-436): 3,533,906.
- extract (REQ-034 / REQ-083): `req034_2026-11-29.json` and the REQ-083 recheck `req034_py_2026-11-29_recheck.json`; cpp-split-baseline rows
  are `missing_runner` (manifest `cmd` lacks a space: `split_baseline--task`).

Checksum relations to the oracle (fixtures and corpus heads); every pair not listed is exact:
- `len_le` (decoded text, length shorter where escapes are present): rust-hl7-2 get (its `get` decodes).
- `len_ge` (the library holds decoded text and our checksum re-escapes it with the library's escape: hex and formatting escapes such as
  `\X0D\` come back longer): rust-hl7-2 tree (er7 `escape` of each leaf), rust-hl7v2 / rust-hl7v2-parser tree (`escape_text`), hl7apy tree
  (`to_er7` of each leaf).
- `exact_le` (render does not round-trip every record): hl7apy and rust-hl7v2 drop trailing empty fields; rust-hl7-parser-0.3's
  `MessageBuilder` from a parsed message escapes the escape character again (`\T\` -> `\E\T\E\`).
- errors: hl7lite tree rejects an OBX before any OBR (HierarchicalMessage, as extract): records_edge 3.

Per contestant:
- python-hl7: get = `segments(name)` + index (`msg['PV1.F3']` returns only the first component); tree = its nested containers (tree_in_parse: parse + visit timed, owner 2026-11-17); render = `str(msg)`. validate: none.
- hl7apy: get = attribute access (`msg.pid.pid_3`; the last OBX `msg.obx[-1]`), `to_er7` of each repetition in the checksum only; tree =
  its element tree (tree_in_parse: parse + visit timed, owner 2026-11-17; the visit reads each leaf's stored value, `to_er7` in the checksum only); render = `to_er7`;
  validate = `Validator.validate` on the message parsed with `find_groups=True` at `validation_level=2`, which is TOLERANT in hl7apy
  1.3.5 (`hl7apy/consts.py:75-77`; owner keeps TOLERANT): it raises its first error only, so `errors` = failing messages.
- hl7lite 0.1.0/0.1.5/0.2.0: tree = HierarchicalMessage build + visit; get unsupported (`get_with_default` converts types; a raw read
  of the lossy nested lists would be our own logic); render none.
- hl7core-py (ISS-434, ISS-426; the nanobind binding `hl7core.Message` / `hl7core.Validator`, REQ-077): parse = `Message.parse` on one reused handle (replaces
  the `tokenize-pure` scan; per message, no `--group-size`; its segments/OBX stay lexical after the timer, rows measured with the scan mode are superseded by rerun);
  get (partial, index-based as the C++ runner) = untimed `Message(raw)` + last-OBX index, timed `find_segment` + 6 `get`; validate (partial, core field rules,
  NON-COMPARABLE) = untimed `Message(raw)`, timed `Validator.validate` + `report.errors` / `report.warnings`; extract = `EqExtract`. The record bytes are
  handed over as latin-1 `bytes` in the untimed prep of get/validate (as the C++ runner's raw bytes; a `str` would be UTF-8 and change lengths); `parse` too (its prep encodes; the timed call is
  `Message.parse(bytes)`). No tree or render call in the binding.
- rust-hl7-2: all five (`get`, `tree()`, `validate()`, `to_er7`); MSH-1/MSH-2 nodes skipped in the visit; the timed visit sums each
  leaf's decoded text length, the er7 `escape` of each leaf runs in the checksum only (2026-11-17).
- rust-er7: get = `query_path_raw`; tree = its owned tree (tree_in_parse: parse + visit timed, owner 2026-11-17); render = `to_er7`; no validation in the library.
- rust-hl7-parser (0.2): get = `query_value` (no segment occurrence in its query: the last OBX is the last of its OBX list); tree = its
  position tree (partial); no render.
- rust-hl7-parser-0.3: get = `query` (`OBX[n].5`); tree = its borrowed tree (partial); render = `MessageBuilder::from(&msg)` Display.
- rust-rusthl7: get = `Message::query` (its MSH field numbers start at MSH-2: MSH-10 is `MSH.F9`; a missing segment panics: caught,
  not found) and `Segment::query("F5")` of the last OBX (its index found at parse, untimed); tree = its slices (partial); render unsupported (`as_str` returns the source).
- rust-hl7v2 / rust-hl7v2-parser: tree = the owned model (timed: each atom's decoded length; `escape_text` in the checksum only); rust-hl7v2 render = `hl7v2::write` (its bytes; the UTF-8 copy for the comparison only in the checksum); get unsupported (its `get` returns one
  atom of the first segment of a name); validate unsupported: the `profile` feature pulls sqlx, reqwest and tokio and needs a profile
  YAML of our own rules (owner 2026-11-16: stays unsupported, no fetch; ISS-333).

- java-hapi-hl7v2 / dotnet-nhapi: get = Terser segment lookup + the field model (`getField(n)`, `.1` its first component), timed;
  each repetition `PipeParser.encode` in the checksum only (trailing empty repetitions are dropped: relation `le`, found and length
  both <=); tree = GenericMessage walk (Varies/Composite; timed: each primitive's value; the checksum encodes each primitive); validate =
  HAPI `DefaultValidator` (its handler counts severities) / NHapi `MessageValidator` (a bool: errors = failing messages); render =
  `PipeParser.encode` (`exact_le`: trailing empties dropped; NHapi re-escapes `\X0D\` longer). Both reject a message without MSH-12
  (records_edge: 1 error in every task).
- dotnet-hl7-v2 / dotnet-hl7-dotnetcore: get = `Fields(n).UndecodedValue` (whole fields) and `GetValue("PID.3.1")` (an absent segment
  throws: not found); tree = Segment/Field/Components()/SubComponents() `UndecodedValue`; render = `SerializeMessage(false)`; validate = the timed `new Message(text).ParseMessage(false)` (they validate only inside the parse call; owner 2026-11-17;
  its HL7Exception = one validation error, errors = failing messages). get/tree/render exact.
- go-esequiel378-hl7: tree only (GenericMessage, tree_in_parse: parse + visit timed, owner 2026-11-17; components split on `&` in the visit: one line, accepted by the owner);
  get unsupported (struct-tag mapping, no path get); render unsupported (`Marshal` takes hl7-tagged structs, not a GenericMessage).
- go-bugs5382-hl7 (parse: `builder.MessageOptions{Text: string(rec)}`, the `[]byte`->`string` copy is timed because the library
  takes a string; kept): get = `Get(path).Raw()` (last OBX through `Get("OBX")`'s SegmentList, n counted untimed); tree = its lazy node tree
  (split on first access, inside the timer); render = `String()` (joins with the input's newline: bare-LF segment ends do not round-trip,
  `eval/benches/tests/test_bench_operations.py` LF_DIFFERS); validate unsupported (builder specs only). Exact on the CR corpus.
- node-hl7: tree = the `parseString` nested arrays (tree_in_parse: parse + visit timed, owner 2026-11-17); render = `serializeJSON`; no get. node-hl7-parser: tree only
  (`parse().raw`; get is a stub; no message serializer). node-health-level-seven-parser: tree only (components split on `&`, accepted by the
  owner; tree_in_parse: parse + visit timed, owner 2026-11-17; its parse/extract/tree rows time the CR->LF conversion before `getHl7Model`, `runner.cjs:189`,
  because the library splits segments on `\n` only: kept); get unsupported (`getElementByName` returns the first element of a name in the message).
- hl7core (C++): parse (= tokenize) and get (`Message::field` of the first segment of a name, the last OBX's index counted at parse, the
  library's splitters for `.1`); tree, render and validate unsupported (no tree or writer; profile reject classes are not a validate
  call on a parsed message). cpp-split-baseline: parse only (its `values` counted after the timer since 2026-11-17).
- LF segment ends (the corpus uses CR): several libraries split segments on CR only, reject the record or render with LF; the observed
  pairs are pinned in `eval/benches/tests/test_bench_operations.py` LF_DIFFERS.

### hl7-2 gap (ISS-337; quiet machine only, under `flock build/meas/timing.lock`)
Result 2026-11-17 (`.frugal/items/ISS-337.md`, core 7): M3, hl7-2's own Criterion `parse/small` (177 B ADT^A08) = 6.358 us/parse =
157K msg/s on this machine (the ~350K claim is not reproduced here: the machine accounts for about 2.2x); our harness on the same
message (`--lib rust-hl7-2 --task parse`, one message per call, 1.1 MB of copies, best of 3 x 3 s) 122.5K msg/s = 78% of Criterion;
M4 (LTO fat + codegen-units 1 + target-cpu native) 130.9K msg/s (+7%). Of 350K -> 4K: message size about 16x, machine about 2.2x,
harness loop about 1.3x, build flags about 1.07x, the rest of the early 4K figure host noise. The item records M3 and M4 (and the
harness figure); no M1/M2/M5 result is recorded there. Commands:
- M1/M2: `python eval/benches/gen_repro_corpus.py`, then `python eval/benches/run_bench.py --contestants rust-hl7-2 rust-er7 --task parse
  --corpus eval/benches/corpus_repro/repro-hl7-2-small.hl7 eval/benches/corpus_repro/repro-hl7-2-large.hl7 eval/benches/corpus/*.hl7 --threads 1`
  (summarize: bytes/msg, B/delim and MB/s per class).
- M3: criterion and its dependencies are vendored (`cargo vendor --no-delete` into `eval/benches/third_party/rust-vendor`); hl7-2's own
  bench runs from a copy of the crate: `CARGO_HOME=eval/benches/third_party/cargo-home CARGO_TARGET_DIR=eval/benches/third_party/rust-target-hl7-2-bench
  cargo bench --offline --manifest-path eval/benches/third_party/hl7-2-bench/Cargo.toml --bench parse -- parse/small` (compiled, not run).
- M4: `CARGO_PROFILE_RELEASE_LTO=fat CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 RUSTFLAGS="-C target-cpu=native"
  CARGO_TARGET_DIR=eval/benches/third_party/rust-target-m4` + the manifest build (built: `eval/benches/third_party/rust-target-m4/release/hl7bench-rust`),
  then M1/M2 with that binary.
- M5: `perf stat` / `perf record -g` on M2 waveform (`hl7bench-rust --lib rust-hl7-2 --task parse --threads 1`): share of malloc/free/drop.
