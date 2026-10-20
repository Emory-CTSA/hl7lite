# Benchmark contestant notes (external runners, ISS-004 / P0b)

Synthetic fixtures only. Reports: `bench/results/<name>.json` (hl7bench/1).

## Built and run
- `rust-hl7-parser`: crate hl7-parser (Apache-2.0) pinned to **0.2.0**. 0.3.0 does not compile on rustc 1.75
  (E0716 in parser/subcomponent.rs); transitive pins: thiserror 2.0.12, serde 1.0.210, indexmap 2.5.0, syn 2.x
  (newer ones need rustc >= 1.77 or edition2024). Parsed with `lenient_segment_separators=true` (accepts \r, \n, \r\n).
  Locked in `bench/runners/rust/Cargo.lock`. Target dir: `bench/third_party/rust-target`.
- `go-esequiel378-hl7`: `github.com/esequiel378/hl7` v0.1.0 (MIT, schema-less `ParseGeneric` per record). It declares
  `go 1.24`; only go 1.22 is installed and the toolchain download host (storage.googleapis.com) is outside the allowed
  list, so a copy of the module is kept in `bench/third_party/esequiel378-hl7` with only the go.mod `go` line changed
  to 1.22 (and cmd/, examples/ removed) and used via `replace`. It compiled and passed the fixtures unmodified otherwise.
  Rejected: lenaten/hl7 forks (last updated 2018/2022), Bugs5382/go-hl7 (needs go 1.26), senojj/hl7 (needs go 1.23).
  Library cost note: ParseGeneric allocates a 1 MiB bufio.Scanner buffer per message, which dominates small messages.
- `cpp-split-baseline`: string_view split, g++ -O2. NOT an HL7 library; native lower-bound reference only.

- `java-hapi-hl7v2`: HAPI hapi-base 2.3 + slf4j-api 1.7.36 (jars supplied by the user), generic parser
  (`GenericModelClassFactory`, validation off), one parser per thread, JDK 21, warm-up pass covers JIT. Records are
  normalised to `\r` separators at load (outside timing) because HAPI needs `\r`. Checks match the others (29/7/7).
  SLF4J NOP warning on stderr is harmless.

## Skipped
- `cpp-cygnus718` (cygnus718/HL7Parser): cloned to `bench/third_party/cygnus718/src` and read; not built. Reasons:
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
- `extract` touches all fields of PID/PV1/OBR and parses OBX.5 numerically (NM whole value; NA `^` components);
  other value types add their length. The baseline derives the same via split; libraries via their field/repeat/component API.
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
