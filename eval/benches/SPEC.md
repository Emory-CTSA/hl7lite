# hl7bench spec (P0b, ISS-004)

Shared contract for the corpus generator, runners and reports. PHI never enters this repo: real corpora are passed by
path on the command line by the user; reports contain only the whitelisted fields below.

## Corpus
- Text files. Segments end with `\r`; records are separated by a blank line (`\n\n`; a `\r\n\r\n` variant is also
  accepted). Trailing partial record tolerated. Generated, seeded, synthetic (`eval/benches/gen_corpus.py`) into
  `eval/benches/corpus/` (gitignored). One file per class: `adt`, `vitals`, `alarm`, `waveform`, `lab`, plus `mixed`.
- Targets (sizes taken from the synthetic generator, not tuned): ADT ~1 KB, vitals ~5-20 KB, alarm ~2-5 KB, waveform
  ~50-200 KB, lab ~2-5 KB. Include extras: Z-segments, escape sequences, repeated OBX analytes, empty fields.
- Message count per file chosen so each file is >= ~20 MB but total corpus <= ~200 MB.

### Synthetic corpus (ISS-221)
`python eval/benches/gen_synth_corpus.py [--visits] [--seed 20260101] [--per-kind 10000] [--mixed 50000] --out DIR` (`--out`
required: no default run overwrites a set) writes `vitals`, `alarm`, `waveform`, `adt` (10000 messages each: vitals 1-4 NM OBX,
alarm 1-3 ST OBX, waveform one sample-period OBX plus 1-4 NA OBX of 125-500 integer samples, ADT A01/A02/A03/A08) and `mixed`
(50000 at waveform 60%, vitals 30%, alarm 5%, adt 5%) as `.hl7` (CR segments, `\n\n` separator) into DIR. Deterministic from the
seed; every timestamp has an explicit offset; waveform tokens are float32-exact integers (ISS-206). For the R2/R23 benches (plan
`.frugal/plans/r2-r23-bench.md`). The sets:
- `eval/benches/data/synth/` (gitignored): frozen. Made by the generator before a293b8a (no stay model); it cannot be
  regenerated.
- `eval/benches/data/synth_stays/`: `gen_synth_corpus.py --out eval/benches/data/synth_stays` (the stay model, ISS-476).
- `eval/benches/data/synth_churn/` (ISS-518): `gen_synth_corpus.py --churn --out eval/benches/data/synth_churn`: the constant-displacement
  worst case of the frozen `synth/` (no stays: each message a new patient, MRN by message index, in a random bed) with message
  times that only increase per stream, so the ADT state's stale rule (ISS-511) ignores nothing (`stale` 0, about one `displaced`
  per message). The gate and screen rows (`eval/perf/pstat.py`, `gate.py`, `gate_ab.py`: `pstat.SYNTH`) read this set; the frozen
  `synth/` stays for history. `pstat.py`'s vitals20 row replays `vitals.hl7` 20 times as one continuous feed (copy k's times
  shifted by k x the file's time span, ISS-519).
- `eval/benches/data/synth_visits/`: `gen_synth_corpus.py --visits --out eval/benches/data/synth_visits`: the stay model plus a
  visit number per stay in PID-18 / PV1-19 (some messages visit-less), readmissions, concurrent visits, a unit-only location and
  rare merges (A40, A41, A42, A47 with MRG) (prototype finding F2; rates in the generator's docstring).

### Library benchmark reproduction corpus (ISS-335)
`python eval/benches/gen_repro_corpus.py [--out eval/benches/corpus_repro] [--min-bytes 1048576]` writes each library's own published benchmark
message (synthetic test data, copied verbatim, segments written with CR), repeated with `\n\n` separators to >= 1 MiB, one file per
case into `eval/benches/corpus_repro/` (gitignored): `repro-hl7-2-small` (hl7-2 0.3.2 `benches/parse.rs` small ADT^A08, 177 B),
`repro-hl7-2-large` (its ORU^R01 with 200 OBR/OBX/NTE, 29,104 B), `repro-esequiel378-{simple,multi,repetitions}` (esequiel378/hl7
`benchmark_test.go`, 63/248/104 B) and `repro-hl7-parser-adt-a08` (hl7-parser 0.3.0 `profiled-parse`, its vendored
`test_assets/sample_adt_a08.hl7`, 1,455 B; skipped when not vendored). `run_bench.py --corpus eval/benches/corpus_repro/*.hl7` makes one
class per file (named by stem) and writes to the synthetic ledger. Every contestant runs every repro class for the operations it
supports, so a library's small-message claim is compared at its own message size (summarize: bytes/msg and B/delim columns).

## Tasks (ISS-165)
Every task states its input (one record = one message, per the record-splitting rule below), the work inside the timed
region, the output the runner accumulates, and what counts as an error. All tasks: the timed region excludes file read
and equivalence counting; a contestant is called once per message (`group` = 1) unless the row's `group` says otherwise.

### Call modes (owner decision 2026-10-31)
Every comparable task is reported in two modes, each row carrying its `group`: **per message** (`group` = 1: one message per
timed call, p50/p99 per message) and **batched** (`group` = 100: 100 consecutive messages per timed call, reported per message and
per batch). A contestant whose API has a batch call uses it; one without runs the 100 messages in a loop inside the one timed
region, doing the same work, so the two modes differ only in per-call overhead. A trailing partial batch is flushed and timed.
The 512-message grouping of `full` and the 1/8/64/512 `--group-size` sweep are diagnostic only and not part of the comparable
rows.
Rules (ISS-189): comparable tasks are `parse` (`tokenize`), `get`, `tree`, `render`, `extract`, `extract-np`, `records`; `run_bench.py` runs `--call-modes 1 100` by
default (one row per value, each carrying `group`; the ledger key includes `group`, so the rows never collide). Batches never
span files: the stream is processed file by file and the last batch of a file may be shorter than 100 (it is a call too, flushed
and timed). In batched rows `p50_us`/`p99_us` are per call (per batch); per message = value / `group`. Counts (`checks`,
`prefix_checks`, `records_checksum`) and `errors` are identical across group sizes (equal work); a batched call has no failing
position for a native batch call (hl7core-py `tokenize`), while a looped batch (every other Python contestant, `extract` and
`records` of hl7core-py) keeps the positions. `compare` also checks each contestant's group-100 row against the others. A
runner that cannot take `--group N` is marked `"supports_group": false` plus a `group_note` in `eval/benches/runners/manifest.json`;
its group-100 rows are written as skipped with `skip_reason` `unsupported_group` and that note as `skip_detail`.
Status (ISS-189 pass 2): batched rows exist for every contestant (Python, C++ `hl7core`, `cpp-split-baseline`, Go, Rust, Java);
`unsupported_group` remains only for a future runner without `--group`. Each runner takes
`--group N` (messages per timed call, default 1), starts one clock pair per call of N consecutive records of a file (the last
call of a file takes the remainder), does the same per-record work and error counting inside it, emits `"group": N` in the row
and, for a failed record, still counts the error (position optional).
Each row carries `semantics`, a per-task version tag (`parse/2` (= `tokenize/5`), `get/3`, `tree/4`, `validate/2`, `render/3`, `tokenize/5`, `extract/5`, `records/1`, `extract-np/3`, `full/3`,
`full-rows/2`, `full-take/1`, `extract-bed/1` (C++ runner rows only, ISS-296), `extract-scan/1`, `tokenize-scan/1`; `SEMANTICS` in `run_bench.py`): a tag is bumped when the work or output definition changes, and
`summarize.py` compares only rows with the same (task, semantics). The "Timer footprint" rule (owner 2026-11-17, bf3ec28) bumped
`parse/1`, `get/1`, `tree/1`, `render/1`, `tokenize/4` and `extract/4` to the tags above (cpp-split-baseline no longer counts `values` in the
parse/tokenize/extract timer; get/tree/render keep re-escaping and text out of the timer; tree of a `tree_in_parse` library = parse + visit, superseded by `tree/4`);
`validate/1` was kept then (no existing contestant's validate changed; HL7-V2/HL7.Dotnetcore validate rows are new). `extract/5` is the `extract/4`
work definition below under that rule. The parse-reuse rule (ISS-372, owner 2026-11-17, "Parse outside the timer") bumped `get/2`, `tree/2`,
`render/2` and `validate/1` to `get/3`, `tree/3`, `render/3` and `validate/2`: the timed operation now runs on a parsed message that is cold
(parsed by an earlier pass), not on one just parsed. Rows of an older tag are listed as superseded, never compared with the new tag; `--resume` and the
frozen tier rerun a combination whose current row has an older tag (`stale_tag`). ISS-437 (owner 2026-11-21) bumped `tree/3` to `tree/4`:
every contestant's tree times the library's parse of the raw record + the visit (see "Parse inside the timer"); `tree/3` rows are superseded.

### Layer (ISS-177)
Each row carries `layer`, what the task's number measures (`LAYER` in `run_bench.py`, the single source for rows and
`summarize.py`; set on every new row, skipped ones too): `lib` = `tokenize`, `tokenize-scan` (library parse, minimal
adapter; `tokenize-scan` is non-comparable); `lib+accessors` = `extract`, `extract-np`, `records` (library parse plus its public
accessors plus our adapter loop inside the timer); `app` = `full`, `full-rows`, `extract-scan` (hl7core native pipeline,
non-comparable). Rows without `layer` are legacy: empty layer in the tables. Tables never mix layers.

### Adapter share (ISS-178)
`summarize.py` prints "Adapter share": per contestant and class, `extract` (or `records`) minus `tokenize`, per message
(seconds / messages), as absolute us and as a share of the task time. It needs both rows with identical `corpus_id`, `threads`,
`machine` and `group`. Read it as: extract minus tokenize = the library's accessors plus our adapter loop. It is not computed
(flag shown) when the tokenize row has another semantics tag than the current `tokenize` tag or another layer than `lib`, or when
the contestant's only tokenize at that identity is `tokenize-scan` (non-comparable; e.g. hl7core-py on an install without the
pure scan mode). ISS-188: both rows must also cover the same stream (identical `messages`, `msgs_subset`, `capped_bytes`,
`stream_files`, `stream_bytes`); otherwise (e.g. a time-budget prefix row against a full-stream row) the difference is not
computed and the row is flagged "different message counts". Differences that are negative or below 2 % of the task time are flagged as noise: do not read them.

| task | input | work (timed) | output | error |
|---|---|---|---|---|
| `tokenize` | one message | the library's parse into segments/fields; no value conversion and no value counting (ISS-173: the lexical `values` check is taken after the timer by the native runners; ISS-180, `tokenize/4`, now `tokenize/5` (timer footprint, 2026-11-17): hl7core-py also does no value work: since ISS-434 it calls `Message.parse` on one reused `hl7core.Message` handle (the nanobind binding, REQ-077) (its latin-1 bytes encoded in the untimed prep) and adds `len(message)` to a sink, and its segments/OBX are counted lexically after the timer; the former `tokenize-pure` scan mode of `hl7core_bench` is not used by the row; every contestant now meets this definition) | (segments, fields) counts | message the library cannot parse |
| `extract` | one message | tokenize, then (ISS-169, ISS-206, `extract/4`, tagged `extract/5` since the 2026-11-17 timer footprint rule; replaces `extract/3`, rows of `extract/2` and `extract/3` are not comparable) read every field of every PID, PV1 and OBR segment (raw text length added to `touched`) and every OBX-5: each repetition/component token that satisfies the number rule of `eval/benches/records.py` (`[+-]?(digits+("."digits*)?\|"."digits+)`, ASCII, no space, inf or nan; exponent forms and out-of-range doubles are not in the benchmark data and are covered by core tests only) **of an OBX whose OBX-2 is exactly `NM` or `NA`** is converted and added to one running sum (message order, token order): every other OBX-2 (`ST`, `TX`, `SN`, `CE`, empty, absent, `nm`, `NM `, ...) converts nothing, so an ST `12` adds nothing (the earlier "no OBX-2 gate" is retired) and an NM `abc` still adds nothing. Types (owner, ISS-206): in the **waveform class** a token of an `NA` OBX is converted to a 32-bit float (Python `np.float32`, Go `float32(strconv.ParseFloat(t, 32))`, Rust `parse::<f32>()`, Java `Float.parseFloat`), every other converted token (`NM` anywhere, `NA` outside the waveform class) to a 64-bit double; the float32 widens to double for the sum only (a library that returns a typed number would use its type; every comparable contestant but hl7core returns strings, so the benchmark converts). Waveform class = the message's first MSH-9 is `ORU^R01` (alone or followed by `^`) and its first OBR-4 starts with `69121^MDC_OBS_WAVE_` (literal `^`; benchmark data uses `^~\&`; a message without MSH, OBR or those texts is not waveform). Waveform benchmark data is restricted to float32-exact tokens (integers up to 2^24, `eval/benches/gen_corpus.py` guard, test `test_waveform_na_tokens_*`), so every contestant's sum agrees; inexact tokens are covered by core tests. `np.float32(text)` and numpy's bulk conversion may round twice (text to double to float32), irrelevant on float32-exact data. `extract-np` converts with numpy float32/float64 arrays by the same OBX-2/class rule (`extract-np/3`). The hl7core C++ runner (`--eq`) gates OBX-2 the same way and types OBX-5 through its parse_plan routing (`ParsePlanExtractor::plan` with the value_rules of the benchmark profile `eval/benches/profiles/extract4.profile.json`: `na_f32` for waveform NA, decoded by the f32 engine, each float widened for the sum; `nm_f64` for every other NM/NA, the f64 engine). hl7core-py runs this definition through `hl7core_bench.EqExtract` (the core plan route, ISS-206); a non-numeric token adds nothing and is never an error; a field absent from a short segment is empty | (segments, OBX, numeric values, sum of numeric values) plus the audit values `touched` and the sum's bit pattern, see below | message the library cannot parse (the MSH-12 requirement belongs to `records` only) |
| `records` | one message | tokenize, then per message {control_id, MSH-7 as epoch ns, PV1-3 raw text, PID-3 first component} and per OBX {OBX-3, OBX-4, value (double if the text is a number, else the string), OBX-6, OBX-11, OBX-14 as epoch ns}; epoch ns from MSH-7/OBX-14 text that always carries an explicit UTC offset (`YYYYMMDDHHMMSS[.F]+/-HHMM`; benchmark data has no offset-less timestamps), read by each contestant's own language facility (Python datetime, Go time, Java java.time, C++ hl7core TimeParser; no shared calendar routine; the one accepted exception is Rust's hand-written `epoch_parts`, as Rust has no offline datetime facility); fractional seconds are capped at 6 digits by the benchmark rule (the data has none; core/Go accept 0-10, Java/Rust 0-9, Python datetime 6); instants after year 2262 are undefined for the benchmark (core returns `out_of_range`; Python/Java/Go differ); unparseable text is null (OBX-14: adds nothing; MSH-7: rejects the message) | checksum (messages, rows, sum of numeric values, sum of epoch ns, sum of string lengths), compared across contestants per corpus file; a mismatch marks the row not comparable, never hidden | message that fails to parse or lacks the required MSH fields (MSH-7, MSH-10 and MSH-12 non-empty; MSH-7 a timestamp), counted per message, for every contestant |
| `extract-scan` | one message (or a group, `--group-size`) | **NON-COMPARABLE** (ISS-172) hl7core-py's legacy scan engine (`hl7core_bench`, ISS-184), run only when named: `hl7core_bench.scan_one(msg, "extract")`: parse and walk, OBX-5 typed by OBX-2 (NM/NA only) and decoded as float32, the numbers and the PID/PV1/OBR field sizes folded into one sink; no numeric-token count, `touched` or double sum can be read back | (segments, OBX, values) | message the scan rejects |
| `tokenize-scan` | one message (or a group, `--group-size`) | **NON-COMPARABLE** (ISS-180) hl7core-py's old scan mode, run only when named, (since ISS-434 hl7core-py `tokenize`/`parse` is `Message.parse` and no longer falls back to it; without the scan hooks of `hl7core_bench` `tokenize-scan` and `extract-scan` are unsupported): `hl7core_bench.scan_one(msg, "tokenize")` parses and walks every OBX and counts OBX-5 values in C++ inside the timed call, which `tokenize` must not do | (segments, OBX, values) from the call | message the scan rejects |
| `extract-np` | one message | as `extract` (`extract/4` rule), the numeric tokens converted with numpy (its sum is numpy's pairwise sum); hl7lite only | as `extract` | as `extract` |
| `full` | one message, in groups | **NON-COMPARABLE** (hl7core only; hl7lite rows are row dicts): typed bed rows, columnar. hl7core-py: every 512 messages one `Session.add_list` + one `take()`, every column buffer (validity/offsets/data numpy views) summed into a sink, no rows built. C++ hl7core: per message `Session::add` with `profiles/sites/emory.profile.json`, pending batches taken every 512 messages, every column buffer summed into a sink | lexical segments/obx/values, counted outside the timed region | rejected message (utf8, parse, multiple_msh, missing_pid); a group call reports per-message outcomes |
| `full-take` | one take of N messages (`--group-size`) | **NON-COMPARABLE** (ISS-183, layer `app`, `full-take/1`; hl7core-py, C++ hl7core and the C ABI glue contestant `hl7core-cffi` of `eval/benches/glue` (`hl7core-nb` removed with its prototype, ISS-471) (ISS-296: built into `build/glue`, run only when named, a skipped `import_failed` row when the glue is missing or does not load; every returned view touched); run only when named) the cost of `add` + `take()` at N messages per take: hl7core-py `Session.add` per message then `take()` with every column buffer touched as in `full`; C++ `Session::add` per message, `take()` after every N (`--task full-take --group N`; a trailing partial group stays pending in the builder). `group` = messages per take; a call = N adds + one take, so p50/p99 are per take. `group_report.py` fits `ns/msg = work + take_ns / N` (the per-take overhead) | lexical segments/obx/values, outside the timed region | rejected message; counts are identical for every N |
| `full-rows` | one message | **NON-COMPARABLE** whole-record build as row dicts. hl7lite versions: `hl7_data_factory` + `to_row_dicts`; hl7core-py (ISS-138): per message `Session.add`, every 512 `take()` and `to_row_dicts(lists="numpy")`; with `--group-size N` (ISS-296) the take interval is N (a call = N adds + one take + materialize; `group` = N), un-swept rows keep 512 and carry `group` 512 | lexical segments/obx/values | message the library rejects |
| `extract-bed` | one take of N messages (`--group`) | **NON-COMPARABLE** (ISS-218, ISS-296, layer `app`, `extract-bed/1`; C++ hl7core only, `--task extract --extract-bed`; the ledger row has `task` `extract-bed` and `store_unbound` 0 or 1, set by `step5_baseline.py`) see below | lexical counts from the runner | rejected message |

`--extract-bed` (ISS-218, C++ hl7core only, run by hand; ledger rows are relabelled `extract-bed`): `hl7core_runner --task extract --extract-bed --group N` replaces the equal-work extract with `ParsePlanExtractor::store_rows` bound to the bed-kind columns (MSH-7/OBX-14 dt, MSH-9 partition key, MSH-3/-4/OBX-3/-6 dictionaries, MSH-11/OBX-11 code, OBX-5 float or float list by OBX-2; every other field as text in extras), a take (batch replace) every N messages like `full-take`. Compare with `--task full-take --group N` on the same file; rows/message is printed to stderr. NON-COMPARABLE with the `extract` task. Details: `.frugal/plans/night/iss-218.md`. `eval/benches/step5_baseline.py` (ISS-296) relabels these runner rows `task` `extract-bed` (`extract-bed/1`, layer `app`) with `store_unbound` 0 or 1.

Per-message calls are primary (ISS-166): hl7core-py `tokenize`/`parse` (one `Message.parse` per message, ISS-434; no `--group-size`), `tokenize-scan`/`extract-scan` and C++ hl7core `tokenize`/`extract` run with `group` = 1 (hl7core-py
`hl7core_bench.scan_one`, C++ one timed `parse` per record; p50/p99 per message). `run_bench.py --group-size 1 8 64 512 --no-ledger
--out REPORT` sweeps the messages per call for those pairs (C++ runner: `--group N`); `python eval/benches/group_report.py REPORT`
prints throughput vs group size and the fitted per-call overhead (ns). A sweep is report-only: the ledger key has no `group`.
Grouped calls (`group` > 1: those two pairs on request, and `full` of both, 512 messages per call): the sink
sums every column buffer's size plus its last data byte (not just sizes); the trailing partial group of a pass is
flushed (and timed); a failing group records no failing positions (`error_positions` is empty for it) and its latency
is per group (p50/p99 are per call, not per message). A rejected message in a group counts as one error.
`full` runners are listed under `tasks` in `manifest.json`; the C++ harness accepts `full` only with `kHasFull`.
- `extract` audit (ISS-169): `numeric` (numeric tokens), `touched` and the double sum are not row fields; every contestant exposes them
  untimed as `numeric:touched:sum_bits` (numeric = converted tokens per the OBX-2 rule; sum = one sequential double sum in message and token order of the
  widened values, 16 hex digits of its bit pattern):
  `python eval/benches/extract_audit.py CONTESTANT [--limit N] FILE...` for the Python contestants, `<runner> --extract-checksum [--limit N] FILE...`
  for hl7core (also `--eq` on a normal run: the manifest passes it; without it the runner keeps its library-native f32/f64/router engines of the
  SIMD experiments, which are NOT this definition), Go, Rust and Java. `eval/benches/tests/test_bench_extract_equal_work.py` compares all of them with an
  independent lexical oracle. The `values` equivalence count of an extract record is not a separate timed pass: Go and Java take it
  lexically after the timer, Rust and hl7core count the tokens of the split they do anyway. hl7core-py's `extract` (ISS-206, `extract/4`) wraps the core route of the C++ runner: one call per message to
  `hl7core_bench.EqExtract.run` (core parse, `ParsePlanExtractor::plan` with the benchmark profile per OBX, the plan's f32 / f64 decode engine over OBX-5 of OBX-2
  NM/NA; returns `touched`, the token count and one float64 array per message holding every decoded number in order, f32 values widened
  exactly, or None; ISS-485); the Python glue only sums the values in order (one in-place `cumsum`, bit-identical to the C++ runner's sum) and keeps
  `touched`; segments/obx are counted lexically after the timer. Its records are loaded untimed as the file's bytes (ISS-485), the bytes the C++
  runner reads, not latin-1 text that the binding would re-encode as UTF-8. The row measures the core route plus the call and array hand-off (`RESULTS_NOTES.md`). The legacy scan stays as the separately labelled task `extract-scan` (`extract-scan/1`, not comparable).
- Equivalence checks (all contestants must agree per file, else the run is flagged): `segments`, `obx`, `values`.
  `values` is defined lexically on the raw OBX.5 text so every runner can compute it identically: 0 if OBX.5 is
  empty, else 1 + (number of `~` plus number of `^` characters in it) (a waveform OBX.5 with k samples counts k;
  escape sequences such as `\S\` contain no literal separators). Values themselves are never written out.

### Operation tasks (DES-054, ISS-332, ISS-333; plan `.frugal/plans/bench-operations.md`)
hl7-2's five operations (glossary in "Operations per contestant" below), one task each, layer `lib`, never mixed in one table.
`extract` and `records` stay scenarios (parse + get + decode). `tokenize` is renamed `parse` (owner Q1): `--task tokenize` is an
alias of `parse` for one release (orchestrator and runners), new rows carry `task` `parse`, `semantics` `parse/2` (the work of
`tokenize/5`), and `summarize.py` reads a `tokenize` row by its tag (`TOKENIZE_AS_PARSE`): `tokenize/5` as `parse`/`parse/2`, `tokenize/4` as
`parse`/`parse/1` (superseded by `parse/2`).

| task | semantics | timed work | `--op-checksum` (untimed) |
|---|---|---|---|
| `parse` | `parse/2` | as `tokenize/5`: the library's parse, its segment/OBX counts, no value work | `segments:obx:values` (segments/obx from the library, values lexical) |
| `get` | `get/3` | 6 reads from the parsed message: MSH-10, PID-3.1, PID-5.1, PV1-3, OBR-4.1, OBX-5 of the last OBX (n counted before the timer); each read's value length added to a sink | `found:raw_len` |
| `tree` | `tree/4` | the timed call is the library's parse of the raw record, its navigable tree where that is a separate build (hl7-2 `tree()`, hl7lite `HierarchicalMessage`), and the visit of every leaf (count + length into a sink) (owner 2026-11-21) | `leaves:leaf_len` |
| `validate` | `validate/2` | the library's own validation call on the parsed message | `errors:warnings` (NON-COMPARABLE across libraries) |
| `render` | `render/3` | write the parsed, unmodified message back to ER7 text (its length into a sink) | `exact:bytes` |

- **Timer footprint** (owner 2026-11-17): "fair" is hard to enforce, so the harness keeps as little of its own work inside the timer as
  it can, even where return types then differ between libraries. Each operation times the library function most directly mapped to it,
  plus any other library function the operation needs; when the library's function for the operation parses as part of the call,
  that parse is timed with it. Re-escaping, text rendering for the checksum and other harness work run after the clock: a timed
  get or tree touches the library's own values or objects (HAPI/NHapi: the field model, no `encode`; hl7apy: attribute access and
  the stored leaf value, no `to_er7`; hl7-2, hl7v2, hl7v2-parser: the decoded leaf text, no escape), and the `--op-checksum` step
  (untimed) rebuilds the raw lengths. Kept inside the timer because the library needs them: node-health-level-seven-parser's
  CR->LF conversion before `getHl7Model` (it splits segments on `\n` only; parse/extract/tree rows; `runner.cjs:189`) and
  go-bugs5382's `[]byte`->`string` copy (`builder.MessageOptions.Text` is a string; `bugs5382.go:37`).
- **Parse inside the timer** (owner 2026-11-17, tree extended by ISS-437, owner 2026-11-21): (a) `tree` (`tree/4`) of every contestant: the timed call is
  the library's parse of the raw record + the visit (Java and .NET: parse, HAPI/NHapi/HL7-V2/HL7.Dotnetcore model walk; hl7-2: parse, `tree()`, walk;
  hl7lite: tokenize, `HierarchicalMessage`, walk; go-bugs5382: `NewMessage` + the lazy walk). Its `prep` hands over the raw record
  (Rust `Lib.tree_raw`, Go `treeRaw`, Node `prepFor('tree')`, Python `_raw`, Java `visitTree(parse)`, .NET `RawTree`); the checksum step is untimed and unchanged; (b) `validate` of dotnet-hl7-v2 / dotnet-hl7-dotnetcore,
  whose only validation is inside the parse call: the timed call is `new Message(text).ParseMessage(false)` (validation on; a message it
  rejects with its HL7Exception is one validation error: errors = failing messages). In both, a record the parse rejects is a timed
  error, as in `parse`.
- **Parse outside the timer** (get, validate, render, except above; tree parses inside, see above): per call of `group` records the runner parses the records untimed, then
  starts one clock pair around the operation on all of them. A record the library cannot parse, or whose operation fails (exception,
  panic), is one error (counted, positioned); its operation is not timed. `seconds` (hence `msgs_per_s`, `mb_per_s`) = the sum of the timed
  operation calls, as the native runners; the untimed parse counts only toward the wall cap (ISS-381: Python rows before the fix of 2026-11-18
  included it, understating msgs/s; the work definition is unchanged, so the tags are not bumped, those rows are superseded by rerun). `get` is reported per read too: ns/read = seconds / (6 x messages).
- **Parse reuse** (ISS-372, owner 2026-11-17; `--reuse-parsed`): a runner given the flag keeps, per file, the records and their parse results
  (a rejected record = no result) from the first pass that needs them, and every later pass (the measured ones too) runs the operation on
  those parsed messages: one parse per row, not per pass. The parse stays untimed; counts, errors, `checks`, `messages`, `bytes` and
  `error_positions` equal a row without the flag; the wall cap counts from the first measured pass as before. The messages are cold (parsed
  an earlier pass ago), which is why the tags bumped. Memory: a worker holds its parsed files for the whole row, so the orchestrator passes
  the flag only when stream_bytes x copies x AMP <= MemAvailable / 2 (copies = threads for Python and Node, whose workers are separate
  heaps, else 1; AMP = parsed bytes per raw byte, measured once per contestant by `eval/benches/measure_amp.py` into `amp` of the manifest entry /
  `PY_META`; no `amp` = no reuse) and the contestant is eligible (`reuse_parsed` true in the manifest entry / `PY_META`). Not eligible, so
  parsed again every pass: `go-bugs5382-hl7` (lazy node split: a reused message would time a warm cache) and `hl7apy` (its proxies are
  filled on first access; render has one pass, nothing to gain). A library whose internals were not checked is eligible (it is read-only by
  signature); a row that reuses records `reuse_parsed: true`. `tree` (parses inside the timer, `tree/4`) and raw-record validates take no reuse
  (nothing is parsed untimed); `--reuse-parsed` does not apply to them. `--op-checksum TASK --reuse FILE...` parses each file once, runs the operation twice on the parsed set and
  prints the second run's checksum (the oracle's value: the operation does not change the message).
- **Paths** (`get`): first segment of that name; field n of MSH = MSH-n (MSH-1 = the field separator); `.1` = first repetition, first
  component (its subcomponents included); a field path = the whole field (every repetition and component, with separators). A read is
  *found* when its value is non-empty; `raw_len` = sum over found reads of the value's length as sent (escaped). A library that unescapes
  rebuilds the raw length with its own escape function (as `extract`); one whose field path returns only the first component reads the
  field through its field API (the adapter's note says which).
- **Leaves** (`tree`): every subcomponent of every field of every segment except MSH-1 and MSH-2 (the separators); a leaf counts when its
  raw text is non-empty; `leaf_len` = sum of the raw (escaped) lengths. A library whose tree stops at components splits a component on
  the subcomponent separator in the visit (note `tree_component_leaves`); an unescaping library re-escapes in the checksum only.
- **Render**: `exact` = records whose output, with trailing `\r`/`\n` removed, equals the record with every segment terminator
  (`\r\n`, `\n`) written as `\r`; `bytes` = sum of those output lengths. Libraries that drop trailing empty fields or components (HAPI,
  NHapi) differ from the oracle on such input (row note `render_drops_trailing_empty`).
- **Validate**: NON-COMPARABLE: each library checks its own rules (hl7core `Validator::validate` with a counts-only report, hl7-2 `validate()`, hl7v2 `profile` feature, hl7apy `Validator.validate`
  on a message parsed at `validation_level=2` (TOLERANT in hl7apy 1.3.5, `hl7apy/consts.py:75-77`; owner keeps TOLERANT),
  HAPI/NHapi DefaultValidation, HL7-V2/HL7.Dotnetcore `ParseMessage` validation). `errors:warnings` = diagnostics summed over the
  records (a library without severities counts every diagnostic as an error). `summarize.py` prints validate per contestant only.
- **Checks** of an operation row: `segments`/`obx` as `tokenize/4` (the library's, or lexical for a library without counts), `values`
  lexical (native runners) or null (Python children, as their tokenize rows), for accepted records only.
- **Unsupported**: manifest `tasks` (and `PY_TASKS` in `run_bench.py` for the Python contestants) lists what each contestant runs; any
  other operation is a `skipped` row, `skip_reason` `unsupported_op`. Every listed task must be a ✓ or partial cell of the operation table.
- **Oracle**: `eval/benches/tests/bench_support.py` `op_oracle` computes the four comparable checksums from the raw text alone;
  `eval/benches/tests/test_bench_operations.py` compares every built runner's `--op-checksum` with it on the fixtures and the corpus heads.

## Runner CLI
`<runner> --task parse|get|tree|validate|render|extract[|records|full] (--corpus FILE | --corpus-list LISTFILE) --out report.json [--threads N]`
(`tokenize` = `parse`, one release.) `<runner> --op-checksum TASK [--limit N] FILE...` prints per file `TAG BASENAME CHECKSUM ERRORS`
(TAG = the `--lib` name, CHECKSUM as in "Operation tasks"), parsing and operating untimed. `--reuse` (with `--op-checksum`) and `--reuse-parsed`
(with `--task`): see "Parse reuse".
Method: one warm-up pass, then repeat full passes until >= 2 s of timed processing and >= 3 passes (`--min-passes N`); report the median pass.
Wall cap: a row also stops once passes >= min-passes and its wall time since the first measured pass, untimed prep (the operation tasks'
per-pass parse) included, reaches max(budget, 2 s) x 3; so a fast operation on a small file ends in bounded time. `--budget 0` has no time stop:
exactly min-passes passes.
Python children also apply the cap as a row deadline from child start (after the library is built), covering the untimed prefix check and
every pass (a pass stops at min(budget deadline, row deadline)); a row the deadline cuts is flagged `wall_capped` with the passes run, the
cut pass is dropped when a whole measured pass exists (the median of the whole passes; `msgs_subset` false), and is the sample
(`msgs_subset`) only when none does (ISS-538), and a cut prefix check is not compared (`prefix_checks` null). The parent's child timeout is
budget x 3 + 300 s. (ISS-352)
Threads default to hardware concurrency for runners that support it; also run threads=1.

Orchestrator input: `run_bench.py --corpus PATH [PATH ...]` where each PATH is a file or a directory. Files outside
`eval/benches/corpus` (the synthetic set) form ONE stream, read in the order given (directory contents in natural order;
recursively searched; `--glob` (default `*.hl7`, case-sensitive; `*` takes every file; files named explicitly are never filtered) matches
file names at any depth, `--no-recursive` limits to the top level; dot files
and directories are skipped; stream order is the natural order of the full path) and reported as class `corpus`;
file names never appear in reports.
`--group LABEL PATH...` (repeatable) makes separate classes (for example `--group adt DIR1 --group mixed DIR2`);
reports from separate runs can be merged by `summarize.py REPORT [REPORT ...]`.

### Streaming contract (files opened one at a time; nothing joined, no whole-stream copy)
- A class is an ordered list of files. The orchestrator writes it to a list file (UTF-8, one path per line, in order)
  and passes `--corpus-list LISTFILE` to every runner; `--corpus FILE` (single file) stays supported.
- One pass = every file of the stream is handled by exactly one worker: the file is opened and read fully (not timed),
  split into records (blank-line separated; a trailing partial record is kept, and a record never spans files),
  every record is processed (timed), and the file's memory is released before that worker takes its next file.
- Parallelism is across files (`--threads N` = N workers, started once per run and reused across passes; never per
  file). Files are handed out dynamically in stream order (shared atomic counter / work queue). Each worker holds at
  most one file, so at most N files are in memory; at N=1 the stream is read strictly one file at a time in order.
  (With `--reuse-parsed`, "Parse reuse": a worker keeps the files it has parsed until the row ends.) There is no parallelism inside a file. A stream with fewer files than N uses min(N, files) workers; the row's
  `threads` is that effective count, and the orchestrator does not run an N>1 row for a single-file group.
- Timing: each worker sums its own timed processing durations; the pass time is the maximum over workers of that sum
  (reads and pool startup are excluded); throughput = stream bytes / pass time, msgs/s likewise. This understates idle
  time from uneven file sizes, so rows note `threads` as effective workers only.
- Per-message latencies are timed per record and kept in a compact array (float64); `messages` and `bytes` are
  totals over the whole stream; `passes`, median pass, p50/p99 as before. Warm-up pass first.
- Pass rule: repeat until >= 2 s of timed processing and >= `--min-passes` (default 3) passes, except that a run stops after a pass once its
  total time reaches `--budget` seconds (at least one full pass). If a slow library hits the budget inside a pass it
  stops there and the row is flagged `msgs_subset` (as before). `passes` reports how many ran. `--budget 0` (tests) disables
  every time stop: exactly `--min-passes` whole passes run, so counts do not depend on build speed.
- The untimed prefix check is skipped (`prefix_checks` null) when the stream is shorter than the prefix window (sum of file sizes <
  1 MiB), as compare() never reads it (ISS-366); the `records` task still runs it.
- Checks (`segments`, `obx`, `values`) are summed over the stream. Every runner (Python and external) also reports
  `prefix_checks{segments,obx,values}` over the prefix of the stream in file order, computed once before the timed
  passes (not timed). The prefix is deterministic and bounded so a slow library cannot spend minutes on it: the
  first records of the stream until there are 100 records or their cumulative size reaches 1,048,576 bytes (sum of
  each record's length in bytes, separators excluded), whichever comes first; the record that reaches the byte
  limit is included and at least one record is always taken. Every runner selects the same records. The
  orchestrator compares prefix_checks across contestants of a class, which lets
  contestants that only ran a time-budget prefix (python-hl7, hl7apy) be checked against everyone else.

### Record splitting (canonical; every runner, Python and external, must implement exactly this)
A file's bytes are read raw (latin-1 for Python, or bytes for a contestant that takes bytes, e.g. hl7core-py `extract`; no decoding or
normalisation; a UTF-8 BOM is not removed) and split:
1. Separator = a run of two or more line terminators, a line terminator being `\n` or `\r\n`. So `\n\n`, `\r\n\r\n`,
   `\r\n\n`, `\n\r\n` and any longer run all separate records (regex `(?:\r?\n){2,}`). A lone `\r`, `\r\r` or a single
   newline is NOT a separator.
2. Each piece between separators is trimmed of leading and trailing `\r` and `\n` bytes and nothing else (spaces and
   other whitespace stay).
3. A piece that is empty after trimming is not a record and does not count in `record_index`. Every other piece is a
   record, including junk such as a piece of spaces; a trailing piece with no final separator is a record; an empty
   file has no records; a record never spans files.
4. `record_index` = 0-based position among the records of that file; `bytes` = length in bytes of the trimmed record;
   `segments` = number of non-empty pieces of the record split on `\r` and `\n`. `messages`, the checks, the
   prefix selection and the error positions all use these records.

`errors` is the number of failing records in the pass the row reports (the median pass); `error_positions` comes from
the first measured pass. For a fixed stream without a time cut they agree. A row with `errors > 0` whose first pass
recorded no failure (a time-cut pass) omits `error_positions` (never an empty list).

## Report (JSON list of rows; whitelist, schema `hl7bench/1`)
`schema, contestant, version, task, class, messages, bytes, passes, seconds, msgs_per_s, mb_per_s, p50_us, p99_us,
peak_rss_kb, threads, stream_files, stream_bytes, errors, checks{segments,obx,values}, prefix_checks{segments,obx,values},
error_positions, machine{cpu_model, cores, os}, group, semantics, records_checksum, layer, rss_floor_kb, rss_above_floor_kb`.
`peak_rss_kb` is the raw peak RSS of the row's process (Python rows with workers: plus the largest worker's). For a Python row the
orchestrator also runs, once per (stream, threads, record type str/bytes) per run, a no-op harness child: the same child process
(interpreter, run_bench imports, equivalence prefix, record loading, worker pool) with a contestant that imports nothing and does no
work per record, one pass. Its peak is `rss_floor_kb`; `rss_above_floor_kb` = max(0, `peak_rss_kb` - `rss_floor_kb`) is the share of the
library (its imports, objects and work). Native runner rows have neither (their process holds no harness). ISS-485.
`records_checksum` (task `records` only) =
`{prefix, full}`, canonical strings `messages:rows:num_sum_bits:epoch_sum:str_len` of the equivalence prefix and of the whole stream
(`full` null for a cut pass); the definition and its shared code are in `eval/benches/records.py`. `group` = messages per contestant call (default 1),
`semantics` = the task's version tag (see Tasks); both are set by the orchestrator/runner on new rows only. Rows
written before ISS-165 have neither and are listed as non-comparable by `summarize.py` once a tagged row of the task exists.
No field values, free text, raw bytes or exception messages; `errors` is a count only.

## Error locator
Rows with `errors > 0` also carry `error_positions`: a list of at most 20 entries `[file_index, record_index, bytes,
segments]`, all integers, so the user can find and inspect the failing records offline.
- `file_index`: 0-based position of the file in the group's stream order (the same natural-order expansion that
  `build_groups` produces for the same paths and `--glob`/`--no-recursive` flags). `record_index`: 0-based position of
  the record within that file, after the standard blank-line record split. `bytes`: the record's length in bytes
  (separators excluded). `segments`: number of non-empty pieces of the record split on `\r` and `\n`.
- Taken from the first measured pass only (not warm-up, not later passes), sorted by (file_index, record_index), cut
  at 20; `errors` keeps the total count. A runner that cannot fail on a record (the C++ split baseline) omits the
  field. Positions are numbers only: never names, text or exception messages.
- `summarize.py` lists them per (contestant, task, class, threads) and cross-references records that fail in more
  than one contestant (same class, file_index, record_index), with their bytes and segments.
- `eval/benches/inspect_record.py` (same group arguments and file-selection flags as `run_bench.py`, plus `--file-index N
  --record-index M`) prints the file's path (`--hide-file` omits it) and a structural, PHI-safe description of one record: size, segment count, a histogram of
  segment names (names matching `[A-Z][A-Z0-9]{2}`, anything else counted as `other`), longest segment length,
  maximum fields per segment, whether it starts with `MSH`, MSH-1/MSH-2 (printed only if printable ASCII punctuation, MSH-2 at most 8 characters;
  else `non-standard (length N)`/`absent`) and MSH-9 (printed only if it matches `^[A-Z0-9]{3}(\^[A-Z0-9]{3})?(\^[A-Z0-9_]{3,8})?$`, else
  `other`/`absent`), counts of control and non-ASCII bytes, and whether
  other `MSH` markers occur inside the record. With `--out PATH` it also writes the raw record to PATH for the
  user to examine privately (never to stdout; the path is the user's choice and is git-ignored under `eval/benches/results/phi_*`
  if they follow that naming). It is for the user to run; no agent or test may run it on non-synthetic data.

`eval/benches/extract_records.py --report REPORT.json <same group arguments> --out eval/benches/results/phi_NAME.hl7` writes the
unique failing records of a report (deduplicated by class, file_index, record_index over all rows) to `--out` (mode 600,
each record followed by a blank line) and `--out`.index.json (mode 600, private: file path, position, bytes, segments,
contestants that failed, index in `--out`; the only place a file path is written). It refuses a changed stream (unless `--force`), skips any position whose length or segment
count differs from the report (exit 1, counted), and prints counts only. Each row keeps at most 20 positions, so the
unique set can be smaller than the total error count. User-run only; never on non-synthetic data by an agent or test.

## Rerun
`run_bench.py <same --corpus/--group> --rerun-from REPORT.json [--rerun-reasons R ...] --out OUT.json [--force-rerun]`
reads the old report and runs only what it lacks. A target is a planned (contestant, task, label, threads) with no old
successful row for the exact combination that is either missing (no old row at all, as after an interrupted run) or has
an old skipped row for (contestant, task, class) whose `threads` equals it (or is absent) and whose reason is in
`--rerun-reasons` (default `timeout`; choices are the skip reasons). A combination skipped for another reason is kept.
OUT (may equal REPORT) starts as the old rows; each finished target replaces the skipped rows it supersedes and appends
its new rows. `.equiv.json` is recomputed over the current rows.

Writes are incremental for every run, rerun or not: OUT and `.equiv.json` are written (temp file, fsync, atomic rename)
before the first run and after each (contestant, task, class, threads) finishes, so the files on disk are always valid
JSON holding every finished combination. Rows carry `threads`, `stream_files`
and `stream_bytes`; a rerun refuses (unless `--force-rerun`) if these differ from the groups given, and notes when old
rows lack them. A skipped class label with no matching group is an error. `--plan` lists targets and the kept-row count.

## Results ledger
`eval/benches/results/ledger.jsonl` (every group under `eval/benches/corpus`, `eval/benches/corpus_repro` or `eval/benches/data/{synth,synth_stays,synth_visits,synth_churn}`, ISS-297, ISS-498, ISS-518) or `eval/benches/results/phi_ledger.jsonl` (real data; git-ignored,
numbers only); `HL7BENCH_RESULTS_DIR` replaces the directory (tests). `--ledger PATH` picks a file; `--no-ledger` (needs
`--out`) writes none. A run with no `--out` uses the default ledger; `--out` alone keeps the report-only behaviour.
- One JSON line per finished combination, appended and fsynced after each (contestant, task, class, threads) finishes,
  skipped rows included. Fields: the report whitelist above plus the provenance keys `run_id` (UTC stamp + 8 hex, one per
  invocation), `ts`, `git_commit`, `git_dirty`, `harness_version`, `corpus_id` (hash of class label, stream files, stream
  bytes), `capped_bytes`, `warmup_skipped`, `source` (`run`, `import:<file>`, `md_rescue`), `corpus_verified`, and
  optionally `supersedes`, `partial`. Any other key is a ValueError. Rows are never edited or deleted; a torn last line is
  ignored on read.
- Supersession is derived: the current row per (corpus_id, contestant, task, class, threads, host, group[, store_unbound]) is the latest one;
  `store_unbound` (0 or 1) is a field of extract-bed rows only, and a row without it, every older row, keeps its 7-field key (ISS-296);
  earlier rows are history. Host is `cpu_model|cores`; `group` is messages per call (absent on rows older than ISS-165, so
  those never supersede or get superseded by a `group` row), which lets a `--group-size` sweep keep one current row per size.
- `harness_version` (`eval/benches/ledger.py`) is bumped when comparability changes (record split rule, `values` definition,
  parallel model, pass rule); rows compare only with equal `harness_version` and `corpus_id`.
- `--resume` skips planned combinations with a current non-skipped row of the task's current `semantics` tag (a current skipped row is retried only if its reason
  is in `--rerun-reasons`) and prints `resume: N combinations already current, M to run`. `--refresh C [C ...]` runs
  those contestants' combinations regardless of existing rows (only them, unless `--resume` is also given); the new rows
  supersede by recency. `--rerun-from` keeps working on JSON reports.
- `summarize.py` tabulates, per task, only the rows with the `semantics` tag of that task's newest row; rows with another
  or no tag are listed under "Superseded or non-comparable" with the reason (ISS-165). Existing ledger rows are never edited.
- `summarize.py` with no arguments renders the current rows of `ledger.jsonl` into `docs/BENCHMARKS.md`; `--real` reads
  `phi_ledger.jsonl` and prints to stdout (or `--out`); `--ledger PATH` writes `<stem>.md` beside it. Equivalence and prefix
  mismatches are recomputed from the rows (`partial` rows are shown but never compared). `.equiv.json` sidecars exist
  only for explicit `--out` reports and explicit report paths given to `summarize.py`.

## Run-time reductions (REQ-041; the orchestrator does this, external runners are unchanged)
- **Tiers.** Each contestant has a `tier` (`PY_META` in `run_bench.py`, the manifest entry for externals): `measured`
  (hl7core, hl7lite = v0.1.0: always run) or `frozen` (hl7lite-0.1.5, hl7lite-0.2.0, python-hl7, hl7apy, HAPI, Go, Rust, the split baseline). With a ledger a
  frozen combination runs only when it has no current non-skipped row for its key (the `--resume` key rule); `--all`
  runs every planned combination; `--refresh NAMES` and `--resume` keep their meaning above (and exclude `--all`).
  Printed: `tier: measured M, frozen F to run, G skipped (current)`. Without a ledger (`--out` alone) everything runs.
  Default `--task` is `tokenize extract`; `extract-np`, `extract-scan`, `tokenize-scan`, `full` and `full-rows` run only when named (`full` = hl7lite versions (rows), hl7core-py (columnar), C++ hl7core; `full-rows` = hl7lite versions, hl7core-py).
- **Caps.** Contestants with `capped: true` (python-hl7, hl7apy, HAPI; optional `max_bytes_synth`/`max_bytes_real`) get a
  stream the orchestrator builds: a synthetic class (one file under `eval/benches/corpus`) is cut to a record-aligned slice
  file (first records joined by `\n\n`, up to and including the record that makes the cumulative record bytes >=
  `CAP_SYNTH_BYTES` = 2,000,000); real data is the first files in natural order until the cumulative file bytes >=
  `CAP_REAL_BYTES` = 50,000,000 and the file count >= the row's thread count. `--cap-bytes N` overrides both. A stream
  the cap does not shorten is unchanged. The row's `stream_files`/`stream_bytes` describe the slice (so its `corpus_id`
  differs from the full stream's and it never supersedes a full row) and `capped_bytes` holds the cap. A capped row is
  treated like a `msgs_subset` row: totals are not compared, `prefix_checks` are (the prefix, 100 records or 1 MiB,
  is the same for a slice and the full stream when the cap is at least that large). Rates are prefix rates, comparable
  with full-stream rates only over homogeneous data.
- **Warm-up.** Python contestants with `warmup: false` (python-hl7, hl7apy) run no separate warm-up pass
  (`--no-warmup`). A warm-up pass cut by the budget is the single measured pass (`passes` 1, `msgs_subset`). The ledger
  field `warmup_skipped` is true when no separate warm-up pass ran. HAPI keeps its warm-up (JIT).
- **Pass minimum.** `--min-passes N` (default 3) sets the rule above (`passes >= N` and >= 2 s timed) for the Python
  child and the Java runner; the orchestrator passes 1 for `slow` contestants (python-hl7, hl7apy, HAPI). Only manifest
  entries with `supports_min_passes: true` (Java) are given the flag.
- **Parallel frozen phase.** With a ledger, single-thread rows of frozen contestants run `--parallel N` at a time (default 1 =
  sequential, because overlapped runs contend for memory bandwidth, cache and turbo clocks and read slower; rows run
  with N > 1 carry `parallel: N` and are shown as contended), each child pinned to one core with `os.sched_setaffinity` (cores round-robin
  from `os.sched_getaffinity(0)`, one per worker slot). The parent is the only report/ledger writer. Then the measured
  phase (measured contestants and every multi-thread row) runs alone, sequentially. Every sequential single-thread row (this phase,
  `--parallel 1`, a run without a ledger, a rerun) is pinned the same way, to the first worker slot's core (`sequential_core()`:
  the lowest core of `os.sched_getaffinity(0)`); multi-thread rows run unpinned.
- **Progress.** Each result line ends with ` [elapsed 3.2s, total 1m 5s]` (log only, never in a row); the run ends with
  `wall time: ...` and, with a ledger, the number of rows appended.

## Contestants
Python (child process of `run_bench.py`): `hl7lite`, `hl7lite-0.1.5`, `hl7lite-0.2.0` (pinned baselines, below),
`python-hl7`, `hl7apy`, `hl7core-py` (the Python binding of hl7core over its C ABI, `_make_hl7core_py`; in `DEFAULT_PY`;
parse = `Message.parse` on a reused `hl7core.Message`, get = `Message.find_segment` + `Message.get` over a `Message` parsed untimed, validate = `Validator.validate` over it, extract = `hl7core_bench.EqExtract`; it needs the binding importable, else `preflight`
stops the run). External runners (manifest): HAPI HL7v2 (Java 21, warm
JVM), Rust `hl7-parser`, a Go parser, the C++ split baseline, `hl7core`. A manifest entry with `planned: true` is a known name for
`--refresh`/`--contestants` with no runner yet (a run yields a `skipped` row, reason `missing_runner`, detail `planned`; not in the
default set, and `load_manifest()` does not return it). A contestant that cannot be built or run is reported as
`skipped` with a reason in `eval/benches/RESULTS_NOTES.md` (no PHI).
ISS-314 (DES-052) adds 13 externals, tokenize + extract only, tier frozen: Rust `rust-hl7-parser-0.3`, `rust-hl7-2`, `rust-rusthl7`,
`rust-er7` (bin `hl7bench-rust`) and the AGPL `rust-hl7v2`, `rust-hl7v2-parser` (bin `hl7bench-rust-agpl`, feature `agpl`); Go
`go-bugs5382-hl7`; Node `node-hl7`, `node-hl7-parser`, `node-health-level-seven-parser`; .NET `dotnet-nhapi`, `dotnet-hl7-v2`,
`dotnet-hl7-dotnetcore`. One runner per language; `--lib NAME` (NAME = the manifest name, also the `--extract-checksum` tag) selects
the library. Manifest key `requires`: repo paths the runner needs besides cmd[0] (a PATH command such as `node`); one missing gives a
`skipped` row, reason `missing_runner`. Manifest keys `reuse_parsed` (eligible for parse reuse) and `amp` (measured parse amplification), see
"Parse reuse". Per-library API and limits: `eval/benches/RESULTS_NOTES.md` "New contestants".

### hl7lite baselines (ISS-134, H5)
- Pinned: `hl7lite` = tag `hl7lite-v0.1.0` (keeps its ledger identity, so existing rows stay valid; tier `measured`),
  `hl7lite-0.1.5` = `hl7lite-v0.1.5`, `hl7lite-0.2.0` = `hl7lite-v0.2.0` (tier `frozen`: run only without a current row).
  `tools/hl7lite_ref.sh VERSION` creates/updates a detached worktree of the tag under `build/refs/`, builds its Cython
  extensions in place and prints the path (`BASELINES`, `ref_path()` in `run_bench.py`).
- Each baseline runs in its OWN child process (`run_child`): `PYTHONPATH` = that path (replacing any inherited value) and
  `HL7LITE_REF` = that path; the child asserts `hl7lite.__file__` lies under it, so the repo's `hl7lite/` is never
  imported (the parent does not import it either; `preflight` checks only numpy and lz4). Same tasks (`tokenize`,
  `extract`, `extract-np`, `full`), same maker, same row schema `hl7bench/1`. The row's `version` is
  `X.Y.Z hl7lite-vX.Y.Z <12-char commit sha>`.
- Run: `python eval/benches/run_bench.py --contestants hl7lite-0.1.5 hl7lite-0.2.0 --task tokenize extract --corpus ...`;
  default run (no `--contestants`) includes all three; add `--refresh NAME` to re-measure. The former in-process `hl7lite-repo`
  fallback is gone (B4/ISS-129: `hl7lite/` is removed from main; hl7lite runs from refs only).
- "Independent measurement": each contestant in a separate process (fresh interpreter, own peak RSS), the same corpora and
  record stream, the same machine state (run on an otherwise idle machine, same session, same `--threads`/`--budget`), and
  CPU pinning (`os.sched_setaffinity`, one core per slot) for every single-thread row (parallel or sequential); multi-thread rows
  run alone and unpinned. Ledger rows from different `harness_version`/`corpus_id` never compare.

## Operations per contestant (survey 2026-11-16, ISS-336; harness tasks per operation: .frugal/plans/bench-operations.md)

Glossary (hl7-2's own definitions, `benches/parse.rs:1-14, 47-125`):
- **parse**: text in, the library's message object out (= our `tokenize`, `tokenize/5`).
- **get**: read a field or component by path or index from an already-parsed message.
- **tree**: build the library's navigable, named or typed tree of the whole message.
- **validate**: check the message against the library's own dictionary, profile or structure rules.
- **render**: write a parsed message back to ER7 text.
- Our `extract` = parse + get + number decode. Our `records` = parse + get + time and number decode.

✓ = supported, partial = limited (see note), ✗ = not supported. Paths relative to `eval/benches/third_party`: `rv/` = `rust-vendor/`,
`nm/` = `node/node_modules/`, `nu/` = `nuget-packages/`; `sp/` = `.venv/lib/python3.12/site-packages/`.

| contestant | parse | get | tree | validate | render | other |
|---|---|---|---|---|---|---|
| hl7core (C++) | ✓ zero-copy offset index, strips BOM/MLLP framing (`core/parse/parsers/include/hl7core/parse/parsers/message.hpp:1-7,129`) | partial: segment index + field number (`message.hpp:198`), component helpers; no path strings (run: first segment of a name via `Message::find_segment` (`:167`), `Message::has_rep` (`:190`), `Message::field`, the splitters for `.1`) | ✗ flat index; typed rows and columnar batches instead (`batch.hpp`) | partial: `Validator::validate` field rules from the HAPI structures (unknown segment, required, length warning, repetitions, components, NM/SI/DT/DTM/TS/ID/IS/SN/CQ); no segment order or cardinality, no coded values | ✗ | escape decode, f32/f64 number engines, TimeParser, ParsePlanExtractor, bed rows, coding tables, C ABI |
| hl7core-py | ✓ (core: `Message.parse` on a reused handle) | partial (core, as C++: `Message.find_segment` + `Message.get` by segment index and field/repetition/component number, no path strings; `parse/2` and `get/3` semantics unchanged) | ✗ (columnar numpy views, row dicts) | partial (core `Validator.validate` field rules, counts only: `report.errors`, `report.warnings`) | ✗ | as C++, plus numpy hand-off |
| hl7lite 0.1.0 / 0.1.5 / 0.2.0 | ✓ nested lists (`sp/hl7lite/hl7_tokenizer.py:115`) | partial: `get_with_default` by index (`:145`); not run (converts types) | ✓ HierarchicalMessage + typed ORU/ADT/vitals/waveform classes (`hl7_ds.py:28,573`) | partial: domain checks | ✗ (JSON only, `hl7_io.py:379`) | Cython time parse, OBX value typing, waveform signals, pandas |
| cpp-split-baseline | ✓ split only | ✗ | ✗ | ✗ | ✗ | none (baseline) |
| rust-hl7-parser (0.2) | ✓ borrowed text + positions (`rv/hl7-parser-0.2.0/src/message.rs:14`) | ✓ query (`query.rs`); last OBX = last of its OBX list (no occurrence in its query) | partial: positioned, not named; tree timed as parse + visit (`tree/4`) | ✗ | ✗ (source text only) | timestamps, escape decode, cursor lookup |
| rust-hl7-parser-0.3 | ✓ borrowed (`message/mod.rs:34`) | ✓ `query` (`message/mod.rs:167`) | partial; tree timed as parse + visit (`tree/4`) | ✗ | partial: builder Display (`builder/segment.rs:130`) | chrono/time/jiff timestamps, escape decode, builder |
| rust-hl7-2 | ✓ normalize copy + er7 owned tree + release lookup (`rv/hl7-2-0.3.2/src/message.rs:34-60`) | ✓ `get("OBX[2]-5.2")` (`message.rs:248`) | ✓ `tree()` named nodes (`message.rs:162`) | ✓ `validate()` against v2.1-2.9 dictionaries; strict mode (README:229-262) | ✓ `to_er7` byte for byte (`message.rs:145`) | typed `decode` (derive), set/builder, ACK (`builder.rs:233`), batch split (`lib.rs:300`), vendor dictionaries, CLI |
| rust-er7 | ✓ owned tree, one String per subcomponent (`rv/er7-0.2.2/src/parse.rs:58,380-440`) | ✓ `query` (`message.rs:713`) | ✓ (owned, unnamed; tree timed as parse + visit (`tree/4`)) | ✗ "performs no validation" (README:174) | ✓ `to_er7` (`render.rs:94`) | escape decode, batch FHS/BHS, streaming reader, CLI |
| rust-rusthl7 (rust-hl7 0.5) | ✓ borrowed `&str` (`rv/rust-hl7-0.5.0/src/message.rs:19`) | ✓ `query` (`message.rs:78`) | partial: borrowed slices; tree timed as parse + visit (`tree/4`) | ✗ | partial: `as_str` returns the source (`message.rs:68`); not run (no writer) | escape decode (`escape_sequence.rs:82`) |
| rust-hl7v2 (1.5, AGPL) | ✓ owned, unescaped | partial: `get` returns one atom of the first segment (`rv/hl7v2-1.5.0/src/lib.rs:87`); not run | ✓ model; tree timed as parse + visit (`tree/4`) | ✓ `profile` feature (off in our build) (`lib.rs:104-116`); not run (owner 2026-11-16: no `profile` feature fetch; it pulls sqlx/reqwest/tokio and needs a profile YAML of our own rules) | ✓ writer (`lib.rs:92`) | ACK, MLLP, batch, streaming, JSON, normalize, redact, synthetic (feature-gated) |
| rust-hl7v2-parser (1.2, AGPL) | ✓ `parse` / `parse_mllp` / `parse_batch` (`rv/hl7v2-parser-1.2.0/src/lib.rs:61-183`) | partial: re-exported `get`, one atom (`lib.rs:38`); not run | ✓ hl7v2-model types; tree timed as parse + visit (`tree/4`) | ✗ | ✗ (writer is another crate) | MLLP, batch, file batch |
| go-esequiel378-hl7 | ✓ `ParseGeneric` (`generic.go:55`) | partial: struct-tag / schema mapping, no path get; not run (no path get) | ✓ GenericMessage (`generic.go:6-37`), visit of its components (tree timed as parse + visit (`tree/4`); tree_component_leaves: the one-line `&` split, accepted as minimal glue by the owner) | ✗ | ✗ Marshal (`encode.go`) serializes hl7-tagged structs only, not a GenericMessage | typed structs, JSON schemas, Timestamp, NTE attach, multi-message parse |
| go-bugs5382-hl7 | ✓ `builder.Message` (`Text` is a string: the runner's `[]byte`->`string` copy is timed, the library needs it, `bugs5382.go:37`) | ✓ `Get("PID.5.1")` (`client/builder/message.go:127`); last OBX via `Get("OBX")` SegmentList | ✓ node tree (lazy: split on first access, inside the timer) | partial: builder spec checks only, not on parsed messages; not run | ✓ String / ToFile (`message.go:198`); note: `String()` of an unmodified message returns its stored text without re-serializing, so its render rate is not comparable to libraries that serialize (owner 2026-11-17: kept with this note) | MLLP client/server, auto ACK, batch, charset, unescape on read, Int/Float/Date coercions |
| node-hl7 (amida) | ✓ nested arrays (`nm/hl7/index.js:4`) | ✗ | partial: `translate` to named segments; run: `parseString` + the visit of its nested arrays (tree timed as parse + visit (`tree/4`)) | ✗ | ✓ `serializeJSON` (`lib/serializer.js`) | segment definitions |
| node-hl7-parser | ✓ `parse` with grammar grouping (`nm/hl7-parser/index.js:56`) | ✗ `get(accessor)` is an empty stub (`accessors.js:19-24`); index accessors exist | ✓ nested objects, grammar parent/child (run: `parse().raw` + the visit, tree timed as parse + visit (`tree/4`)) | ✗ | partial: `collapse()` re-joins a segment or field (`accessors.js:45`); not run (no message serializer; grouping by name loses segment order) | none |
| node-health-level-seven-parser | ✓ `getHl7Model` (`src/hl7parser.ts:14`; it splits segments on `\n` only: the runner's CR->LF conversion is timed in parse/extract, the library needs it, `runner.cjs:189`) | partial: `getElementByName`; not run (first element of a name in the whole message: no last OBX, no `.1` of a field without `^`) | ✓ object model, optional definitions (tree_component_leaves: the one-line `&` split, accepted as minimal glue by the owner; tree timed as parse + visit (`tree/4`), its CR->LF included) | ✗ | ✗ `getRawHl7Message` is TODO (`hl7parser.ts:29`) | field definitions |
| dotnet-nhapi | ✓ PipeParser (generic by MSH-12) | ✓ Terser `GetSegment` + `GetField` (timed: the field model; the checksum's text: each repetition `PipeParser.Encode`, untimed, drops trailing empty repetitions) | ✓ GenericMessage (typed models need NHapi.Model.* packages); timed visit reads each primitive's `Value`, `Encode` only in the checksum | ✓ DefaultValidation / MessageValidator (returns a bool: errors = failing messages) | ✓ PipeParser.Encode (drops trailing empties; re-escapes `\X0D\` longer) | XML parser, MLLP, Escape, CommonTS; ACK via NHapiTools |
| dotnet-hl7-v2 (Efferent) | ✓ `ParseMessage` | ✓ `GetValue("PID.5.1")` for `.1` reads; whole fields (MSH-10, PV1-3, last OBX-5) `Segments(name)[i].Fields(n).UndecodedValue` (`Program.cs:378,393`) | ✓ Message/Segment/Field | partial: required-field check in `ParseMessage` (bypass flag); run: timed `new Message(text).ParseMessage(false)` (validation only inside the parse call, owner 2026-11-17; errors = failing messages) | ✓ `SerializeMessage` | ACK/NACK, MLLP, Encode/Decode, hex decode, ParseDateTime |
| dotnet-hl7-dotnetcore | ✓ | ✓ `GetValue` for `.1` reads; whole fields `Fields(n).UndecodedValue` (as HL7-V2) | ✓ | partial (as HL7-V2); run as HL7-V2 (timed `ParseMessage(false)`) | ✓ `SerializeMessage` | ACK/NACK, MLLP extract, Encode/Decode, ParseDateTime |
| java-hapi-hl7v2 (hapi-base 2.3) | ✓ PipeParser / GenericParser | ✓ Terser `getSegment` + `getField` (timed: the field model; the checksum's text: each repetition `PipeParser.encode`, untimed, drops trailing empty repetitions) | ✓ GenericMessage; timed visit reads each primitive's `getValue()`, `encode` only in the checksum | ✓ DefaultValidation + conformance validator (DefaultValidator, severities counted by its handler) | ✓ PipeParser.encode (drops trailing empties) | XML parser, MLLP, ACK, PreParser, stream iterator, CommonTS, Escape |
| python-hl7 | ✓ `parse` (`sp/hl7/parser.py:60`) | ✓ `msg['PID.F5.R1.C1']`, `extract_field` | ✓ nested containers; tree timed as parse + visit (`tree/4`) | ✗ | ✓ `str()` | escape/unescape, create_ack, MLLP client, parse_datetime, parse_batch/parse_file |
| hl7apy | ✓ `parse_message` (`sp/hl7apy/parser.py:38`; run at `validation_level=2` = TOLERANT) | ✓ attribute/path access (timed: `msg.pid.pid_3` style access; `to_er7` of the values in the checksum only) | ✓ typed model per version 2.1-2.8.2 (tree timed as `parse_message` + visit (`tree/4`); the visit reads each leaf's stored `value`; `to_er7` in the checksum only) | ✓ `Validator.validate` on the message parsed with `find_groups=True` at TOLERANT (STRICT exists, not run: owner keeps TOLERANT); message profiles (`Validator.validate` raises its first error: errors = failing messages) | ✓ `to_er7` (`core.py:712`) | MLLP server, escape |

hl7core has no tree model and no writer: its render would be `Message::body()` (the stored text), so tree and render stay unsupported (`skip_reason` `unsupported_op`, ISS-427).

## Safety
- Third-party code is untrusted: fetch and build each in its own new empty directory under `eval/benches/third_party/<name>/`
  (gitignored); never run an interpreter or build tool from inside it; scripts live elsewhere; use `python -I`.
- Use the repo `.venv` (`.venv/bin/python`). No commits. Only synthetic data unless the user supplies a path.
- Leak test: a pytest canary feeds messages with unique marker strings in every field to each Python runner and asserts the
  markers never appear in the report, stdout or stderr.

## Layout
`eval/benches/gen_corpus.py`, `eval/benches/run_bench.py` (orchestrator: runs Python contestants in-process and external runners via
subprocess, merges reports), `eval/benches/summarize.py` (writes `docs/BENCHMARKS.md` from synthetic reports),
`eval/benches/runners/{rust,go,java,cpp}/`, `eval/benches/tests/test_bench_report.py`.
