# hl7bench spec (P0b, ISS-004)

Shared contract for the corpus generator, runners and reports. PHI never enters this repo: real corpora are passed by
path on the command line by the user; reports contain only the whitelisted fields below.

## Corpus
- Text files. Segments end with `\r`; records are separated by a blank line (`\n\n`; a `\r\n\r\n` variant is also
  accepted). Trailing partial record tolerated. Generated, seeded, synthetic (`bench/gen_corpus.py`) into
  `bench/corpus/` (gitignored). One file per class: `adt`, `vitals`, `alarm`, `waveform`, `lab`, plus `mixed`.
- Targets (sizes taken from the synthetic generator, not tuned): ADT ~1 KB, vitals ~5-20 KB, alarm ~2-5 KB, waveform
  ~50-200 KB, lab ~2-5 KB. Include extras: Z-segments, escape sequences, repeated OBX analytes, empty fields.
- Message count per file chosen so each file is >= ~20 MB but total corpus <= ~200 MB.

## Tasks (every runner implements the first two; `full` is hl7lite-only for now)
- `tokenize`: split each record into segments/fields (whatever the library's parse does); no value conversion.
- `extract`: also read PID, PV1, OBR and every OBX.5 value (waveform values as numbers); accumulate checks.
- `full`: typed-record extraction (current hl7lite `hl7_data_factory` + `to_row_dicts`).
- Equivalence checks (all contestants must agree per file, else the run is flagged): `segments`, `obx`, `values`.
  `values` is defined lexically on the raw OBX.5 text so every runner can compute it identically: 0 if OBX.5 is
  empty, else 1 + (number of `~` plus number of `^` characters in it) (a waveform OBX.5 with k samples counts k;
  escape sequences such as `\S\` contain no literal separators). Values themselves are never written out.

## Runner CLI
`<runner> --task tokenize|extract (--corpus FILE | --corpus-list LISTFILE) --out report.json [--threads N]`
Method: one warm-up pass, then repeat full passes until >= 2 s of wall time and >= 3 passes; report the median pass.
Threads default to hardware concurrency for runners that support it; also run threads=1.

Orchestrator input: `run_bench.py --corpus PATH [PATH ...]` where each PATH is a file or a directory. Files outside
`bench/corpus` (the synthetic set) form ONE stream, read in the order given (directory contents in natural order;
recursively searched; `--glob` matches file names at any depth, `--no-recursive` limits to the top level; dot files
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
  There is no parallelism inside a file. A stream with fewer files than N uses min(N, files) workers; the row's
  `threads` is that effective count, and the orchestrator does not run an N>1 row for a single-file group.
- Timing: each worker sums its own timed processing durations; the pass time is the maximum over workers of that sum
  (reads and pool startup are excluded); throughput = stream bytes / pass time, msgs/s likewise. This understates idle
  time from uneven file sizes, so rows note `threads` as effective workers only.
- Per-message latencies are timed per record and kept in a compact array (float64); `messages` and `bytes` are
  totals over the whole stream; `passes`, median pass, p50/p99 as before. Warm-up pass first.
- Pass rule: repeat until >= 2 s of timed processing and >= 3 passes, except that a run stops after a pass once its
  total time reaches `--budget` seconds (at least one full pass). If a slow library hits the budget inside a pass it
  stops there and the row is flagged `msgs_subset` (as before). `passes` reports how many ran.
- Checks (`segments`, `obx`, `values`) are summed over the stream. Every runner (Python and external) also reports
  `prefix_checks{segments,obx,values}` over the prefix of the stream in file order, computed once before the timed
  passes (not timed). The prefix is deterministic and bounded so a slow library cannot spend minutes on it: the
  first records of the stream until there are 100 records or their cumulative size reaches 1,048,576 bytes (sum of
  each record's length in bytes, separators excluded), whichever comes first; the record that reaches the byte
  limit is included and at least one record is always taken. Every runner selects the same records. The
  orchestrator compares prefix_checks across contestants of a class, which lets
  contestants that only ran a time-budget prefix (python-hl7, hl7apy) be checked against everyone else.

## Report (JSON list of rows; whitelist, schema `hl7bench/1`)
`schema, contestant, version, task, class, messages, bytes, passes, seconds, msgs_per_s, mb_per_s, p50_us, p99_us,
peak_rss_kb, threads, stream_files, stream_bytes, errors, checks{segments,obx,values}, prefix_checks{segments,obx,values},
machine{cpu_model, cores, os}`.
No field values, free text, raw bytes or exception messages; `errors` is a count only.

## Rerun
`run_bench.py <same --corpus/--group> --rerun-from REPORT.json [--rerun-reasons R ...] --out OUT.json [--force-rerun]`
re-runs only combinations the old report skipped (reasons default `timeout`; choices are the skip reasons). A target is a
planned (contestant, task, label, threads) with an old skipped row for (contestant, task, class) whose `threads` equals it
(or is absent) and no old successful row for the exact combination. OUT (may equal REPORT) = old rows minus the replaced
skipped rows, plus the new rows; `.equiv.json` is recomputed over the merged rows. Rows carry `threads`, `stream_files`
and `stream_bytes`; a rerun refuses (unless `--force-rerun`) if these differ from the groups given, and notes when old
rows lack them. A skipped class label with no matching group is an error. `--plan` lists targets and the kept-row count.

## Contestants
hl7lite (current Python+Cython), python-hl7, hl7apy, HAPI HL7v2 (Java 21, warm JVM), Rust `hl7-parser`, a Go parser,
`cygnus718/HL7Parser` (C++), later `hl7core`. A contestant that cannot be built or run is reported as `skipped` with a
reason in `bench/RESULTS_NOTES.md` (no PHI).

## Safety
- Third-party code is untrusted: fetch and build each in its own new empty directory under `bench/third_party/<name>/`
  (gitignored); never run an interpreter or build tool from inside it; scripts live elsewhere; use `python -I`.
- Use the conda env `aecg`. No commits. Only synthetic data unless the user supplies a path.
- Leak test: a pytest canary feeds messages with unique marker strings in every field to each Python runner and asserts the
  markers never appear in the report, stdout or stderr.

## Layout
`bench/gen_corpus.py`, `bench/run_bench.py` (orchestrator: runs Python contestants in-process and external runners via
subprocess, merges reports), `bench/summarize.py` (writes `docs/BENCHMARKS.md` from synthetic reports),
`bench/runners/{rust,go,java,cpp}/`, `tests/test_bench_report.py`.
