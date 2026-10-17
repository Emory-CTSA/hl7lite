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
- Equivalence checks (all contestants must agree per file, else the run is flagged): `segments`, `obx`, `values`
  (count of OBX.5 value tokens). Values themselves are never written out.

## Runner CLI
`<runner> --task tokenize|extract --corpus FILE [FILE...] --out report.json [--threads N]`
Method: one warm-up pass, then repeat full passes until >= 2 s of wall time and >= 3 passes; report the median pass.
Threads default to hardware concurrency for runners that support it; also run threads=1.

## Report (JSON list of rows; whitelist, schema `hl7bench/1`)
`schema, contestant, version, task, class, messages, bytes, passes, seconds, msgs_per_s, mb_per_s, p50_us, p99_us,
peak_rss_kb, threads, errors, checks{segments,obx,values}, machine{cpu_model, cores, os}`.
No field values, free text, raw bytes or exception messages; `errors` is a count only.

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
