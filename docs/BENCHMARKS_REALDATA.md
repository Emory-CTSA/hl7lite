# Real-data benchmark results (hl7bench, P0b)

Numbers only. They come from `eval/benches/results/phi_all.2.json` (report) and `phi_all.2.md` (full tables), produced by running
`eval/benches/run_bench.py` on two user-supplied clinical streams that never entered this repository or any LLM session. The
reports hold counts, timings and enums, no field values and no file names (REQ-030, CON-006). The synthetic-corpus results
are in `docs/BENCHMARKS.md`; the harness contract is `eval/benches/SPEC.md`.

## Setup

- Machine: 11th Gen Intel i7-11850H, 8 logical cores, Linux 6.18 (WSL2), glibc 2.39.
- Streams (one stream per class, files read one at a time, one file per worker). Two stream identities appear in the
  results (stream identity recorded in the reports; see Provenance):

| class | files | size | messages | avg size | notes |
|---|--:|--:|--:|--:|---|
| adt, `*.hl7` only (clean) | 88,596 | 10,484 MB | 3,398,802 | 3.1 KB | hl7core rows |
| mixed, `*.hl7` only (clean) | 1,438 | 10,006 MB | 845,055 | 11.8 KB | hl7core rows; waveform, alarm and vitals |
| adt, earlier stream | 88,598 | 10,486 MB | 3,398,853 | 3.1 KB | competitor rows (`phi_all.2`) |
| mixed, earlier stream | 1,440 | 10,006 MB | 845,057 | 11.8 KB | competitor rows; 20,191,624 segments, 15,980,464 OBX, 1,220,428,909 OBX.5 values |

- Contestants: hl7lite 0.1.0 (Python plus Cython), python-hl7 0.4.5, hl7apy 1.3.5, HAPI HL7v2 (Java 21, generic parser,
  validation off, warm JVM), Rust `hl7-parser` 0.2.0, Go `esequiel378/hl7` 0.1.0, and `cpp-split-baseline` (g++ 13.3 -O2).
  The C++ baseline is a `string_view` split plus lexical counts, not an HL7 library: a native reference, not a competitor.
- Tasks: `tokenize` (split into segments and fields) and `extract` (also PID, PV1, OBR and every OBX.5 value, numeric values
  converted); `extract-np` is hl7lite only. Each row is one fresh process: a warm-up pass, then passes until at least 2 s
  and 3 passes, median reported, with a 60 s per-pass wall budget.
- Provenance (corrected 2026-10-21): the directory default became `--glob '*.hl7'` after non-`.hl7` files were found among the
  streams. The reports record two stream identities: 88,596 adt files and 1,438 mixed files (the `.hl7`-only stream, used by
  the hl7core runs) and 88,598 and 1,440 (two extra files per class, probably the non-`.hl7` ones, used by `phi_all.2`, the
  7-contestant run from which every competitor row in this document comes). The competitor and hl7lite rows are therefore
  NOT from the clean stream. The size difference is 0.014% (adt) and 0.002% (mixed) of bytes, so the rates and ratios here
  are unlikely to move, but this is unverified until the competitor rows are rerun on the `.hl7`-only stream. Clean-stream
  rows exist only for hl7core. A clean rerun of hl7lite and the capped competitors is pending (benchmark plan, step S5).

## Findings

All rows report 0 errors for every contestant. Equivalence agreed wherever it could be compared (details below).

Throughput in MB/s (the safer rate, see Caveats), with the ratio to hl7lite at the same thread count:

| task / class | threads | hl7lite | C++ split | Go | Rust | HAPI | python-hl7 | hl7apy |
|---|--:|--:|--:|--:|--:|--:|--:|--:|
| tokenize / adt | 1 | 28.0 | 472 (16.9x) | 11.1 (0.40x) | 10.6 (0.38x) | 10.5 (0.37x) | 1.23 (0.044x) | 0.06 |
| tokenize / adt | 8 | 179 | 3,247 (18.1x) | 30.6 (0.17x) | 70.3 (0.39x) | 69.3 (0.39x) | 7.2 (0.040x) | 0.33 |
| tokenize / mixed | 1 | 88.5 | 571 (6.5x) | 43.1 (0.49x) | 20.1 (0.23x) | 0.53 (0.006x) | 1.93 (0.022x) | 0.06 |
| tokenize / mixed | 8 | 531 | 3,705 (7.0x) | 244 (0.46x) | 141 (0.27x) | 3.97 (0.007x) | 10.7 (0.020x) | 0.35 |
| extract / adt | 1 | 25.3 | 435 (17.2x) | 10.9 (0.43x) | 10.6 (0.42x) | 9.4 (0.37x) | 1.27 (0.050x) | 0.06 |
| extract / adt | 8 | 158 | 2,968 (18.8x) | 31.6 (0.20x) | 69.7 (0.44x) | 58.2 (0.37x) | 7.1 (0.045x) | 0.33 |
| extract / mixed | 1 | 27.1 | 218 (8.0x) | 32.5 (1.20x) | 18.9 (0.70x) | 0.53 (0.020x) | 1.73 (0.064x) | 0.05 |
| extract / mixed | 8 | 155 | 1,371 (8.8x) | 230 (1.48x) | 134 (0.86x) | 4.05 (0.026x) | 9.6 (0.062x) | 0.27 |

hl7lite itself, messages per second and per-message latency (single thread): tokenize / adt 9,390 msg/s (p50 98.8 us, p99
249 us); tokenize / mixed 13,449 msg/s (p50 42.9 us, p99 471 us); extract / adt 8,466 msg/s; extract / mixed 5,103 msg/s
(p50 65.4 us, p99 2,066 us).

1. **hl7lite is the fastest real HL7 library tested on ADT** (2.3x to 2.5x the next best, depending on task and threads) and on
   mixed tokenize; only Go beats it on mixed extract (1.2x at 1 thread, 1.5x at 8). Rust, HAPI and Go are 0.2x to 0.5x of
   hl7lite on ADT. python-hl7 and hl7apy are 16x to 1,000x slower than hl7lite and are not viable at this volume.
2. **The unoptimized C++ split reaches 17x to 19x on ADT and 6.5x to 9x on mixed** over hl7lite, at 1 and at 8 threads,
   with about 3x less peak memory per worker on ADT (63 MB against 190 MB at 1 thread; both include the loaded file).
   Because it only splits and counts, a parser that also converts values will land below it. REQ-034's bar of 5x on
   mixed `extract` at 1 thread is about 135 MB/s, which is 62 percent of the baseline's 218 MB/s on the real mixed
   stream: reachable, with little slack, so the tokenizer and sample decode must run close to split speed. On ADT the
   same bar (about 126 MB/s) is 29 percent of the baseline's 435 MB/s.
3. **hl7lite scales close to linearly across files** (28.0 to 179 MB/s for tokenize / adt, 6.4x on 8 threads; mixed 6.0x;
   extract 6.3x and 5.7x). Rust scales 6.6x to 7.0x. Go scales 2.8x on ADT (the 1 MiB per-message scanner buffer, see
   Caveats) and 5.7x on mixed. HAPI scales 6.4x on ADT and 7.5x on mixed, where its single-thread run is dominated by
   long-tail latency (p99 above 68 ms).
4. **`extract-np` (numpy conversion of numeric OBX.5) gives no gain**: 25.27 against 25.26 MB/s on ADT and 24.64 against
   27.09 on mixed at 1 thread (9 percent slower), 146 against 155 MB/s on mixed at 8 threads. Per-sample Python overhead,
   not float conversion, dominates, which is the case for moving sample decoding into the C++ core.
5. **Memory** (peak RSS includes the in-memory file; for 8 threads it is the parent plus the largest worker): Rust is the
   leanest at 24 MB (ADT) to 57 MB (mixed) for 1 thread; hl7lite 190 to 236 MB at 1 thread and up to 786 MB at 8 threads on
   mixed; Go 162 to 168 MB; HAPI 784 to 909 MB (JVM) at 1 thread and up to 3.7 GB at 8; hl7apy and python-hl7 stay near
   190 MB because they process only a short prefix.

## What this means for the rewrite

- The go/no-go for building `hl7core` holds: the best existing library on these data is hl7lite, and the native split
  reference is an order of magnitude ahead, so the C++ core can improve substantially and no adoptable C/C++ library exists.
- REQ-034 ("at least 5x on adt, vitals, alarm, lab and mixed and 4x on waveform, at least 2x the fastest third-party
  library, at 1 thread, extract task") has a real-data baseline now: hl7lite extract is 25.3 MB/s (ADT) and 27.1 MB/s
  (mixed), so the bars are about 126 and 135 MB/s. The fastest third-party extract rates are 10.9 MB/s (Go, ADT) and
  32.5 MB/s (Go, mixed), so the 2x-third-party bar (22 and 65 MB/s) is not the binding one; the 5x bar is. The split
  baseline's 435 and 218 MB/s show the bars are achievable, tightly on mixed. The item is unchanged; the synthetic corpus
  named in its acceptance still applies.
- Throughput per thread scales near-linearly across files, so the design keeps the per-thread `Parser` and immutable
  `Site` (REQ-033) and parallelism at file or batch level.

## Equivalence and correctness

- Cross-contestant checks on full-file rows (rows flagged `msgs_subset` excluded): 6 of 6 multi-contestant groups agree,
  all on the mixed stream (tokenize and extract: segments 20,191,624, OBX 15,980,464, values 1,220,428,909). ADT had a full-file
  row only for C++ at 8 threads, so ADT is compared by the prefix check instead.
- Prefix checks (first 100 records or 1 MiB): 6 of 6 (task, class) pairs agree across all seven contestants that ran them
  (ADT 2,216 segments, 0 OBX; mixed 2,847 segments, 2,363 OBX, 107,261 values).
- No row has errors (`error_positions` empty everywhere), including hl7lite and Rust, which had reported failures
  on the earlier contaminated run.

## Caveats

- Nearly every row is a time-budget prefix (`msgs_subset`, 60 s per pass): only C++ on mixed (1 and 8 threads), C++ on ADT at 8 threads and
  Go on mixed at 8 threads finished a full pass. A row's rate covers only the part of the stream it reached, so rows of
  different contestants cover different slices (for example hl7lite 8-thread tokenize / adt covers about 1.9 M of 3.4 M
  messages, Rust about 1.4 M). They are comparable only if the data is homogeneous within a class; MB/s is the safer rate
  than msg/s.
- The C++ rows are not parsers and do less work than any library row, so their ratios are an upper reference, not an
  achievable target.
- Rust, Go and HAPI use their own segment and field models and normalise separators, so their `extract` work differs from
  hl7lite's (`eval/benches/RESULTS_NOTES.md`). Go allocates a 1 MiB scanner buffer per message, which depresses its ADT numbers;
  its poor multi-thread scaling on ADT is not profiled.
- Peak RSS is not a per-parser memory cost (it includes the file and, for 8 threads, the parent).
- Single machine, WSL2, one run per row (passes within a run are medians, runs are not repeated); treat differences under
  about 10 percent as noise.

## hl7core on real data (to run by the data owner)

Run on your own streams; nothing leaves your machine and reports are numbers only.

```
cmake --preset release && cmake --build build/release --target hl7core_runner
python eval/benches/run_bench.py --plan --group adt ADT_DIR --group mixed MIXED_DIR --contestants hl7core hl7lite
python eval/benches/run_bench.py --task tokenize extract --budget 600 --group adt ADT_DIR --group mixed MIXED_DIR --contestants hl7core hl7lite
python eval/benches/summarize.py --real --out eval/benches/results/phi_summary.md
```

Rows append to `eval/benches/results/phi_ledger.jsonl` (git-ignored; numbers only). A rerun supersedes older rows for the same
stream; `--resume` runs only missing combinations and `--refresh CONTESTANT...` reruns chosen ones. Slow contestants
(hl7apy, python-hl7, HAPI) run a prefix of at least 50 MB and at least one file per thread; their rows carry `capped_bytes`.
`eval/benches/import_reports.py --verified` marks rows from a stream you have checked as the clean `.hl7`-only one; `--note`
records a near match (for example `near: +2 files`). The older real-data reports were imported (`corpus_verified` false
except the clean-stream hl7core rows) and archived in `eval/benches/results/phi_archive.tar.gz` (git-ignored). A clean rerun of
the competitors on the `.hl7`-only stream, with `--contestants hl7lite python-hl7 hl7apy java-hapi-hl7v2 rust-hl7-parser go-esequiel378-hl7 cpp-split-baseline`, will supersede the near rows.

Compare against hl7lite extract at 1 thread (25.3 MB/s on ADT, 27.1 MB/s on mixed). The REQ-034 bars (5x) are about 126 MB/s on ADT and 135 MB/s on mixed.

| group | hl7core extract MB/s | hl7lite extract MB/s | ratio |
|---|---|---|---|
| adt | to be filled from the user's run | | |
| mixed | to be filled from the user's run | | |

### ADT feed counts (ISS-558, to run by the data owner)

Counts for the ADT store defaults (`adt_closed_window_ns`, the merge-group cap of ISS-552): the A03 -> A13 delay per visit,
merges per day by event, and the time from a merge to the last message that still names the prior ID. The output is counts
only (no ID, name, message text or hash; dates only as the first and last MSH-7 day), so it can be pasted into a session.

```
cmake --build build
python eval/stats/adt_feed_counts.py --site profiles/sites/emory.profile.json ADT_DIR [ADT_FILE...] [--zone ZONE] [--glob '*.hl7'] [--json]
```

The paths are one ordered feed (directories recursive, files in name order), read one file at a time; hl7core comes from
`build/python` unless it is installed or on `PYTHONPATH` (`--build TREE` picks another tree). `--zone` replaces the site zone
for MSH-7 and the calendar days. The script's docstring defines each count; the synthetic check is
`eval/tests/python/test_adt_feed_counts.py`.
