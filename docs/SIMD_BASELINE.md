# SIMD baseline (current code, before S2..S5)

`hl7core_simd_bench` (`-DHL7CORE_BUILD_MICROBENCH=ON`, target `hl7core_simd_bench`), release build, `-O3 -march=x86-64-v3`,
i7-11850H, TSC 2524 MHz, 1 thread, warm 4 MB working set, median of 11 reps. Values are the mean of two back-to-back runs on a
quiet machine (load < 1.1); run-to-run difference: 60 of 66 rows within 3%, worst 7.5% (record/wave_crlf). **A variant must beat
these by more than that to count (CON-009).** An earlier pair taken while other jobs ran differed by up to 200% and was discarded.

Rows: `bench/regime/variant`, tokens per pass, ns and TSC cycles per token (record: per record, time: per timestamp).
`current` = the shipped `for_each_number`; `split_ref` = scalar reference `for_each_number_split`. Separator `~` (repetition)
and `^` (component) behave the same, so only `~` is listed.

| Regime (integers) | current ns/tok | cyc | MB/s | split_ref ns/tok |
|---|---|---|---|---|
| L1 (1 digit) | 6.05 | 15.3 | 331 | 12.6 |
| L2 | 6.31 | 15.9 | 476 | 14.2 |
| L3 | 6.58 | 16.4 | 619 | 16.1 |
| L4 | 6.13 | 15.5 | 818 | 16.6 |
| L5 | 8.87 | 22.4 | 686 | 17.6 |
| L6 | 8.94 | 22.6 | 784 | 19.1 |
| L7 | 8.71 | 22.0 | 924 | 20.3 |
| L8 | 10.72 | 27.1 | 837 | 21.5 |
| mixed 1-5 | 12.47 | 31.6 | 320 | 25.5 |
| signed 1-5 | 16.25 | 41.0 | 277 | 31.8 |
| short fields (1-3 tokens of 1-3 digits) | 20.18 | 51.2 | 149 | 29.6 |

| Regime (decimals) | current ns/tok | cyc | MB/s | split_ref ns/tok |
|---|---|---|---|---|
| fixed 2 fraction digits | 22.70 | 57.2 | 287 | 29.8 |
| variable fraction | 32.80 | 83.0 | 206 | 39.8 |
| 3-12 significant digits | 42.83 | 108.2 | 229 | 53.1 |

| Other | ns | cyc | MB/s |
|---|---|---|---|
| `for_each_split` memchr, 5-60 byte pieces, 2-11 components | 11.2 | 28.5 | 463 |
| memchr, tiny 5-20 byte pieces, 2-6 components | 12.6 | 32.0 | 268 |
| memchr, long 30-60 byte pieces, 2-4 components | 11.0 | 27.9 | 1402 |
| RecordSplitter, ADT, LF (per record) | 372.6 | 943 | 3243 |
| RecordSplitter, ADT, CRLF | 373.0 | 944 | 3327 |
| RecordSplitter, waveform, LF | 270.9 | 686 | 16258 |
| RecordSplitter, waveform, CRLF | 264.1 | 669 | 16099 |
| TimeParser, 14 digits + offset | 36.3 | 91.8 | 555 |
| TimeParser, 14 digits local (America/New_York) | 78.8 | 199.6 | 190 |
| TimeParser, 14 digits + fraction + offset | 49.8 | 125.8 | 472 |

## Reading the baseline
- Integer decode is 6 ns/token for 1-4 digits, then steps to 9-11 ns for 5-8 digits (the SWAR path needs more work per token);
  a callback per token is part of that cost. Batched decode (S2) targets these rows.
- Signed integers cost 16 ns against 12.5 for mixed unsigned: the sign branch is the first thing to remove.
- Decimals cost 23-43 ns/token, 2-4x an integer: S3 must beat these to be kept.
- Splitting by memchr is 11-13 ns per piece independent of piece length: a window walk can only win on short pieces.
- Record splitting is 3.2 GB/s on ADT and 16 GB/s on waveform text: most of a pass on ADT (per record, 3-4% of the runner);
  S5 decides from these numbers.
- Time parsing is 36-80 ns per timestamp, about one per message: end-to-end negligible, as the plan expected.

## Bench fixes found while taking the baseline
- `make_time_data` retried forever on regimes the parser rejects (12-digit, 8-digit timestamps: `too_short`), which spun at 100% CPU
  after the `ts14_frac_offset` row. Those regimes are removed and the generator aborts after too many rejects.
