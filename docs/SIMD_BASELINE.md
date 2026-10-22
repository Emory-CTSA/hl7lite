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

## S2 results (DES-024: 32-byte window, shape dispatch, batched integer conversion)

ns/token, separator `~`, warm 4 MB, mean of two runs on a host with load about 1.1 (pairs within 3%). Before = HEAD
`for_each_number`, after = S2, both through the S1 bench source (so the code around the call is identical); the SSE2
columns are the same source built with `-march=x86-64` (16-byte window only). The S2 bench (`--filter=number`, rows
`w16`, `w32`, `bulk_w32`, `current`, `split_ref`) also has the new regimes below, where before = its `w16` row.

| Regime | AVX2 before | after | change | SSE2 before | after | change |
|---|---|---|---|---|---|---|
| int_L1 | 6.09 | 2.51 | -59% | 7.03 | 6.43 | -9% |
| int_L2 | 6.36 | 2.97 | -53% | 6.61 | 6.80 | +3% |
| int_L3 | 6.54 | 2.97 | -55% | 6.75 | 6.92 | +2% |
| int_L4 | 6.15 | 4.46 | -28% | 6.61 | 6.71 | +2% |
| int_L5 | 8.83 | 4.44 | -50% | 9.03 | 9.24 | +2% |
| int_L6 | 8.88 | 4.44 | -50% | 9.07 | 9.23 | +2% |
| int_L7 | 8.72 | 4.26 | -51% | 8.97 | 9.06 | +1% |
| int_L8 | 10.69 | 6.62 | -38% | 10.88 | 10.89 | +0% |
| int_mixed1-5 | 12.52 | 5.05 | -60% | 13.04 | 12.93 | -1% |
| int_signed1-5 | 16.27 | 5.25 | -68% | 16.66 | 17.16 | +3% |
| dec_fixed2 | 22.87 | 21.09 | -8% | 23.18 | 22.48 | -3% |
| dec_varfrac | 33.14 | 32.09 | -3% | 33.91 | 33.28 | -2% |
| dec_sig3-12 | 43.03 | 42.05 | -2% | 44.13 | 44.22 | +0% |
| short_fields | 20.34 | 19.81 | -3% | 21.29 | 20.35 | -4% |
| int_neg_L4 (`-ddd`, new) | 8.27 (w16) | 4.46 | -46% | | | |
| int_shape_chg (L2/L6 runs of 24, new) | 8.56 (w16) | 4.00 | -53% | | | |
| mixed_shapes (8-64 token blocks: L2, d.dd, -ddd, L6; new) | 9.33 (w16) | 6.99 | -25% | | | |

- `bulk_w32` (`decode_numbers` into an array, then a 4-accumulator sum) is 3-10% slower than the callback in this bench
  (the sum is a second pass); its value is the API (column writes, no callback), not speed here.
- The integer floor is now about 6 TSC cycles/token on L1-L3 with a serial `acc += v` consumer (4-cycle add chain).
- SSE2-only builds: -9% to +3%, near the noise band; the 16-byte path's code is unchanged apart from inlining.
- Dropped variants and their numbers: `docs/DESIGN.md`, DES-024.

## Bench fixes found while taking the baseline
- `make_time_data` retried forever on regimes the parser rejects (12-digit, 8-digit timestamps: `too_short`), which spun at 100% CPU
  after the `ts14_frac_offset` row. Those regimes are removed and the generator aborts after too many rejects.
