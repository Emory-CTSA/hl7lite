# SIMD baseline (current code, before S2..S5)

`hl7core_simd_bench` (`-DHL7CORE_BUILD_MICROBENCH=ON`, target `hl7core_simd_bench`), release build, `-O3 -march=x86-64-v3`,
i7-11850H, TSC 2524 MHz, 1 thread, warm 4 MB working set, median of 11 reps. Values are the mean of two back-to-back runs on a
quiet machine (load < 1.1); run-to-run difference: 60 of 66 rows within 3%, worst 7.5% (record/wave_crlf). **A variant must beat
these by more than that to count (CON-009).** An earlier pair taken while other jobs ran differed by up to 200% and was discarded.

Rows: `eval/benches/regime/variant`, tokens per pass, ns and TSC cycles per token (record: per record, time: per timestamp).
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

## S2b results (DES-026: shape-locked group kernels, AVX2)
Same method as S2 (`--filter=number --no-cold`, `build/release`, two back-to-back runs, mean; load < 1.1). ns/token; `w32` is the
S2 window path (no lock), `lock4` the 4-token locked kernel for all L, `lock8` adds the 8-wide narrow kernel for L <= 4
(`current` = lock8). Run-to-run: all rows within 5% except mixed_shapes (one run 6.0, the other 8.4 on lock8) and one
`bulk_lock4` dec_varfrac outlier (33 vs 45), which are excluded.

| Regime | w32 (S2) | lock4 | lock8 = current | current vs w32 | lock8 vs lock4 |
|---|---|---|---|---|---|
| L1 | 2.51 | 2.03 | 1.85 | -26% | -9% |
| L2 | 3.01 | 2.05 | 1.90 | -37% | -7% |
| L3 | 2.98 | 2.04 | 1.89 | -37% | -7% |
| L4 | 4.46 | 2.08 | 1.98 | -56% | -5% |
| L5 | 4.47 | 2.12 | 2.10 | -53% | 0 |
| L6 | 4.49 | 2.14 | 2.10 | -53% | 0 |
| L7 | 4.30 | 2.13 | 2.13 | -50% | 0 |
| L8 | 6.71 | 2.08 | 2.14 | -68% | 0 |
| neg_L4 | 4.44 | 2.05 | 1.97 | -56% | -4% |
| shape_chg (L2/L6 runs of 24) | 4.00 | 2.88 | 2.87 | -28% | 0 |
| int_chg8-64 | 4.94 | 3.39 | 3.51 | -29% | +4% |
| L4_bad1 (1 bad token per field) | 4.62 | 2.30 | 2.29 | -50% | 0 |
| L6_f4-8 (4-8 tokens per field) | 10.54 | 9.11 | 9.16 | -13% | 0 |
| mixed 1-5, signed 1-5 (no lock) | 5.21 / 5.45 | 5.28 / 5.49 | 5.26 / 5.44 | +1% / 0 | 0 |
| decimals, short_fields | | | | within noise | |

- L4-L8 target (about 3 ns, the S2 L3 level) is beaten: 2.0-2.1 ns. The 8-wide kernel wins 5-9% on L1-L4 (above the 3%
  noise), and equals lock4 elsewhere (L5-L8 use the 4-token kernel in both). Both are kept.
- `bulk_lock8` (`decode_numbers`): L1 1.33, L4 1.38, L8 1.81 ns/token.
- Not helped by the lock: mixed and signed integers (lengths vary, no shape), decimals, short fields.
- **Regime losing to w16 (CON-009): int_L3_f4-8 (4-8 tokens of 3 digits per field, 16-40 bytes)**: w16 10.3, w32/lock 11.2-11.3
  ns (+9%). Reviewed with a field-size sweep (`fld_L{1,3,6}_n{1..32}`: N tokens per field, cycles per field below) and
  `perf`. Result: not a kernel loss. No field here reaches 32 bytes, and fields under 16 bytes all run the identical scalar
  function. Conclusions: (1) in this regime about half the tokens are scalar (L3 f4-8: 50% general path, 50% one 16-byte
  window per field; fields of 4 tokens are 15 bytes, below any window); (2) the callback variants differ by up to 10-17% on
  the same code (e.g. L3 N=4, 15 bytes, scalar path in all: w16 89, w32 81, lock8 90 cycles/field; alignment-forced build
  85/98/98), because each `walk_sum<W>` inlines the walk and the bench consumer `acc += v` lives in memory (add + store
  chain on 12-19% of samples); (3) the bulk (array sink) variants of the same instantiations agree within 3% (N=4: 106, 107,
  108), so the spread is consumer/instantiation code generation, not the number kernels. Also fixed on the way: `swar_int`
  was left out of line in the larger instantiation (now `HL7CORE_HOT`). Real costs found: general scalar path 14-28 cycles per
  token (L1 15, L3 18, L6 26) plus about 20 per field; bulk API costs 15-20 cycles per field more than the callback on fields
  of 1-4 tokens (N=2: 65 vs 45-54). Both are S3a targets.

## T0: string-to-int conversion, scalar SWAR vs lookup tables vs SIMD reduction (plan velvety-petting-dream, ISS-040)
Rows `ints/...` in `hl7core_simd_bench`; the tables below are generated by `eval/perf/ints_report.py` from five runs of
`setarch -R hl7core_simd_bench --cpu=2 --filter=ints/ --no-cold` (pinned to one logical CPU, new power mode). **All numbers are TSC
cycles per token (the second table of each group: per digit, sign excluded); each cell is the minimum over the five runs.** Run-to-run spread
of the cell values: median 0.2%, 90th percentile 0.7%, worst 8.1% (`simd_l8`, 2 digits; the next 6.7%). Bold = best candidate in the
row. `len_only` is the loop floor (it is inside every other scalar column: token load, sign skip, store); `umap` is a floor, not a
candidate. The SIMD columns have no per-token loop (8 tokens per iteration) and take only unsigned uniform-shape arrays; the scalar columns
also skip a sign per token. Every variant is checked against a naive reference in all length modes, the validating variants also against a
bad byte at every position of 1-10 digit tokens, before timing.

Length modes (what hands the token length to the converter):
- **given (`+k`)**: offset and length come from an array, iterations are independent: conversion throughput. This is what a shape-locked
  array (constant L) or a mask walk delivers, and all uniform tables use it (uniform shapes need no per-token length).
- **window mask (`+w`)**: the 32-byte separator mask of the next window walked with `tzcnt`/`blsr`, as `number_window32` does.
- **SIMD compare chain (no suffix)**: a 16-byte compare + `movemask` + `tzcnt` per token advancing the pointer (a latency chain).
- `+p`/`+kp`: plus one cache line of a 40 KB array touched per token (L1 pressure; the tables compete for L1).

Variants. Scalar, no validity: `swar_nov` (length branches `<=4`/`<=8`/`>8`), `swar8_flat` (one 8-digit SWAR for any length),
`swar8_nx` (also without the redundant `'0'` xor), `swar8_hd` (`swar8_nx` plus scalar arithmetic for the 1-2 head digits of a 9-10 digit
token), `swar4x2` (two independent 4-digit halves), `t4_swar` (leading 4 digits from the table, trailing 4 by SWAR), `lut_t4`
(two lookups in a 65536 x u16 table, 128 KB, `pext` key), `lut_t3` (pair + two triples, 256 B + 8 KB), `lut_t2` (four pair lookups,
256 B), `lut_p5x2` (5-digit group as pair x 1000 + triple; 10 digits as two halves), `umap` (`std::unordered_map` per 4 digits).
Scalar with validity: `swar_valid` (shipped `detail::swar_int`, branchy; the flag is folded into the value like the others; `swar_int_nochk` is the same function with its validity result discarded), `swar8_nx_v`, `swar8_hd_v`, `lut_t4_v` (branch-free; an
invalid token yields 0xFFFFFFFF; the digit test is the `swar_int` one on the token's own bytes). SIMD (locked arrays, uniform N digits,
one separator, with the layout test of the locked kernels, 8 tokens per output vector; setups `uN` unsigned, `nN` every token `-` (constant sign), `pN` every token `+` or `-` (fixed width)): `simd_l8` (N <= 4: lock8 layout, 8 tokens in
32-bit lanes, two reduction steps, no combine); N >= 5 reduces two registers of 4 tokens in 32-bit lanes to (high 4, low 4 digits) and
combines: `simd_d0` (64-bit multiply/add per register as in the double kernels, blend, `vpermd`), `simd_d1` (`packus_epi32`,
`madd_epi16(10000,1)`, `permute4x64`), `simd_d1b` (two `shuffle_ps`, `mullo_epi32`, add, `permute4x64`).

**Locked uniform arrays (unsigned), validated: scalar vs SIMD reduction, cycles per token; rows = digits, sign excluded** (simd_l8 = 8 tokens in 32-bit lanes, token length <= 4 including a sign; simd_d0/d1/d1b = the three combines for longer tokens; all include the layout test)

| digits | swar_valid | swar8_hd_v | lut_t4_v | simd_l8 | simd_d0 | simd_d1 | simd_d1b |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | 14.7 | 15.8 | 20.7 | **0.7** | - | - | - |
| 2 | 14.6 | 15.7 | 20.7 | **0.7** | - | - | - |
| 3 | 14.4 | 15.6 | 20.8 | **0.8** | - | - | - |
| 4 | 12.6 | 15.6 | 20.7 | **1.0** | - | - | - |
| 5 | 17.3 | 15.6 | 20.7 | - | 1.4 | **1.1** | 1.2 |
| 6 | 17.3 | 15.6 | 20.8 | - | 1.4 | **1.2** | 1.3 |
| 7 | 17.0 | 15.4 | 20.6 | - | 1.4 | **1.2** | 1.4 |
| 8 | 17.3 | 15.7 | 20.9 | - | 2.1 | **1.9** | 2.1 |

**Same, cycles per digit**

| digits | swar_valid | swar8_hd_v | lut_t4_v | simd_l8 | simd_d0 | simd_d1 | simd_d1b |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | 14.670 | 15.750 | 20.700 | **0.650** | - | - | - |
| 2 | 7.285 | 7.860 | 10.370 | **0.370** | - | - | - |
| 3 | 4.810 | 5.200 | 6.923 | **0.270** | - | - | - |
| 4 | 3.138 | 3.897 | 5.170 | **0.258** | - | - | - |
| 5 | 3.456 | 3.126 | 4.138 | - | 0.284 | **0.216** | 0.246 |
| 6 | 2.887 | 2.607 | 3.468 | - | 0.232 | **0.198** | 0.218 |
| 7 | 2.433 | 2.197 | 2.939 | - | 0.207 | **0.167** | 0.201 |
| 8 | 2.164 | 1.958 | 2.610 | - | 0.269 | **0.241** | 0.269 |

**Speedup of each SIMD column over the best validating scalar column of the row**

| digits | swar_valid | swar8_hd_v | lut_t4_v | simd_l8 | simd_d0 | simd_d1 | simd_d1b |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | - | - | - | 22.6x | - | - | - |
| 2 | - | - | - | 19.7x | - | - | - |
| 3 | - | - | - | 17.8x | - | - | - |
| 4 | - | - | - | 12.2x | - | - | - |
| 5 | - | - | - | - | 11.0x | 14.5x | 12.7x |
| 6 | - | - | - | - | 11.3x | 13.1x | 11.9x |
| 7 | - | - | - | - | 10.6x | 13.1x | 10.9x |
| 8 | - | - | - | - | 7.3x | 8.1x | 7.3x |


**Locked arrays, every token '-' (constant sign), validated: scalar vs SIMD reduction, cycles per token; rows = digits, sign excluded** (simd_l8 = 8 tokens in 32-bit lanes, token length <= 4 including a sign; simd_d0/d1/d1b = the three combines for longer tokens; all include the layout test)

| digits | swar_valid | swar8_hd_v | lut_t4_v | simd_l8 | simd_d0 | simd_d1 | simd_d1b |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | 14.5 | 15.7 | 20.6 | **0.8** | - | - | - |
| 2 | 14.5 | 15.7 | 20.7 | **0.9** | - | - | - |
| 3 | 14.5 | 15.6 | 20.7 | **1.0** | - | - | - |
| 4 | 12.6 | 15.6 | 20.8 | - | 1.5 | **1.2** | 1.4 |
| 5 | 17.3 | 15.7 | 20.8 | - | 1.5 | **1.3** | 1.4 |
| 6 | 17.2 | 15.6 | 20.8 | - | 1.5 | **1.4** | 1.5 |
| 7 | 17.2 | 15.6 | 20.9 | - | 2.2 | **2.1** | 2.2 |

**Same, cycles per digit**

| digits | swar_valid | swar8_hd_v | lut_t4_v | simd_l8 | simd_d0 | simd_d1 | simd_d1b |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | 14.530 | 15.730 | 20.550 | **0.770** | - | - | - |
| 2 | 7.260 | 7.835 | 10.335 | **0.445** | - | - | - |
| 3 | 4.833 | 5.210 | 6.890 | **0.347** | - | - | - |
| 4 | 3.140 | 3.902 | 5.210 | - | 0.367 | **0.305** | 0.340 |
| 5 | 3.456 | 3.132 | 4.168 | - | 0.300 | **0.254** | 0.278 |
| 6 | 2.870 | 2.593 | 3.472 | - | 0.255 | **0.237** | 0.248 |
| 7 | 2.464 | 2.233 | 2.987 | - | 0.319 | **0.294** | 0.316 |

**Speedup of each SIMD column over the best validating scalar column of the row**

| digits | swar_valid | swar8_hd_v | lut_t4_v | simd_l8 | simd_d0 | simd_d1 | simd_d1b |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | - | - | - | 18.9x | - | - | - |
| 2 | - | - | - | 16.3x | - | - | - |
| 3 | - | - | - | 13.9x | - | - | - |
| 4 | - | - | - | - | 8.5x | 10.3x | 9.2x |
| 5 | - | - | - | - | 10.4x | 12.3x | 11.3x |
| 6 | - | - | - | - | 10.2x | 11.0x | 10.4x |
| 7 | - | - | - | - | 7.0x | 7.6x | 7.1x |


**Locked arrays, every token '+' or '-' (fixed width, per-token sign), validated: scalar vs SIMD reduction, cycles per token; rows = digits, sign excluded** (simd_l8 = 8 tokens in 32-bit lanes, token length <= 4 including a sign; simd_d0/d1/d1b = the three combines for longer tokens; all include the layout test)

| digits | swar_valid | swar8_hd_v | lut_t4_v | simd_l8 | simd_d0 | simd_d1 | simd_d1b |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | 14.6 | 15.7 | 20.7 | **0.9** | - | - | - |
| 2 | 14.5 | 15.6 | 20.7 | **0.9** | - | - | - |
| 3 | 14.5 | 15.6 | 20.8 | **1.4** | - | - | - |
| 4 | 12.6 | 15.6 | 20.9 | - | 2.2 | **1.8** | 1.9 |
| 5 | 17.2 | 15.6 | 20.8 | - | 2.1 | **1.8** | 2.0 |
| 6 | 17.3 | 15.7 | 20.9 | - | 2.1 | **1.9** | 1.9 |
| 7 | 17.2 | 15.6 | 20.8 | - | 3.5 | **3.1** | 3.4 |

**Same, cycles per digit**

| digits | swar_valid | swar8_hd_v | lut_t4_v | simd_l8 | simd_d0 | simd_d1 | simd_d1b |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | 14.580 | 15.690 | 20.660 | **0.920** | - | - | - |
| 2 | 7.230 | 7.805 | 10.365 | **0.450** | - | - | - |
| 3 | 4.827 | 5.197 | 6.947 | **0.467** | - | - | - |
| 4 | 3.158 | 3.900 | 5.215 | - | 0.547 | **0.448** | 0.482 |
| 5 | 3.442 | 3.124 | 4.160 | - | 0.430 | **0.364** | 0.392 |
| 6 | 2.887 | 2.610 | 3.483 | - | 0.357 | **0.308** | 0.323 |
| 7 | 2.457 | 2.234 | 2.964 | - | 0.503 | **0.443** | 0.481 |

**Speedup of each SIMD column over the best validating scalar column of the row**

| digits | swar_valid | swar8_hd_v | lut_t4_v | simd_l8 | simd_d0 | simd_d1 | simd_d1b |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | - | - | - | 15.8x | - | - | - |
| 2 | - | - | - | 16.1x | - | - | - |
| 3 | - | - | - | 10.3x | - | - | - |
| 4 | - | - | - | - | 5.8x | 7.1x | 6.5x |
| 5 | - | - | - | - | 7.3x | 8.6x | 8.0x |
| 6 | - | - | - | - | 7.3x | 8.5x | 8.1x |
| 7 | - | - | - | - | 4.4x | 5.0x | 4.6x |


**16-bit output, unsigned (uint16 / int16): cycles per token; rows = digits, sign excluded** (values <= 32767 so every token is in range; scalar columns convert with validity, range-test and store densely; simd16s/simd16u = two 8-token conversions, range check, pack, 16 values per store, layout test included; simd16u only for non-negative data)

| digits | swar_valid_16 | swar8_hd_v_16 | lut_t4_v_16 | simd16s | simd16u |
|---|---:|---:|---:|---:|---:|
| 1 | 13.8 | 23.1 | 20.6 | 0.8 | **0.8** |
| 2 | 13.7 | 23.0 | 21.2 | 0.9 | **0.8** |
| 3 | 13.7 | 23.0 | 21.9 | 0.9 | **0.8** |
| 4 | 11.8 | 23.0 | 22.1 | 1.2 | **1.1** |
| 5 | 18.3 | 22.9 | 22.0 | 1.4 | **1.4** |

**Same, cycles per digit**

| digits | swar_valid_16 | swar8_hd_v_16 | lut_t4_v_16 | simd16s | simd16u |
|---|---:|---:|---:|---:|---:|
| 1 | 13.760 | 23.090 | 20.580 | 0.840 | **0.770** |
| 2 | 6.865 | 11.505 | 10.610 | 0.435 | **0.390** |
| 3 | 4.557 | 7.667 | 7.307 | 0.293 | **0.273** |
| 4 | 2.945 | 5.747 | 5.525 | 0.297 | **0.275** |
| 5 | 3.660 | 4.584 | 4.404 | 0.290 | **0.276** |

**Speedup of the SIMD columns over the best scalar column of the row**

| digits | swar_valid_16 | swar8_hd_v_16 | lut_t4_v_16 | simd16s | simd16u |
|---|---:|---:|---:|---:|---:|
| 1 | - | - | - | 16.4x | 17.9x |
| 2 | - | - | - | 15.8x | 17.6x |
| 3 | - | - | - | 15.5x | 16.7x |
| 4 | - | - | - | 9.9x | 10.7x |
| 5 | - | - | - | 12.6x | 13.3x |


**16-bit output, every token '-' (int16): cycles per token; rows = digits, sign excluded** (values <= 32767 so every token is in range; scalar columns convert with validity, range-test and store densely; simd16s/simd16u = two 8-token conversions, range check, pack, 16 values per store, layout test included; simd16u only for non-negative data)

| digits | swar_valid_16 | swar8_hd_v_16 | lut_t4_v_16 | simd16s | simd16u |
|---|---:|---:|---:|---:|---:|
| 1 | 14.3 | 23.4 | 20.8 | **1.0** | - |
| 2 | 14.3 | 23.4 | 21.5 | **1.0** | - |
| 3 | 14.3 | 23.3 | 22.3 | **1.3** | - |
| 4 | 12.2 | 23.4 | 22.5 | **1.6** | - |
| 5 | 18.3 | 23.3 | 22.4 | **1.6** | - |

**Same, cycles per digit**

| digits | swar_valid_16 | swar8_hd_v_16 | lut_t4_v_16 | simd16s | simd16u |
|---|---:|---:|---:|---:|---:|
| 1 | 14.270 | 23.400 | 20.820 | **1.010** | - |
| 2 | 7.130 | 11.700 | 10.740 | **0.505** | - |
| 3 | 4.763 | 7.777 | 7.420 | **0.447** | - |
| 4 | 3.055 | 5.840 | 5.620 | **0.403** | - |
| 5 | 3.666 | 4.662 | 4.482 | **0.328** | - |

**Speedup of the SIMD columns over the best scalar column of the row**

| digits | swar_valid_16 | swar8_hd_v_16 | lut_t4_v_16 | simd16s | simd16u |
|---|---:|---:|---:|---:|---:|
| 1 | - | - | - | 14.1x | - |
| 2 | - | - | - | 14.1x | - |
| 3 | - | - | - | 10.7x | - |
| 4 | - | - | - | 7.6x | - |
| 5 | - | - | - | 11.2x | - |


**16-bit output, '+' or '-' per token (int16): cycles per token; rows = digits, sign excluded** (values <= 32767 so every token is in range; scalar columns convert with validity, range-test and store densely; simd16s/simd16u = two 8-token conversions, range check, pack, 16 values per store, layout test included; simd16u only for non-negative data)

| digits | swar_valid_16 | swar8_hd_v_16 | lut_t4_v_16 | simd16s | simd16u |
|---|---:|---:|---:|---:|---:|
| 1 | 24.3 | 25.8 | 35.0 | **1.3** | - |
| 2 | 24.2 | 25.7 | 34.9 | **1.2** | - |
| 3 | 24.2 | 25.7 | 35.0 | **1.8** | - |
| 4 | 22.5 | 25.8 | 35.0 | **2.2** | - |
| 5 | 18.4 | 25.7 | 35.0 | **2.3** | - |

**Same, cycles per digit**

| digits | swar_valid_16 | swar8_hd_v_16 | lut_t4_v_16 | simd16s | simd16u |
|---|---:|---:|---:|---:|---:|
| 1 | 24.300 | 25.790 | 34.990 | **1.260** | - |
| 2 | 12.115 | 12.850 | 17.460 | **0.615** | - |
| 3 | 8.077 | 8.580 | 11.660 | **0.610** | - |
| 4 | 5.633 | 6.438 | 8.742 | **0.557** | - |
| 5 | 3.672 | 5.142 | 6.992 | **0.458** | - |

**Speedup of the SIMD columns over the best scalar column of the row**

| digits | swar_valid_16 | swar8_hd_v_16 | lut_t4_v_16 | simd16s | simd16u |
|---|---:|---:|---:|---:|---:|
| 1 | - | - | - | 19.3x | - |
| 2 | - | - | - | 19.7x | - |
| 3 | - | - | - | 13.2x | - |
| 4 | - | - | - | 10.1x | - |
| 5 | - | - | - | 8.0x | - |


**Unsigned, length given: cycles per token**

| digits | len_only | swar_valid | swar_int_nochk | swar_nov | swar8_flat | swar8_nx | swar8_nx_v | swar8_hd | swar8_hd_v | swar4x2 | t4_swar | lut_t4 | lut_t4_v | lut_t3 | lut_t2 | lut_p5x2 | umap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 4.2 | 14.7 | 10.8 | **10.5** | 13.3 | 12.7 | 15.7 | 12.9 | 15.8 | 14.9 | 17.1 | 16.4 | 20.7 | 18.4 | 20.7 | 17.1 | 111.2 |
| 2 | 3.9 | 14.6 | 10.7 | **10.5** | 13.3 | 12.6 | 15.6 | 12.8 | 15.7 | 14.9 | 17.1 | 16.4 | 20.7 | 18.3 | 20.7 | 17.0 | 111.5 |
| 3 | 3.9 | 14.4 | 10.6 | **10.4** | 13.1 | 12.4 | 15.5 | 12.7 | 15.6 | 14.8 | 17.0 | 16.4 | 20.8 | 18.1 | 20.6 | 16.8 | 100.2 |
| 4 | 3.8 | 12.6 | 10.6 | **10.4** | 13.2 | 12.5 | 15.6 | 12.7 | 15.6 | 14.8 | 17.0 | 16.4 | 20.7 | 18.1 | 20.6 | 16.8 | 101.7 |
| 5 | 3.8 | 17.3 | 13.2 | 13.5 | 13.2 | **12.5** | 15.5 | 12.7 | 15.6 | 14.8 | 16.9 | 16.3 | 20.7 | 18.0 | 20.6 | 16.8 | 135.6 |
| 6 | 3.9 | 17.3 | 13.2 | 13.6 | 13.2 | **12.4** | 15.7 | 12.7 | 15.6 | 14.8 | 17.0 | 16.5 | 20.8 | 18.1 | 20.4 | 28.7 | 137.2 |
| 7 | 3.8 | 17.0 | 13.1 | 13.4 | 12.9 | **12.2** | 15.4 | 12.6 | 15.4 | 14.6 | 17.0 | 16.4 | 20.6 | 18.0 | 20.3 | 28.6 | 128.1 |
| 8 | 3.8 | 17.3 | 13.2 | 13.5 | 13.1 | **12.4** | 15.6 | 12.8 | 15.7 | 14.8 | 17.2 | 16.4 | 20.9 | 18.0 | 20.5 | 28.7 | 129.4 |
| 9 | 3.8 | 26.1 | 17.8 | 18.5 | 20.6 | 19.8 | 25.7 | **13.1** | 17.7 | 27.2 | 18.5 | 17.3 | 25.3 | 23.6 | 21.2 | 28.7 | 128.0 |
| 10 | 3.8 | 26.3 | 17.7 | 18.6 | 20.7 | 19.8 | 25.8 | **14.9** | 18.9 | 27.2 | 19.6 | 27.0 | 26.1 | 30.1 | 29.5 | 28.6 | 133.2 |

**Unsigned, length given: cycles per digit**

| digits | len_only | swar_valid | swar_int_nochk | swar_nov | swar8_flat | swar8_nx | swar8_nx_v | swar8_hd | swar8_hd_v | swar4x2 | t4_swar | lut_t4 | lut_t4_v | lut_t3 | lut_t2 | lut_p5x2 | umap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 4.20 | 14.67 | 10.82 | **10.54** | 13.32 | 12.70 | 15.71 | 12.87 | 15.75 | 14.86 | 17.11 | 16.38 | 20.70 | 18.38 | 20.68 | 17.13 | 111.24 |
| 2 | 1.96 | 7.29 | 5.36 | **5.26** | 6.64 | 6.30 | 7.81 | 6.41 | 7.86 | 7.47 | 8.55 | 8.21 | 10.37 | 9.17 | 10.35 | 8.51 | 55.75 |
| 3 | 1.31 | 4.81 | 3.53 | **3.46** | 4.35 | 4.14 | 5.16 | 4.24 | 5.20 | 4.92 | 5.66 | 5.47 | 6.92 | 6.03 | 6.85 | 5.61 | 33.41 |
| 4 | 0.96 | 3.14 | 2.66 | **2.60** | 3.29 | 3.12 | 3.90 | 3.19 | 3.90 | 3.71 | 4.25 | 4.09 | 5.17 | 4.53 | 5.16 | 4.20 | 25.43 |
| 5 | 0.75 | 3.46 | 2.64 | 2.70 | 2.63 | **2.49** | 3.09 | 2.54 | 3.13 | 2.96 | 3.39 | 3.26 | 4.14 | 3.60 | 4.13 | 3.36 | 27.13 |
| 6 | 0.64 | 2.89 | 2.21 | 2.26 | 2.20 | **2.07** | 2.61 | 2.12 | 2.61 | 2.47 | 2.83 | 2.76 | 3.47 | 3.02 | 3.40 | 4.79 | 22.86 |
| 7 | 0.54 | 2.43 | 1.86 | 1.91 | 1.85 | **1.75** | 2.21 | 1.80 | 2.20 | 2.08 | 2.43 | 2.35 | 2.94 | 2.58 | 2.90 | 4.08 | 18.30 |
| 8 | 0.48 | 2.16 | 1.65 | 1.69 | 1.64 | **1.55** | 1.95 | 1.60 | 1.96 | 1.85 | 2.15 | 2.06 | 2.61 | 2.25 | 2.56 | 3.59 | 16.17 |
| 9 | 0.42 | 2.90 | 1.97 | 2.06 | 2.29 | 2.20 | 2.85 | **1.46** | 1.96 | 3.02 | 2.06 | 1.93 | 2.81 | 2.63 | 2.35 | 3.19 | 14.22 |
| 10 | 0.38 | 2.63 | 1.77 | 1.86 | 2.07 | 1.98 | 2.58 | **1.49** | 1.89 | 2.72 | 1.96 | 2.70 | 2.60 | 3.01 | 2.95 | 2.86 | 13.32 |


**Signed (half the tokens carry '-'), length given: cycles per token**

| digits | len_only | swar_valid | swar_int_nochk | swar_nov | swar8_flat | swar8_nx | swar8_nx_v | swar8_hd | swar8_hd_v | swar4x2 | t4_swar | lut_t4 | lut_t4_v | lut_t3 | lut_t2 | lut_p5x2 | umap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 4.1 | 14.6 | 10.7 | **10.6** | 13.2 | 12.6 | 15.7 | 12.8 | 15.8 | 14.9 | 17.0 | 16.4 | 20.8 | 18.2 | 20.7 | 17.0 | 110.9 |
| 2 | 3.9 | 14.4 | 10.7 | **10.5** | 13.2 | 12.4 | 15.6 | 12.8 | 15.7 | 14.8 | 16.9 | 16.4 | 20.7 | 18.1 | 20.6 | 16.9 | 111.5 |
| 3 | 3.9 | 14.5 | 10.5 | **10.4** | 13.2 | 12.4 | 15.5 | 12.8 | 15.7 | 14.9 | 16.9 | 16.3 | 20.8 | 18.1 | 20.6 | 16.9 | 100.1 |
| 4 | 3.9 | 12.6 | 10.6 | **10.4** | 13.1 | 12.5 | 15.4 | 12.8 | 15.6 | 14.8 | 17.0 | 16.3 | 20.7 | 18.1 | 20.6 | 16.9 | 101.2 |
| 5 | 3.8 | 17.2 | 13.2 | 13.6 | 13.1 | **12.4** | 15.5 | 12.8 | 15.6 | 14.7 | 16.9 | 16.3 | 20.9 | 18.0 | 20.6 | 16.9 | 136.2 |
| 6 | 3.8 | 17.3 | 13.2 | 13.5 | 13.2 | **12.4** | 15.4 | 12.7 | 15.5 | 14.8 | 16.9 | 16.5 | 20.8 | 18.1 | 20.6 | 28.7 | 137.3 |
| 7 | 3.8 | 17.3 | 13.2 | 13.6 | 13.2 | **12.4** | 15.4 | 12.7 | 15.6 | 14.8 | 17.2 | 16.5 | 21.0 | 18.0 | 20.5 | 28.6 | 129.1 |
| 8 | 3.8 | 17.3 | 13.2 | 13.5 | 13.1 | **12.4** | 15.5 | 12.7 | 15.7 | 14.8 | 17.2 | 16.5 | 20.9 | 18.1 | 20.7 | 28.7 | 129.5 |
| 9 | 3.9 | 26.2 | 17.7 | 18.6 | 20.6 | 19.8 | 25.7 | **13.1** | 17.8 | 27.0 | 18.3 | 17.3 | 25.1 | 23.5 | 21.0 | 28.6 | 127.9 |

**Signed (half the tokens carry '-'), length given: cycles per digit**

| digits | len_only | swar_valid | swar_int_nochk | swar_nov | swar8_flat | swar8_nx | swar8_nx_v | swar8_hd | swar8_hd_v | swar4x2 | t4_swar | lut_t4 | lut_t4_v | lut_t3 | lut_t2 | lut_p5x2 | umap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 4.08 | 14.58 | 10.67 | **10.55** | 13.18 | 12.61 | 15.69 | 12.81 | 15.75 | 14.91 | 17.02 | 16.35 | 20.77 | 18.25 | 20.67 | 17.04 | 110.94 |
| 2 | 1.97 | 7.21 | 5.33 | **5.24** | 6.61 | 6.21 | 7.78 | 6.38 | 7.85 | 7.41 | 8.46 | 8.19 | 10.36 | 9.07 | 10.28 | 8.46 | 55.73 |
| 3 | 1.28 | 4.84 | 3.51 | **3.46** | 4.41 | 4.15 | 5.16 | 4.25 | 5.22 | 4.96 | 5.64 | 5.44 | 6.93 | 6.03 | 6.87 | 5.63 | 33.36 |
| 4 | 0.96 | 3.15 | 2.66 | **2.60** | 3.29 | 3.12 | 3.86 | 3.19 | 3.91 | 3.71 | 4.24 | 4.08 | 5.18 | 4.53 | 5.14 | 4.22 | 25.31 |
| 5 | 0.76 | 3.45 | 2.64 | 2.71 | 2.63 | **2.49** | 3.10 | 2.55 | 3.12 | 2.95 | 3.39 | 3.26 | 4.17 | 3.61 | 4.11 | 3.39 | 27.24 |
| 6 | 0.64 | 2.88 | 2.21 | 2.25 | 2.19 | **2.06** | 2.56 | 2.12 | 2.58 | 2.46 | 2.82 | 2.75 | 3.46 | 3.01 | 3.44 | 4.79 | 22.88 |
| 7 | 0.54 | 2.47 | 1.88 | 1.94 | 1.88 | **1.77** | 2.21 | 1.81 | 2.23 | 2.11 | 2.45 | 2.36 | 3.00 | 2.58 | 2.93 | 4.08 | 18.44 |
| 8 | 0.47 | 2.16 | 1.65 | 1.69 | 1.64 | **1.55** | 1.93 | 1.59 | 1.96 | 1.85 | 2.15 | 2.06 | 2.61 | 2.27 | 2.58 | 3.58 | 16.18 |
| 9 | 0.43 | 2.92 | 1.97 | 2.07 | 2.29 | 2.20 | 2.86 | **1.46** | 1.98 | 3.00 | 2.04 | 1.92 | 2.79 | 2.61 | 2.33 | 3.17 | 14.21 |


**Unsigned, length given, L1 pressure: cycles per token**

| digits | len_only | swar_valid | swar_int_nochk | swar_nov | swar8_flat | swar8_nx | swar8_nx_v | swar8_hd | swar8_hd_v | swar4x2 | t4_swar | lut_t4 | lut_t4_v | lut_t3 | lut_t2 | lut_p5x2 | umap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 6.0 | 16.3 | 12.2 | **12.1** | 14.9 | 13.9 | 17.1 | 14.6 | 17.1 | 26.5 | 21.4 | 19.1 | 21.9 | 21.7 | 25.0 | 19.9 | - |
| 2 | 5.8 | 16.4 | 12.2 | **12.1** | 14.9 | 14.0 | 17.2 | 14.6 | 17.2 | 26.5 | 21.3 | 19.2 | 22.2 | 21.6 | 25.0 | 19.8 | - |
| 3 | 5.8 | 16.3 | 12.0 | **12.0** | 14.7 | 13.8 | 17.1 | 14.5 | 17.0 | 26.2 | 21.1 | 19.0 | 22.1 | 21.4 | 24.8 | 19.7 | - |
| 4 | 5.8 | 14.0 | 12.1 | **12.0** | 14.8 | 13.8 | 17.1 | 14.5 | 17.2 | 26.5 | 21.4 | 19.0 | 22.0 | 21.6 | 24.8 | 19.8 | - |
| 5 | 5.7 | 18.9 | 15.0 | 15.1 | 14.7 | **13.8** | 17.1 | 14.4 | 16.9 | 26.3 | 21.4 | 19.1 | 22.1 | 21.4 | 24.9 | 19.7 | - |
| 6 | 5.8 | 18.9 | 15.1 | 15.1 | 14.9 | **13.9** | 17.1 | 14.6 | 17.0 | 26.4 | 22.0 | 19.2 | 22.3 | 21.5 | 24.9 | 30.9 | - |
| 7 | 5.8 | 18.6 | 14.9 | 14.9 | 14.5 | **13.6** | 16.9 | 14.4 | 16.8 | 25.8 | 21.2 | 19.0 | 22.1 | 21.2 | 24.6 | 30.5 | - |
| 8 | 5.7 | 18.9 | 15.1 | 15.1 | 14.8 | **13.7** | 17.0 | 14.5 | 17.0 | 26.3 | 22.1 | 19.2 | 22.3 | 21.4 | 24.9 | 30.7 | - |
| 9 | 5.8 | 27.3 | 19.5 | 20.0 | 22.2 | 21.5 | 27.0 | **14.7** | 19.3 | 32.1 | 22.2 | 20.1 | 27.5 | 21.7 | 24.8 | 30.6 | - |
| 10 | 5.8 | 27.3 | 19.5 | 20.1 | 22.4 | 21.4 | 27.1 | **16.4** | 20.7 | 32.4 | 24.0 | 30.6 | 28.4 | 31.6 | 32.3 | 30.8 | - |

**Unsigned, length given, L1 pressure: cycles per digit**

| digits | len_only | swar_valid | swar_int_nochk | swar_nov | swar8_flat | swar8_nx | swar8_nx_v | swar8_hd | swar8_hd_v | swar4x2 | t4_swar | lut_t4 | lut_t4_v | lut_t3 | lut_t2 | lut_p5x2 | umap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 6.04 | 16.34 | 12.16 | **12.10** | 14.95 | 13.91 | 17.14 | 14.57 | 17.07 | 26.51 | 21.38 | 19.13 | 21.94 | 21.67 | 24.98 | 19.88 | - |
| 2 | 2.92 | 8.19 | 6.08 | **6.04** | 7.45 | 7.00 | 8.59 | 7.32 | 8.58 | 13.27 | 10.67 | 9.59 | 11.11 | 10.78 | 12.49 | 9.88 | - |
| 3 | 1.94 | 5.42 | 4.00 | **3.99** | 4.90 | 4.60 | 5.68 | 4.83 | 5.66 | 8.72 | 7.03 | 6.34 | 7.36 | 7.12 | 8.28 | 6.57 | - |
| 4 | 1.44 | 3.50 | 3.02 | **3.00** | 3.71 | 3.46 | 4.26 | 3.63 | 4.29 | 6.63 | 5.36 | 4.75 | 5.50 | 5.39 | 6.21 | 4.95 | - |
| 5 | 1.15 | 3.78 | 3.00 | 3.02 | 2.94 | **2.75** | 3.41 | 2.88 | 3.39 | 5.26 | 4.29 | 3.81 | 4.43 | 4.28 | 4.99 | 3.94 | - |
| 6 | 0.97 | 3.15 | 2.52 | 2.52 | 2.48 | **2.31** | 2.85 | 2.43 | 2.84 | 4.40 | 3.66 | 3.21 | 3.72 | 3.58 | 4.15 | 5.15 | - |
| 7 | 0.82 | 2.66 | 2.13 | 2.12 | 2.07 | **1.94** | 2.41 | 2.05 | 2.39 | 3.68 | 3.03 | 2.72 | 3.16 | 3.03 | 3.51 | 4.36 | - |
| 8 | 0.71 | 2.36 | 1.89 | 1.89 | 1.85 | **1.71** | 2.13 | 1.81 | 2.13 | 3.29 | 2.77 | 2.40 | 2.78 | 2.67 | 3.12 | 3.84 | - |
| 9 | 0.64 | 3.04 | 2.17 | 2.22 | 2.46 | 2.39 | 3.00 | **1.64** | 2.14 | 3.57 | 2.47 | 2.24 | 3.06 | 2.41 | 2.75 | 3.40 | - |
| 10 | 0.58 | 2.73 | 1.95 | 2.01 | 2.24 | 2.14 | 2.71 | **1.64** | 2.07 | 3.24 | 2.40 | 3.06 | 2.84 | 3.16 | 3.23 | 3.08 | - |


**mix1-5 (mean 3.0 digits per token): cycles per token**

| length from | len_only | swar_valid | swar_int_nochk | swar_nov | swar8_flat | swar8_nx | swar8_nx_v | swar8_hd | swar8_hd_v | swar4x2 | t4_swar | lut_t4 | lut_t4_v | lut_t3 | lut_t2 | lut_p5x2 | umap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| given (+k) | 3.8 | 28.9 | 18.3 | 17.3 | 13.1 | 12.5 | 15.5 | 12.8 | 15.6 | 14.9 | 17.0 | 16.4 | 20.8 | 18.2 | 20.6 | 16.9 | 123.2 |
| window mask (+w) | 8.1 | 31.1 | 20.6 | 19.9 | 15.7 | 15.4 | 17.8 | 14.8 | 17.6 | 17.0 | 22.0 | 20.5 | 22.6 | 22.5 | 24.0 | 21.5 | 109.4 |
| SIMD compare chain | 16.3 | 30.3 | 23.1 | 22.8 | 18.7 | 18.4 | 19.3 | 18.9 | 22.7 | 19.6 | 19.3 | 18.8 | 20.7 | 19.9 | 28.5 | 19.1 | 121.6 |

| length from | len_only | swar_valid | swar_int_nochk | swar_nov | swar8_flat | swar8_nx | swar8_nx_v | swar8_hd | swar8_hd_v | swar4x2 | t4_swar | lut_t4 | lut_t4_v | lut_t3 | lut_t2 | lut_p5x2 | umap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| added length cost, window mask (+w) | 4.3 | 2.2 | 2.3 | 2.6 | 2.7 | 2.9 | 2.3 | 2.0 | 2.0 | 2.1 | 5.0 | 4.1 | 1.9 | 4.4 | 3.4 | 4.6 | -13.8 |
| added length cost, SIMD compare chain | 12.5 | 1.4 | 4.7 | 5.5 | 5.6 | 5.9 | 3.8 | 6.1 | 7.1 | 4.7 | 2.3 | 2.4 | -0.1 | 1.8 | 7.9 | 2.2 | -1.6 |

**mix1-5: cycles per digit**

| length from | len_only | swar_valid | swar_int_nochk | swar_nov | swar8_flat | swar8_nx | swar8_nx_v | swar8_hd | swar8_hd_v | swar4x2 | t4_swar | lut_t4 | lut_t4_v | lut_t3 | lut_t2 | lut_p5x2 | umap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| given (+k) | 1.28 | 9.64 | 6.11 | 5.76 | 4.36 | 4.17 | 5.18 | 4.25 | 5.21 | 4.97 | 5.67 | 5.47 | 6.92 | 6.06 | 6.88 | 5.63 | 41.06 |
| window mask (+w) | 2.70 | 10.37 | 6.86 | 6.63 | 5.24 | 5.13 | 5.94 | 4.92 | 5.86 | 5.67 | 7.33 | 6.83 | 7.54 | 7.51 | 8.01 | 7.17 | 36.47 |
| SIMD compare chain | 5.43 | 10.11 | 7.68 | 7.60 | 6.24 | 6.15 | 6.45 | 6.29 | 7.56 | 6.55 | 6.43 | 6.28 | 6.90 | 6.65 | 9.50 | 6.37 | 40.52 |


**mix1-8 (mean 4.5 digits per token): cycles per token**

| length from | len_only | swar_valid | swar_int_nochk | swar_nov | swar8_flat | swar8_nx | swar8_nx_v | swar8_hd | swar8_hd_v | swar4x2 | t4_swar | lut_t4 | lut_t4_v | lut_t3 | lut_t2 | lut_p5x2 | umap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| given (+k) | 3.9 | 35.3 | 28.4 | 27.6 | 13.2 | 12.5 | 15.6 | 12.8 | 15.7 | 14.8 | 17.1 | 16.5 | 20.8 | 18.1 | 20.6 | 37.8 | 140.3 |
| window mask (+w) | 9.8 | 36.4 | 29.6 | 28.8 | 16.7 | 16.7 | 19.0 | 15.9 | 18.7 | 18.0 | 23.3 | 21.9 | 23.9 | 23.8 | 25.3 | 40.6 | 127.9 |
| SIMD compare chain | 16.3 | 36.0 | 29.9 | 29.9 | 18.9 | 18.7 | 19.5 | 19.0 | 22.6 | 19.9 | 19.6 | 19.1 | 20.8 | 20.1 | 28.5 | 36.8 | 137.3 |

| length from | len_only | swar_valid | swar_int_nochk | swar_nov | swar8_flat | swar8_nx | swar8_nx_v | swar8_hd | swar8_hd_v | swar4x2 | t4_swar | lut_t4 | lut_t4_v | lut_t3 | lut_t2 | lut_p5x2 | umap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| added length cost, window mask (+w) | 5.9 | 1.1 | 1.2 | 1.2 | 3.5 | 4.1 | 3.4 | 3.1 | 3.0 | 3.2 | 6.1 | 5.4 | 3.1 | 5.7 | 4.7 | 2.8 | -12.4 |
| added length cost, SIMD compare chain | 12.5 | 0.7 | 1.5 | 2.3 | 5.7 | 6.2 | 4.0 | 6.2 | 6.9 | 5.0 | 2.5 | 2.6 | -0.0 | 2.0 | 7.9 | -1.0 | -3.0 |

**mix1-8: cycles per digit**

| length from | len_only | swar_valid | swar_int_nochk | swar_nov | swar8_flat | swar8_nx | swar8_nx_v | swar8_hd | swar8_hd_v | swar4x2 | t4_swar | lut_t4 | lut_t4_v | lut_t3 | lut_t2 | lut_p5x2 | umap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| given (+k) | 0.86 | 7.85 | 6.32 | 6.13 | 2.93 | 2.78 | 3.46 | 2.83 | 3.50 | 3.29 | 3.81 | 3.66 | 4.62 | 4.03 | 4.58 | 8.40 | 31.17 |
| window mask (+w) | 2.18 | 8.10 | 6.58 | 6.39 | 3.71 | 3.70 | 4.22 | 3.52 | 4.16 | 4.00 | 5.17 | 4.87 | 5.30 | 5.29 | 5.63 | 9.02 | 28.42 |
| SIMD compare chain | 3.63 | 8.01 | 6.64 | 6.63 | 4.19 | 4.16 | 4.34 | 4.22 | 5.03 | 4.41 | 4.36 | 4.24 | 4.61 | 4.47 | 6.34 | 8.18 | 30.50 |


**mix1-5s (mean 3.0 digits per token): cycles per token**

| length from | len_only | swar_valid | swar_int_nochk | swar_nov | swar8_flat | swar8_nx | swar8_nx_v | swar8_hd | swar8_hd_v | swar4x2 | t4_swar | lut_t4 | lut_t4_v | lut_t3 | lut_t2 | lut_p5x2 | umap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| given (+k) | 3.9 | 28.9 | 18.3 | 17.2 | 13.3 | 12.5 | 15.5 | 12.8 | 15.7 | 14.8 | 17.0 | 16.4 | 20.8 | 18.1 | 20.6 | 16.9 | 123.0 |
| window mask (+w) | 8.4 | 31.2 | 20.7 | 19.9 | 15.8 | 15.5 | 18.1 | 14.9 | 17.8 | 17.2 | 22.1 | 20.6 | 22.6 | 22.7 | 24.1 | 21.6 | 110.0 |
| SIMD compare chain | 16.2 | 30.5 | 22.9 | 22.9 | 18.7 | 18.5 | 19.4 | 18.8 | 22.7 | 19.6 | 19.4 | 18.9 | 20.6 | 19.9 | 28.6 | 19.1 | 121.6 |

| length from | len_only | swar_valid | swar_int_nochk | swar_nov | swar8_flat | swar8_nx | swar8_nx_v | swar8_hd | swar8_hd_v | swar4x2 | t4_swar | lut_t4 | lut_t4_v | lut_t3 | lut_t2 | lut_p5x2 | umap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| added length cost, window mask (+w) | 4.5 | 2.3 | 2.4 | 2.7 | 2.6 | 3.0 | 2.5 | 2.1 | 2.1 | 2.3 | 5.2 | 4.2 | 1.8 | 4.5 | 3.4 | 4.7 | -13.1 |
| added length cost, SIMD compare chain | 12.3 | 1.5 | 4.6 | 5.6 | 5.4 | 6.0 | 3.8 | 6.0 | 7.0 | 4.8 | 2.4 | 2.4 | -0.2 | 1.7 | 7.9 | 2.2 | -1.4 |

**mix1-5s: cycles per digit**

| length from | len_only | swar_valid | swar_int_nochk | swar_nov | swar8_flat | swar8_nx | swar8_nx_v | swar8_hd | swar8_hd_v | swar4x2 | t4_swar | lut_t4 | lut_t4_v | lut_t3 | lut_t2 | lut_p5x2 | umap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| given (+k) | 1.30 | 9.64 | 6.10 | 5.75 | 4.42 | 4.16 | 5.17 | 4.28 | 5.22 | 4.94 | 5.65 | 5.47 | 6.93 | 6.05 | 6.88 | 5.63 | 41.01 |
| window mask (+w) | 2.79 | 10.40 | 6.91 | 6.64 | 5.28 | 5.17 | 6.02 | 4.97 | 5.93 | 5.73 | 7.38 | 6.86 | 7.54 | 7.56 | 8.02 | 7.20 | 36.66 |
| SIMD compare chain | 5.41 | 10.15 | 7.64 | 7.62 | 6.23 | 6.16 | 6.45 | 6.27 | 7.56 | 6.55 | 6.45 | 6.28 | 6.88 | 6.63 | 9.53 | 6.35 | 40.53 |



**Correction (found while adding the 16-bit rows):** the first versions of the `swar_valid` rows called `detail::swar_int` and discarded its validity
result, so the compiler removed the validity test and the row measured the unvalidated conversion (`swar_int_nochk`). The tables above use the corrected
row. Validity of the shipped function costs 3.8 cycles at 1-3 digits (10.7 -> 14.5), 4.1 at 5-8 (13.2 -> 17.3) and 8.5 at 9-10 (17.7 -> 26.2); the branch-free
`swar8_*_v` variants cost about 3. The earlier statements that `swar_valid` is the best validating scalar column and that validity costs 0.1-0.3 cycles were wrong.

Reading (cycles per token; the 32-bit rows fold the validity flag into the value, the 16-bit scalar rows branch on it):
- **Scalar, length given, uniform lengths, validating (32-bit rows):** `swar_valid` 14.4-14.7 for 1-3 digits (12.6 at 4), 17.0-17.3 for 5-8, 26 for 9-10; `swar8_hd_v`
  is 15.4-15.8 at every length up to 8, 17.7 / 18.9 at 9 / 10; `lut_t4_v` 20.6-20.9. Without validity: `swar_nov` 10.4-10.5 (1-4 digits), `swar8_nx` 12.2-12.5 (5-8),
  `swar8_hd` 13.1 / 14.9 (9 / 10). Tables never win in the scalar tier (`lut_t4` is flat 16.3-16.5; its 128 KB table is not penalized more by L1 pressure, +2.8).
- **Variable lengths (1-5 / 1-8 digits mixes), length given:** `swar_valid` 28.9 / 35.3 (the length branches mispredict, and validity adds 10.6 / 6.9 over `swar_int_nochk`
  18.3 / 28.4); branch-free `swar8_hd_v` 15.6 / 15.7 (-46% / -56%), `swar8_hd` 12.8 / 12.8. With the window-mask length: `swar_valid` 31.1 / 36.4, `swar8_hd_v`
  17.6 / 18.7, `swar8_hd` 14.8 / 15.9; the mask walk adds 2.0-2.9 cycles to the SWAR variants and 3-7 to the table variants.
- **SIMD on locked arrays (32-bit output, validated), unsigned:** 0.7-1.0 cycles/token for 1-4 digits (`simd_l8`), 1.1-1.2 for 5-7 digits and 1.9 for 8 (`simd_d1`):
  12.2-22.6x over the best validating scalar column for 1-4 digits, 13.1-14.5x for 5-7, 8.1x for 8.
- **Signed, constant `-`:** 0.8-1.0 (1-3 digits), 1.2-1.4 (4-6), 2.1 (7): 10.3-18.9x for 1-6 digits, 7.6x for 7; a constant sign costs one subtract (0.0-0.2 cycles).
  **`+`/`-` per token (fixed width):** 0.9-1.4 (1-3), 1.8-1.9 (4-6), 3.1 (7): 7.1-16.1x for 1-6 digits, 5.0x for 7. The per-token sign (one broadcast `vpshufb`, a compare,
  `(v ^ m) - m`, and a layout test that accepts both signs) adds 0.1-0.4 over the constant sign on the narrow kernel and 0.5-0.9 on the wide ones. The current locked kernels
  accept one fixed sign byte only, so this shape is a measured extension, not shipped. Mixed signs of unequal length (`-123` next to `123`, the `s` setups) have no
  constant stride and do not lock.
- **The three combines (tokens of 5+ bytes):** `simd_d1` (`packus` + `madd`) is fastest everywhere, 8-27% ahead of `simd_d0` (the 64-bit step) and 5-15% ahead of
  `simd_d1b` (`mullo`). Tokens of 8 bytes cost 0.7-1.2 more (their second token straddles the two 16-byte halves: two loads and two shuffles per register). No combine
  uses a 64-bit-lane reduction step before the pack.
- **16-bit output (`simd16s` int16, `simd16u` uint16), values in range:** unsigned 0.8-1.4 cycles/token (0.8 for 1-3 digits, 1.1-1.2 at 4, 1.4 at 5), constant `-` 1.0-1.6,
  `+`/`-` per token 1.2-2.3. The range check (add, min, compare per vector) and the pack (`packs`/`packus` + `permute4x64`, one store per 16 tokens) cost 0.1-0.3 cycles/token
  over the 32-bit kernels. Against the scalar typed converters (`swar_valid_16`, validity + range test + dense store; best column 11.8-18.3, 13.7-13.8 at 1-3 digits)
  the SIMD kernels are 9.9-17.9x faster (unsigned), 7.6-14.1x (constant `-`), 8.0-19.7x (per-token sign). `simd16u` is 0-0.1 cycles faster than `simd16s`.
  Correctness of the typed kernels is checked against a naive reference on clean data and on data with corrupted tokens (a bad digit, an all-9s out-of-range token, a flipped
  sign): stored values (dense, original order) and the bad count equal the reference; a block whose layout or range test fails is re-done by the scalar path and the vector path resumes.
- **Scalar typed rows, unexplained:** `swar8_hd_v_16` costs 23-26 (against 15.6-15.8 in the 32-bit rows) and `swar_valid_16` is cheaper than in the 32-bit rows; the typed
  scalar pass (64-bit sign handling, a branch on the flag, a dense store) behaves differently from the 32-bit pass. Not investigated.
- **Anomaly, unexplained:** `swar4x2` doubles under L1 pressure (26-27 against 14.9).
- **Scope of the SIMD numbers:** uniform-shape arrays only; tails, mixed shapes and the lock/re-sniff machinery are not in these rows (the 16-bit rows do include the scalar
  block fallback), and the scalar columns carry a per-token loop and sign skip the SIMD rows do not, so the speedups are upper bounds on end-to-end gain.

## T1/T2: production `decode_ints` (REQ-048, DES-028; ISS-037, ISS-041)
`decode_ints<I>(obx5, seps, out, cap, IntCount&)` for `I` = `int16_t`, `uint16_t`, `int32_t`, `uint32_t` in `core/parse/parsers/include/hl7core/parse/parsers/text.hpp`: tokens are cut at rep/comp
(empty ones skipped), a plain `[+-]digits` token that fits `I` is stored, everything else (decimal, exponent, junk, sign only, out of range, negative for an
unsigned type other than `-0`) is counted bad; `parsed` counts the integers that fit also past capacity, the return value is `min(parsed, cap)`; nothing at or
past `out + cap` is written (16-slot vector stores only while 16 slots remain). Scalar tier (`detail::int_token`): 1-10 digits by one branch-free SWAR conversion with a validity test (T2; the T0 winner `swar8_hd_v` family), more digits (leading zeros) and tokens near the
end of the text by an exact byte loop that detects overflow without wrapping; token ends come from one 16-byte compare. AVX2 builds add the typed locked kernels (AVX2 + the other presets compile them out): a 16-bit-or-wider uniform shape (token length
1-8 including a constant `-`/`+` sign, one separator) is found from the first token, blocks of 16 tokens are converted as two 8-token vectors (L <= 4: lock8 layout,
two reduction steps; L >= 5: two 4-token registers reduced in 32-bit lanes and combined with `packus_epi32` + `madd_epi16(10000,1)` + `permute4x64`, no 64-bit lanes), a
16-bit type gets one range check per vector (`add`, `min_epu32`, `cmpeq`) and one packed store (`packs`/`packus` + `permute4x64`), a 32-bit type stores two 8-value vectors
(8-digit tokens always fit; `uint32` never locks on `-`). A block whose layout test fails returns to the scalar tier at that token (re-sniff after one token; failed
attempts back off 1, 2 .. 64 tokens); a block whose layout holds but has a value out of range is converted token by token at the known offsets (dense output, bad counted).
Typed 32-byte window (T2) for fields that do not lock (mixed lengths, unequal-length signed data): one separator mask and one validity test for the prefix up to the last separator (no empty token,
no bad byte, no 9+ digit run, no sign + 8 digits), then the complete tokens are converted 8 per vector (token words shifted to the top, two registers of 4 reduced in 32-bit lanes,
`packus` + `madd`, sign from the sign bits) and stored as one or two full vectors; a window it cannot take (or a value that does not fit a 16-bit type, or a negative for uint32) is left to
the scalar tier, and failed windows back off 9..72 tokens.
Counters under `HL7CORE_NUMBER_STATS` (`ints_lock_tok`, `ints_window_tok`, `ints_window_fails`, `ints_scalar_tok`, `ints_sniffs`, `ints_locks`, `ints_layout_exits`, `ints_range_blocks`).
Tests: `core/tests/decode_ints_test.cpp` (32 test cases over the four types, mixed lengths and signs through the window included: boundaries, junk and decimals, every locked shape and tail size, corrupted tokens, range blocks,
capacity limits with a canary, number-character separators, random soup, exact-size buffers) and a counter test in `number_stats_test.cpp`; all six matrix presets pass (scalar 195,
sse2 195, test-avx2 182, asan 195, asan-avx2 195, tsan 195).

**Production `decode_ints` over a whole buffer, cycles per token** (minimum of five pinned runs; `ints/<setup>+kd/prod_*`; one big field: sniff, lock, 16-token blocks, typed window, block fallback, tails, scalar tier). Per-token-sign column: value with the per-token-sign lock (T2 window value in brackets); half-`-` unequal-length data does not lock (window/scalar tier).

| digits | unsigned: prod_u16 | unsigned: prod_i16 | every `-`: prod_i16 | `+`/`-` per token: prod_i16 |
|---|---:|---:|---:|---:|
| 1 | 1.0 | 1.0 | 1.1 | 1.3 (11.9) |
| 2 | 0.8 | 0.9 | 1.1 | 1.2 (9.7) |
| 3 | 0.9 | 0.9 | 1.4 | 1.9 (13.4) |
| 4 | 1.1 | 1.2 | 1.7 | 2.4 (16.1) |
| 5 | 1.4 | 1.5 | 1.7 | 2.4 (20.1) |

| digits | unsigned: prod_u32 | unsigned: prod_i32 | every `-`: prod_i32 | `+`/`-` per token: prod_i32 | half `-`, unequal length: prod_i32 |
|---|---:|---:|---:|---:|---:|
| 1 | 0.9 | 0.8 | 0.8 | 1.1 (10.8) | 8.8 |
| 2 | 0.9 | 0.8 | 0.9 | 1.1 (8.5) | 11.8 |
| 3 | 1.0 | 0.8 | 1.1 | 1.6 (11.6) | 10.3 |
| 4 | 1.1 | 1.0 | 1.3 | 2.0 (13.8) | 13.2 |
| 5 | 1.2 | 1.2 | 1.3 | 2.0 (17.2) | 15.7 |
| 6 | 1.3 | 1.3 | 1.3 | 1.9 (16.8) | 17.2 |
| 7 | 1.3 | 1.2 | 2.0 | 3.2 (23.0) | 22.8 |
| 8 | 1.9 | 1.9 | - | - | 37.3 |
| 9 | 26.8 | 25.4 | - | - | 38.5 |
| 10 | 27.7 | - | - | - | - |

| mixed lengths | prod_u32 | prod_i32 |
|---|---:|---:|
| 1-5 digits | 11.8 (54.5) | 10.7 (54.3) |
| 1-8 digits | 15.2 (62.3) | 13.5 (63.4) |
| 1-5 digits, half `-` | - | 10.9 (64.4) |

Reading:
- Lockable shapes cost 0.8-2.0 cycles/token through the API against 0.7-1.9 for the bare kernels in the T0 rows (the sniff, the tail and the block fallback add 0.1-0.3); 16-bit types 0.8-1.7.
- T2 took the shapes that do not lock from 33-64 to **8.5-23 cycles/token**: mixed lengths 1-5 / 1-8 digits 10.8 / 13.7 (i32; 54 / 63 before), half-`-` data
  of unequal length 8.8-22.8 (34-60); the rest of the gain over the T0 SWAR tier comes from the window path (T0 scalar best on the mixes: 15.6).
- Still slow, left as is: sign + 8 or 9 digits (9-byte tokens, which the window excludes) 37-39 cycles/token, and 9-10 digit tokens 25-26 (scalar tier only, no lock for L > 8): neither is a waveform
  shape (24-bit samples are at most 8 digits including a sign).
- A fixed-width `+`/`-` per token shape (`c`/`p`) locks through the per-token-sign layout (Mode 2: the layout test accepts `+`/`-` at each token start, the sign byte is broadcast per token with one
  `vpshufb`, compared with `-` and applied as `(v ^ m) - m`; uint32 checks the sign bit of the block and falls back token by token): **1.1-3.2 cycles/token** (i32), 1.2-2.4 (i16), against 8.5-23 in the window.
  The sniff tries the constant-sign shape first and moves to the per-token shape (and remembers it, `pm_hint`) when a sign differs; an unsigned type that meets `-` goes straight to the per-token shape.
  Shapes of unequal token length (the half-`-` column) still do not lock.
- Fields shorter than about 180 bytes (a 16-token block plus margin) never lock; they use the window (40+ bytes) or the scalar tier.

## S3b: decimal and integer text to float, `decode_floats` (REQ-051, DES-029; ISS-030, ISS-043 .. ISS-046)
`decode_floats(obx5, seps, float* out, cap, NumberCount&)` in `core/parse/parsers/include/hl7core/parse/parsers/text.hpp`: tokens are cut at rep/comp (empty ones skipped); a token that
`std::from_chars<float>` accepts after one optional `+` (whole token consumed, finite) is stored, every other non-empty token is counted bad; `parsed` counts
the numbers also past capacity, the return value is `min(parsed, cap)`; nothing at or past `out + cap` is written (16-lane window stores only while 16
slots remain). Double output for decimals is not built (deferred, ISS-047), like int64: `for_each_number` / `decode_numbers` are unchanged.

**Why float is exact here.** A decimal of at most 8 digits whose mantissa m is at most 2^24 and whose fraction has f <= 10 digits has m and 10^f exactly
representable in float, so one IEEE division `float(m) / 10^f` rounds the exact quotient once: it is the correctly rounded float of the decimal, bit for
bit what `from_chars` (strtof) returns. Multiplying by a reciprocal is not identical (10^-f is inexact) and is not used. The sign is applied after the division
by an xor of the sign bit (`-0.00` gives -0.0 as `from_chars` does).

**Validation: two stages, and a kernel only declines.** The same scheme as the integer kernels, written down here for both:
1. *Before the conversion, structural (no value is needed).* The window and the lock test the layout of the whole span they convert: digits, one
   separator, a sign only at a token start and followed by a digit, a dot only between two digits and at most one per token, and a token length bound
   (no token of 9 bytes or more, sign and dot included, because a token has to fit the 8-byte lane word; for the integer kernels at most 8 digits, so
   10^8 < 2^31 fits an int32 lane). Junk, empty tokens, exponents, a second dot, longer tokens never reach the vector arithmetic.
2. *After the conversion, by value.* A value is only known after the reduction, so the range checks are on the converted lanes: int16/uint16 one
   `add`/`min_epu32`/`cmpeq` per vector, uint32 the sign bit of the block (only `-0` may be negative), int32 none (< 10^8), **float one `cmpgt` against 2^24 per
   lane** (an 8-digit token can exceed 16,777,216: a leading digit of 2 or more does at once, a leading 1 needs the compare). A leading-digit pre-check would
   need a table or more compares per token than one compare per eight lanes, so the post-check was chosen. The locked decimals have at most 7 digits
   (L <= 8 bytes with the dot), always below 2^24, and need no check.
3. *A failed check never rejects a valid number.* The kernel declines the span (nothing stored) and the scalar tier converts it token by token: its
   byte loop takes plain decimals of at most 8 digits with m <= 2^24, `from_chars` decides everything else (more digits, larger mantissa, exponent, second dot,
   junk, overflow). Accept/reject and every bit pattern therefore equal the reference by construction; the tests compare against `strtof` and `from_chars` on
   boundaries (16777215/16777216/16777217, 1.6777217, 0.16777217), dots in every position, 9+ byte tokens, exponents, every window offset, every locked shape and
   corrupted tokens inside locked runs.

**Kernels.** (a) *Decimal window* (`floats_window`, D1): the 32-byte window of `ints_window` plus dots. The only per-token scalar work is the shifted 8-byte
token word; the dot is found and handled in 4-token registers: the dot byte and every byte after it by three byte-shifts of the `cmpeq '.'` mask, f = the count
of bytes after it (`sad_epu8`), V = the digits with the dot read as a 0 digit, F = the fraction digits alone, mantissa `m = (V - F) / 10 + F` (V - F is a multiple of 10:
exact division by multiplying with the inverse of 5) when there is a dot, V otherwise; a second dot is detected from the same sad. Two registers reduce in 32-bit
lanes as `ints_window` (no 64-bit lanes), then a divide by a permute of the eight powers by f. (b) *Locked decimals* (`floats_lock`, D2): fixed-width tokens
`[sign]digits.digits` of 3-8 bytes, the dot at byte K: the layout test is `lock_ok` with the dot as an exact byte class, the `vpshufb` lane controls skip the
dot (free dot removal, table-driven per (L, K), `LockGeo` gained K and a sign control), a splat divisor `10^(L-1-K)`; constant sign, no sign, and a `+`/`-`
per token as for integers; blocks of 16 tokens. (c) *Scalar tier* (`float_token`): a byte loop, then `from_chars`.

**Scalar candidates (what the tier is).** Length-given rows `floats/<setup>+k/*`: `from_chars`, a byte loop, and a SWAR conversion with the dot removed
by shifting (`swar`). The byte loop wins for 2-7 digit tokens (18-33 cycles/token against 39-55 for `from_chars`) and is the tier. The SWAR candidate is
dropped: it executes about 110 instructions per token (dot mask, cut, validity, three multiplies, convert) and is flat at 60 cycles/token for every length,
twice the byte loop at 4 digits; tokens of 8 digits or more have a mantissa above 2^24 most of the time and go to `from_chars` in every column (the byte loop's
failed fast path makes it about 30% slower than `from_chars` there: kept, since such tokens are not waveform shapes).

**Results.** Cycles per token (TSC reference cycles), minimum of five pinned runs (`--cpu=2`, `setarch -R`, `--no-cold`), tables generated by
`eval/perf/floats_report.py`. Columns: `from_chars` / `byte` / `swar` are the scalar candidates with the token length given; `prod_f32_scalar` is
`decode_floats` with the window and the lock off (the real scalar tier: the 16-byte token-end search, the call and the store included), `prod_f32` the shipped
function. Uniform setups: `fu<d>` d digits (sign excluded), one fraction digit for d = 2, else two; `fs<d>` the same with half the tokens `-`; `fn<d>` every
token `-` with three fraction digits; `fl9`/`fl12` beyond the exact limit. The "added length cost" rows of the mixed tables compare the harness's two ways of
getting the length for the scalar candidates (an offset array against a 16-byte compare per token); the production columns always search for the token end.

**Unsigned, length given: cycles per token; rows = digits, sign excluded**

| digits | from_chars | byte | swar | prod_f32_scalar | prod_f32 |
|---|---:|---:|---:|---:|---:|
| 2 | 40.3 | 18.8 | 60.6 | 24.5 | **1.5** |
| 3 | 41.9 | 21.6 | 60.5 | 27.3 | **1.5** |
| 4 | 44.1 | 25.2 | 60.4 | 29.9 | **1.5** |
| 5 | 47.9 | 27.8 | 60.4 | 32.0 | **1.5** |
| 6 | 53.0 | 30.5 | 60.4 | 36.6 | **1.5** |
| 7 | 54.5 | 32.8 | 60.8 | 41.0 | **2.5** |
| 8 | **72.0** | 95.5 | 80.0 | 97.9 | 99.3 |

**Same, cycles per digit**

| digits | from_chars | byte | swar | prod_f32_scalar | prod_f32 |
|---|---:|---:|---:|---:|---:|
| 2 | 20.16 | 9.41 | 30.28 | 12.24 | **0.77** |
| 3 | 13.97 | 7.21 | 20.16 | 9.10 | **0.50** |
| 4 | 11.03 | 6.30 | 15.09 | 7.48 | **0.38** |
| 5 | 9.58 | 5.57 | 12.08 | 6.41 | **0.30** |
| 6 | 8.84 | 5.08 | 10.06 | 6.11 | **0.25** |
| 7 | 7.79 | 4.69 | 8.68 | 5.86 | **0.35** |
| 8 | **9.01** | 11.94 | 9.99 | 12.23 | 12.41 |


**Half the tokens '-', length given: cycles per token; rows = digits, sign excluded**

| digits | from_chars | byte | swar | prod_f32_scalar | prod_f32 |
|---|---:|---:|---:|---:|---:|
| 2 | 40.2 | 18.8 | 60.5 | 37.8 | **16.7** |
| 3 | 41.8 | 21.4 | 60.5 | 40.8 | **21.1** |
| 4 | 44.4 | 25.2 | 60.5 | 44.0 | **25.1** |
| 5 | 48.2 | 28.2 | 60.7 | 47.5 | **27.8** |
| 6 | 52.3 | **30.3** | 60.8 | 50.6 | 36.5 |
| 7 | 55.1 | **32.7** | 60.5 | 51.6 | 49.4 |
| 8 | **72.2** | 95.5 | 79.5 | 115.8 | 115.5 |

**Same, cycles per digit**

| digits | from_chars | byte | swar | prod_f32_scalar | prod_f32 |
|---|---:|---:|---:|---:|---:|
| 2 | 20.09 | 9.42 | 30.27 | 18.88 | **8.35** |
| 3 | 13.92 | 7.13 | 20.16 | 13.60 | **7.04** |
| 4 | 11.11 | 6.30 | 15.12 | 11.00 | **6.26** |
| 5 | 9.64 | 5.64 | 12.14 | 9.51 | **5.56** |
| 6 | 8.71 | **5.05** | 10.14 | 8.44 | 6.09 |
| 7 | 7.88 | **4.67** | 8.64 | 7.38 | 7.05 |
| 8 | **9.03** | 11.94 | 9.94 | 14.48 | 14.44 |


**Every token '-' (3 fraction digits), length given: cycles per token; rows = digits, sign excluded**

| digits | from_chars | byte | swar | prod_f32_scalar | prod_f32 |
|---|---:|---:|---:|---:|---:|
| 4 | 44.5 | 25.2 | 60.5 | 28.8 | **1.6** |
| 5 | 47.3 | 27.5 | 60.4 | 32.0 | **1.6** |
| 6 | 51.0 | 30.2 | 60.5 | 36.4 | **2.5** |
| 7 | 54.7 | **32.8** | 60.5 | 41.3 | 35.7 |
| 8 | **69.3** | 92.8 | 76.0 | 99.5 | 98.3 |

**Same, cycles per digit**

| digits | from_chars | byte | swar | prod_f32_scalar | prod_f32 |
|---|---:|---:|---:|---:|---:|
| 4 | 11.12 | 6.29 | 15.12 | 7.20 | **0.40** |
| 5 | 9.46 | 5.50 | 12.08 | 6.40 | **0.32** |
| 6 | 8.50 | 5.04 | 10.08 | 6.06 | **0.41** |
| 7 | 7.81 | **4.68** | 8.65 | 5.91 | 5.10 |
| 8 | **8.66** | 11.60 | 9.51 | 12.44 | 12.29 |


**Beyond the exact-float limit (fallback tier), length given: cycles per token; rows = digits, sign excluded**

| digits | from_chars | byte | swar | prod_f32_scalar | prod_f32 |
|---|---:|---:|---:|---:|---:|
| 9 | **72.7** | 102.3 | 80.2 | 104.3 | 106.4 |
| 12 | **80.4** | 118.4 | 87.3 | 114.6 | 118.7 |

**Same, cycles per digit**

| digits | from_chars | byte | swar | prod_f32_scalar | prod_f32 |
|---|---:|---:|---:|---:|---:|
| 9 | **8.08** | 11.36 | 8.91 | 11.59 | 11.82 |
| 12 | **6.70** | 9.87 | 7.27 | 9.55 | 9.89 |


**fmix-i1-4 (about 4 digits per token): cycles per token**

| length from | from_chars | byte | swar | prod_f32_scalar | prod_f32 |
|---|---:|---:|---:|---:|---:|
| given (+k) | 83.4 | 60.4 | 60.6 | 55.6 | 25.4 |
| compare chain | 72.8 | 50.0 | 61.1 | - | - |

| length from | from_chars | byte | swar | prod_f32_scalar | prod_f32 |
|---|---:|---:|---:|---:|---:|
| added length cost | -10.6 | -10.4 | 0.5 | - | - |

**fmix-i1-4: cycles per digit**

| length from | from_chars | byte | swar | prod_f32_scalar | prod_f32 |
|---|---:|---:|---:|---:|---:|
| given (+k) | 20.85 | 15.11 | 15.15 | 13.89 | 6.34 |
| compare chain | 18.20 | 12.51 | 15.27 | - | - |


**fmix-var (about 4 digits per token): cycles per token**

| length from | from_chars | byte | swar | prod_f32_scalar | prod_f32 |
|---|---:|---:|---:|---:|---:|
| given (+k) | 108.0 | 79.2 | 60.5 | 82.3 | 49.0 |
| compare chain | 96.4 | 68.8 | 61.2 | - | - |

| length from | from_chars | byte | swar | prod_f32_scalar | prod_f32 |
|---|---:|---:|---:|---:|---:|
| added length cost | -11.5 | -10.5 | 0.7 | - | - |

**fmix-var: cycles per digit**

| length from | from_chars | byte | swar | prod_f32_scalar | prod_f32 |
|---|---:|---:|---:|---:|---:|
| given (+k) | 26.99 | 19.80 | 15.12 | 20.57 | 12.25 |
| compare chain | 24.11 | 17.19 | 15.29 | - | - |


**fmix-di (about 4 digits per token): cycles per token**

| length from | from_chars | byte | swar | prod_f32_scalar | prod_f32 |
|---|---:|---:|---:|---:|---:|
| given (+k) | 93.6 | 69.6 | 66.4 | 72.7 | 21.2 |
| compare chain | 83.9 | 61.8 | 67.3 | - | - |

| length from | from_chars | byte | swar | prod_f32_scalar | prod_f32 |
|---|---:|---:|---:|---:|---:|
| added length cost | -9.6 | -7.7 | 0.9 | - | - |

**fmix-di: cycles per digit**

| length from | from_chars | byte | swar | prod_f32_scalar | prod_f32 |
|---|---:|---:|---:|---:|---:|
| given (+k) | 23.39 | 17.39 | 16.59 | 18.18 | 5.29 |
| compare chain | 20.98 | 15.46 | 16.83 | - | - |


**fover (about 6 digits per token): cycles per token**

| length from | from_chars | byte | swar | prod_f32_scalar | prod_f32 |
|---|---:|---:|---:|---:|---:|
| given (+k) | 94.1 | 77.6 | 71.1 | 71.2 | 71.4 |
| compare chain | 80.7 | 67.4 | 70.3 | - | - |

| length from | from_chars | byte | swar | prod_f32_scalar | prod_f32 |
|---|---:|---:|---:|---:|---:|
| added length cost | -13.4 | -10.2 | -0.8 | - | - |

**fover: cycles per digit**

| length from | from_chars | byte | swar | prod_f32_scalar | prod_f32 |
|---|---:|---:|---:|---:|---:|
| given (+k) | 15.68 | 12.94 | 11.85 | 11.87 | 11.90 |
| compare chain | 13.44 | 11.23 | 11.71 | - | - |



Reading:
- Fixed-width decimals lock: **1.5 cycles/token (2-6 digits unsigned, 4-5 digits with a constant `-`), 2.5 at 7 digits**, 16-24x the scalar tier (24-41 cycles); 0.25-0.7
  cycles per digit.
- Variable widths through the decimal window: half-`-` data 17-37 cycles/token for 2-6 digits against 38-52 for the scalar tier (1.4-2.3x); mixed integer part
  with two fraction digits 25 (scalar 56), variable both 49 (82), integers and decimals mixed 21 (73).
- Where a kernel can only decline (tokens of 9 bytes or more: `fu8`, `fn7`/`fn8`, `fs7`/`fs8`, 9-12 digit decimals, mostly-above-2^24 `fover`) the cost over the
  scalar tier is 0-4% (fl12 +4%: the worst; fl9 +2%): the sniff and the window attempt back off to every 256 / 288 tokens and the scalar tier runs in bursts
  between attempts. The scalar tier with its bookkeeping per token was 4-18% slower before (the burst restructure).
- Not covered (documented, not built): tokens of 8 digits plus a dot (9 bytes, 10 with a sign) and decimals above 2^24 stay on the scalar tier; fixed-width
  integer tokens (no dot) are not locked by `decode_floats` (the integer window takes them, `decode_ints` locks them); double output.
- Tests: `core/tests/decode_floats_test.cpp` (9 cases: boundaries and junk, uniform shapes of every integer/fraction length, offsets, soup, corrupted tokens in
  locked runs, capacity with a canary, number characters as separators, division identity over dense and random mantissas), counters in
  `number_stats_test.cpp`; matrix scalar 206, sse2 206, test-avx2 193, asan 206, asan-avx2 206, tsan 206.

## S3a: tiny fields (numeric fields under 16 bytes; REQ-050, DES-027; ISS-048 .. ISS-051)
Rows `tiny/<setup>/<api>` in `hl7core_simd_bench` (22 s for the group: `--filter=tiny/` skips the other groups' self-checks), tables by `eval/perf/tiny_report.py`:
**cycles per field** (TSC reference cycles, minimum of five pinned runs, `--cpu=2`, `setarch -R`); independent fields in one buffer with a `|` after each, one API call
per field. APIs: `cb` = `for_each_number` (callback), `bulk` = `decode_numbers`, `f32` = `decode_floats`, `i16`/`i32` = `decode_ints`. Setups: `t1d1` one digit, `t1i3` 3 digits,
`t1i3s` `-dd`, `t1i6` 6 digits, `t1x4` `dd.d` (98.6), `t1x5s` `-d.dd` (-0.85), `t1x6` `dd.ddd`, `t1x12` a 12-byte decimal, `t2i2` `dd~dd`, `t2x3` `d.d~d.d`,
`t<n>d1` n one-digit tokens separated by `~` (the per-token sweep, 1..15 bytes), `t8d1m` the same with a random `~`/`^` per token, `tbad` `abc`/`1e5`, `tmix` 1-4 tokens of random
shape (up to 15 bytes). Tokens per field are known for the per-token figures.

**Baseline (before S3a).** A field under 16 bytes never reaches a vector kernel; `decode_ints`/`decode_floats` ran their general loop (lock and window attempts, the 40-byte
window test, `int_token` whose SWAR branch needs 8 readable bytes before the end of the text, which a field never has). Per field: `cb` fixed cost about 0 and 14-16 cycles per
token; `bulk` +5 per token; `decode_floats` a fixed 24 cycles plus 28 per token; `decode_ints` a fixed 7-9 plus 24 per token: 1.7x-3x the callback form, for no reason of the data.

**What was built.** `ints_tiny<I>` and `floats_tiny` (`text.hpp`): one fused pass per token with no vector setup, no lock or window attempt and no pause bookkeeping, called from
a thin `decode_ints`/`decode_floats` when `size() < 16` (the 16 is the 16-byte compare of the general loop, not a tuned value). A field under 16 bytes holds at most 15 digits, which cannot
overflow a `uint64_t`, so the magnitude needs no overflow guard (`int_fit` does the range test); `floats_tiny` converts a plain decimal of at most 8 digits with m <= 2^24 as
`float(m) / 10^f` (exact, see S3b) and gives every other token to `float_slow` (`from_chars`). The check sits in a wrapper around the unchanged general loop: placed inside `decode_ints` it
cost the long-field `mix1-5` row 6-7% (10.7 to 11.6-11.8 cycles/token, same code otherwise: code layout of the hot loop).

**Result** (cycles per field, before / after, minimum of five pinned runs each):

| setup | f32 before | f32 after | i16 before | i16 after | i32 before | i32 after |
|---|---:|---:|---:|---:|---:|---:|
| t1d1 | 43.1 | 15.3 | 35.2 | 11.5 | 35.4 | 11.5 |
| t1i3 | 52.8 | 19.9 | 43.6 | 15.6 | 44.5 | 16.5 |
| t1i3s | 50.3 | 18.7 | 43.9 | 12.5 | 43.1 | 12.5 |
| t1i6 | 66.7 | 29.3 | 60.7 | 23.1 | 60.7 | 24.9 |
| t1x4 | 59.1 | 22.5 | - | - | - | - |
| t1x5s | 60.5 | 22.2 | - | - | - | - |
| t1x6 | 67.8 | 29.2 | - | - | - | - |
| t1x12 | 155.7 | 114.6 | - | - | - | - |
| t2i2 | 98.0 | 38.5 | 68.5 | 31.6 | 68.9 | 29.3 |
| t2x3 | 103.5 | 41.6 | - | - | - | - |
| t2d1 | 84.2 | 33.3 | 56.8 | 25.7 | 58.0 | 23.8 |
| t4d1 | 145.0 | 61.2 | 100.7 | 45.8 | 103.4 | 43.5 |
| t8d1 | 244.2 | 126.2 | 206.1 | 95.2 | 205.6 | 96.0 |
| t8d1m | 244.2 | 126.9 | 316.0 | 96.0 | 317.6 | 95.3 |
| tbad | 98.8 | 83.7 | - | - | - | - |
| tmix | 214.8 | 153.4 | - | - | - | - |

Per token (one-digit sweep): `decode_ints` 24 -> 11.7, `decode_floats` 28 -> 15.5 (the callback form: 15.7); fixed cost per field 8 -> 0 (ints), 24 -> 0 (floats). Both are now at or
below `for_each_number`. Full tables of this run:

**Cycles per field** (minimum over the runs)

| setup | cb | bulk | f32 | i16 | i32 |
|---|---:|---:|---:|---:|---:|
| t1d1 | 12.5 | 22.0 | 15.3 | 11.5 | 11.5 |
| t1i3 | 20.8 | 26.0 | 19.9 | 15.6 | 16.5 |
| t1i3s | 18.7 | 23.6 | 18.7 | 12.5 | 12.5 |
| t1i6 | 26.1 | 33.2 | 29.3 | 23.1 | 24.9 |
| t1x4 | 23.8 | 29.2 | 22.5 | - | - |
| t1x5s | 25.2 | 29.0 | 22.2 | - | - |
| t1x6 | 28.4 | 34.3 | 29.2 | - | - |
| t1x12 | 40.5 | 48.4 | 114.6 | - | - |
| t2i2 | 32.4 | 42.5 | 38.5 | 31.6 | 29.3 |
| t2x3 | 41.6 | 49.7 | 41.6 | - | - |
| t2d1 | 28.8 | 37.6 | 33.3 | 25.7 | 23.8 |
| t3d1 | 45.8 | 58.0 | 47.7 | 36.7 | 33.5 |
| t4d1 | 58.6 | 76.2 | 61.2 | 45.8 | 43.5 |
| t5d1 | 71.5 | 94.5 | 76.7 | 57.5 | 54.5 |
| t6d1 | 85.4 | 124.5 | 91.2 | 69.7 | 68.1 |
| t8d1 | 126.9 | 162.9 | 126.2 | 95.2 | 96.0 |
| t8d1m | 127.5 | 295.9 | 126.9 | 96.0 | 95.3 |
| tbad | 75.9 | 85.1 | 83.7 | - | - |
| tmix | 159.3 | 170.9 | 153.4 | - | - |

**Cycles per token** (fields with a fixed token count)

| setup | cb | bulk | f32 | i16 | i32 |
|---|---:|---:|---:|---:|---:|
| t1d1 | 12.5 | 22.0 | 15.3 | 11.5 | 11.5 |
| t1i3 | 20.8 | 26.0 | 19.9 | 15.6 | 16.5 |
| t1i3s | 18.7 | 23.6 | 18.7 | 12.5 | 12.5 |
| t1i6 | 26.1 | 33.2 | 29.3 | 23.1 | 24.9 |
| t1x4 | 23.8 | 29.2 | 22.5 | - | - |
| t1x5s | 25.2 | 29.0 | 22.2 | - | - |
| t1x6 | 28.4 | 34.3 | 29.2 | - | - |
| t1x12 | 40.5 | 48.4 | 114.6 | - | - |
| t2i2 | 16.2 | 21.2 | 19.2 | 15.8 | 14.6 |
| t2x3 | 20.8 | 24.8 | 20.8 | - | - |
| t2d1 | 14.4 | 18.8 | 16.7 | 12.8 | 11.9 |
| t3d1 | 15.2 | 19.3 | 15.9 | 12.2 | 11.2 |
| t4d1 | 14.7 | 19.0 | 15.3 | 11.5 | 10.9 |
| t5d1 | 14.3 | 18.9 | 15.3 | 11.5 | 10.9 |
| t6d1 | 14.2 | 20.7 | 15.2 | 11.6 | 11.3 |
| t8d1 | 15.9 | 20.4 | 15.8 | 11.9 | 12.0 |
| t8d1m | 15.9 | 37.0 | 15.9 | 12.0 | 11.9 |
| tbad | 75.9 | 85.1 | 83.7 | - | - |

**Line through the one-digit n-token sweep (t1d1 .. t8d1): fixed cost per field and cost per token**

|  | cb | bulk | f32 | i16 | i32 |
|---|---:|---:|---:|---:|---:|
| fixed per field | -3.7 | -2.6 | 0.4 | 0.6 | -1.7 |
| per token | 15.7 | 20.5 | 15.5 | 11.7 | 11.8 |

**decode_numbers minus for_each_number, cycles per field**

| setup | bulk - cb |
|---|---:|
| t1d1 | 9.5 |
| t1i3 | 5.2 |
| t1i3s | 4.8 |
| t1i6 | 7.1 |
| t1x4 | 5.4 |
| t1x5s | 3.7 |
| t1x6 | 5.9 |
| t1x12 | 7.9 |
| t2i2 | 10.0 |
| t2x3 | 8.0 |
| t2d1 | 8.8 |
| t3d1 | 12.2 |
| t4d1 | 17.5 |
| t5d1 | 23.0 |
| t6d1 | 39.1 |
| t8d1 | 36.0 |
| t8d1m | 168.5 |
| tbad | 9.2 |
| tmix | 11.6 |


**Dropped, with numbers.**
- *Window on a padded copy* (DES-027's 9-15 byte rule; `tiny/t3d1..t8d1/f32_win`, the field copied into a zero-padded local with a separator appended, then `floats_window`): a flat 171
  cycles per field for 3-8 tokens against 44-120 for the tiny loop: loses at every size, removed from the plan.
- *A tiny loop for the double API* (`numbers_tiny`, the general path of `number_walk` inlined over a local sink copy): bulk +18% on single-token fields (t1i3 26.3 -> 31.1, t1x4 29.6 -> 35.3), -5% on
  multi-token fields; without the copy callback +15%: lost on a regime, dropped. `for_each_number`/`decode_numbers` are unchanged (the double bulk rows moved up to 14% between builds with identical
  code: layout noise of `number_walk<scalar, ArraySink>`, which is out of line).
- *Bounded overlapping loads and a SWAR value* (DES-027, plan T-c/T-d): not built. The fused loop costs 11.5-16.5 cycles for 1-3 digit integers, where T0's SWAR with validity needs 8-15 plus the
  load assembly, and a single-pass loop cannot know the digit count before it converts; tokens of 5+ digits in a field under 16 bytes are not a waveform shape. Revisit only if a tiny-field
  workload with 6+ digit tokens appears (t1i6: 23-25 cycles, 1.4x the 3-digit cost per digit).
- *Branch-free separator test* (`min(c ^ rep, c ^ comp) == 0`, replacing `c == rep || c == comp`): fixes the mispredict below but costs the callback path 17% on single-separator text (the realistic
  case; GCC turns the bitwise-or form back into two branches), reverted.

**Finding, not fixed: mixed separators.** The short-circuit `c == rep || c == comp` is a data-dependent branch when the text mixes `~` and `^` at random: ~0.5 mispredicts per token in the out-of-line
`number_walk<scalar, ArraySink>` (`t8d1m` bulk 296 against 163 for the same field with one separator; before S3a `decode_ints` 316 against 206 and `decode_floats` 244 against 244). The tiny
loops of `decode_ints`/`decode_floats` do not show it (95 cycles for both separator patterns). Real text separates a field's tokens with one character; only `decode_numbers` shows the effect.

**Other findings.** (1) `decode_floats` treats underflow to zero (`1e-90`) as bad, as `parse_double` does through `from_chars`; the test references follow (`strtof` with `ERANGE` and a zero result).
(2) 9-15 byte decimals (t1x12, 11 digits) cost 115 cycles in `decode_floats` (`from_chars`) against 41 for the double path (mantissa to 15 digits in a double): a float
from a 15-digit mantissa is not bit-identical to `strtof` (double rounding), so no change. (3) Tests: `core/tests/tiny_fields_test.cpp` (every string of length 1..5 over a 10-character alphabet,
60,000 random strings of length 6..15, typical fields at every length 1..40; all five APIs, capacities 16 and 1, exact-size heap buffers); counters are the existing `ints_scalar_tok`/`floats_scalar_tok`.

## S3c: 16-byte window with a whole-window validity test (DES-030; ISS-039, ISS-052, ISS-053)
`number_window16` (`text.hpp`, SSE2 only) replaces the inline 16-byte window of `number_walk` for every window variant: the `w16` build, and the 16-byte fallback behind the 32-byte window
and the locks in AVX2 builds. For windows whose tokens differ in length or sign: 16-bit masks (digits | separators | signs at token starts, a digit after every sign, no token of 9+ bytes) for
the bytes up to the last separator, then `swar_value` per token without a per-token validity test and the sign or-ed into bit 63. For windows of equal-length tokens (separators exactly
every L + 1 bytes: one compare with `kStrideMask16[L]`) the per-token validity loop of the old window is kept, because its branches predict well and the window test would only add its fixed
cost. It returns 0 (window taken), 1 (stopped at an offending token; the caller backs off 8 general tokens) or 2 (no separator).

**How it was found.** A first version (window test for every window) won 30-44% on mixed and signed integers but lost 4-39% on uniform runs (`int_L4` +30%, `int_L8` +38%); the stride dispatch
removed those losses. Measured first as `NumWin::w16v` next to the old `w16` in the same binary (parity test and bench rows for both), then adopted everywhere and the old window deleted.

Baseline ("before") is the old window, "after" the shipped one; cycles per token (TSC reference cycles), `~` separators, minimum of five pinned runs (`--cpu=2`, `setarch -R`, `--no-cold`):

**SSE2-only build (`-march=x86-64`): cycles per token, `~` separators, minimum of five pinned runs; `w16` is the 16-byte window alone (callback), `bulk_w16` through `decode_numbers`**

| regime | w16 before | after | ratio | bulk_w16 before | after | ratio |
|---|---:|---:|---:|---:|---:|---:|
| int_L1 | 16.3 | 15.6 | 0.95 | 17.8 | 15.8 | 0.89 |
| int_L2 | 17.3 | 16.2 | 0.94 | 18.6 | 16.8 | 0.90 |
| int_L3 | 18.0 | 16.6 | 0.92 | 19.3 | 17.2 | 0.89 |
| int_L4 | 16.9 | 15.6 | 0.92 | 18.0 | 16.9 | 0.94 |
| int_L5 | 24.0 | 22.3 | 0.93 | 24.9 | 22.6 | 0.91 |
| int_L6 | 24.4 | 22.4 | 0.92 | 25.0 | 22.6 | 0.90 |
| int_L7 | 23.8 | 22.1 | 0.93 | 24.5 | 22.1 | 0.90 |
| int_L8 | 27.9 | 27.1 | 0.97 | 29.6 | 27.6 | 0.93 |
| int_neg_L4 | 19.3 | 17.8 | 0.92 | 20.8 | 18.4 | 0.88 |
| int_mixed1-5 | 33.7 | 24.9 | 0.74 | 36.3 | 25.8 | 0.71 |
| int_signed1-5 | 43.7 | 26.4 | 0.60 | 45.9 | 27.2 | 0.59 |
| int_chg8-64 | 22.2 | 21.1 | 0.95 | 23.5 | 22.0 | 0.94 |
| int_shape_chg | 20.8 | 19.7 | 0.95 | 21.9 | 20.3 | 0.92 |
| mixed_shapes | 22.8 | 21.6 | 0.95 | 24.6 | 22.4 | 0.91 |
| int_L3_f4-8 | 26.0 | 26.0 | 1.00 | 30.6 | 28.4 | 0.93 |
| int_L6_f4-8 | 32.8 | 32.3 | 0.98 | 37.2 | 33.8 | 0.91 |
| int_L4_bad1 | 17.5 | 16.2 | 0.93 | 18.8 | 17.6 | 0.94 |
| dec_fixed2 | 56.5 | 56.0 | 0.99 | 62.9 | 57.5 | 0.91 |
| dec_varfrac | 85.1 | 82.6 | 0.97 | 86.3 | 85.3 | 0.99 |
| dec_sig3-12 | 113.6 | 106.0 | 0.93 | 111.1 | 109.8 | 0.99 |
| fld_L1_n16 | 16.3 | 16.2 | 0.99 | 19.4 | 17.1 | 0.88 |
| fld_L1_n32 | 16.1 | 15.7 | 0.97 | 18.1 | 16.0 | 0.89 |
| fld_L3_n12 | 19.4 | 18.8 | 0.97 | 22.2 | 20.2 | 0.91 |
| fld_L3_n32 | 18.1 | 17.1 | 0.95 | 19.8 | 17.9 | 0.91 |
| fld_L6_n12 | 25.8 | 24.3 | 0.94 | 27.5 | 25.5 | 0.92 |
| fld_L6_n32 | 24.6 | 22.8 | 0.92 | 25.2 | 23.3 | 0.92 |

**AVX2 build (`x86-64-v3`): the 16-byte window behind the 32-byte one: cycles per token, `~` separators, minimum of five pinned runs; `w16` is the 16-byte window alone (callback), `bulk_w16` through `decode_numbers`**

| regime | w16 before | after | ratio | bulk_w16 before | after | ratio |
|---|---:|---:|---:|---:|---:|---:|
| int_L1 | 15.7 | 14.8 | 0.94 | 17.5 | 15.8 | 0.91 |
| int_L2 | 16.6 | 15.5 | 0.93 | 18.6 | 16.7 | 0.90 |
| int_L3 | 17.1 | 15.9 | 0.93 | 19.2 | 17.0 | 0.89 |
| int_L4 | 15.8 | 15.1 | 0.96 | 18.2 | 16.5 | 0.91 |
| int_L5 | 22.1 | 20.9 | 0.95 | 24.2 | 22.6 | 0.93 |
| int_L6 | 22.1 | 21.1 | 0.95 | 24.4 | 22.5 | 0.92 |
| int_L7 | 21.8 | 20.8 | 0.96 | 23.9 | 22.3 | 0.93 |
| int_L8 | 25.8 | 25.6 | 0.99 | 30.3 | 27.4 | 0.90 |
| int_neg_L4 | 18.6 | 17.0 | 0.92 | 21.1 | 18.4 | 0.87 |
| int_mixed1-5 | 32.5 | 23.5 | 0.72 | 35.7 | 24.5 | 0.68 |
| int_signed1-5 | 42.2 | 25.0 | 0.59 | 45.4 | 25.9 | 0.57 |
| int_chg8-64 | 20.6 | 20.1 | 0.98 | 23.4 | 21.8 | 0.93 |
| int_shape_chg | 19.5 | 18.6 | 0.95 | 21.8 | 20.1 | 0.92 |
| mixed_shapes | 22.9 | 20.4 | 0.89 | 24.0 | 22.5 | 0.94 |
| int_L3_f4-8 | 26.4 | 25.5 | 0.97 | 28.3 | 27.8 | 0.98 |
| int_L6_f4-8 | 31.4 | 30.2 | 0.96 | 34.4 | 33.0 | 0.96 |
| int_L4_bad1 | 16.7 | 15.5 | 0.93 | 18.8 | 17.1 | 0.91 |
| dec_fixed2 | 58.2 | 57.6 | 0.99 | 57.9 | 58.6 | 1.01 |
| dec_varfrac | 85.3 | 84.4 | 0.99 | 84.8 | 85.6 | 1.01 |
| dec_sig3-12 | 113.8 | 111.6 | 0.98 | 109.3 | 113.5 | 1.04 |
| fld_L1_n16 | 18.1 | 17.1 | 0.94 | 17.9 | 18.6 | 1.04 |
| fld_L1_n32 | 16.8 | 15.8 | 0.94 | 17.4 | 16.5 | 0.95 |
| fld_L3_n12 | 19.5 | 17.9 | 0.92 | 20.4 | 19.9 | 0.98 |
| fld_L3_n32 | 17.7 | 16.4 | 0.93 | 19.5 | 17.7 | 0.91 |
| fld_L6_n12 | 23.6 | 22.8 | 0.96 | 25.6 | 24.3 | 0.95 |
| fld_L6_n32 | 22.5 | 21.2 | 0.94 | 24.3 | 22.7 | 0.94 |

**Reading.**
- The mixed and signed regimes (what the old window mispredicts on) drop 25-43%: `int_mixed1-5` 33.7 -> 25.4 (SSE2), `int_signed1-5` 43.7 -> 26.8; the uniform runs gain 3-10% as well (a smaller function
  without the `plain`/`cool` bookkeeping inside the walk loop); decimals and the remaining field-size rows are within noise.
- AVX2 build, shipped variants after the change (`lock8`, `bulk_lock8`, the default `for_each_number`/`decode_numbers`): the worst row over all regimes is `dec_fixed2` +3%, the best -14%
  (`bulk_lock8` `fld_L1_n16`); `w16`: no row above +2%. The non-default bench variants `w32` and `lock4` moved up to +7% and +14% on a few field-size rows (`fld_L3_n8`, `fld_L1_n16`) though
  their code did not change for those fields: layout noise of separately instantiated `walk_sum<W>` templates, the same as the +-14% seen on fields under 16 bytes, which take the same path in
  every variant; `perf stat` on a +8% row showed fewer instructions than before and a different branch-miss count, not more work.
- Fields under 16 bytes never reach the window (S3a); the SSE2 build's `short_fields` is unchanged.
- Counters: `tok_w16` is still counted once per token. Tests: `simd_parity_test.cpp` (every shape and offset, callback and bulk, capacity limits) passes on the scalar, sse2, avx2, asan, asan-avx2 and tsan presets.

## S4: escape flag in the parse scan, `Message::has_escape()` (REQ-046, DES-025; ISS-031, ISS-054, ISS-055)
`Message::has_escape()` is true iff the escape character (`separators().esc`) occurs in the body outside the encoding-characters field (MSH-2, which holds it by definition, so a plain search
would always say yes). Set by the parse scan in all three kernels (`core/parse/parsers/message.cpp`): a vector compare of the escape character ORed into one accumulator per block (a compare and an or per
32 or 16 bytes, one movemask at the end), the first block's escape bits masked with `~((1 << ek) - 1)` (the encoding field is at most 9 bytes, so it lies inside the first block), the scalar tail
compares `q >= ek`, the scalar reference uses `find`. `clear()` resets it. A handler can skip `unescape()` and its memchr for the whole message when it is false.

**Tests** (`core/tests/message_test.cpp`, 4 cases, all three scan kernels and the default entry point): equality with a search past MSH-2 for every fixture record and sample; an escape at every
position of bodies of 0..140 trailing bytes with CR, LF and CRLF terminators (block edges included); non-default escape characters with encoding fields of 3, 4 and 5 characters and two
field separators, an escape at every position; false for an escape only in MSH-2 (also twice, with a fifth encoding character equal to it), true after it, reset by `clear()` and by the next parse.

**Tokenize overhead** (`escape/<corpus>/parse` in `hl7core_simd_bench`, the first 4 MB of `eval/benches/corpus/<name>.hl7` cut at a record boundary, cycles per record, minimum of five pinned runs, flag
compiled out versus in, same source): messages 0.4-70 KB.

| corpus | records | with an escape outside MSH-2 | parse without | with | ratio | extra cycles/record |
|---|---:|---:|---:|---:|---:|---:|
| adt | 3825 | 3825 | 1510 | 1545 | 1.023 | +35 |
| vitals | 485 | 368 | 11509 | 11177 | 0.971 | -332 (noise) |
| alarm | 1561 | 1561 | 3313 | 3312 | 1.000 | 0 |
| lab | 1691 | 1627 | 3632 | 3475 | 0.957 | -157 (noise) |
| waveform | 59 | 18 | 22581 | 24317 | **1.077** | +1736 |
| mixed | 1282 | 1230 | 3952 | 3924 | 0.993 | -27 |

**Handler loop** (`unesc_all` = parse + `unescape()` of every field of every segment, `unesc_guarded` = the same behind `has_escape()`): saving per record averaged over all records, cycles:
adt 19, vitals 4934, alarm -26, lab 75, waveform 2957, mixed 699. The saving exists only for messages without an escape (waveform: 41 of 59); in the generated corpora nearly every
message carries escapes (the generator puts them in 15% of text fields), so the flag rarely helps there; real traffic's share is not known.

**Variants measured for the cost** (parse cycles/record, same runs; ratio against no flag): *movemask per block* (compare, movemask, and, or): adt 1.03, vitals 1.02, alarm 1.00, lab 1.01, mixed 1.01, **waveform 1.19**;
*vector OR per block* (shipped): 1.02, 1.00, 0.99, 0.95, 1.00, **1.10** (1.077 in the final A/B above); *memchr over the body after the scan*: 1.00, 1.01, 0.98, 1.02, 1.01, **1.11**.
Every approach pays one pass over the bytes: a waveform record is 70 KB in about 2,200 blocks of 32 bytes at roughly 10 cycles per block of scan work, so one more cycle per block is the 8-10%. The memchr form
costs the same on messages without an escape and less when an escape comes early (not measured separately).

**Opt-out (decided: `ParseOptions::escape_flag`).** `parse(buf, m, ParseOptions{false})` (also `parse_batch(..., opts)`) skips the escape scan entirely: `has_escape()` then reports true ("may contain"), so a handler that guards
`unescape()` with it still unescapes; the default stays on (REQ-046). Measured parse cycles per record, flag on against off (`escape/<corpus>/parse` and `parse_noflag`, minimum of five): adt 1486 / 1483, vitals 11579 / 11364, alarm 3303 / 3346,
lab 3577 / 3554, mixed 3863 / 3906, **waveform 24797 / 22755 (the flag costs 9%, 2,042 cycles per 70 KB record)**. Waveform-only pipelines opt out; the opt-out path is a separate instantiation (`parse_impl<V, false>`), so it carries no per-block cost.
Tests: `has_escape opt-out` in `message_test.cpp` (same index and `emit` as the default parse in every scan kernel, `has_escape()` true).

## S5: record splitting, field splitting and time parsing (ISS-032, ISS-056 .. ISS-059)
Three independent prototypes measured as bench variants first (pinned, minimum of five, `--cpu=2`, `setarch -R`, `--no-cold`; new rows and group shortcuts `split/`, `record/`, `time/` in `hl7core_simd_bench`),
then promoted; "before" is the previous form kept as a row (`memchr`: `detail::split_memchr` and the old `RecordSplitter` algorithm copied into the bench; `reference`: `TimeParser::parse_reference`).
Differential tests (persisted): `text_test.cpp` (`for_each_split` against `split_memchr`, pointer and size, lengths 0..140 and long views with 1-in-400 separators, exact-size buffers),
`corpus_test.cpp` (`RecordSplitter` against the old algorithm kept in the test: 80,000 random terminator soups of length 0..6300 plus an LF-LF / CRLF-CRLF / odd chain at every position of a 200-byte text,
records and all three counters), `time_test.cpp` (`parse` against `parse_reference`: 120,000 random and corrupted timestamps per zone for eight zones and a New York sweep of 1880-2100). Matrix: see the end of this section.

**What was built.**
- *F, `for_each_split` (`text.hpp`, `detail::split_mask`):* a separator mask per block (32 bytes AVX2, 16 SSE2), the pieces emitted with `tzcnt`/`blsr` and no call per piece; the last block is an overlapping load of the final
  bytes (bits already handled masked off), views of 8-15 bytes use two overlapping 8-byte loads in one register, shorter ones a byte loop, so no byte outside the view is read; a block without a separator hands the rest of the piece to
  `memchr` (long pieces). Used by the repetition, component and subcomponent walks.
- *R, `RecordSplitter::next` (`framing.cpp`, AVX2 builds only):* the boundary search on masks: the first LF followed by LF or CR LF, found from the LF and CR bits of two adjacent 32-byte blocks
  (`m2 = ml & (ml >> 1 | (mc >> 1 & ml >> 2))`), so a boundary costs no per-LF `memchr` call and mispredict; eight LF-free blocks in a row (a long segment, e.g. waveform) hand the rest to `memchr`. The chain length, counters
  and trimming are the old code. SSE2-only builds keep the old algorithm (below).
- *T, `TimeParser::parse` (`time.cpp`):* (T1) the 14 digits validated and converted with SWAR on two overlapping 8-byte words (one validity test for both, pair multiplies for year, month, day, hour, minute, second)
  instead of the `k` loop and six `digits()` loops; any failure falls to the old loops, so error codes and their precedence are unchanged. (T2) A per-year index (`year_first_`, built in the constructor) bounds the span
  search for local times to the spans between the first span of the year and of the next one (a binary search over 1-5 entries instead of ~600); immutable, so `parse` stays const and thread-safe. `parse_reference` is the previous form
  (the oracle of the differential test and the baseline row).

**`for_each_split`, cycles per piece** (minimum of five pinned runs; `memchr` = the form before S5, `current` = shipped)

| regime | AVX2 before | AVX2 after | ratio | SSE2 before | SSE2 after | ratio |
|---|---:|---:|---:|---:|---:|---:|
| huge1000-4000_c2-4 | 88.9 | 93.2 | 1.05 | 86.8 | 93.7 | 1.08 |
| len5-60_c2-11 | 29.2 | 19.6 | 0.67 | 29.0 | 21.4 | 0.74 |
| long30-60_c2-4 | 28.6 | 21.1 | 0.74 | 28.0 | 28.1 | 1.00 |
| short5-30_c1-3 | 33.2 | 33.1 | 1.00 | 32.6 | 33.3 | 1.02 |
| tiny2-8_c3-8 | 29.1 | 17.9 | 0.62 | 28.8 | 17.5 | 0.61 |
| tiny5-20_c2-6 | 32.9 | 23.9 | 0.73 | 33.1 | 24.8 | 0.75 |

**`RecordSplitter::next`, cycles per record** (minimum of five pinned runs; `memchr` = the form before S5, `current` = shipped)

| regime | AVX2 before | AVX2 after | ratio | SSE2 before | SSE2 after | ratio |
|---|---:|---:|---:|---:|---:|---:|
| adt_crlf | 945.0 | 360.5 | 0.38 | 945.0 | 958.1 | 1.01 |
| adt_lf | 934.5 | 351.7 | 0.38 | 934.5 | 936.6 | 1.00 |
| mixed_eol | 939.9 | 387.9 | 0.41 | 939.9 | 976.9 | 1.04 |
| tiny_lf | 538.6 | 100.9 | 0.19 | 553.5 | 542.6 | 0.98 |
| wave_crlf | 533.9 | 514.7 | 0.96 | 533.9 | 551.1 | 1.03 |
| wave_lf | 558.2 | 521.5 | 0.93 | 568.8 | 579.0 | 1.02 |

**`TimeParser::parse`, cycles per timestamp** (minimum of five pinned runs; `reference` = the form before S5, `current` = shipped)

| regime | AVX2 before | AVX2 after | ratio | SSE2 before | SSE2 after | ratio |
|---|---:|---:|---:|---:|---:|---:|
| ts14_frac9_offset | 140.8 | 113.4 | 0.81 | 137.3 | 113.8 | 0.83 |
| ts14_frac_offset | 128.6 | 107.3 | 0.83 | 126.6 | 109.3 | 0.86 |
| ts14_local_NY | 210.9 | 77.4 | 0.37 | 203.2 | 76.4 | 0.38 |
| ts14_local_dst | 209.0 | 92.7 | 0.44 | 199.9 | 92.1 | 0.46 |
| ts14_offset | 94.7 | 73.3 | 0.77 | 96.5 | 74.7 | 0.77 |

**Reading.**
- *Field split:* -25..-39% (AVX2) on pieces of 2-60 bytes and 1-8 components, equal on fields of 1-3 pieces; **loses 5% (AVX2) and 8% (SSE2) on pieces of 1,000-4,000 bytes** (the `memchr` handoff costs a block compare and a call per piece;
  `memchr` itself runs at 32 bytes a cycle). SSE2 `long30-60` equals `memchr`. Recorded as the one losing regime of the promoted forms (the SSE2 +8% is just above the 7.5% bound); long pieces are not a shape of HL7 text fields.
- *Record split:* AVX2 builds -62% (ADT, CRLF, mixed terminators), -81% (segments of 1-6 bytes), waveform (one 4 KB segment per message) -4..-7%. SSE2-only builds keep the old form: with 16-byte blocks the same scan loses 6-11% on waveform
  records (the shipped `memchr` runs AVX2 code regardless of `-march`) and gains 35% on ADT, so no single form wins everywhere there.
- *Time parse:* -17..-23% for offset timestamps and fractions, **-56..-63% for local times** (the span search was a third of the cost); error and value behaviour identical (differential tests).
- *Found on the way:* the jump test written as `zeros >= kJump && !l1` was compiled with `!l1` first, a branch on the LF density of the block, mispredicted at every other block (record ADT 656 cycles against 361 with the single combined
  `(zeros >= kJump) & (l1 == 0)`); the memchr jump inside the scanning loop doubled the time on short segments through spills (the loop and the jump are separate functions in the prototype's winning form). A prototype of the
  same loop with `kJump`-block tracking written as a branch on `l0 | l1` was 2x slower than the branch-free counter.
- *Not built:* an SSE2 record splitter (above), a SWAR fraction and offset parse (T3: the fraction loop is 9 cycles for 9 digits; the remainder of the 73 cycles is `days_from_civil` and the offset logic).

## S6: end-to-end before/after in the runner (ISS-033)
`eval/perf/e2e_bench.sh` builds `hl7core_runner` for the library as of 0e77a78 (before the SIMD work: `git archive` into `build/e2e_before_src`, today's runner source on top with `-DHL7CORE_RUNNER_LEGACY_LIB=1`)
and for the working tree (callback form, bulk form with `-DHL7CORE_RUNNER_BULK=1`, a stats build with `-DHL7CORE_RUNNER_NUMBER_STATS=ON`), and runs each on the generated corpora (`eval/benches/corpus/*.hl7`, 22 MB each) at one thread,
pinned (`taskset -c 2`, `setarch -R`), the runner's own pass rule (warm-up, then >= 2 s and >= 3 passes, median pass), three runs per cell, median of the three. `noesc` is the tokenize task with `--no-escape-flag`
(`ParseOptions{false}`). Every variant's `segments`/`obx`/`values` equal `before`'s, and a `number_digest` pass (tool `core/tests/number_digest.cpp`, ISS-197; formerly the runner's `--checksum`) hashes the bit pattern of every decoded number (FNV-1a, stream order) per build: all agree. Reports and tables carry numbers only.
Machine: i7-11850H, 2.5 GHz TSC; `eval/perf/e2e_report.py` prints the tables below.

**tokenize: MB/s and microseconds per message, one thread** (median of 3 runs of the runner's median pass)

| class | messages | MB/s before | after | ratio | bulk | ratio | noesc | ratio | us/msg before | after |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| adt | 20085 | 1452 | 1437 | 0.99 | 1468 | 1.01 | 1483 | 1.02 | 0.75 | 0.76 |
| vitals | 2602 | 1215 | 1219 | 1.00 | 1200 | 0.99 | 1220 | 1.00 | 6.96 | 6.94 |
| alarm | 8250 | 1109 | 1124 | 1.01 | 1098 | 0.99 | 1114 | 1.00 | 2.40 | 2.37 |
| lab | 8833 | 1069 | 1068 | 1.00 | 1076 | 1.01 | 1072 | 1.00 | 2.33 | 2.33 |
| waveform | 305 | 5102 | 4793 | 0.94 | 4772 | 0.94 | 5045 | 0.99 | 14.17 | 15.08 |
| mixed | 6912 | 1322 | 1326 | 1.00 | 1319 | 1.00 | 1328 | 1.00 | 2.41 | 2.40 |

**extract: MB/s and microseconds per message, one thread** (median of 3 runs of the runner's median pass)

| class | messages | MB/s before | after | ratio | bulk | ratio | noesc | ratio | us/msg before | after |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| adt | 20085 | 1382 | 1363 | 0.99 | 1360 | 0.98 | - | - | 0.79 | 0.80 |
| vitals | 2602 | 1047 | 1041 | 0.99 | 985 | 0.94 | - | - | 8.08 | 8.12 |
| alarm | 8250 | 971 | 961 | 0.99 | 949 | 0.98 | - | - | 2.75 | 2.77 |
| lab | 8833 | 924 | 917 | 0.99 | 878 | 0.95 | - | - | 2.69 | 2.72 |
| waveform | 305 | 521 | 1074 | 2.06 | 803 | 1.54 | - | - | 138.84 | 67.33 |
| mixed | 6912 | 836 | 1004 | 1.20 | 921 | 1.10 | - | - | 3.81 | 3.17 |

**Equivalence** (segments / obx / values of every variant against before, and the checksum of the decoded numbers)

| class | tokenize checks | extract checks | numbers decoded | checksum |
|---|---|---|---:|---|
| adt | agree | agree | 0 | agree |
| vitals | agree | agree | 268645 | agree |
| alarm | agree | agree | 0 | agree |
| lab | agree | agree | 238534 | agree |
| waveform | agree | agree | 5395063 | agree |
| mixed | agree | agree | 1237254 | agree |

**Number-decode shapes** (tokens by kernel, share of all decoded tokens; `--number-stats` of the extract task, all passes)

| class | tokens | general | 16-byte window | 32-byte window | stride | lock | lock8 |
|---|---:|---:|---:|---:|---:|---:|---:|
| adt | 0 | 0.0% | 0.0% | 0.0% | 0.0% | 0.0% | 0.0% |
| vitals | 25532020 | 100.0% | 0.0% | 0.0% | 0.0% | 0.0% | 0.0% |
| alarm | 0 | 0.0% | 0.0% | 0.0% | 0.0% | 0.0% | 0.0% |
| lab | 19800994 | 100.0% | 0.0% | 0.0% | 0.0% | 0.0% | 0.0% |
| waveform | 523601172 | 0.0% | 0.0% | 32.2% | 1.6% | 0.0% | 66.1% |
| mixed | 106447532 | 10.6% | 0.0% | 28.9% | 1.4% | 0.0% | 59.0% |

**Reading.**
- *extract, waveform:* **2.06x** (521 -> 1074 MB/s, 139 -> 67 us per 70 KB message); *mixed* 1.20x. These are the classes whose OBX.5 are long integer runs: 66% / 59% of the waveform / mixed tokens go through the
  shape-locked 8-token kernel (`lock8`), 32% / 29% through the 32-byte window, 1.6% / 1.4% through the stride kernel, and 0% / 10.6% (mixed) through the general path. Sixteen-byte window and per-token kernels are not reached on these data.
- *extract, vitals, lab:* **flat (0.99)**: 100% of their tokens are decimals and take the general scalar path. SIMD decimals exist only for float output (`decode_floats`); double decimals are the deferred gap (ISS-047, REQ-043 text).
  *adt, alarm* have no numeric OBX.5.
- *tokenize:* flat (+-2%) on five classes; **waveform 0.94 with the escape flag on and 0.99 with it off** (the flag costs 6% of tokenize on 70 KB records, as the micro-benchmark said, 9% of parse). Splitting records and fields is outside these timed
  sections (the runner reads and splits before timing), so the S5 gains (record boundary masks, field split, time parse) do not show here.
- *bulk form* (`decode_numbers`, the runner sums the array afterwards): **slower than the callback end to end** (waveform 803 against 1074 MB/s, vitals 0.94, lab 0.95): the micro-benchmark rows for the bulk sink were 10-20% behind the callback
  already; here it adds an array pass and an `acc` loop over 12,000 doubles per message. The callback form stays the runner's default.
- *Not measured:* multiple threads (the runner supports `--threads`; the script runs one thread by design), `extract` of `full` task, and a real-data corpus: that run is yours.

**Real-data command** (numbers only; nothing but class "real", rates, counts and checksums is printed or written beside the lists):
```
eval/perf/e2e_bench.sh --group adt DIR_ADT --group mixed DIR_MIXED --cpu 2 --out OUT
```
The corpus arguments are those of `eval/benches/run_bench.py` (`--corpus`, `--group LABEL PATH...`, `--glob`, `--recursive`/`--no-recursive`); the labels are the classes in every table and no file name or path is printed. The script writes the list files to `OUT/lists/<label>.list`, builds the before/after trees if needed (the first call builds four, about 4 minutes), runs 3 repeats of each variant, and
prints the same four tables. Run it on a quiet machine; `--repeat 5` narrows the noise further.

## Open decisions investigated after S6
- *Why double and not float.* The contract is inherited: the legacy Python path produced Python floats (doubles) and kept them as `list<float64>` samples (DES-016); REQ-044 then wrote "doubles" into the bulk API. Nothing in the C++ library consumes
  `for_each_number` or `decode_numbers` (only the runner and benchmarks); the batch has float32 columns (narrowed from double, `append_f64`). Float output halves the store traffic and doubles the lanes of a divide, but is not bit-identical to the legacy doubles
  for decimals (0.1 widened from float is not the double 0.1), so switching the default is a precision decision, not a speed one. The synthetic corpora fit float exactly (waveform 1-3 digits, vitals up to 5, lab up to 4); real data is unknown.
- *Typed output is not automatically faster end to end.* Kernel rows say so (typed `decode_ints` 0.9-1.9 cycles per token against 3.2-5.3 for the double lock paths), but in the runner's waveform extract `decode_ints<int16_t>` ran at 899 MB/s against 1077 for the
  double callback (the synthetic waveform mixes 1-3 digit tokens, so most of its tokens go to the typed window, not the typed lock, and the double path has stride and lock8 kernels tuned for exactly this mix). Experiment only; not kept.
- *Double decimals (ISS-047).* Would reuse the float machinery: mantissa below 10^8 fits an int32 lane, `cvtepi32_pd` and `vdivpd` by 10^f are correctly rounded, so the result equals `parse_double`'s fast path bit for bit; estimated 3.5-5 cycles per token locked and 25-35 in the window
  against 57-108 today. It cannot help what the synthetic vitals and lab corpora contain (one value per OBX.5, fields under 16 bytes: 100% of their numeric tokens are scalar-tier tiny fields); it pays only for long fields of decimals.
  Decision rule: run `eval/perf/e2e_bench.sh` on real data; build it if `--number-stats` shows a large general-path share in fields of 32 bytes or more (a counter for that does not exist yet).
- *SSE2 record splitter.* Not built. Four thresholds of the 16-byte hybrid all lose 6-17% on waveform records (glibc's `memchr` already runs AVX2 code in an SSE2-compiled program), and `CMakeLists.txt` names x86-64-v3 the portable floor.
- *Long pieces in `for_each_split`* (+5% AVX2, +8% SSE2 at 1,000-4,000 bytes): an adaptive start (memchr from the first byte when the previous piece was a block or longer) made it worse (+10% there, and 30-60 byte pieces 0.83 instead of 0.74). Accepted as is.
- *Mixed `~`/`^` in one field* (`decode_numbers`, about one mispredict per two tokens): a branch-free separator test for the bulk instantiation only halves the 8-token mixed row (259 -> 128 cycles per field) but costs 5-18% on short single-token bulk rows. Not adopted.
- *A regression found on the way:* `for_each_number` with a callback on fields under 16 bytes was 13 cycles per field at 9e1a677 and 21 at 339f560 (and the mixed-separator row 118 -> 227): S5's mask-walk `for_each_split` grew `for_each_number_split`, which `number_walk_as` inlines, and the larger function was
  compiled worse. Keeping that reference path out of line and cold recovers most of it (callback 15.9, bulk 22 -> 16 cycles per field; mixed-separator callback row still 227); the runner TU was not affected (vitals and lab extract flat in S6).

## Types-S1: digit statistics, how many digits the values need (REQ-052, ISS-060)
`hl7core_runner --digit-stats --corpus-list LIST` (and `eval/perf/e2e_bench.sh --stats-only`, which also prints the tables via `eval/perf/e2e_report.py`) makes one untimed pass over the numeric OBX.5 tokens (value types NM and NA) and prints counts only: token kinds
(integer, decimal, exponent, junk), negatives, how many tokens fit int16, int32 and float exactly (at most 8 digits and a mantissa up to 16,777,216), integers beyond int32, decimals beyond float, histograms of integer digits, fraction digits and significant figures
(leading zeros stripped, trailing zeros as written), and the tokens per OBX.5 field. Digit strings are compared as text against the limits, so the tool uses no 64-bit value type; it prints no field text, identifier or value. It exists so that the int64 / double decision (REQ-052) is taken
from your data, not from the synthetic corpora below.

**Real data (owner's run of 2026-10-23, counts only).** adt: 3.4M records, 78.7M segments, no OBX at all. mixed: 845k records, 15.98M OBX; OBX.5 NM/NA holds 1.212G tokens, 99.3% of them in NA waveform fields (1.02M fields of 256+ tokens): 91.8% decimal, 28% negative, at most 4 integer digits, 6 fraction digits, 8 significant figures. NM (vitals, one value per field): 65.5% integer, at most 10 integer digits. Everything fits int16 except 15 NM integers of 10 digits (beyond int32) and 53,717 NA decimals of 8 digits with a mantissa above 2^24 (float32 rounds them: owner decision, rounded and counted, not an error). No int64 or double is needed for OBX.5 NM/NA. Outside OBX.5: 14-digit timestamps (TS, int64 by ruling), identifiers and phone numbers, and money amounts (PV1 charges, up to dddddd.dd, which float32 cannot hold; a decimal/cents representation is a later item). ST (1.65M numeric-looking tokens) and CWE are not decoded. Tool: `--digit-stats [--field-types FILE]`; `tools/codegen/hl7_field_types.py` builds FILE from HL7 conformance profile XML (`eval/perf/e2e_bench.sh --profile XML`); the report adds value-type rows, fields-by-needed-type counts (int16 / int32 / float / rounded / error, mixed, junk) and records affected, and the share of beyond-int32 integers that fit uint32.

**Digit statistics** (numeric OBX.5 tokens of types NM and NA; counts only; digits without leading zeros; the last bucket is 21 or more)

| class | tokens | integer | decimal | exponent | junk | negative | fits int16 | fits int32 | float exact | integer beyond int32 | decimal beyond float |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| adt | 0 | 0.00% | 0.00% | 0.00% | 0.00% | 0.00% | 0.00% | 0.00% | 0.00% | 0 | 0 |
| vitals | 268645 | 69.92% | 30.08% | 0.00% | 0.00% | 0.00% | 69.92% | 69.92% | 100.00% | 0 | 0 |
| alarm | 0 | 0.00% | 0.00% | 0.00% | 0.00% | 0.00% | 0.00% | 0.00% | 0.00% | 0 | 0 |
| lab | 238534 | 0.00% | 100.00% | 0.00% | 0.00% | 0.00% | 0.00% | 0.00% | 100.00% | 0 | 0 |
| waveform | 5395063 | 100.00% | 0.00% | 0.00% | 0.00% | 49.82% | 100.00% | 100.00% | 100.00% | 0 | 0 |
| mixed | 1237254 | 95.33% | 4.67% | 0.00% | 0.00% | 44.51% | 95.33% | 95.33% | 100.00% | 0 | 0 |

| class | integer digits p50 / p99 / p99.9 / max | fraction digits p50 / p99 / max | significant figures p50 / p99 / p99.9 / max | fields with 1 / 2-15 / 16-255 / 256+ tokens |
|---|---|---|---|---|
| adt | 0 / 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 / 0 | 0 / 0 / 0 / 0 |
| vitals | 2 / 3 / 3 / 3 | 0 / 2 / 2 | 2 / 5 / 5 / 5 | 268645 / 0 / 0 / 0 |
| alarm | 0 / 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 / 0 | 0 / 0 / 0 / 0 |
| lab | 2 / 3 / 3 / 3 | 1 / 1 / 1 | 3 / 4 / 4 / 4 | 238534 / 0 / 0 / 0 |
| waveform | 3 / 3 / 3 / 3 | 0 / 0 / 0 | 3 / 3 / 3 / 3 | 0 / 0 / 0 / 1808 |
| mixed | 3 / 3 / 3 / 3 | 0 / 2 / 2 | 3 / 4 / 5 / 5 | 130870 / 0 / 0 / 374 |


Synthetic corpora: every numeric token fits int16 and float exactly (integer digits at most 3, significant figures at most 5, no exponent, no junk, nothing beyond int32 or float); waveform and mixed fields hold 100-1,800 tokens (one waveform class has 256 or more tokens in every numeric field), vitals and lab fields hold one.
These corpora are generated; they say nothing about real data, and the real-data run (your side) is what decides whether any value kind wider than int16 / int32 / float32 is ever needed:
```
eval/perf/e2e_bench.sh --stats-only --group adt DIR_ADT --group mixed DIR_MIXED --out OUT
```
The corpus arguments are those of `eval/benches/run_bench.py` (same expansion code): `--corpus PATH...`, `--group LABEL PATH...` (repeatable; the label is the class in the tables), `--glob` (default `*.hl7`), `--recursive` (default) or `--no-recursive`; directories are searched recursively, dot files and directories skipped.

## Bench fixes found while taking the baseline
- `make_time_data` retried forever on regimes the parser rejects (12-digit, 8-digit timestamps: `too_short`), which spun at 100% CPU
  after the `ts14_frac_offset` row. Those regimes are removed and the generator aborts after too many rejects.

## 2026-10-26: float32 engine parity (ISS-072, REQ-059): integer-shape locks, 16-byte window, stride

> Naming (ISS-074): the 2026-10-26 sections below say `for_each_number` / `decode_numbers` for the double path; these are now `for_each_number_f64` / `decode_numbers_f64` (the old names are deprecated forwarders).
Harness `hl7core_floats_bench` (f32 only; every field checked against `detail::ref_f32` before timing; the timed call goes through an out-of-line
`decode_one`, so the rows do not depend on whether the compiler inlines `decode_floats` into the timing loop: with it inlined the same source gave
13 -> 21 cycles on `tiny/*` from unrelated code growth). Cycles per token (TSC reference cycles), minimum of 7 runs x 100 reps, `taskset -c 5 setarch -R`,
binaries alternated, "before" = HEAD `text.hpp` built with the same harness. Long rows: 300 tokens per field, `~` separated, 100 fields; `int/iN/pP` =
integer-only N digits, P% negative; `fix/iNfM/pP` = fixed N.M digits; `mix` = per field a random share of integers (N digits) and decimals (N.M) drawn
token by token, `mixrun` = the same in runs of about 24; `var` = random lengths; `wave/real` = runs of one shape (80%) or random shapes, 8% integers, 28% negative;
`mid*` = fields of 16..40 bytes. Noise: the same code measured twice differs by up to 3% (worst 6% on `mixrun/i2f3/p0`, SSE2 table: code unchanged there).

| decision | result |
|---|---|
| f32 integer-shape locks (K = 0): KEPT | AVX2: integer rows 11-22 -> 1.7-2.5 cycles/token (-79% .. -89%: `long/d1`, `int/i*/p0`, `int/i*/p100`); no row slower than +2.5% (those are locked rows at 2.9 cycles, 0.07 cycles); sign-mixed integers (`p50`) and mixed fields stay on the 32-byte window as before (a lock needs one length). SSE2 builds have no locks: unchanged. |
| f32 16-byte window (SSE2): NOT KEPT | SWAR kernel `floats_window16` (whole-window validity test as `floats_window`, per-token word with sign and dot removed, `swar_value`, float(m) / 10^f; declines/stops at a second dot or a mantissa above 2^24) was bit-identical but costs ~19 cycles per token in any shape (no pshufb/maddubs/BMI in SSE2; 156 cycles per 8-token call measured alone). Variable-length rows won 5-17% (`long/wave` -8%, `wave/real` -8%, `long/f7` -12%, `long/wide9` -12%, `fix/i4f3/p100` -17%, `var/p0` -6%, `p50` rows -20..-40%); short uniform rows lost 15-38% (`long/d1` +30%, `int/i2/p0` +38%, `short4/f1` +20%, `fix/i1f1/p0` +15%, `mixrun/i1f2/p0` +17%), and four variants (never gated; gate on the last two scalar token lengths; stay-scalar for 32 tokens after a uniform window; three uniform windows then 512 scalar tokens) kept losses of +16..+30% on those rows (the 3 sampling windows per 300-token field alone cost ~1260 cycles). AVX2 builds (tails and 16..39-byte fields, `mid6/f3`, `mid4/var`): no gain. CON-009: not kept; the kernel is not in the tree. |
| f32 stride kernels: NOT BUILT | The locks take every equal-shape run of 16+ tokens (2-4 cycles per token), the window the rest. On the real waveform data the double stride kernel carries 1.6% of the tokens (section above); a f32 stride kernel could save at most 1.6% x (window ~20 - stride ~8) = 0.2 cycles per token, under 1% of `long/wave` (37 cycles) and below the 3% gate. |

Not changed: `decode_floats` structure, sniff/backoff (`floats_lock` sniffs a first token without a dot as an integer shape: length 1..7 unsigned, 2..8 signed;
8 unsigned digits can exceed 2^24 and stay with the window), counters (the lock adds `parsed` 16 per block like the decimal lock; `floats_lock_tok`,
`floats_layout_exits` are shared). Integer locks go through `ints_reduce` (the integer engine's reduction) and apply the sign by xor on the float, so `-0` is -0.0f.
Tests: `decode_floats: integer-shape locks (K = 0)...`, `decode_floats: locked shapes changing mid-field...` (core/tests/decode_floats_test.cpp).

| row | AVX2 before | AVX2 after | delta | SSE2 before | SSE2 after | delta |
|---|---:|---:|---:|---:|---:|---:|
| tiny/1 | 36.03 | 36.04 | +0.0% | 34.60 | 34.78 | +0.5% |
| tiny/-12 | 23.02 | 23.02 | +0.0% | 21.02 | 21.02 | +0.0% |
| tiny/123 | 41.04 | 41.80 | +1.9% | 40.77 | 40.33 | -1.1% |
| tiny/1.5 | 41.59 | 41.47 | -0.3% | 40.15 | 40.36 | +0.5% |
| tiny/12.25 | 46.66 | 46.53 | -0.3% | 46.06 | 45.81 | -0.5% |
| tiny/-123456 | 32.04 | 32.04 | +0.0% | 29.54 | 29.54 | +0.0% |
| tiny/123456.7 | 56.45 | 53.68 | -4.9% | 52.35 | 52.51 | +0.3% |
| tiny/7 | 31.14 | 30.85 | -0.9% | 29.64 | 29.02 | -2.1% |
| short4/i1 | 29.83 | 29.90 | +0.2% | 30.89 | 30.80 | -0.3% |
| short4/i2 | 33.46 | 33.48 | +0.1% | 32.13 | 32.16 | +0.1% |
| short4/f1 | 56.14 | 55.23 | -1.6% | 39.95 | 39.97 | +0.1% |
| long/d1 | 11.43 | 2.38 | -79.2% | 14.12 | 14.12 | +0.0% |
| long/i3 | 16.29 | 16.39 | +0.6% | 38.67 | 38.78 | +0.3% |
| long/f3 | 20.72 | 20.75 | +0.1% | 43.20 | 43.17 | -0.1% |
| long/f7 | 49.15 | 49.14 | -0.0% | 57.98 | 57.88 | -0.2% |
| long/f8big | 112.41 | 112.59 | +0.2% | 122.51 | 122.27 | -0.2% |
| long/i8big | 107.04 | 107.01 | -0.0% | 109.50 | 109.63 | +0.1% |
| long/f8small | 94.40 | 94.17 | -0.2% | 97.20 | 97.19 | -0.0% |
| long/i8small | 103.97 | 104.92 | +0.9% | 106.09 | 106.07 | -0.0% |
| long/wide9 | 89.34 | 89.59 | +0.3% | 104.19 | 103.30 | -0.9% |
| long/wide10i | 91.72 | 91.56 | -0.2% | 102.22 | 102.31 | +0.1% |
| long/wave | 77.07 | 77.23 | +0.2% | 84.74 | 84.69 | -0.1% |
| int/i1/p0 | 11.41 | 2.37 | -79.2% | 14.12 | 14.12 | +0.0% |
| int/i1/p50 | 14.53 | 14.55 | +0.1% | 31.02 | 30.96 | -0.2% |
| int/i1/p100 | 17.59 | 1.96 | -88.9% | 18.11 | 18.11 | +0.0% |
| int/i2/p0 | 17.68 | 1.92 | -89.1% | 18.14 | 18.14 | +0.0% |
| int/i2/p50 | 18.29 | 18.13 | -0.9% | 34.47 | 34.52 | +0.1% |
| int/i2/p100 | 13.49 | 1.79 | -86.7% | 22.12 | 22.12 | +0.0% |
| int/i3/p0 | 13.61 | 1.69 | -87.6% | 22.14 | 22.13 | -0.0% |
| int/i3/p50 | 16.31 | 16.42 | +0.7% | 38.74 | 38.53 | -0.5% |
| int/i3/p100 | 17.98 | 2.21 | -87.7% | 26.13 | 26.13 | +0.0% |
| int/i4/p0 | 17.97 | 2.19 | -87.8% | 27.13 | 27.14 | +0.0% |
| int/i4/p50 | 20.53 | 20.56 | +0.1% | 44.91 | 44.66 | -0.6% |
| int/i4/p100 | 21.48 | 2.33 | -89.2% | 31.13 | 31.13 | +0.0% |
| fix/i1f1/p0 | 2.34 | 2.33 | -0.4% | 22.13 | 22.13 | +0.0% |
| fix/i1f1/p50 | 16.57 | 16.59 | +0.1% | 38.60 | 38.53 | -0.2% |
| fix/i1f1/p100 | 2.72 | 2.76 | +1.5% | 25.12 | 25.12 | +0.0% |
| fix/i1f2/p0 | 2.65 | 2.64 | -0.4% | 25.21 | 26.14 | +3.7% |
| fix/i1f2/p50 | 20.74 | 20.72 | -0.1% | 43.47 | 43.42 | -0.1% |
| fix/i1f2/p100 | 2.60 | 2.65 | +1.9% | 29.13 | 29.13 | +0.0% |
| fix/i1f3/p0 | 2.50 | 2.51 | +0.4% | 31.22 | 31.21 | -0.0% |
| fix/i1f3/p50 | 24.44 | 24.46 | +0.1% | 48.62 | 48.82 | +0.4% |
| fix/i1f3/p100 | 2.91 | 2.97 | +2.1% | 33.20 | 33.21 | +0.0% |
| fix/i1f4/p0 | 2.85 | 2.86 | +0.4% | 35.16 | 35.16 | +0.0% |
| fix/i1f4/p50 | 27.07 | 27.10 | +0.1% | 51.96 | 52.56 | +1.2% |
| fix/i1f4/p100 | 2.94 | 3.00 | +2.0% | 36.17 | 36.17 | +0.0% |
| fix/i1f5/p0 | 2.87 | 2.86 | -0.3% | 39.16 | 39.16 | +0.0% |
| fix/i1f5/p50 | 35.26 | 35.19 | -0.2% | 56.54 | 56.60 | +0.1% |
| fix/i1f5/p100 | 4.07 | 4.12 | +1.2% | 41.16 | 41.16 | +0.0% |
| fix/i1f6/p0 | 4.01 | 4.00 | -0.2% | 44.23 | 45.14 | +2.1% |
| fix/i1f6/p50 | 50.26 | 50.29 | +0.1% | 61.80 | 61.79 | -0.0% |
| fix/i1f6/p100 | 36.02 | 36.03 | +0.0% | 47.14 | 47.14 | +0.0% |
| fix/i2f1/p0 | 2.65 | 2.65 | +0.0% | 26.92 | 26.13 | -2.9% |
| fix/i2f1/p50 | 20.72 | 20.73 | +0.0% | 43.14 | 43.28 | +0.3% |
| fix/i2f1/p100 | 2.61 | 2.66 | +1.9% | 31.12 | 31.12 | +0.0% |
| fix/i2f2/p0 | 2.50 | 2.50 | +0.0% | 31.15 | 31.15 | +0.0% |
| fix/i2f2/p50 | 24.38 | 24.46 | +0.3% | 47.59 | 47.75 | +0.3% |
| fix/i2f2/p100 | 2.88 | 2.94 | +2.1% | 33.14 | 33.14 | +0.0% |
| fix/i2f3/p0 | 2.83 | 2.84 | +0.4% | 35.15 | 34.25 | -2.6% |
| fix/i2f3/p50 | 27.06 | 27.07 | +0.0% | 52.11 | 52.45 | +0.7% |
| fix/i2f3/p100 | 2.94 | 3.00 | +2.0% | 36.15 | 36.15 | +0.0% |
| fix/i2f4/p0 | 2.84 | 2.86 | +0.7% | 37.19 | 37.15 | -0.1% |
| fix/i2f4/p50 | 35.28 | 35.25 | -0.1% | 54.85 | 54.63 | -0.4% |
| fix/i2f4/p100 | 4.07 | 4.12 | +1.2% | 39.20 | 39.21 | +0.0% |
| fix/i2f5/p0 | 4.02 | 4.01 | -0.2% | 42.17 | 42.17 | +0.0% |
| fix/i2f5/p50 | 50.15 | 50.30 | +0.3% | 58.80 | 58.74 | -0.1% |
| fix/i2f5/p100 | 35.80 | 35.87 | +0.2% | 44.17 | 44.17 | +0.0% |
| fix/i3f1/p0 | 2.50 | 2.50 | +0.0% | 32.19 | 31.21 | -3.0% |
| fix/i3f1/p50 | 24.45 | 24.46 | +0.0% | 50.00 | 50.13 | +0.3% |
| fix/i3f1/p100 | 2.89 | 2.94 | +1.7% | 34.15 | 35.08 | +2.7% |
| fix/i3f2/p0 | 2.82 | 2.82 | +0.0% | 36.15 | 35.98 | -0.5% |
| fix/i3f2/p50 | 27.04 | 27.04 | +0.0% | 52.73 | 53.00 | +0.5% |
| fix/i3f2/p100 | 2.95 | 3.00 | +1.7% | 38.14 | 38.14 | +0.0% |
| fix/i3f3/p0 | 2.87 | 2.86 | -0.3% | 39.17 | 39.16 | -0.0% |
| fix/i3f3/p50 | 35.18 | 35.21 | +0.1% | 56.03 | 55.54 | -0.9% |
| fix/i3f3/p100 | 4.07 | 4.13 | +1.5% | 41.16 | 41.16 | +0.0% |
| fix/i3f4/p0 | 4.00 | 4.00 | +0.0% | 41.16 | 41.16 | +0.0% |
| fix/i3f4/p50 | 48.98 | 49.22 | +0.5% | 58.42 | 58.01 | -0.7% |
| fix/i3f4/p100 | 35.77 | 35.77 | +0.0% | 43.15 | 43.16 | +0.0% |
| fix/i4f1/p0 | 2.81 | 2.82 | +0.4% | 37.20 | 37.15 | -0.1% |
| fix/i4f1/p50 | 27.11 | 27.05 | -0.2% | 54.02 | 53.98 | -0.1% |
| fix/i4f1/p100 | 2.94 | 2.98 | +1.4% | 39.13 | 39.14 | +0.0% |
| fix/i4f2/p0 | 2.88 | 2.88 | +0.0% | 40.14 | 40.14 | +0.0% |
| fix/i4f2/p50 | 35.28 | 35.22 | -0.2% | 56.12 | 56.21 | +0.2% |
| fix/i4f2/p100 | 4.07 | 4.17 | +2.5% | 42.14 | 42.14 | +0.0% |
| fix/i4f3/p0 | 4.01 | 4.00 | -0.2% | 43.15 | 43.15 | +0.0% |
| fix/i4f3/p50 | 50.01 | 49.93 | -0.2% | 59.32 | 59.30 | -0.0% |
| fix/i4f3/p100 | 35.74 | 35.76 | +0.1% | 45.16 | 45.16 | +0.0% |
| mix/i1f2/p0 | 15.54 | 15.50 | -0.3% | 28.98 | 28.89 | -0.3% |
| mixrun/i1f2/p0 | 14.08 | 13.58 | -3.6% | 20.69 | 20.67 | -0.1% |
| mix/i1f2/p50 | 17.20 | 17.20 | +0.0% | 43.66 | 42.95 | -1.6% |
| mixrun/i1f2/p50 | 17.26 | 17.32 | +0.3% | 37.08 | 37.11 | +0.1% |
| mix/i2f3/p0 | 19.70 | 19.40 | -1.5% | 36.08 | 36.62 | +1.5% |
| mixrun/i2f3/p0 | 20.14 | 18.85 | -6.4% | 27.85 | 29.48 | +5.9% |
| mix/i2f3/p50 | 21.47 | 21.49 | +0.1% | 49.96 | 49.98 | +0.0% |
| mixrun/i2f3/p50 | 22.35 | 22.30 | -0.2% | 44.60 | 44.56 | -0.1% |
| mix/i3f1/p0 | 18.07 | 17.75 | -1.8% | 38.32 | 37.77 | -1.4% |
| mixrun/i3f1/p0 | 16.88 | 16.23 | -3.9% | 29.57 | 29.60 | +0.1% |
| mix/i3f1/p50 | 20.67 | 20.65 | -0.1% | 50.14 | 50.46 | +0.6% |
| mixrun/i3f1/p50 | 20.41 | 20.43 | +0.1% | 44.51 | 44.72 | +0.5% |
| mix/i1f6/p0 | 20.81 | 20.26 | -2.6% | 36.26 | 36.11 | -0.4% |
| mixrun/i1f6/p0 | 22.31 | 21.66 | -2.9% | 31.50 | 31.48 | -0.1% |
| mix/i1f6/p50 | 50.22 | 50.60 | +0.8% | 54.33 | 54.35 | +0.0% |
| mixrun/i1f6/p50 | 36.48 | 36.48 | +0.0% | 46.49 | 46.52 | +0.1% |
| var/p0 | 27.24 | 27.29 | +0.2% | 76.14 | 76.32 | +0.2% |
| var/p50 | 75.93 | 76.04 | +0.1% | 84.90 | 85.17 | +0.3% |
| var/p100 | 78.35 | 78.54 | +0.2% | 77.30 | 77.27 | -0.0% |
| wave/real | 37.05 | 37.17 | +0.3% | 56.98 | 57.09 | +0.2% |
| mid6/f3 | 53.29 | 53.14 | -0.3% | 46.23 | 46.29 | +0.1% |
| mid4/var | 104.82 | 103.88 | -0.9% | 89.24 | 88.84 | -0.4% |

## 2026-10-26: integer engines and double engine parity (ISS-072, REQ-048, REQ-043, REQ-059)
Harnesses: `hl7core_ints_bench` (`decode_ints<int16_t|uint16_t|int32_t|uint32_t>`, 158 rows, every field checked token by token against `detail::ref_int`
before timing, timed call out of line) and `hl7core_doubles_bench` (`decode_numbers(double*)` next to `decode_floats` on the same data). Cycles per token
(TSC reference cycles), minimum of 5 alternated runs x 60 reps, `taskset -c 5 setarch -R`. Rows are `<kind>/<engine>/<shape>`: `tiny` = one token under 16
bytes (`tNd` = N digits, `u` unsigned, `s` signed ('-' on half; '+' on half for the unsigned engines)); `short4` = 4 tokens joined by `~`, under 16 bytes;
`mid` = 16..40 bytes; `long` = 300 tokens per field: `dN/pP` = N digits, P% negative, `var` = random 1..5 digits, `run` = the same in runs of about 24, `real` =
1..4 digits with 30% negative on signed engines, `wide` = 6..10 digits (32-bit engines). Noise: the same code differs by up to 3%; unchanged code moves
by whole cycles with code layout (see the decisions).

| decision | result |
|---|---|
| Integer 16-byte window (SSE2): NOT KEPT | Kernel `ints_window16` (whole-window validity test as `number_window16`, 8-byte token word, `swar_value`, `int_fit`, stops at the first token it cannot take; ~55 lines, SSE2 builds only) was bit-identical and large wins on variable rows (SSE2 builds, `real` -47..-55%, `var/*` -45..-54%, `mid/var` -22..-33%, uniform `dN/p0` -8..-23%, `p50` -22..-27%), but it fails the rule that no row may lose: `long/i32/wide` +20% and `long/u32/wide` +15% (6..10-digit values: windows decline on 9-10 digits), and the `tiny/*`, `short4/*` rows move -25%..+30% in both directions with nothing but code layout (same tiny code; `decode_ints` inlines `ints_tiny` and the loop into one function). Five more variants, none dropping the wide-row loss: backoff after fewer than 2 tokens taken (2..64 scalar tokens); that plus a gate on the last scalar token length (<= 6, then <= 5 bytes); a fixed 8-token cooldown with no other state; the attempt moved out of line with its state in memory (worse: wide +32..+37%, tiny +10..+46%); `decode_ints_impl` out of line to isolate the tiny path (window code disabled: still wide +17%, tiny/u32 +13..+23%, so the loss is the loop's code generation, not the window). AVX2 builds have the 32-byte window and take the same fields: no change there. CON-009: not kept, the kernel is not in the tree. If a rule makes SSE2-only builds on small-integer arrays hot, this is the first thing to retry with a layout-controlled build (`-falign-functions=64 -falign-loops=32` removed all of the f64 layout swings below). |
| Integer stride kernels: NOT BUILT | The locks take every equal-length run of 16+ tokens at 1.3-2.6 cycles per token (AVX2: `long/*/dN/p0`, `p100`); the 32-byte window takes the rest (9-19 cycles). A stride kernel is a window-class kernel (at best ~8 cycles per token: f32 precedent), so it cannot beat the locks where they engage and does not engage elsewhere. |
| f64 per-token +/- sign lock (`pm`): KEPT | `decode_numbers` locks fixed-width tokens whose first byte is '+' or '-' per token (the integer engine's `lock_pm_ok` / `ints_reduce<.., true>` in `lock_emit<L, T, true>`; tried after the constant-sign lock fails; out of line `number_lock_pm`). `pm/i2f0` 7.7 -> 2.3, `pm/i3f0` 12.3 -> 3.0 (-70%, -76%; f32 on the same data 2.2 and 3.0). Tests: `simd parity: locked per-token sign shapes`. |
| f64 decimal-shape locks (K > 0): NOT BUILT | Measured against f32 on the same data (AVX2): fixed decimals 23-39 cycles per token against f32's locked 2.5-4.2 (8-11x), `pm/i1f2` 42 against 3.8 (11x), `wave/real` 57 against 40 (1.4x), `var/p0` 74 against 28. The ratio is far over 1.5x, but the kernel is not a reuse: the f64 walk has no dot-aware sniff (`number_window32` takes plain integers only, so decimal fields never reach `number_lock`), the tail pad (`kLockFill`) has no dot class, and both sinks would need it; f32's decimal lock lives in its own loop (`floats_lock`). The f64 engine is reached only through reviewed value rules (D4). Owner decision: build if a rule makes decimals hot on f64. |

Layout note (f64, AVX2): with the default flags the decimal rows of the new binary read +8..+13% (`fix/i1f1/p100` +13%, `fix/i1f6/p0` +10%) although the path they take (general path, no lock) has the same code; the new lock templates move the walk's alignment. Both binaries built with `-falign-functions=64 -falign-loops=32` agree within 0-3% on every row except the targeted ones (`fix/i1f6/p100` -4.9%, `int/i2/p0` -8.4% are the old binary's slower alignment), so the shift is alignment, not work. CON-009 gate decision for the owner: the default-flags binary does show it.

`hl7core_ints_bench`, baseline (code unchanged by this work: AVX2 = the table's first column) and the SSE2 window experiment (variant A, ungated). Columns: AVX2 build, SSE2 build, SSE2 build with `ints_window16`, delta.

| row | AVX2 | SSE2 | SSE2 + w16 | delta |
|---|---:|---:|---:|---:|
| tiny/i16/t1u | 14.01 | 14.01 | 13.01 | -7.1% |
| tiny/i16/t1s | 29.62 | 29.84 | 29.07 | -2.6% |
| tiny/i16/t2u | 17.01 | 18.02 | 16.01 | -11.2% |
| tiny/i16/t2s | 32.23 | 34.89 | 30.44 | -12.8% |
| tiny/i16/t3u | 20.02 | 20.02 | 19.02 | -5.0% |
| tiny/i16/t3s | 35.61 | 35.38 | 33.18 | -6.2% |
| tiny/i16/t4u | 23.02 | 22.02 | 22.02 | +0.0% |
| tiny/i16/t4s | 37.53 | 37.15 | 34.86 | -6.2% |
| tiny/i16/t5u | 24.02 | 28.02 | 21.03 | -24.9% |
| tiny/i16/t5s | 39.95 | 43.83 | 39.11 | -10.8% |
| tiny/i16/t6u | 25.02 | 30.02 | 24.02 | -20.0% |
| tiny/i16/t6s | 38.77 | 44.92 | 38.20 | -15.0% |
| tiny/i16/t8u | 24.49 | 30.02 | 23.83 | -20.6% |
| tiny/i16/t8s | 40.77 | 45.46 | 38.60 | -15.1% |
| tiny/i16/t9u | 26.84 | 32.02 | 26.02 | -18.7% |
| tiny/i16/t9s | 41.59 | 46.93 | 39.28 | -16.3% |
| tiny/i16/t10u | 28.98 | 34.02 | 28.28 | -16.9% |
| tiny/i16/t10s | 42.83 | 48.99 | 41.07 | -16.2% |
| short4/i16/i1 | 12.02 | 11.52 | 11.27 | -2.2% |
| short4/i16/i2 | 13.87 | 14.04 | 12.81 | -8.8% |
| short4/i16/i3 | 15.42 | 16.02 | 15.04 | -6.1% |
| short4/i16/var | 41.05 | 40.91 | 40.14 | -1.9% |
| mid/i16/i3 | 30.49 | 25.35 | 21.81 | -14.0% |
| mid/i16/var | 60.48 | 56.70 | 42.07 | -25.8% |
| long/i16/d1/p0 | 2.32 | 17.10 | 14.69 | -14.1% |
| long/i16/d1/p50 | 10.39 | 33.46 | 24.61 | -26.4% |
| long/i16/d1/p100 | 2.05 | 19.12 | 16.38 | -14.3% |
| long/i16/d2/p0 | 2.04 | 20.19 | 16.13 | -20.1% |
| long/i16/d2/p50 | 13.07 | 35.41 | 26.32 | -25.7% |
| long/i16/d2/p100 | 1.71 | 20.16 | 17.35 | -13.9% |
| long/i16/d3/p0 | 1.67 | 22.16 | 17.15 | -22.6% |
| long/i16/d3/p50 | 12.94 | 36.73 | 28.04 | -23.7% |
| long/i16/d3/p100 | 2.29 | 21.15 | 19.09 | -9.7% |
| long/i16/d4/p0 | 2.10 | 24.14 | 18.87 | -21.8% |
| long/i16/d4/p50 | 16.08 | 38.51 | 27.94 | -27.4% |
| long/i16/d4/p100 | 2.39 | 23.15 | 22.66 | -2.1% |
| long/i16/d5/p0 | 2.23 | 26.22 | 21.74 | -17.1% |
| long/i16/d5/p50 | 18.96 | 40.51 | 31.78 | -21.6% |
| long/i16/d5/p100 | 2.61 | 25.16 | 22.67 | -9.9% |
| long/i16/var/p0 | 12.66 | 45.59 | 21.27 | -53.3% |
| long/i16/run/p0 | 7.66 | 24.52 | 18.73 | -23.6% |
| long/i16/var/p50 | 13.60 | 54.43 | 30.02 | -44.8% |
| long/i16/run/p50 | 14.39 | 38.47 | 29.41 | -23.6% |
| long/i16/var/p100 | 15.14 | 44.72 | 22.39 | -49.9% |
| long/i16/run/p100 | 9.21 | 22.98 | 20.19 | -12.1% |
| long/i16/real | 12.44 | 48.53 | 25.15 | -48.2% |
| tiny/u16/t1u | 14.01 | 13.01 | 14.01 | +7.7% |
| tiny/u16/t1s | 14.01 | 13.01 | 14.01 | +7.7% |
| tiny/u16/t2u | 16.01 | 16.01 | 17.01 | +6.2% |
| tiny/u16/t2s | 16.01 | 16.01 | 17.01 | +6.2% |
| tiny/u16/t3u | 19.02 | 19.02 | 22.02 | +15.8% |
| tiny/u16/t3s | 19.02 | 19.02 | 22.01 | +15.7% |
| tiny/u16/t4u | 22.02 | 22.02 | 23.02 | +4.5% |
| tiny/u16/t4s | 22.02 | 22.02 | 23.02 | +4.5% |
| tiny/u16/t5u | 23.01 | 23.02 | 22.02 | -4.3% |
| tiny/u16/t5s | 23.02 | 23.02 | 22.02 | -4.3% |
| tiny/u16/t6u | 25.02 | 24.02 | 23.02 | -4.2% |
| tiny/u16/t6s | 25.02 | 24.02 | 25.02 | +4.2% |
| tiny/u16/t8u | 24.30 | 23.18 | 25.02 | +7.9% |
| tiny/u16/t8s | 24.30 | 23.18 | 24.07 | +3.8% |
| tiny/u16/t9u | 26.58 | 26.89 | 25.69 | -4.5% |
| tiny/u16/t9s | 26.60 | 26.92 | 25.69 | -4.6% |
| tiny/u16/t10u | 28.69 | 27.53 | 27.98 | +1.6% |
| tiny/u16/t10s | 28.72 | 27.59 | 28.02 | +1.6% |
| short4/u16/i1 | 11.76 | 11.76 | 12.26 | +4.3% |
| short4/u16/i2 | 13.57 | 13.02 | 13.28 | +2.0% |
| short4/u16/i3 | 15.12 | 14.68 | 15.28 | +4.1% |
| short4/u16/var | 29.99 | 29.66 | 29.85 | +0.6% |
| mid/u16/i3 | 31.15 | 21.52 | 21.53 | +0.0% |
| mid/u16/var | 59.58 | 52.93 | 35.44 | -33.0% |
| long/u16/d1/p0 | 2.28 | 16.94 | 14.28 | -15.7% |
| long/u16/d2/p0 | 2.11 | 18.15 | 15.90 | -12.4% |
| long/u16/d3/p0 | 1.60 | 18.40 | 16.90 | -8.2% |
| long/u16/d4/p0 | 2.02 | 20.16 | 18.36 | -8.9% |
| long/u16/d5/p0 | 2.10 | 21.30 | 21.76 | +2.2% |
| long/u16/var/p0 | 12.69 | 43.33 | 20.82 | -52.0% |
| long/u16/run/p0 | 7.33 | 20.06 | 18.19 | -9.3% |
| long/u16/real | 12.46 | 41.23 | 19.09 | -53.7% |
| tiny/i32/t1u | 16.01 | 16.01 | 16.01 | +0.0% |
| tiny/i32/t1s | 29.74 | 30.76 | 30.71 | -0.2% |
| tiny/i32/t2u | 18.02 | 20.02 | 20.02 | +0.0% |
| tiny/i32/t2s | 32.85 | 37.10 | 37.09 | -0.0% |
| tiny/i32/t3u | 21.02 | 22.02 | 22.02 | +0.0% |
| tiny/i32/t3s | 37.16 | 36.81 | 37.33 | +1.4% |
| tiny/i32/t4u | 24.02 | 24.02 | 24.02 | +0.0% |
| tiny/i32/t4s | 37.89 | 39.04 | 39.09 | +0.1% |
| tiny/i32/t5u | 24.02 | 30.02 | 30.02 | +0.0% |
| tiny/i32/t5s | 41.72 | 44.61 | 44.56 | -0.1% |
| tiny/i32/t6u | 26.03 | 32.02 | 32.02 | +0.0% |
| tiny/i32/t6s | 42.51 | 46.91 | 46.61 | -0.6% |
| tiny/i32/t8u | 26.66 | 32.02 | 32.02 | +0.0% |
| tiny/i32/t8s | 41.66 | 47.27 | 47.30 | +0.1% |
| tiny/i32/t9u | 28.36 | 34.02 | 34.02 | +0.0% |
| tiny/i32/t9s | 43.08 | 49.40 | 49.78 | +0.8% |
| tiny/i32/t10u | 30.24 | 36.03 | 36.03 | +0.0% |
| tiny/i32/t10s | 44.89 | 51.21 | 51.38 | +0.3% |
| short4/i32/i1 | 11.78 | 12.02 | 11.77 | -2.1% |
| short4/i32/i2 | 13.48 | 14.54 | 14.55 | +0.1% |
| short4/i32/i3 | 15.63 | 16.53 | 16.52 | -0.1% |
| short4/i32/var | 40.33 | 41.27 | 41.29 | +0.0% |
| mid/i32/i3 | 28.56 | 26.52 | 20.98 | -20.9% |
| mid/i32/var | 55.86 | 55.78 | 43.32 | -22.3% |
| long/i32/d1/p0 | 1.82 | 18.15 | 14.91 | -17.9% |
| long/i32/d1/p50 | 9.15 | 33.55 | 25.58 | -23.8% |
| long/i32/d1/p100 | 1.70 | 19.13 | 16.85 | -11.9% |
| long/i32/d2/p0 | 1.68 | 20.18 | 16.52 | -18.1% |
| long/i32/d2/p50 | 11.16 | 35.63 | 27.06 | -24.1% |
| long/i32/d2/p100 | 1.32 | 20.16 | 17.76 | -11.9% |
| long/i32/d3/p0 | 1.31 | 22.21 | 17.46 | -21.4% |
| long/i32/d3/p50 | 10.56 | 37.34 | 29.05 | -22.2% |
| long/i32/d3/p100 | 1.77 | 21.18 | 19.40 | -8.4% |
| long/i32/d4/p0 | 1.70 | 24.17 | 18.84 | -22.1% |
| long/i32/d4/p50 | 13.11 | 39.39 | 30.32 | -23.0% |
| long/i32/d4/p100 | 1.79 | 24.16 | 22.60 | -6.5% |
| long/i32/d5/p0 | 1.72 | 26.18 | 22.54 | -13.9% |
| long/i32/d5/p50 | 15.35 | 41.45 | 32.17 | -22.4% |
| long/i32/d5/p100 | 1.96 | 26.17 | 22.60 | -13.6% |
| long/i32/var/p0 | 10.56 | 46.52 | 21.28 | -54.3% |
| long/i32/run/p0 | 6.30 | 25.63 | 19.39 | -24.3% |
| long/i32/var/p50 | 11.15 | 55.58 | 31.52 | -43.3% |
| long/i32/run/p50 | 11.98 | 38.53 | 31.84 | -17.4% |
| long/i32/var/p100 | 12.32 | 45.10 | 22.64 | -49.8% |
| long/i32/run/p100 | 7.73 | 23.60 | 20.38 | -13.6% |
| long/i32/real | 10.43 | 50.03 | 26.50 | -47.0% |
| long/i32/wide | 51.99 | 66.38 | 79.93 | +20.4% |
| tiny/u32/t1u | 15.01 | 15.01 | 17.01 | +13.3% |
| tiny/u32/t1s | 15.01 | 15.01 | 17.01 | +13.3% |
| tiny/u32/t2u | 18.02 | 18.02 | 21.02 | +16.6% |
| tiny/u32/t2s | 18.02 | 18.02 | 21.02 | +16.6% |
| tiny/u32/t3u | 21.02 | 21.02 | 23.02 | +9.5% |
| tiny/u32/t3s | 21.02 | 21.02 | 23.02 | +9.5% |
| tiny/u32/t4u | 24.02 | 24.02 | 29.02 | +20.8% |
| tiny/u32/t4s | 24.02 | 24.02 | 29.02 | +20.8% |
| tiny/u32/t5u | 23.02 | 25.03 | 33.02 | +31.9% |
| tiny/u32/t5s | 23.02 | 24.02 | 31.02 | +29.1% |
| tiny/u32/t6u | 26.02 | 26.02 | 29.02 | +11.5% |
| tiny/u32/t6s | 26.02 | 26.02 | 29.02 | +11.5% |
| tiny/u32/t8u | 25.25 | 28.07 | 33.02 | +17.6% |
| tiny/u32/t8s | 25.26 | 27.83 | 33.02 | +18.6% |
| tiny/u32/t9u | 27.03 | 28.10 | 35.02 | +24.6% |
| tiny/u32/t9s | 27.05 | 28.10 | 35.03 | +24.7% |
| tiny/u32/t10u | 29.48 | 29.30 | 37.03 | +26.4% |
| tiny/u32/t10s | 29.50 | 29.29 | 37.03 | +26.4% |
| short4/u32/i1 | 11.76 | 12.51 | 12.51 | +0.0% |
| short4/u32/i2 | 12.90 | 13.54 | 14.76 | +9.0% |
| short4/u32/i3 | 15.11 | 15.57 | 16.76 | +7.6% |
| short4/u32/var | 31.97 | 30.54 | 30.27 | -0.9% |
| mid/u32/i3 | 31.42 | 22.53 | 22.03 | -2.2% |
| mid/u32/var | 56.05 | 53.49 | 35.87 | -32.9% |
| long/u32/d1/p0 | 1.91 | 17.08 | 13.93 | -18.4% |
| long/u32/d2/p0 | 1.72 | 18.15 | 15.65 | -13.8% |
| long/u32/d3/p0 | 1.33 | 19.43 | 16.52 | -15.0% |
| long/u32/d4/p0 | 1.76 | 21.18 | 17.90 | -15.5% |
| long/u32/d5/p0 | 1.79 | 21.27 | 21.38 | +0.5% |
| long/u32/var/p0 | 11.81 | 44.25 | 21.02 | -52.5% |
| long/u32/run/p0 | 7.28 | 21.52 | 18.43 | -14.4% |
| long/u32/real | 12.04 | 42.35 | 19.28 | -54.5% |
| long/u32/wide | 51.11 | 64.58 | 74.94 | +16.0% |

`hl7core_doubles_bench`, AVX2, code before and after the `pm` lock (both built with `-falign-functions=64 -falign-loops=32`). Columns: f64 before, f64 after, delta, f32 (the same data, after).

| row | f64 before | f64 after | delta | f32 |
|---|---:|---:|---:|---:|
| fix/i1f1/p0 | 23.31 | 23.34 | +0.1% | 2.36 |
| fix/i1f1/p50 | 37.43 | 37.41 | -0.1% | 16.84 |
| fix/i1f1/p100 | 24.30 | 24.29 | -0.0% | 2.84 |
| fix/i2f2/p0 | 29.29 | 29.30 | +0.0% | 2.50 |
| fix/i2f2/p50 | 44.19 | 43.67 | -1.2% | 24.53 |
| fix/i2f2/p100 | 30.38 | 30.28 | -0.3% | 3.02 |
| fix/i3f3/p0 | 35.22 | 35.24 | +0.1% | 2.93 |
| fix/i3f3/p50 | 48.45 | 48.49 | +0.1% | 35.49 |
| fix/i3f3/p100 | 36.30 | 36.26 | -0.1% | 4.16 |
| fix/i4f3/p0 | 38.24 | 38.24 | +0.0% | 4.10 |
| fix/i4f3/p50 | 51.20 | 51.24 | +0.1% | 53.05 |
| fix/i4f3/p100 | 39.27 | 38.30 | -2.5% | 38.64 |
| fix/i1f6/p0 | 38.29 | 38.30 | +0.0% | 4.07 |
| fix/i1f6/p50 | 50.89 | 51.10 | +0.4% | 52.97 |
| fix/i1f6/p100 | 40.28 | 38.32 | -4.9% | 40.92 |
| int/i1/p0 | 2.04 | 2.01 | -1.5% | 2.39 |
| int/i2/p0 | 2.25 | 2.06 | -8.4% | 2.08 |
| int/i3/p0 | 2.06 | 2.09 | +1.5% | 1.73 |
| int/i4/p0 | 2.17 | 2.15 | -0.9% | 2.30 |
| pm/i2f0 | 7.88 | 2.30 | -70.8% | 2.15 |
| pm/i3f0 | 12.54 | 2.99 | -76.2% | 2.99 |
| pm/i1f2 | 42.42 | 42.69 | +0.6% | 3.70 |
| pm/i2f3 | 47.04 | 47.06 | +0.0% | 4.13 |
| var/p0 | 75.63 | 75.47 | -0.2% | 27.61 |
| var/p50 | 88.60 | 88.55 | -0.1% | 76.76 |
| var/p100 | 75.88 | 75.32 | -0.7% | 77.65 |
| wave/real | 56.85 | 57.11 | +0.5% | 39.77 |

SSE2 builds of `hl7core_doubles_bench`: unchanged code (the lock is AVX2 only), every row within 0.8% of the previous binary (f64 21-36 cycles on fixed decimals, f32 21-39: SSE2 f32 has no locks either).

Finding for the owner (not changed here): signed tiny integer tokens cost 13-15 cycles more than unsigned ones on every engine (`tiny/i16/t3s` 35.6 against `t3u` 20.0, AVX2): `ints_tiny` branches on the sign byte and the random sign mispredicts. Plan: branch-free sign (`neg = *p == '-'; p += (*p == '-') | (*p == '+')`), `core/parse/parsers/include/hl7core/parse/parsers/text.hpp` `ints_tiny` and `int_token`, measured on the `tiny/*/t*s` rows.

## 2026-10-26: double decimal locks and alignment (ISS-072, REQ-043, DES-029)
Harness `hl7core_doubles_bench` (extended: column 6 = `for_each_number` callback sink; rows `fix/i2f2/pp` constant '+', `mid/*` 24-token fields, `chg/dec` shape changes every 40 tokens). Cycles per token (TSC), minimum of 5 alternated runs x 60 reps, `taskset -c 5 setarch -R`, AVX2 (x86-64-v3, default flags), array sink.

| decision | result |
|---|---|
| f64 decimal-shape locks (K > 0): KEPT | `number_dlock` (out of line; array sink on a copy as `number_lock32`; callback sink the same function): reached when the 32-byte integer window fails at once on a token; a 32-byte sniff (separators every L+1 bytes, dots at the same byte K in every token) rejects other data in a few operations; then `dlock_run<L, Mode>` (L 3..8, constant sign / none / `+-` per token): `lock_ok` with the dot as an exact byte, `floats_reduce` (shared with f32, moved up), `double(m) / 10^frac` (the scalar tier's division; mantissa at most 7 digits), sign by xor. Whole groups of 4 only; a changed shape or tail goes on in the walk (re-sniff at once). Counted in `tok_dlock`, `sniffs`, `locks`, `lock_fails`, `groups`. Locked decimal rows -87..-92%, callback sink the same (`fix/i2f2/p0` 30.3 -> 2.8); no unlocked row beyond layout noise (below). Tests: `simd parity: locked decimal shapes` (79k fields: every L 3..8 x dot byte 0..L-1 x 4 sign modes, tails, offsets, deviations, capacity limits, exact-size buffers), `number stats: decode_numbers locks fixed-width decimals`. |
| Sniff cost on unlockable data | The first version (16-byte sniff, lock vectors built per attempt) cost `wave/real` +5..6.5% and `var/*` +3..4%; the stride/dot pre-check on 32 bytes brought `var/*` to +-0.7% and (aligned builds) `wave/real` to +0.5%. A variant that does not reset the window backoff after a decimal lock was not better (+3.7%): dropped. |
| Alignment (a): `noinline, aligned(64)` on `decode_numbers`/`decode_ints`/`decode_floats`: DROPPED | Doubles residual `int/i1/p0` +13.5%, `int/i4/p0` +8.3%; ints 83 rows >3% worse, 56 >7.5% (`tiny/u16/t1u` +28.6%: the call is a visible part of 14-cycle rows); floats 9 rows >3%. The always-inline kernels sit in whatever function contains them, so a function attribute cannot align them. |
| Alignment (b): compile options: NOT SET (owner decision) | With the decimal lock, default flags move unchanged rows: 13 of 31 doubles rows >3% worse than the old binary, 4 >7.5% (`int/i1/p0` +12..17%, `fix/i4f3/p100`, `fix/i1f6/p100` +8%, `wave/real` +6%); ints_bench 4 rows <= +3.7%, floats_bench 0. `-falign-functions=64 -falign-loops=16` makes the doubles rows clean (0 rows >3% worse than the old default binary, 17 better) but moves ints/floats rows both ways even on the OLD code (ints: 11 rows >3% worse, 4 >7.5%, `mid/i32/i3` +9.5%, 31 better; floats 7 rows <= +4.7%). `-falign-functions=64 -falign-loops=32`: ints 15 worse (1 >7.5%), floats 15 worse (5 >7.5%, +10.7%), doubles `int/i1/p0` +6.5%. `-falign-functions=32` (with or without loops=16) is worse on ints (18 rows >7.5%, `tiny/i32/t6u` +23%). No variant loses no row on all three harnesses, so no flag is set; the rule "no row loses" cannot be met by alignment, only the doubles harness alone is made stable by `-falign-functions=64 -falign-loops=16`. |

Doubles harness, old binary (HEAD) against new, default flags (callback column within +-1.5% of the same table):

| row | before | after | delta |
|---|---:|---:|---:|
| fix/i1f1/p0 | 23.33 | 2.73 | -88.3% |
| fix/i1f1/p100 | 25.24 | 2.83 | -88.8% |
| fix/i2f2/p0 | 30.29 | 2.84 | -90.6% |
| fix/i2f2/p100 | 30.29 | 3.05 | -89.9% |
| fix/i2f2/pp | 30.41 | 3.17 | -89.6% |
| fix/i3f3/p0 | 36.26 | 3.14 | -91.3% |
| fix/i3f3/p100 | 37.22 | 4.70 | -87.4% |
| fix/i4f3/p0 | 39.39 | 4.20 | -89.3% |
| fix/i1f6/p0 | 39.27 | 4.21 | -89.3% |
| pm/i1f2 | 41.62 | 4.29 | -89.7% |
| pm/i2f3 | 46.94 | 4.76 | -89.9% |
| mid/i2f2 (24 tokens) | 32.36 | 11.34 | -65.0% |
| mid/i1f1 | 26.39 | 9.80 | -62.9% |
| chg/dec | 26.36 | 4.17 | -84.2% |
| fix/i{1..4}f*/p50, var/*, wave/real (not lockable) | 37.5-89 | +3.7..+6.9% | layout (aligned build: -3..+0.5%) |
| int/i1/p0, int/i4/p0 (K = 0 locks, code unchanged) | 2.00, 2.18 | 2.35, 2.34 | +17.5%, +7.3% (layout) |


## 2026-10-26: sign fix, D3 and dt counters (ISS-072, REQ-059, REQ-050)
Cycles per token (TSC reference cycles), minimum of 5 alternated runs x 40 reps, `taskset -c 7 setarch -R`, AVX2 build; "before" = HEAD binary, "after" = this tree.
Harnesses: `hl7core_ints_bench`, `hl7core_floats_bench`, new `hl7core_time_bench` (`parse/` = split + `TimeParser::parse` only, `brief/` = `decode_times_brief`, `count/` = `decode_times`, each checked against `parse_reference`).

| decision | result |
|---|---|
| Branch-free sign in `ints_tiny`/`int_token` (`int_sign`, branch-free `int_fit`): KEPT | Signed tiny rows: `i16/t1s` 29.0 -> 15.0, `t3s` 35.6 -> 18.1, `t5s` 40.1 -> 26.0, `t10s` 43.0 -> 33.0; `i32/t1s` 29.8 -> 17.0, `t3s` 37.2 -> 20.1, `t10s` 45.2 -> 31.6 (signed now equals unsigned). `short4/*/var` -27..-28%, `mid/*/var` -11..-19%, `long/i16/*` -3..-7%. COST: unsigned data pays the sign test on the load chain: `i16/t8u..t10u` +16..23%, `u16/t5..t10` +15..19% (`u32` and `i32` t1..t6 unsigned -4..-12%); same code compiled with the unsigned engines on the old branches moved them +25..35% (`u32`), i.e. the unsigned rows track code layout; a variant that kept the sign byte off the load chain (first byte consumed as digit-or-sign, loop from byte 2) made the loop trip count depend on the sign and mispredicted again (+60..130% on `u*` plus-mix rows). Owner call: signed -25..-49% vs unsigned +0..+23% on some rows. |
| `floats_tiny` branch-free sign: KEPT; `float_token`: NOT CHANGED | `f32 tiny/1` 36.4 -> 31.4, `tiny/123` 41.6 -> 36.5, `tiny/1.5` 41.8 -> 36.9, `tiny/123456.7` 57.0 -> 50.0 (mixed sign, -7..-14%); `tiny/-12` +5%, `tiny/-123456` +3% (noise/layout). In `float_token` the branch-free form slowed `fix/*` general-path rows, so it keeps the branches. |
| D3 (uint32 accumulation) `ints_tiny` + 32-bit `int_fit`: NOT KEPT | Worse than the 64-bit loop on 53 of 72 tiny rows (`i16/t1` +20%, `t10` +64..71% for the 64-bit re-sum of 10-digit tokens), gains only `u16/t5..t9` -4..-11%. |
| D3 `floats_tiny` uint32 mantissa: NOT KEPT | 8 tiny rows: 0 moved beyond 3%. `int_token` D3 not tried (its SWAR paths are 64-bit by design; the byte loop is the rare fallback). |
| dt `decode_times` / `TimeCount`: KEPT | `parse()` untouched (14-digit SWAR path carries no counters). Tallies are bumped from the token text in the field loop. Single-token fields `count/` - `parse/`: t14 +16, t14off +1, t12 +16, t8 +17 (zeroing + copy-out of the 104-byte struct; a 184-byte first version was zeroed by `rep stos`, +37 cycles, hence 32-bit tallies); 4-token fields +3..+6 per token. `DtEngine::decode` uses `decode_times_brief` (parsed/bad/first bad only): `brief/` vs `parse/` within +-3 on every row (t14 78.4 / 80.6, m14 113.3 / 106.7, mix 130.5 / 131.0, bad 91.4 / 91.3). |

## 2026-10-27: too_wide stored (decision 8), runner on the float API (P8, D10; REQ-059)
**too_wide stored.** `float_slow` returns the nearest float (`from_chars`, +-inf beyond the range) with status `too_wide`, exponent forms are `bad`; callers count `parsed`, `too_wide` (`st >> 1`) and `rounded` (`st & 1`) for the stored statuses
(ok 0, rounded 1, too_wide 2), `bad` 3 is the only status not stored. Min of 5 runs, `floats_bench`, core 5, cycles per token before -> after: `long/wide9` 95.3 -> 159.7 and `long/wide10i` 93.3 -> 156.2 (now run `from_chars`; the cost of storing),
every other `tiny/`, `short4/`, `long/` row within +0..+5% (`tiny/1` 31.2 -> 32.7, `short4/i1` 27.3 -> 28.9, `long/f7` 51.3 -> 52.8, `long/d1` 2.45 -> 2.39). Not kept: a separate `else if (st == too_wide)` store branch or a noinline
helper for the rare statuses in the callers' loops: `short4/f1` 57.1 -> 65.3..68.4 (register pressure on `j`/`cap`/`out`), 15% on a common row.

**Runner (P8).** `hl7core_runner` default is `decode_numbers(float*)` (bulk, array summed with four accumulators); `--f64` = `for_each_number_f64` callback, `--f64-bulk` = `decode_numbers_f64`; the legacy tree always `--f64`. The `number_digest` tool (ISS-197; formerly the runner's `--checksum`) hashes float bits (default) or
double bits (`--f64`), `--f64 --cast-f32` hashes `(float)double`; its line carries `rounded/too_wide/bad` of the float decode. `--digit-stats` and its per-location stats are text tallies and unchanged. `eval/perf/e2e_bench.sh --cpu 5 --repeat 5`, synthetic corpora, 1 thread,
median of 5 of the runner's median pass (MB/s; before = library 0e77a78, double callback):

| extract | before | f64 | ratio | f32 | ratio |
|---|---:|---:|---:|---:|---:|
| adt | 1406 | 1407 | 1.00 | 1410 | 1.00 |
| vitals | 1042 | 996 | 0.96 | 983 | 0.94 |
| alarm | 966 | 964 | 1.00 | 964 | 1.00 |
| lab | 931 | 905 | 0.97 | 894 | 0.96 |
| waveform | 523 | 1074 | 2.05 | 396 | 0.76 |
| mixed | 852 | 1006 | 1.18 | 754 | 0.88 |

tokenize is flat (0.95 waveform, 0.98..1.02 elsewhere; `noesc` 1.00 on waveform). Checksums agree (before = f64 double bits; f32 = f64 cast to float, 0 rounded / too_wide / bad on all six corpora).
**Gates FAILED for f32 extract:** waveform 0.76 (needs >= 2.0), mixed 0.88 (>= 1.2), vitals 0.94 and lab 0.96 (>= 0.98). Stopped, not tuned. Cause (stats build): on waveform 198.6M of 199.5M tokens go through the float 32-byte window and
only 0.8M through the float locks (71,653 sniffs, 32,632 locks, 91,072 layout exits), while the double engine locks 66% of them (`lock8`); `--f64-bulk` runs at 1056 MB/s against 1071 for the callback, so the bulk form itself is not the cause (bulk >= callback holds for the double engine
with the multi-accumulator sum). The float decode on variable-width signed integers with runs of equal width (`280^285^...^-7^-2^-31`) costs ~26 cycles per token in the window against ~9 for the double locks.

**Bounded attempt to turn the gates green (same day; three designs, new `floats_bench` rows `wavesin/a50|a150|a400`: a sampled sine plus noise as signed integers, 1000 tokens per field, cycles per token, core 5, min of 5).**
Before everything: the runner's `sum_array` for floats was itself 30% of the f32 waveform time (`cvtss2sd` per element has a false dependency on its destination; 397 -> 548 MB/s with the sum removed): replaced by four SSE accumulators (537 MB/s with the sum kept).
1. *Lock pause counted in windows* (KEPT): `skip` was counted down by scalar tokens only, and the window path (99% of waveform tokens) never counted it, so after the first failed sniff the locks stayed off (71,653 sniffs in 199M tokens). A window now counts too; the first pause of a field is 32 (was 1, doubling to 256) so fields that never lock pay one sniff per ~190 tokens; `floats_lock` returns at once when less than one 16-token block is left (`end - p < 16 * (L + 1)`). e2e waveform 537 -> 805 MB/s; `wavesin` 15.7 -> 6.9. Without the pause of 32 and the early return the fixed-decimal rows lost 10-15% (`fix/*/p50` +10%, `fix/*/p100` +14%: the sniff and the lock attempts in the field tail).
2. *Integer-only window* (KEPT; `floats_window_ints`, a separate function so the decimal window keeps its code): a window without a dot skips the dot search, fraction digits, mantissa cut and division. `wavesin/a400` 6.9 -> 5.7, e2e waveform 805 -> 937 (before the pause of 32).
3. *Eight-token groups in the integer locks* (NOT KEPT): a block whose second 8 tokens fail still emits the first 8, and an 8-token group takes the tail. e2e waveform +12% (818 -> 915), but `int/i2/p0` 1.96 -> 2.12 (+8.2%, over the 7.5% limit).
`floats_bench` against the tree before the attempt (113 rows, min of 5): worst row `int/i2/p0` +5.6%, 26 rows above +3% (all `fix/*/p50` and neighbours, +4..5%: the one extra sniff per field), none above +7.5%; the `wavesin` rows -53..-66% and `mixrun/i2f3/p0` -54%. Parity: `decode_floats: waveform-style sampled integers` (1500 random sampled fields, both separators, odd tokens mixed in) is bit-identical to the reference on scalar, sse2 and avx2.

**e2e extract after the attempt** (`eval/perf/e2e_bench.sh --cpu 5 --repeat 5`, MB/s, ratio to before):

| extract | before | f64 | ratio | f32 | ratio |
|---|---:|---:|---:|---:|---:|
| adt | 1401 | 1407 | 1.00 | 1407 | 1.00 |
| vitals | 1038 | 1016 | 0.98 | 992 | 0.96 |
| alarm | 960 | 967 | 1.01 | 969 | 1.01 |
| lab | 931 | 912 | 0.98 | 896 | 0.96 |
| waveform | 524 | 1074 | 2.05 | 817 | 1.56 |
| mixed | 851 | 1016 | 1.19 | 940 | 1.10 |

Gates still RED for f32: waveform 1.56 (>= 2.0), mixed 1.10 (>= 1.2), vitals 0.96 and lab 0.96 (>= 0.98; the double engine itself is at 0.98 there, so part of that gap is the runner and tree, not the float decode). Checksums agree on all six corpora. Stopped after three designs.
What is left on waveform: about 40% of the tokens still take the window (runs of equal width shorter than 16 tokens, and signs flipping inside a run: the per-token sign lock needs a sign byte on every token, the corpus has unsigned positives next to signed negatives), ~20 cycles per token against ~9 in the locks. Next lever (not built): a lock mode for "digits or one sign byte" per token start with width = digits + sign (a per-lane width, i.e. the window's separator scan feeding an 8-token group), or the double engine's approach of taking the shape from the window's own stride test instead of a separate sniff.

**Last round (two designs, same method; both NOT kept).**
A. *Mode 3, "a sign byte or a digit at every token start"* (`lock_pm3_ok`, floats integer shapes of 2..7 bytes, tried after mode 0 / instead of mode 2): the layout test and value reduction are the per-token-sign ones with digits allowed at the start. Alone: `wavesin/a400` 7.4 -> 8.1 and e2e waveform 817 -> 795, no gain (the equal-width runs, not the sign, are what end the locks).
B. *Mode 3 plus 8-token groups in every integer lock*: e2e waveform 902, mixed 946 (+10% / +1%), but `int/i2/p0` 1.96 -> 2.15 (+9.7%, over the 7.5% limit); restricted to mode 3 only it falls back to waveform 822 (the gain comes from the 8-token groups on modes 0/1, not from mode 3). Both reverted; the tree is the state of the previous round.
e2e extract on that state, rerun (MB/s, ratio to before): waveform 813 (1.55), mixed 928 (1.09), vitals 974 (0.94), lab 874 (0.94), adt 0.99, alarm 0.99; f64 engine: waveform 2.05, mixed 1.18, vitals 0.97, lab 0.98. Gates still red; stats (waveform, all passes): 442M float tokens, 57% in locks (9.0M locks, 17M sniffs, 24.7M layout exits), 43% in the window.
**Round 4 (quiet machine).**
- *Ints regression refuted:* `git archive HEAD` into the scratchpad, ints_bench built there with the same flags; alternating HEAD / current / pre-P8 binaries, 7 rounds each: `tiny/i32/t5u` 23.36 / 23.06 / 23.08, `t3u` 20.05 / 20.04 / 20.05, `t5s` 23.06 / 23.07 / 23.07, `t6s` 25.08 / 24.13 / 24.11 (HEAD / current / old). The +4..8% of the previous comparison was drift, not code layout.
- *vitals / lab:* the runner's float sum had a vector setup and horizontal add per field (one to three values): a scalar loop below 16 values took f32 vitals 957 -> 985 and lab 858 -> 878 MB/s. The f64 engine on the same runner is at 979 / 883, so f32 now equals f64 there and the remaining 0.94-0.96 against `before` is the tree or the runner floor, not the `st >> 1` counting (the f32 and f64 engines are within noise) and not the sniff (single-token fields never reach `floats_lock`).
- *Design 1, stride window for floats (NOT KEPT):* when a 32-byte integer window holds 3+ tokens of one length (2..7 bytes, sign counted), the lock kernels convert it without a layout test (the double engine's stride window). 90M of 204M window tokens took it (locks fell from 251M to 140M), but waveform stayed at 811 MB/s and `wavesin` at 7.3: the cost is in the window itself (prelude plus a serial 8-step token gather, ~100 cycles per 7-token window, 53% of the extract time in `floats_window` + `floats_window_ints`), not in the conversion. Reverted.
- Next lever not built: a window whose token gather is vectorised (a separator-position shuffle instead of the eight scalar shift-and-store steps), or a wider window.
- e2e extract, final state (MB/s, ratio to before; the machine ran ~3% slower than the earlier runs for all variants): waveform 791 (1.53), mixed 921 (1.12), vitals 977 (0.96), lab 866 (0.98), adt 0.99, alarm 1.00; f64: 2.05 / 1.16 / 0.95 / 0.99. waveform and mixed gates remain red.

**Round 5 (window itself, quiet machine).**
- Profile before: `floats_window_ints` 53% of the waveform instructions (~330 instructions per window call, IPC 2.9, branch misses 0.6%: throughput-bound, not mispredicts).
- *Shuffle gather in the generic integer window (NOT KEPT):* the eight scalar shift-and-store steps replaced by an end-offset word and two `pshufb`: `wavesin` 7.53 -> 7.68 (no gain, the vector part is the cost).
- *`floats_window_i4` (KEPT):* a window whose tokens are all at most 4 bytes (sign and up to 4 digits; up to 16 tokens, two groups) uses one 32-bit lane per token: the gather by two `pshufb` from the end-offset word, the digits in two multiply-adds in token order, the sign as a dword mask, no pack or permute and no range check (value <= 9999). Bit-identical (floats_bench checks every row, the waveform-style parity test covers it). `wavesin/a400` 7.52 -> 6.52, `a150` 12.1 -> 10.1, `a50` 7.3 -> 6.0; e2e waveform 791 -> 867 MB/s.
- *Stride hint (NOT KEPT):* sniff only after a window of equal-length tokens (the double engine's window sniff): `wavesin/a400` 6.5 -> 8.1, waveform 876 -> 849.
- Wider (64-byte) window not tried.
- floats_bench against the state before the round (113 rows, min of 5): none above +3% (worst `fix/i2f2/p0` +1.9%); `int/*/p50` -20..-23%, `wavesin/a50` -19%. The generic integer window keeps its scalar gather (with the shuffle gather `int/i4/p50` 16.6 -> 18.3).
- e2e extract, final (MB/s, ratio to before): waveform 867 (1.69), mixed 942 (1.13), vitals 1001 (0.97), lab 889 (0.98), adt 0.99, alarm 1.01; f64 engine 2.05 / 1.18 / 0.98 / 0.98. Waveform and mixed gates remain red; vitals and lab sit at the f64 engine's level.

**Ints and doubles benches against the pre-P8 binaries** (`build/release` binaries of 10-27 04:56 against a rebuild, same flags, core 5, min of 5, 158 and 31 rows): ints 7 rows above +3% (`tiny/i32/t5u` 24.05 -> 25.96 +7.9%, `tiny/i32/t3u` +4.9%, `long/i32/d2/p0` +4.8%, `tiny/u32/t5u` +4.5%, `tiny/i32/t5s` +4.2%, `tiny/i32/t6s` +4.0%, `long/i32/d3/p0` +3.9%); no integer or double code was edited, so these are the code-layout shifts of a header that grew (the same rows moved 10-15% with unrelated float edits earlier). Doubles: the two timing columns within +4% (`chg/dec` 10.48 -> 10.90 the worst); the third column (not documented in the bench header) has `fix/i2f2/p0` 2.84 -> 3.55 and `pm/i1f2` 3.95 -> 4.67.

### Quiet-machine remeasure (2026-10-28, ISS-091, ISS-100)

Release build, g++-13.3 AVX2, core 5, one thread, `eval/perf/e2e_bench.sh --cpu 5 --repeat 5` for the f32 gate and 5 alternating passes (max) for router off/on. Machine idle (load < 1).

- e2e extract, ratio to before (f32): waveform 1.99 (gate 2.0), mixed 1.17 (gate 1.2), vitals 0.99, lab 0.98, adt 0.97, alarm 1.00; f64 engine 2.04 / 1.18 / 1.02 / 0.98. Checksums and counts agree in all classes. Waveform and mixed are within 1% and 2.5% of their gates; they stay open.
- Router on/off, extract task, MB/s on/off (ratio; gate 0.98): vitals 1018/982 (0.964), lab 899/878 (0.978), mixed 993/969 (0.976), waveform 1046/1044 (0.998), alarm 940/940 (1.000), adt 1354/1285 (0.949). Vitals, lab, mixed and adt are below the gate.

### P7 slicer dispatch (2026-10-28, ISS-085, DES-038)

Scope note: the gates were measured on the slicer dispatch (`slice_field`), not on the `c == rep || c == comp` test of `number_walk` (text.hpp), which is untouched.
Changes: (1) `slice_field` makes one entry pass instead of two (the `all_c1` loop plus the stream loop of A/B), drops the `plan.n == 0 || field.empty()` pre-test (bodies handle both); (2) `ParsePlanRef` gains `shape` (`parse_plan_shape`: C1 / stream-only / mixed / A) and `maxc`, set at table build (`plan_routing.cpp`): shape C1 goes straight to the B body, A to the A body, stream-only emits the field with no body; shape 0 (hand-built `ParsePlanRef`) classifies per call as before; A and B bodies are `noinline`.
`plan_routing_bench` `slice/*`, core 5, `setarch -R` (ASLR moves B on `long300` between 107 and 129 cycles without it), cycles per field, dispatch / best of A,B (3 runs): nm_stream 27.1/28.1 (0.96), ts_c1/tz 59.8/60.8 (0.98), ts_c1/prec 45.1/47.1 (0.96), cq_f32 68.1/68.3 (1.00), cp_f64 161/170 (0.95), sn_f32 137/146 (0.94), xcn_dates/1rep 320-334/328-333 (<=1.02), xcn_dates/3rep 700/739 (0.95), xcn_name_only 78.8/79.9 (0.99), c1/long300 129-132/127-129 (1.02), c1/rep20 252/253 (1.00); dispatch is below scalar on every row. Before: prec 1.16, nm 1.14, 3rep 1.12, cq/cp/sn/name_only 1.04-1.06.
e2e extract, router on, max of 5 (MB/s), HEAD build (`git archive` in scratch) / this tree, alternating: vitals 983/1004 (1.02), lab 882/888 (1.01), mixed 971/989 (1.02), adt 1297/1345 (1.04). Tests: `frugal test` 1053 passed; `slicer_test` checks the shaped (build-classified) plan against the scalar oracle for every plan shape.

Router on/off after ISS-085 slicer dispatch and the dec routing (same night, load ~1.1 after builds; max of 5 passes, core 5): vitals 0.973, lab 0.972, mixed 0.978, waveform 1.001, alarm 0.962, adt 0.955. The gate of 0.98 is still missed on five classes; the cost is the plan lookup and typed store per OBX/field, not the slice (see ISS-100).

### ISS-105 router-on extract throughput (2026-10-28)

Profile (perf, core 5): adt has no OBX, so the whole on/off gap was the per-message `ParsePlanExtractor::begin` (MSH-12 lookup) plus a larger `process_plan_routing` loop (slice and repetition bodies inlined into the segment loop, extra spills). The plan lookup itself (memoised by OBX.2) was not the cost; instructions per run are lower with the router on (lab 14.57G vs 14.84G).
Changes: (1) `begin()` runs at the first OBX of a message (inside the existing `!memo` branch, no new hot-path test), so messages without OBX skip it (an unconditional `begun` flag in the loop cost vitals 5%: layout); (2) the sliced-plan body is out of line (`plan_routing_slice`); (3) `begin()` compares the cached MSH-12 text as one packed word (`pack8`).
Router on/off, extract, max of 5 alternating passes, core 5, MB/s on/off (ratio; gate 0.98): vitals 1014/1022 (0.992), lab 882/906 (0.974-0.977, two runs), mixed 989/996 (0.993), alarm 968/957 (1.011), adt 1388/1381 (1.005), waveform 1048/1049 (0.999). Run-to-run noise of one ratio is about 2% (identical code moved alarm between 0.94 and 1.01 across rebuilds); total cycles of a lab run are equal on and off. Lab stays 0.3% under the gate. Checksums on/off equal (lab, mixed, vitals); `frugal test` 304 passed.

### ISS-106 separator test in number_walk (2026-10-28, DES-038): FAILED, code restored
`simd_bench --filter=tiny/ --no-cold`, core 5, `setarch -R`, HEAD binary vs candidate, min of 2 runs, cycles per field. Baseline run-to-run noise is up to 4% on single rows (a rebuild also moves rows that do not call number_walk).
Attempt 1, form B everywhere (`(c^rep)*(c^comp) == 0` in the three tests of the general path; `(c==rep)|(c==comp)` is compiled back into two branches, so the multiply is needed): `t8d1m` cb 234 -> 143, bulk 270 -> 146 (the target, 0.54-0.61), but single-separator multi-token fields lose: t8d1 cb 136 -> 144 (1.06), t3d1/t4d1/t5d1 cb 1.07-1.08, t2x3 bulk 1.11; gate (2%) missed.
Attempt 2, B chosen by an entry sniff (two overlapping SWAR words, fields of 8+ bytes), `number_walk_impl<Win, BF>`: mixed rows kept (bulk 141), but the sniff and the second instantiation cost the 1-token and short rows: t1x12 bulk 41.7 -> 60.4 (1.45), t6d1 bulk 1.41, t8d1 cb 1.17, bulk 1.25. Gate missed by a wide margin.
Not tried: a sniff-free adaptive switch (S until a second separator is seen, then B), which needs per-token state in the hot loop. e2e extract not run (gate on the tiny rows already failed). No code change kept; `git diff` of text.hpp is empty.
