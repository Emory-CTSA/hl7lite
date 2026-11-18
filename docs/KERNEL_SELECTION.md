# Kernel selection record (ISS-220)

A record of measured kernel throughput per tier, not a selection table. CON-007 / R24: dispatch follows the highest tier the CPU supports; one machine measured here, so an override of that rule needs a second machine. Candidates below are leads for a future override, not decisions.

## Provenance

| run | march | CPU | compiler | TSC MHz | date | commit |
|---|---|---|---|---|---|---|
| v3 (`eval/benches/results/kernel_2026-11-17_v3.jsonl`) | x86-64-v3 | 11th Gen Intel(R) Core(TM) i7-11850H @ 2.50GHz | gcc 13.3.0 | 2504 | 2026-11-17 | a207a66 |
| v2 (`eval/benches/results/kernel_2026-11-17_v2.jsonl`) | x86-64-v2 | 11th Gen Intel(R) Core(TM) i7-11850H @ 2.50GHz | gcc 13.3.0 | 2504 | 2026-11-17 | a207a66 |

Units: ns per input byte (the raw files also hold cyc/byte at the TSC rate). Lower is faster. Fastest = lowest ns/byte; margin = highest compiled tier ns/byte divided by the fastest tier ns/byte (> 1.00 means a lower tier wins). Tiers are those compiled into the run; march v2 builds have no avx2 tier.


## v3: ns/byte per tier

| kernel | input | scalar | sse2 | avx2 | fastest | top tier | top/fastest |
|---|---|---|---|---|---|---|---|
| decode_floats | na_list | 5.298 | - | 4.112 | avx2 | avx2 | 1.00 |
| decode_floats | short | 6.289 | - | 6.118 | avx2 | avx2 | 1.00 |
| decode_ints_i32 | na_list | 4.251 | - | 1.633 | avx2 | avx2 | 1.00 |
| decode_ints_i32 | short | 5.443 | - | 5.413 | avx2 | avx2 | 1.00 |
| delim_mask16 | message | 0.286 | 0.101 | - | sse2 | sse2 | 1.00 |
| delim_mask16 | na_list | 0.289 | 0.106 | - | sse2 | sse2 | 1.00 |
| delim_mask16 | short | 2.990 | 2.768 | - | sse2 | sse2 | 1.00 |
| find_boundary | message | 0.026 | - | 0.028 | scalar | avx2 | 1.10 |
| for_each_split | message | 0.139 | 0.053 | 0.052 | avx2 | avx2 | 1.00 |
| for_each_split | na_list | 1.324 | 0.607 | 0.481 | avx2 | avx2 | 1.00 |
| for_each_split | short | 2.377 | 3.340 | 3.367 | scalar | avx2 | 1.42 |
| number_walk_f64 | na_list | 4.640 | 5.347 | 5.184 | scalar | avx2 | 1.12 |
| number_walk_f64 | short | 5.621 | 5.602 | 5.670 | sse2 | avx2 | 1.01 |
| parse_as | message | 0.889 | 0.369 | 0.217 | avx2 | avx2 | 1.00 |
| valid_utf8_as | message | 0.414 | 0.054 | 0.034 | avx2 | avx2 | 1.00 |
| valid_utf8_as | na_list | 0.408 | 0.058 | 0.038 | avx2 | avx2 | 1.00 |
| valid_utf8_as | short | 3.523 | 4.155 | 4.602 | scalar | avx2 | 1.31 |

## v2: ns/byte per tier

| kernel | input | scalar | sse2 | fastest | top tier | top/fastest |
|---|---|---|---|---|---|---|
| decode_floats | na_list | 5.438 | - | scalar | scalar | 1.00 |
| decode_floats | short | 6.275 | - | scalar | scalar | 1.00 |
| decode_ints_i32 | na_list | 4.260 | - | scalar | scalar | 1.00 |
| decode_ints_i32 | short | 4.964 | - | scalar | scalar | 1.00 |
| delim_mask16 | message | 1.239 | 0.104 | sse2 | sse2 | 1.00 |
| delim_mask16 | na_list | 1.237 | 0.108 | sse2 | sse2 | 1.00 |
| delim_mask16 | short | 2.980 | 2.840 | sse2 | sse2 | 1.00 |
| find_boundary | message | 0.027 | - | scalar | scalar | 1.00 |
| for_each_split | message | 0.143 | 0.067 | sse2 | sse2 | 1.00 |
| for_each_split | na_list | 1.372 | 0.851 | sse2 | sse2 | 1.00 |
| for_each_split | short | 2.757 | 4.339 | scalar | sse2 | 1.57 |
| number_walk_f64 | na_list | 4.940 | 5.136 | scalar | sse2 | 1.04 |
| number_walk_f64 | short | 5.689 | 5.900 | scalar | sse2 | 1.04 |
| parse_as | message | 0.911 | 0.383 | sse2 | sse2 | 1.00 |
| valid_utf8_as | message | 0.406 | 0.055 | sse2 | sse2 | 1.00 |
| valid_utf8_as | na_list | 0.406 | 0.059 | sse2 | sse2 | 1.00 |
| valid_utf8_as | short | 3.712 | 4.109 | scalar | sse2 | 1.11 |

## Where a lower tier beats the top compiled tier (margin >= 5%)

| run | kernel | input | fastest | top tier | top/fastest |
|---|---|---|---|---|---|
| v2 | for_each_split | short | scalar | sse2 | 1.57 |
| v3 | for_each_split | short | scalar | avx2 | 1.42 |
| v3 | valid_utf8_as | short | scalar | avx2 | 1.31 |
| v3 | number_walk_f64 | na_list | scalar | avx2 | 1.12 |
| v2 | valid_utf8_as | short | scalar | sse2 | 1.11 |
| v3 | find_boundary | message | scalar | avx2 | 1.10 |

Smaller gaps (< 5%) are within run-to-run noise and are not listed. Do not turn any row into an override from this machine alone (CON-007).
