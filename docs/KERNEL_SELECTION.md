# Kernel selection record (ISS-220)

A record of measured kernel throughput per tier, not a selection table. CON-007 / R24: dispatch follows the highest tier the CPU supports; an override of that rule needs a second machine (2026-11-17: i7-11850H; 2026-11-29: Xeon E3-1230 v5, the second machine). Candidates below are leads for a future override, not decisions.

## Provenance

| run | march | CPU | compiler | TSC MHz | date | commit |
|---|---|---|---|---|---|---|
| v3 (`eval/benches/results/kernel_2026-11-17_v3.jsonl`) | x86-64-v3 | 11th Gen Intel(R) Core(TM) i7-11850H @ 2.50GHz | gcc 13.3.0 | 2504 | 2026-11-17 | a207a66 |
| v2 (`eval/benches/results/kernel_2026-11-17_v2.jsonl`) | x86-64-v2 | 11th Gen Intel(R) Core(TM) i7-11850H @ 2.50GHz | gcc 13.3.0 | 2504 | 2026-11-17 | a207a66 |
| v3 (`eval/benches/results/kernel_2026-11-29_v3.jsonl`) | x86-64-v3 | Intel(R) Xeon(R) CPU E3-1230 v5 @ 3.40GHz | gcc 15.2.0 | 3408 | 2026-11-29 | dcab1a8 |
| v2 (`eval/benches/results/kernel_2026-11-29_v2.jsonl`) | x86-64-v2 | Intel(R) Xeon(R) CPU E3-1230 v5 @ 3.40GHz | gcc 15.2.0 | 3408 | 2026-11-29 | dcab1a8 |

The 2026-11-29 runs: `build/release` (v3) and a separate release configure `build/v2-rel` (`-DHL7CORE_MARCH=x86-64-v2`), both `HL7CORE_CALIBRATE=OFF`, `--check` 0 mismatches, `--reps=11`, pinned to core 3 (`taskset -c 3`). The host's 1-min load was about 2.6 during the runs (load from outside the lxc container; machines/Xeon-E3-1230-v5-lxc-libvirt/profile.md), so these rows carry more noise than the i7 rows.

Units: ns per input byte (the raw files also hold cyc/byte at the TSC rate). Lower is faster. Fastest = lowest ns/byte; margin = highest compiled tier ns/byte divided by the fastest tier ns/byte (> 1.00 means a lower tier wins). Tiers are those compiled into the run; march v2 builds have no avx2 tier.


## v3: ns/byte per tier (i7-11850H, 2026-11-17)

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

## v2: ns/byte per tier (i7-11850H, 2026-11-17)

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

## v3: ns/byte per tier (Xeon E3-1230 v5, 2026-11-29)

| kernel | input | scalar | sse2 | avx2 | fastest | top tier | top/fastest |
|---|---|---|---|---|---|---|---|
| decode_floats | na_list | 4.761 | - | 2.942 | avx2 | avx2 | 1.00 |
| decode_floats | short | 4.379 | - | 4.343 | avx2 | avx2 | 1.00 |
| decode_ints_i32 | na_list | 3.219 | - | 1.483 | avx2 | avx2 | 1.00 |
| decode_ints_i32 | short | 3.719 | - | 3.949 | scalar | avx2 | 1.06 |
| delim_mask16 | message | 0.225 | 0.062 | - | sse2 | sse2 | 1.00 |
| delim_mask16 | na_list | 0.229 | 0.063 | - | sse2 | sse2 | 1.00 |
| delim_mask16 | short | 2.796 | 1.775 | - | sse2 | sse2 | 1.00 |
| find_boundary | message | 0.021 | - | 0.023 | scalar | avx2 | 1.06 |
| for_each_split | message | 0.098 | 0.045 | 0.043 | avx2 | avx2 | 1.00 |
| for_each_split | na_list | 0.887 | 0.434 | 0.320 | avx2 | avx2 | 1.00 |
| for_each_split | short | 3.959 | 1.892 | 2.356 | sse2 | avx2 | 1.25 |
| number_walk_f64 | na_list | 3.422 | 3.730 | 4.133 | scalar | avx2 | 1.21 |
| number_walk_f64 | short | 3.867 | 4.080 | 4.098 | scalar | avx2 | 1.06 |
| parse_as | message | 0.867 | 0.296 | 0.175 | avx2 | avx2 | 1.00 |
| valid_utf8_as | message | 0.792 | 0.040 | 0.026 | avx2 | avx2 | 1.00 |
| valid_utf8_as | na_list | 0.792 | 0.043 | 0.027 | avx2 | avx2 | 1.00 |
| valid_utf8_as | short | 2.377 | 2.753 | 3.418 | scalar | avx2 | 1.44 |

## v2: ns/byte per tier (Xeon E3-1230 v5, 2026-11-29)

| kernel | input | scalar | sse2 | fastest | top tier | top/fastest |
|---|---|---|---|---|---|---|
| decode_floats | na_list | 5.142 | - | scalar | scalar | 1.00 |
| decode_floats | short | 4.193 | - | scalar | scalar | 1.00 |
| decode_ints_i32 | na_list | 3.802 | - | scalar | scalar | 1.00 |
| decode_ints_i32 | short | 3.496 | - | scalar | scalar | 1.00 |
| delim_mask16 | message | 1.038 | 0.069 | sse2 | sse2 | 1.00 |
| delim_mask16 | na_list | 1.039 | 0.071 | sse2 | sse2 | 1.00 |
| delim_mask16 | short | 2.342 | 1.817 | sse2 | sse2 | 1.00 |
| find_boundary | message | 0.021 | - | scalar | scalar | 1.00 |
| for_each_split | message | 0.096 | 0.048 | sse2 | sse2 | 1.00 |
| for_each_split | na_list | 0.858 | 0.438 | sse2 | sse2 | 1.00 |
| for_each_split | short | 1.644 | 1.861 | scalar | sse2 | 1.13 |
| number_walk_f64 | na_list | 3.335 | 3.578 | scalar | sse2 | 1.07 |
| number_walk_f64 | short | 3.848 | 3.752 | sse2 | sse2 | 1.00 |
| parse_as | message | 0.862 | 0.327 | sse2 | sse2 | 1.00 |
| valid_utf8_as | message | 0.531 | 0.040 | sse2 | sse2 | 1.00 |
| valid_utf8_as | na_list | 0.531 | 0.044 | sse2 | sse2 | 1.00 |
| valid_utf8_as | short | 2.320 | 3.048 | scalar | sse2 | 1.31 |

## Where a lower tier beats the top compiled tier (margin >= 5%)

| machine | run | kernel | input | fastest | top tier | top/fastest |
|---|---|---|---|---|---|---|
| i7 | v2 | for_each_split | short | scalar | sse2 | 1.57 |
| i7 | v3 | for_each_split | short | scalar | avx2 | 1.42 |
| i7 | v3 | valid_utf8_as | short | scalar | avx2 | 1.31 |
| i7 | v3 | number_walk_f64 | na_list | scalar | avx2 | 1.12 |
| i7 | v2 | valid_utf8_as | short | scalar | sse2 | 1.11 |
| i7 | v3 | find_boundary | message | scalar | avx2 | 1.10 |
| Xeon | v3 | valid_utf8_as | short | scalar | avx2 | 1.44 |
| Xeon | v2 | valid_utf8_as | short | scalar | sse2 | 1.31 |
| Xeon | v3 | for_each_split | short | sse2 | avx2 | 1.25 |
| Xeon | v3 | number_walk_f64 | na_list | scalar | avx2 | 1.21 |
| Xeon | v2 | for_each_split | short | scalar | sse2 | 1.13 |
| Xeon | v2 | number_walk_f64 | na_list | scalar | sse2 | 1.07 |
| Xeon | v3 | decode_ints_i32 | short | scalar | avx2 | 1.06 |
| Xeon | v3 | number_walk_f64 | short | scalar | avx2 | 1.06 |
| Xeon | v3 | find_boundary | message | scalar | avx2 | 1.06 |

Smaller gaps (< 5%) are within run-to-run noise and are not listed. Rows listed on both machines: valid_utf8_as short (v2, v3), for_each_split short (v2, v3; the Xeon v3 winner is sse2, not scalar), number_walk_f64 na_list (v3) and find_boundary message (v3). Rows listed on one machine only: Xeon v2 number_walk_f64 na_list, Xeon v3 decode_ints_i32 short and number_walk_f64 short. These are measurements, not overrides; CON-007 decides (owner).
