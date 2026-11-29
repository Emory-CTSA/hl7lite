# Competitor benchmark: operation rows rerun, run t4 (2026-11-29, phase E timing round 2)

Synthetic data only. Single thread, pinned to one core, one message per call, budget 3 s per row, flags as t2 (`--all --threads 1
--call-modes 1 --budget 3 --no-ledger`). Units: messages per second (higher is better). n/a = the library has no such operation.
t4 reruns the t3 row set on a new machine at HEAD dcab1a8. **Machine change:** t1-t3 ran on the i7-11850H (WSL2); t4 runs on the Xeon
E3-1230 v5 (lxc). Numbers are not comparable across the two machines; only ratios within one run are.

Rerun rows:
- tree/4, all contestants, six classes.
- validate, hl7core and hl7core-py.
- get, hl7core-py.
- get, hl7core on hl7-2-large only (ISS-436).

extract (REQ-034 / REQ-083) is a separate report: `req034_2026-11-29.json` (+ the REQ-083 recheck `req034_py_2026-11-29_recheck.json`).

## Run conditions
- Machine: Intel Xeon E3-1230 v5 @ 3.40GHz, 8 CPUs visible, lxc-libvirt, kernel 6.18.42, gcc 15.2.0, Python 3.12.14
  (`machines/Xeon-E3-1230-v5-lxc-libvirt/profile.md`); rows record `machine`.
- Head runner: `build/release` at HEAD dcab1a8 with `HL7CORE_CALIBRATE=OFF` (product default ON; owner decision 2026-11-22: published as
  measured). hl7core-py from the same tree (`HL7CORE_BUILD_PYTHON=ON`, found by run_bench as `build/release/python`).
- Corpora: adt, vitals, waveform, mixed = `eval/benches/corpus_sample/<c>.hl7`; hl7-2-small/large = `eval/benches/corpus_repro/repro-hl7-2-{small,large}.hl7`.
- Host load: no other job ran in the container, but the host's 1-min load average was 1.6-2.4 during these runs (busy limit
  0.25 x (8 - 1) = 1.75; load from outside the container, see the machine profile). The tree and validate runs are at or above the
  limit: treat differences under about 10% as noise.
- Marks: `w` = `wall_capped`; `p` = prefix of the class sample (`msgs_subset`); `r` = every record rejected (time to reject). The t4
  hl7core-py validate/get rows ran the full sample (no `p`, unlike t3).
- Tags: `tree/4`, `validate/2`, `get/3`.
- Sources: `operations_class_t4_{tree,validate,get_py,get_large}.json` and their `.equiv.json` (163 rows: tree 144 = 126 measured +
  18 `unsupported_op`; validate 12; get 6 + 1). Wall times: tree 7 m 17 s, validate 1 m 19 s, get_py 57 s, get_large 9 s.

## tree/4 (source: `operations_class_t4_tree.json`)
hl7core, hl7core-py and cpp-split-baseline have no tree operation (n/a). Sorted by rate.

### adt (average 1,095 B per message)

| contestant | tree |
|---|--:|
| rust-er7 | 38,664 |
| node-health-level-seven-parser | 33,219 |
| rust-hl7-parser-0.3 | 32,039 |
| rust-hl7-parser | 23,403 |
| node-hl7 | 22,202 |
| rust-hl7v2 | 21,192 |
| rust-hl7v2-parser | 19,432 |
| hl7lite-0.1.5 | 18,556 |
| hl7lite-0.2.0 | 18,521 |
| hl7lite | 18,199 |
| rust-rusthl7 | 17,694 |
| node-hl7-parser | 15,008 |
| java-hapi-hl7v2 | 13,603 |
| go-esequiel378-hl7 | 10,034 |
| rust-hl7-2 | 9,698 |
| dotnet-hl7-v2 | 6,425 |
| dotnet-hl7-dotnetcore | 6,213 |
| go-bugs5382-hl7 | 3,596 |
| python-hl7 | 2,492 |
| dotnet-nhapi | 1,031 |
| hl7apy | 103 p |

### vitals (average 8,534 B per message)

| contestant | tree |
|---|--:|
| rust-er7 | 3,039 |
| go-esequiel378-hl7 | 2,997 |
| node-health-level-seven-parser | 2,623 |
| rust-hl7-parser-0.3 | 2,198 |
| rust-hl7v2 | 2,047 |
| rust-hl7v2-parser | 1,827 |
| hl7lite-0.2.0 | 1,614 |
| hl7lite-0.1.5 | 1,534 |
| hl7lite | 1,516 |
| rust-hl7-parser | 1,486 |
| rust-rusthl7 | 1,363 |
| java-hapi-hl7v2 | 1,355 |
| node-hl7 | 1,284 |
| node-hl7-parser | 959 |
| rust-hl7-2 | 904 |
| dotnet-hl7-v2 | 572 |
| dotnet-hl7-dotnetcore | 480 |
| go-bugs5382-hl7 | 400 |
| python-hl7 | 181 |
| dotnet-nhapi | 130 |
| hl7apy | 6.66 w p |

### waveform (average 67,610 B per message)

| contestant | tree |
|---|--:|
| go-esequiel378-hl7 | 1,499 |
| rust-rusthl7 | 758 |
| rust-hl7-parser-0.3 | 572 |
| rust-hl7v2 | 423 |
| node-hl7 | 413 |
| rust-er7 | 403 |
| rust-hl7v2-parser | 374 |
| rust-hl7-parser | 368 |
| node-health-level-seven-parser | 260 |
| hl7lite-0.2.0 | 255 |
| hl7lite-0.1.5 | 254 |
| node-hl7-parser | 247 |
| hl7lite | 235 |
| dotnet-hl7-v2 | 122 |
| rust-hl7-2 | 121 |
| dotnet-hl7-dotnetcore | 61.0 |
| go-bugs5382-hl7 | 44.0 |
| python-hl7 | 23.3 |
| dotnet-nhapi | 15.9 |
| java-hapi-hl7v2 | 7.28 p |
| hl7apy | 0.65 w p |

### mixed (average 3,480 B per message)

| contestant | tree |
|---|--:|
| rust-er7 | 7,509 |
| rust-hl7-parser-0.3 | 6,793 |
| go-esequiel378-hl7 | 6,547 |
| node-health-level-seven-parser | 6,160 |
| rust-hl7v2 | 5,906 |
| rust-hl7v2-parser | 5,619 |
| rust-hl7-parser | 4,884 |
| rust-rusthl7 | 4,813 |
| node-hl7 | 4,646 |
| hl7lite | 4,475 |
| hl7lite-0.1.5 | 4,418 |
| hl7lite-0.2.0 | 4,418 |
| node-hl7-parser | 3,253 |
| rust-hl7-2 | 2,179 |
| dotnet-hl7-v2 | 1,859 |
| dotnet-hl7-dotnetcore | 1,189 |
| go-bugs5382-hl7 | 947 |
| python-hl7 | 494 |
| java-hapi-hl7v2 | 351 |
| dotnet-nhapi | 324 |
| hl7apy | 26.1 w p |

### hl7-2-small (average 177 B per message)

| contestant | tree |
|---|--:|
| rust-hl7-parser-0.3 | 155,567 |
| rust-er7 | 142,233 |
| rust-hl7v2 | 115,726 |
| rust-hl7v2-parser | 112,940 |
| rust-hl7-parser | 108,858 |
| node-health-level-seven-parser | 103,591 |
| rust-rusthl7 | 87,213 |
| node-hl7 | 82,564 |
| hl7lite | 55,353 |
| node-hl7-parser | 54,945 |
| hl7lite-0.2.0 | 54,067 |
| hl7lite-0.1.5 | 52,506 |
| dotnet-hl7-dotnetcore | 24,631 |
| java-hapi-hl7v2 | 23,768 |
| rust-hl7-2 | 23,381 |
| dotnet-hl7-v2 | 22,473 |
| go-bugs5382-hl7 | 13,433 |
| go-esequiel378-hl7 | 10,240 |
| python-hl7 | 8,243 |
| dotnet-nhapi | 5,163 |
| hl7apy | 215 p |

### hl7-2-large (average 29,104 B per message)

| contestant | tree |
|---|--:|
| hl7lite-0.1.5 | 1,205 r |
| hl7lite | 1,196 r |
| go-esequiel378-hl7 | 1,028 |
| hl7lite-0.2.0 | 1,004 r |
| rust-er7 | 915 |
| node-health-level-seven-parser | 801 |
| rust-hl7v2-parser | 774 |
| rust-hl7v2 | 740 |
| rust-hl7-parser | 566 |
| rust-rusthl7 | 525 |
| node-hl7 | 500 |
| rust-hl7-parser-0.3 | 457 |
| node-hl7-parser | 350 |
| rust-hl7-2 | 228 |
| dotnet-hl7-v2 | 184 |
| dotnet-hl7-dotnetcore | 140 |
| java-hapi-hl7v2 | 115 |
| go-bugs5382-hl7 | 82.4 |
| python-hl7 | 54.5 |
| dotnet-nhapi | 13.5 |
| hl7apy | 2.12 w p |

## validate (source: `operations_class_t4_validate.json`, tag `validate/2`, 0 errors on every row; non-comparable: core field rules)

| class | hl7core | hl7core-py |
|---|--:|--:|
| adt | 564,092 | 404,412 w |
| vitals | 37,224 | 34,792 w |
| waveform | 452,136 | 279,725 w |
| mixed | 148,730 | 132,349 w |
| hl7-2-small | 1,494,447 | 743,740 w |
| hl7-2-large | 12,996 | 12,880 w |

## get, hl7core-py (source: `operations_class_t4_get_py.json`, tag `get/3`, 0 errors)

| class | hl7core-py |
|---|--:|
| adt | 550,368 w |
| vitals | 458,521 w |
| waveform | 358,235 w |
| mixed | 513,869 w |
| hl7-2-small | 569,962 w |
| hl7-2-large | 427,064 w |

## get, hl7core on hl7-2-large (source: `operations_class_t4_get_large.json`, tag `get/3`, ISS-436)

| class | hl7core |
|---|--:|
| hl7-2-large | 3,533,906 |

(t3 2,289,887 was measured on the i7 at c7f329c: different machine, not an A/B.)

## Equivalence (4 mismatches in tree; all known, no bug)
- `operations_class_t4_tree.equiv.json`: 4 mismatches (123 prefix checks); `_validate`, `_get_py` and `_get_large`: 0 mismatches.
- The 4 tree mismatches are the same known hl7lite set as t2/t3: hl7-2-large, task tree, checks segments and obx, scopes full and
  prefix100; hl7lite, hl7lite-0.1.5 and hl7lite-0.2.0 report 0 (every record rejected: `HierarchicalMessage` requires a PV1) against
  22,274 segments / 7,400 OBX for all others. Their rows are marked `r`.

## Notes
- Within-run order is as t3 for most classes; tree/4 ranks moved by one or two places in several classes (for example java-hapi-hl7v2
  adt 13,603 vs hl7lite 18,199, ratio 0.75 here against 0.43 in t3). Machine, JIT and host load differ, so no cause is claimed.
- hl7core and hl7core-py are at HEAD dcab1a8 (includes ISS-481, ISS-300, ADT/MRG and ISS-436 since t3); calibration OFF.
