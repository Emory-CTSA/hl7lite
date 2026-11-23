# Competitor benchmark: operation rows rerun, run t3 (2026-11-22, phase E timing round 1)

Synthetic data only. Single thread, pinned to one core, one message per call, budget 3 s per row, flags as t2 (`--all --threads 1
--call-modes 1 --budget 3 --no-ledger`). Units: messages per second (higher is better). n/a = the library has no such operation.
t3 reruns only the rows a change touched; every other row stays as in `operations_class_t2.md` (hl7core and hl7core-py rows as rerun in
`operations_class_t2_hl7core_iss382.json`). A t3 row supersedes the t2 row of the same (contestant, class, operation) only.

Rerun rows:
- tree/4, all contestants, six classes (ISS-437: tree/4 times parse + visit for every contestant; every tree row before `tree/4` is superseded).
- validate, hl7core and hl7core-py (new rows; t2 had none).
- get, hl7core-py (new rows; t2 had none).
- get, hl7core on hl7-2-large only (ISS-436).
- extract, hl7core on adt and mixed (L1 retime).

Python rows (req034): not part of this report; they are in `req034_2026-11-22.json` (with `.equiv.json`).

## Run conditions
- Machine, OS and toolchains as t2 "Environment" (i7-11850H, 8 logical CPUs, WSL2 6.18.33.2); rows record `machine`.
- Head runner: the release tree at HEAD c7f329c with `HL7CORE_CALIBRATE=OFF`. The product default is ON. Owner decision 2026-11-22: rows are
  published as measured, calibration OFF.
- Pass rule, wall cap, pinning, parse reuse and marks as t2 "Run conditions". Marks: `w` = `wall_capped`; `p` = prefix of the class sample
  (`msgs_subset`, as recorded in the row); `r` = every record rejected (time to reject, not throughput).
- hl7core-py rows were run with `PYTHONPATH=build/release/python` (the OFF head build); the first attempt could not import it and was rerun.
- Tags: `tree/4`, `validate/2`, `get/3`, `extract/5`.
- Sources: `operations_class_t3_{tree,validate,get_py,get_large,extract_l1}.json` and their `.equiv.json` (165 rows: tree 144 = 126 measured +
  18 `unsupported_op`; validate 12; get 6 + 1; extract 2). Every number below is read from these files.
- Commit status: the hl7core rows were measured at c7f329c and predate later phase E commits:
  - ISS-481 (91b02a5): store rows -11% on hl7-2-large/store.
  - ISS-300 (6e97056).
  - ADT/MRG (a293b8a).
  They are not remeasured here and no numbers for them are given.

## tree/4 (source: `operations_class_t3_tree.json`)
hl7core, hl7core-py and cpp-split-baseline have no tree operation (n/a). Sorted by rate.

### adt (average 1,095 B per message)

| contestant | tree |
|---|--:|
| rust-er7 | 41,977 |
| rust-hl7-parser-0.3 | 27,963 |
| node-health-level-seven-parser | 27,538 |
| rust-hl7v2 | 23,786 |
| rust-hl7v2-parser | 22,608 |
| rust-hl7-parser | 18,247 |
| node-hl7 | 17,078 |
| hl7lite-0.2.0 | 14,765 |
| rust-rusthl7 | 14,682 |
| hl7lite | 14,546 |
| hl7lite-0.1.5 | 14,348 |
| node-hl7-parser | 11,937 |
| rust-hl7-2 | 7,974 |
| go-esequiel378-hl7 | 6,417 |
| java-hapi-hl7v2 | 6,215 |
| dotnet-hl7-v2 | 5,576 |
| dotnet-hl7-dotnetcore | 5,338 |
| go-bugs5382-hl7 | 3,023 |
| python-hl7 | 1,637 |
| dotnet-nhapi | 1,228 |
| hl7apy | 76.6 p |

### vitals (average 8,534 B per message)

| contestant | tree |
|---|--:|
| rust-er7 | 2,802 |
| go-esequiel378-hl7 | 2,120 |
| node-health-level-seven-parser | 2,100 |
| rust-hl7-parser-0.3 | 1,851 |
| rust-hl7v2 | 1,777 |
| rust-hl7v2-parser | 1,657 |
| hl7lite-0.2.0 | 1,364 |
| hl7lite-0.1.5 | 1,359 |
| hl7lite | 1,338 |
| rust-rusthl7 | 1,173 |
| rust-hl7-parser | 1,156 |
| node-hl7 | 1,077 |
| java-hapi-hl7v2 | 872 |
| node-hl7-parser | 751 |
| rust-hl7-2 | 720 |
| dotnet-hl7-v2 | 536 |
| dotnet-hl7-dotnetcore | 452 |
| go-bugs5382-hl7 | 327 |
| python-hl7 | 118 |
| dotnet-nhapi | 96.5 |
| hl7apy | 5.28 w p |

### waveform (average 67,610 B per message)

| contestant | tree |
|---|--:|
| go-esequiel378-hl7 | 1,122 |
| rust-rusthl7 | 640 |
| rust-hl7-parser-0.3 | 458 |
| rust-er7 | 381 |
| rust-hl7v2 | 340 |
| node-hl7 | 340 |
| rust-hl7v2-parser | 305 |
| rust-hl7-parser | 293 |
| hl7lite-0.1.5 | 220 |
| hl7lite-0.2.0 | 219 |
| hl7lite | 212 |
| node-health-level-seven-parser | 211 |
| node-hl7-parser | 191 |
| dotnet-hl7-v2 | 129 |
| rust-hl7-2 | 100 |
| dotnet-hl7-dotnetcore | 63.9 |
| go-bugs5382-hl7 | 37.5 |
| python-hl7 | 16.4 |
| dotnet-nhapi | 11.3 |
| java-hapi-hl7v2 | 7.36 p |
| hl7apy | 0.50 w p |

### mixed (average 3,480 B per message)

| contestant | tree |
|---|--:|
| rust-er7 | 6,907 |
| rust-hl7-parser-0.3 | 5,666 |
| node-health-level-seven-parser | 5,246 |
| rust-hl7v2 | 5,020 |
| rust-hl7v2-parser | 4,679 |
| go-esequiel378-hl7 | 4,351 |
| rust-rusthl7 | 4,107 |
| rust-hl7-parser | 3,754 |
| hl7lite-0.2.0 | 3,737 |
| node-hl7 | 3,717 |
| hl7lite-0.1.5 | 3,712 |
| hl7lite | 3,658 |
| node-hl7-parser | 2,453 |
| rust-hl7-2 | 1,766 |
| dotnet-hl7-v2 | 1,621 |
| dotnet-hl7-dotnetcore | 1,226 |
| go-bugs5382-hl7 | 798 |
| java-hapi-hl7v2 | 362 |
| python-hl7 | 330 |
| dotnet-nhapi | 304 |
| hl7apy | 9.66 w p |

### hl7-2-small (average 177 B per message)

| contestant | tree |
|---|--:|
| rust-er7 | 135,908 |
| rust-hl7v2 | 118,581 |
| rust-hl7-parser-0.3 | 117,766 |
| rust-hl7v2-parser | 107,742 |
| rust-rusthl7 | 86,648 |
| node-health-level-seven-parser | 83,738 |
| rust-hl7-parser | 76,739 |
| node-hl7 | 63,100 |
| node-hl7-parser | 40,905 |
| hl7lite | 40,661 |
| hl7lite-0.2.0 | 40,198 |
| hl7lite-0.1.5 | 38,953 |
| dotnet-hl7-dotnetcore | 21,077 |
| rust-hl7-2 | 20,807 |
| java-hapi-hl7v2 | 19,831 |
| dotnet-hl7-v2 | 19,368 |
| go-bugs5382-hl7 | 10,615 |
| go-esequiel378-hl7 | 6,202 |
| python-hl7 | 5,173 |
| dotnet-nhapi | 4,005 |
| hl7apy | 164 p |

### hl7-2-large (average 29,104 B per message)

| contestant | tree |
|---|--:|
| hl7lite-0.1.5 | 1,066 r |
| hl7lite | 1,062 r |
| hl7lite-0.2.0 | 1,060 r |
| rust-er7 | 891 |
| rust-hl7v2 | 838 |
| go-esequiel378-hl7 | 784 |
| rust-hl7v2-parser | 753 |
| node-health-level-seven-parser | 616 |
| rust-rusthl7 | 426 |
| rust-hl7-parser | 415 |
| rust-hl7-parser-0.3 | 389 |
| node-hl7 | 386 |
| node-hl7-parser | 266 |
| rust-hl7-2 | 174 |
| dotnet-hl7-v2 | 169 |
| dotnet-hl7-dotnetcore | 140 |
| java-hapi-hl7v2 | 81.1 |
| go-bugs5382-hl7 | 58.9 |
| python-hl7 | 37.8 |
| dotnet-nhapi | 12.3 p |
| hl7apy | 1.70 w p |

## validate (source: `operations_class_t3_validate.json`, tag `validate/2`, 0 errors on every row; non-comparable: core field rules)

| class | hl7core | hl7core-py |
|---|--:|--:|
| adt | 468,085 | 309,959 w p |
| vitals | 32,638 | 32,084 w p |
| waveform | 343,342 | 231,657 w p |
| mixed | 132,770 | 117,555 w p |
| hl7-2-small | 1,297,765 | 578,591 w p |
| hl7-2-large | 12,625 | 12,803 w p |

## get, hl7core-py (source: `operations_class_t3_get_py.json`, tag `get/3`, 0 errors)

| class | hl7core-py |
|---|--:|
| adt | 397,298 w p |
| vitals | 337,251 w p |
| waveform | 265,616 w p |
| mixed | 364,896 w p |
| hl7-2-small | 402,092 w p |
| hl7-2-large | 303,376 w p |

## get, hl7core on hl7-2-large (source: `operations_class_t3_get_large.json`, tag `get/3`, ISS-436)

| class | hl7core |
|---|--:|
| hl7-2-large | 2,289,887 |

t2 (`operations_class_t2_hl7core_iss382.json`): 774,691.

## extract, hl7core (source: `operations_class_t3_extract_l1.json`, tag `extract/5`, L1 retime)

| class | hl7core |
|---|--:|
| adt | 1,366,419 |
| mixed | 207,735 |

t2 (`operations_class_t2_hl7core_iss382.json`): adt 1,350,140, mixed 208,035.

## Equivalence (4 mismatches in tree; all known, no bug)
- `operations_class_t3_tree.equiv.json`: 4 mismatches (123 prefix checks); `operations_class_t3_validate.equiv.json`,
  `_get_py`, `_get_large` and `_extract_l1`: 0 mismatches.
- The 4 tree mismatches are the known hl7lite set of t2 ("Equivalence (8 mismatches; all known, no bug)" in `operations_class_t2.md`). All are
  hl7-2-large, task tree; hl7lite, hl7lite-0.1.5 and hl7lite-0.2.0 (the three agree) against the other 16 contestants:

| # | scope | task | check | hl7lite x3 | all others |
|--:|---|---|---|--:|--:|
| 1 | full | tree | segments | 0 | 22,274 |
| 2 | full | tree | obx | 0 | 7,400 |
| 3 | prefix100 | tree | segments | 0 | 22,274 |
| 4 | prefix100 | tree | obx | 0 | 7,400 |

Verdict: as t2. hl7lite rejects every hl7-2-large record (`HierarchicalMessage` requires a PV1; the hl7-2 messages have none), so its counts of
accepted records are 0 by construction and its tree row is marked `r` (time to reject, not throughput). t2 listed the extract rows
of this class too; t3 reruns no hl7lite extract rows.

## Notes
- tree/4 (ISS-437) times parse + visit for every contestant, so the t3 hl7lite tree rows (for example adt 14,546) are lower than the
  t2 tree/3 rows (24,480): the numbers are not an A/B of the same work.
- hl7core and hl7core-py predate the phase E commits listed under "Run conditions"; calibration was OFF for every t3 row.
