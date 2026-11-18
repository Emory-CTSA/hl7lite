# Competitor benchmark: operations per size class, run t2 (2026-11-17/18, overnight)

Synthetic data only. Single thread, pinned to one core, one message per call, quiet machine under the timing lock, budget 3 s per row.
**Wall cap = 3 x max(budget, 2 s) = 9 s (t1: 4 x = 12 s); parse reuse per SPEC (ISS-372, `bench/SPEC.md` "Parse reuse"); Python row deadline
(ISS-352, `wall_capped`).** hl7core and hl7core-py rows rerun after ISS-382 (2026-11-18, `operations_class_t2_hl7core_iss382.json`). Current tags: `parse/2`, `get/3`, `tree/3`, `validate/2`, `render/3`, `extract/5`. Units: messages per second
(higher is better). n/a = the library has no such operation (minimal-glue rule, bench/SPEC.md).
Classes: identical ~2 MB samples of whole messages per class (bench/corpus_sample) and hl7-2's own benchmark messages (bench/corpus_repro).
get/tree/validate/render time only the operation on an already-parsed message (parse untimed, done once per row and reused by every
pass: the message is cold, parsed an earlier pass ago); validate is per library, not comparable. Libraries whose tree comes from the parse
call (`tree_in_parse`) time parse + visit. Pass rule: one warm-up pass, then passes until >= 2 s timed and >= 3 passes, or 3 s timed
(budget); stop earlier once passes >= 3 and 9 s of wall time since the first measured pass. Reported rate = messages of the median
pass / its timed seconds. Python rows also stop at a row deadline of 9 s from child start (`wall_capped`; the cut pass is the sample).

Marks in the tables: † go Bugs5382 render: `String()` of an unmodified message returns its stored text without re-serializing (owner; not
comparable). hl7apy get/validate/render cells: **fixed 2026-11-18 (ISS-381)**: the t2 rate included the untimed parse (finding F1 below); the cells are
the rerun in `bench/results/operations_class_t2_hl7apy_fix.json` (rate = timed calls only; the old ‡ marks are removed). `w` = `wall_capped` (rate of the row-deadline-cut pass). `p` = prefix of
the class sample (`msgs_subset`, budget cut: Java HAPI 5 rows, dotnet-nhapi 3). `r` = every record rejected (hl7lite tree/extract on
hl7-2-large: time to reject, not throughput).

Logs: `build/night/bench2.log` (wall 47 min 14 s), rows in `bench/results/operations_class_t2.json` (864 rows: 600 measured, 264 skipped
`unsupported_op`), `bench/results/operations_class_t2.equiv.json` (8 mismatches, "Equivalence" below). Previous run: `operations_class_t1.md`
(factor 4, no reuse, ~81 min; two parts, t1 + t1b for the two .NET contestants).

## adt (average 1,095 B per message)

| contestant | parse | get | tree | validate | render | extract |
|---|--:|--:|--:|--:|--:|--:|
| hl7core | 1,586,742 | 4,364,213 | n/a | n/a | n/a | 1,350,140 |
| hl7core-py | 519,980 w | n/a | n/a | n/a | n/a | 440,426 w |
| cpp-split-baseline | 483,817 | n/a | n/a | n/a | n/a | 472,704 |
| rust-er7 | 41,320 | 569,224 | 38,950 | n/a | 166,007 | 40,838 |
| node-health-level-seven-parser | 39,590 | n/a | 27,646 | n/a | n/a | 34,888 |
| hl7lite-0.2.0 | 35,097 | n/a | 24,556 | n/a | n/a | 25,322 |
| hl7lite | 34,657 | n/a | 24,480 | n/a | n/a | 24,491 |
| hl7lite-0.1.5 | 33,873 | n/a | 24,547 | n/a | n/a | 24,953 |
| rust-hl7-2 | 29,984 | 418,432 | 10,313 | 24,679 | 169,099 | 29,627 |
| rust-hl7-parser-0.3 | 27,355 | 545,727 | 26,481 | n/a | 23,622 | 27,303 |
| rust-hl7v2 | 23,042 | n/a | 21,284 | n/a | 104,339 | 22,279 |
| rust-hl7v2-parser | 22,129 | n/a | 20,327 | n/a | n/a | 21,485 |
| rust-hl7-parser | 17,678 | 601,218 | 17,157 | n/a | n/a | 17,562 |
| node-hl7 | 17,344 | n/a | 16,748 | n/a | 36,788 | 17,066 |
| rust-rusthl7 | 15,678 | 116,886 | 14,878 | n/a | n/a | 15,660 |
| node-hl7-parser | 12,019 | n/a | 11,688 | n/a | n/a | 11,694 |
| go-esequiel378-hl7 | 6,185 | n/a | 6,243 | n/a | n/a | 6,215 |
| java-hapi-hl7v2 | 6,055 | 44,018 | 199,264 | 437,037 | 13,684 | 5,002 |
| dotnet-hl7-v2 | 5,611 | 38,128 | 57,286 | 4,920 | 13,335 | 5,309 |
| dotnet-hl7-dotnetcore | 5,581 | 33,899 | 58,283 | 5,279 | 9,836 | 5,496 |
| go-bugs5382-hl7 | 3,827 | 123,961 | 12,913 | n/a | 6,686,661 † | 3,730 |
| python-hl7 | 1,875 | 16,873 | 1,596 | n/a | 6,922 | 1,789 |
| dotnet-nhapi | 1,400 | 9,888 | 18,159 | 75,934 | 4,885 | 1,266 |
| hl7apy | 74 p | 11,726 p | 74 p | 299 p | 614 p | 74 p |

## vitals (average 8,534 B per message)

| contestant | parse | get | tree | validate | render | extract |
|---|--:|--:|--:|--:|--:|--:|
| hl7core | 239,870 | 2,950,820 | n/a | n/a | n/a | 70,735 |
| hl7core-py | 140,653 w | n/a | n/a | n/a | n/a | 13,759 w |
| cpp-split-baseline | 46,048 | n/a | n/a | n/a | n/a | 40,910 |
| node-health-level-seven-parser | 3,452 | n/a | 2,096 | n/a | n/a | 3,056 |
| hl7lite-0.2.0 | 3,430 | n/a | 2,087 | n/a | n/a | 2,154 |
| hl7lite-0.1.5 | 3,396 | n/a | 2,104 | n/a | n/a | 2,191 |
| hl7lite | 3,392 | n/a | 2,092 | n/a | n/a | 2,193 |
| rust-er7 | 2,716 | 168,211 | 2,722 | n/a | 10,750 | 2,591 |
| rust-hl7-2 | 2,505 | 207,089 | 915 | 2,043 | 11,300 | 2,509 |
| go-esequiel378-hl7 | 2,214 | n/a | 2,170 | n/a | n/a | 2,163 |
| rust-hl7-parser-0.3 | 1,822 | 362,192 | 1,785 | n/a | 2,084 | 1,795 |
| rust-hl7v2 | 1,693 | n/a | 1,722 | n/a | 10,388 | 1,635 |
| rust-hl7v2-parser | 1,614 | n/a | 1,606 | n/a | n/a | 1,552 |
| java-hapi-hl7v2 | 1,239 | 29,343 | 20,505 | 333,464 | 2,249 | 1,010 |
| rust-rusthl7 | 1,153 | 277,110 | 1,145 | n/a | n/a | 1,146 |
| rust-hl7-parser | 1,123 | 561,531 | 1,112 | n/a | n/a | 1,108 |
| node-hl7 | 1,083 | n/a | 1,033 | n/a | 3,287 | 1,050 |
| node-hl7-parser | 833 | n/a | 748 | n/a | n/a | 766 |
| dotnet-hl7-v2 | 570 | 13,734 | 5,420 | 563 | 1,605 | 554 |
| go-bugs5382-hl7 | 538 | 47,813 | 793 | n/a | 3,087,723 † | 442 |
| dotnet-hl7-dotnetcore | 466 | 14,539 | 5,415 | 448 | 995 | 465 |
| python-hl7 | 132 | 3,053 | 117 | n/a | 579 | 126 |
| dotnet-nhapi | 105 | 4,473 | 1,707 | 271,378 | 308 | 93 |
| hl7apy | 4.4 w | 4,737 w | 4.3 w | 32 w | 50 w | 4.8 w |

## waveform (average 67,610 B per message)

| contestant | parse | get | tree | validate | render | extract |
|---|--:|--:|--:|--:|--:|--:|
| hl7core | 119,382 | 3,454,437 | n/a | n/a | n/a | 11,529 |
| hl7core-py | 67,086 w | n/a | n/a | n/a | n/a | 5,067 w |
| cpp-split-baseline | 22,058 | n/a | n/a | n/a | n/a | 3,063 |
| hl7lite-0.1.5 | 1,642 w | n/a | 225 | n/a | n/a | 222 |
| hl7lite | 1,609 w | n/a | 240 | n/a | n/a | 219 |
| hl7lite-0.2.0 | 1,608 w | n/a | 243 | n/a | n/a | 223 |
| go-esequiel378-hl7 | 1,332 | n/a | 1,116 | n/a | n/a | 686 |
| rust-rusthl7 | 641 | 267,542 | 628 | n/a | n/a | 557 |
| rust-hl7-parser-0.3 | 481 | 515,794 | 452 | n/a | 291 | 419 |
| node-health-level-seven-parser | 419 | n/a | 210 | n/a | n/a | 271 |
| rust-hl7-2 | 372 | 15,098 | 129 | 22,815 | 2,815 | 327 |
| rust-er7 | 361 | 20,365 | 367 | n/a | 2,661 | 322 |
| node-hl7 | 327 | n/a | 320 | n/a | 1,707 | 230 |
| rust-hl7v2 | 298 | n/a | 332 | n/a | 1,260 | 272 |
| rust-hl7-parser | 287 | 562,386 | 283 | n/a | n/a | 261 |
| rust-hl7v2-parser | 287 | n/a | 296 | n/a | n/a | 259 |
| node-hl7-parser | 210 | n/a | 187 | n/a | n/a | 131 |
| dotnet-hl7-v2 | 132 | 106,250 | 2,297 | 123 | 622 | 102 |
| dotnet-hl7-dotnetcore | 65 | 74,514 | 2,859 | 62 | 159 | 57 |
| go-bugs5382-hl7 | 62 | 45,827 | 114 | n/a | 1,087,813 † | 44 |
| python-hl7 | 18 | 481 | 16 | n/a | 86 | 16 |
| dotnet-nhapi | 10 | 17,219 | 926 | 205,063 | 3.8 p | 11 |
| java-hapi-hl7v2 | 7.2 p | 64,539 | 5,037 | 508,727 | 1.8 p | 1.3 p |
| hl7apy | 0.5 w | 11,659 w | 0.5 w | 311 w | 4.5 w | 0.4 w |

## mixed (average 3,480 B per message)

| contestant | parse | get | tree | validate | render | extract |
|---|--:|--:|--:|--:|--:|--:|
| hl7core | 672,045 | 3,635,880 | n/a | n/a | n/a | 208,035 |
| hl7core-py | 282,813 w | n/a | n/a | n/a | n/a | 51,080 w |
| cpp-split-baseline | 152,984 | n/a | n/a | n/a | n/a | 88,508 |
| hl7lite-0.2.0 | 11,309 | n/a | 5,333 | n/a | n/a | 5,165 |
| hl7lite | 11,080 | n/a | 5,335 | n/a | n/a | 5,155 |
| hl7lite-0.1.5 | 11,018 | n/a | 5,354 | n/a | n/a | 5,114 |
| node-health-level-seven-parser | 8,675 | n/a | 5,263 | n/a | n/a | 7,245 |
| rust-er7 | 6,915 | 290,373 | 6,901 | n/a | 37,510 | 6,609 |
| rust-hl7-2 | 6,554 | 257,037 | 2,397 | 7,914 | 37,901 | 6,242 |
| rust-hl7-parser-0.3 | 5,688 | 491,889 | 5,789 | n/a | 4,324 | 5,515 |
| rust-hl7v2 | 4,719 | n/a | 4,834 | n/a | 25,302 | 4,524 |
| rust-hl7v2-parser | 4,479 | n/a | 4,538 | n/a | n/a | 4,298 |
| go-esequiel378-hl7 | 4,332 | n/a | 4,223 | n/a | n/a | 4,124 |
| rust-rusthl7 | 4,039 | 153,638 | 3,961 | n/a | n/a | 3,938 |
| node-hl7 | 3,736 | n/a | 3,560 | n/a | 10,947 | 3,341 |
| rust-hl7-parser | 3,656 | 590,567 | 3,644 | n/a | n/a | 3,562 |
| node-hl7-parser | 2,678 | n/a | 2,481 | n/a | n/a | 2,284 |
| dotnet-hl7-v2 | 1,660 | 30,603 | 17,680 | 1,540 | 4,863 | 1,551 |
| dotnet-hl7-dotnetcore | 1,259 | 26,730 | 17,944 | 1,241 | 2,715 | 1,211 |
| go-bugs5382-hl7 | 1,253 | 75,847 | 2,145 | n/a | 4,891,851 † | 1,027 |
| python-hl7 | 370 | 7,187 | 320 | n/a | 1,617 | 335 |
| java-hapi-hl7v2 | 351 | 26,101 | 55,435 | 434,688 | 139 p | 125 p |
| dotnet-nhapi | 220 | 6,135 | 5,734 | 77,977 | 201 | 209 |
| hl7apy | 10.0 w | 15,758 w | 11 w | 168 w | 748 w | 67 w |

## hl7-2-small (average 177 B per message)

| contestant | parse | get | tree | validate | render | extract |
|---|--:|--:|--:|--:|--:|--:|
| hl7core | 5,536,990 | 6,727,542 | n/a | n/a | n/a | 4,180,018 |
| cpp-split-baseline | 2,707,516 | n/a | n/a | n/a | n/a | 2,269,297 |
| hl7core-py | 784,407 w | n/a | n/a | n/a | n/a | 674,312 w |
| rust-er7 | 133,932 | 427,774 | 133,925 | n/a | 401,565 | 130,758 |
| rust-hl7-2 | 122,410 | 358,680 | 22,671 | 62,235 | 414,956 | 119,045 |
| node-health-level-seven-parser | 119,527 | n/a | 82,918 | n/a | n/a | 116,949 |
| rust-hl7v2 | 116,769 | n/a | 117,013 | n/a | 410,707 | 101,581 |
| rust-hl7-parser-0.3 | 114,674 | 616,457 | 113,338 | n/a | 89,403 | 114,056 |
| rust-hl7v2-parser | 105,746 | n/a | 106,996 | n/a | n/a | 96,894 |
| hl7lite | 101,555 | n/a | 66,108 | n/a | n/a | 57,599 |
| hl7lite-0.1.5 | 100,684 | n/a | 65,786 | n/a | n/a | 58,019 |
| hl7lite-0.2.0 | 99,036 | n/a | 66,552 | n/a | n/a | 56,548 |
| rust-rusthl7 | 83,955 | 110,921 | 84,773 | n/a | n/a | 83,916 |
| rust-hl7-parser | 75,542 | 481,663 | 69,299 | n/a | n/a | 74,571 |
| node-hl7 | 63,145 | n/a | 61,254 | n/a | 81,955 | 59,873 |
| node-hl7-parser | 42,862 | n/a | 41,911 | n/a | n/a | 38,955 |
| dotnet-hl7-dotnetcore | 21,171 | 43,932 | 170,602 | 20,125 | 44,096 | 20,849 |
| dotnet-hl7-v2 | 19,261 | 52,976 | 178,640 | 16,626 | 62,715 | 19,231 |
| java-hapi-hl7v2 | 19,243 | 40,163 | 686,807 | 191,479 | 12,779 | 14,451 |
| go-bugs5382-hl7 | 14,354 | 153,411 | 36,464 | n/a | 9,827,843 † | 13,183 |
| go-esequiel378-hl7 | 7,033 | n/a | 6,938 | n/a | n/a | 7,214 |
| python-hl7 | 6,070 | 31,930 | 5,053 | n/a | 20,317 | 5,142 |
| dotnet-nhapi | 4,386 | 10,726 | 55,100 | 89,357 | 8,320 | 2,552 |
| hl7apy | 162 p | 7,542 p | 162 p | 70,383 p | 1,469 p | 162 p |

## hl7-2-large (average 29,104 B per message)

| contestant | parse | get | tree | validate | render | extract |
|---|--:|--:|--:|--:|--:|--:|
| hl7core | 114,285 | 774,691 | n/a | n/a | n/a | 35,944 |
| hl7core-py | 80,555 w | n/a | n/a | n/a | n/a | 7,641 w |
| cpp-split-baseline | 16,200 | n/a | n/a | n/a | n/a | 14,457 |
| hl7lite | 1,010 | n/a | 316,949 r | n/a | n/a | 1,023 r |
| hl7lite-0.1.5 | 1,007 | n/a | 311,902 r | n/a | n/a | 1,005 r |
| hl7lite-0.2.0 | 997 | n/a | 312,426 r | n/a | n/a | 1,028 r |
| node-health-level-seven-parser | 954 | n/a | 636 | n/a | n/a | 862 |
| rust-er7 | 872 | 24,443 | 835 | n/a | 4,764 | 844 |
| rust-hl7-2 | 821 | 76,591 | 209 | 650 | 4,817 | 818 |
| go-esequiel378-hl7 | 803 | n/a | 770 | n/a | n/a | 788 |
| rust-hl7v2 | 799 | n/a | 794 | n/a | 3,674 | 676 |
| rust-hl7v2-parser | 741 | n/a | 736 | n/a | n/a | 636 |
| rust-rusthl7 | 421 | 88,272 | 405 | n/a | n/a | 417 |
| rust-hl7-parser | 412 | 714,272 | 409 | n/a | n/a | 408 |
| node-hl7 | 408 | n/a | 383 | n/a | 1,226 | 383 |
| rust-hl7-parser-0.3 | 392 | 152,435 | 654 | n/a | 672 | 388 |
| node-hl7-parser | 310 | n/a | 262 | n/a | n/a | 255 |
| dotnet-hl7-v2 | 167 | 3,192 | 3,666 | 170 | 449 | 166 |
| dotnet-hl7-dotnetcore | 138 | 3,087 | 2,095 | 141 | 339 | 140 |
| go-bugs5382-hl7 | 129 | 44,707 | 296 | n/a | 1,702,872 † | 100 |
| java-hapi-hl7v2 | 82 | 90 | 2,693 | 32,311 | 523 | 71 |
| python-hl7 | 43 | 604 | 37 | n/a | 182 | 39 |
| dotnet-nhapi | 12 p | 45 | 559 | 49,449 | 354 | 11 p |
| hl7apy | 1.7 w | 10,645 w | 1.6 w | 5.7 w | 19 w | 1.6 w |

## Changes vs t1

### Run time 81 -> 47 min
The log sums are 81.2 min (t1: 73 + 8 min) and 46.7 min (t2; wall 47 min 14 s). Per operation (min): tree 26.3 -> 8.1, get 16.2 -> 9.0,
render 12.9 -> 6.3, validate 5.2 -> 3.7, extract 10.5 -> 9.4, parse 10.1 -> 10.2. By cause (min, t1 -> t2):
- tree rows of `tree_in_parse` libraries (11 contestants): 15.6 -> 2.9. In t1 every pass parsed the records untimed and the timed visit
  was a small share, so the row ran into the wall cap; now parse + visit is the timed work and the row ends at 2 s timed.
- get/tree/render/validate of the other reuse libraries (HAPI, NHapi, HL7-V2, hl7core, hl7lite, hl7-2, python-hl7 ...): 34.1 -> 18.1.
  Parse reuse (ISS-372) removes the per-pass untimed parse, so passes are as long as the operation; the cap (12 s -> 9 s) binds fewer rows
  (rows with >= 11 s elapsed: 220 in t1; rows with >= 8.5 s: 105 in t2, mostly HAPI/NHapi/hl7apy waveform and large).
- hl7apy: 11.1 -> 5.0. Python row deadline (ISS-352) at 9 s and one-pass prefix rows.
- added: hl7core-py parse (6 rows, each at the 9 s row deadline, +0.9 min), dotnet-hl7-v2/-dotnetcore validate (+0.6 min).
The share of the cap change alone is not separable in the log; as an upper bound, 3 s x the ~105 rows still capped = 5 min. The rate is
the median pass, so fewer passes under the cap do not bias it (more noise only).

### Rows that moved more than 10% vs t1
All six tags changed (parse/1 -> /2, get/1 -> /3, tree/1 -> /3, render/1 -> /3, extract/4 -> /5, validate new or /2), so this is not
a clean A/B: the timed work differs by the harness changes in t1.md "Harness now" and by reuse. Ratio = t2 / t1 msg/s (t1 incl. t1b);
`-` = no row in one run, `new` = no t1 row, `rej` = rejected. Only (contestant, op) pairs with at least one class beyond +-10% are listed.
Causes: harness = timed work changed (t1.md "Harness now"); reuse = cold message (the parsed set of a ~2 MB class, amplified in memory by `amp`
(13x hl7lite, 117x python-hl7), exceeds one core's L2 and often L3; hypothesis, not verified: hl7core hl7-2-small stays at 0.99 but rust-er7/hl7-2 hl7-2-small do not); noise/pinning.

| contestant | op | adt | vitals | waveform | mixed | hl7-2-small | hl7-2-large | cause |
|---|---|--:|--:|--:|--:|--:|--:|---|
| cpp-split-baseline | parse | 1.02 | 1.10 | 2.51 | 1.26 | 1.04 | 1.02 | harness: value count left the timer (waveform 2.5x) |
| dotnet-hl7-dotnetcore | parse | 0.38 | 0.39 | 0.64 | 0.66 | 0.32 | 0.50 | noise or core pinning of runtime threads (JIT/GC share the pinned core); hypothesis |
| dotnet-hl7-v2 | parse | 1.25 | 0.63 | 0.76 | 1.05 | 0.35 | 0.96 | noise or core pinning of runtime threads (JIT/GC share the pinned core); hypothesis |
| dotnet-nhapi | parse | 0.36 | 0.27 | 0.66 | 0.37 | 0.38 | 1.00 | noise or core pinning of runtime threads (JIT/GC share the pinned core); hypothesis |
| go-esequiel378-hl7 | parse | 1.02 | 0.98 | 0.98 | 0.99 | 1.12 | 1.03 | noise |
| hl7apy | parse | 0.97 | 0.84 | 1.09 | 0.51 | 0.98 | 0.99 | sample: row-deadline prefix of 1-7 messages (t1: 57-59), noise; rate includes untimed parse where marked |
| java-hapi-hl7v2 | parse | 0.51 | 1.08 | 0.89 | 0.82 | 0.49 | 1.09 | noise or core pinning of runtime threads (JIT/GC share the pinned core); hypothesis |
| dotnet-hl7-dotnetcore | get | 0.49 | 0.50 | 2.01 | 0.53 | 0.49 | 0.42 | reuse: cold message (parsed set > L3); .NET objects large |
| dotnet-hl7-v2 | get | 0.48 | 0.36 | 1.78 | 0.49 | 0.50 | 0.38 | reuse: cold message (parsed set > L3); .NET objects large |
| dotnet-nhapi | get | 0.21 | 0.27 | 776 | 4.83 | 0.21 | 1.12 | harness: encode left the timer (field model); t1 waveform/mixed = one prefix pass, JIT-cold |
| go-bugs5382-hl7 | get | 1.04 | 1.01 | 1.06 | 1.04 | 1.01 | 1.15 | no reuse (go-bugs5382) / noise |
| hl7apy | get | 1.02 | 0.83 | 1.11 | 0.51 | 1.06 | 1.01 | sample: row-deadline prefix of 1-7 messages (t1: 57-59), noise; rate includes untimed parse where marked |
| hl7core | get | 0.72 | 0.57 | 0.92 | 0.68 | 0.99 | 0.63 | reuse: cold message (parsed set > L3 except hl7-2-small) |
| java-hapi-hl7v2 | get | 0.65 | 1.24 | 9808 | 78 | 0.57 | 1.76 | harness: encode left the timer (field model); t1 waveform/mixed = one prefix pass, JIT-cold |
| python-hl7 | get | 9.73 | 23 | 27 | 20 | 6.13 | 15 | t1 rate included the untimed parse (seconds = pass wall); t2 reuse removes it (p50 unchanged) |
| rust-er7 | get | 0.51 | 0.61 | 0.70 | 0.65 | 0.26 | 0.80 | reuse: cold message (<1); waveform/large >1 not separated from noise |
| rust-hl7-2 | get | 0.59 | 0.48 | 0.77 | 0.68 | 0.45 | 0.57 | reuse: cold message |
| rust-hl7-parser | get | 0.77 | 1.17 | 1.83 | 0.92 | 0.52 | 2.26 | reuse: cold message (<1); waveform/large >1 not separated from noise |
| rust-hl7-parser-0.3 | get | 0.65 | 0.82 | 1.69 | 0.76 | 0.66 | 1.18 | reuse: cold message (<1); waveform/large >1 not separated from noise |
| rust-rusthl7 | get | 1.04 | 1.38 | 1.72 | 1.26 | 0.88 | 1.95 | harness: last OBX index found at parse (untimed); reuse cold elsewhere |
| dotnet-hl7-dotnetcore | tree | 0.15 | 0.20 | 0.58 | 0.22 | 0.13 | 0.33 | reuse: cold message (parsed set > L3); .NET objects large |
| dotnet-hl7-v2 | tree | 0.15 | 0.19 | 0.43 | 0.20 | 0.15 | 0.58 | reuse: cold message (parsed set > L3); .NET objects large |
| dotnet-nhapi | tree | 0.73 | 1.16 | 5.66 | 1.37 | 0.58 | 2.10 | harness: encode left the timer (field model); t1 waveform/mixed = one prefix pass, JIT-cold |
| go-esequiel378-hl7 | tree | 0.01 | 0.04 | 0.15 | 0.03 | 0.00 | 0.04 | harness: tree = parse + visit now (tree/parse ratio ~1); reuse does not apply |
| hl7apy | tree | 1.20 | 1.05 | 1.47 | 0.63 | 1.20 | 1.20 | sample size / noise (tree = parse + visit in both) |
| hl7lite | tree | 1.78 | 1.63 | 1.16 | 1.51 | 1.88 | rej | t1 rate included the untimed tokenize (seconds = pass wall, p50 was right); hl7-2-large: all rejected, not throughput |
| hl7lite-0.1.5 | tree | 1.73 | 1.62 | 1.07 | 1.47 | 1.67 | rej | t1 rate included the untimed tokenize (seconds = pass wall, p50 was right); hl7-2-large: all rejected, not throughput |
| hl7lite-0.2.0 | tree | 1.76 | 1.60 | 1.15 | 1.49 | 1.66 | rej | t1 rate included the untimed tokenize (seconds = pass wall, p50 was right); hl7-2-large: all rejected, not throughput |
| java-hapi-hl7v2 | tree | 5.36 | 6.63 | 22 | 8.14 | 4.97 | 4.01 | harness: encode left the timer (field model); t1 waveform/mixed = one prefix pass, JIT-cold |
| node-health-level-seven-parser | tree | 0.31 | 0.39 | 0.48 | 0.41 | 0.34 | 0.34 | harness: tree = parse + visit now (tree/parse ratio ~1); reuse does not apply |
| node-hl7 | tree | 0.03 | 0.04 | 0.03 | 0.04 | 0.04 | 0.08 | harness: tree = parse + visit now (tree/parse ratio ~1); reuse does not apply |
| node-hl7-parser | tree | 0.03 | 0.09 | 0.09 | 0.07 | 0.04 | 0.12 | harness: tree = parse + visit now (tree/parse ratio ~1); reuse does not apply |
| rust-er7 | tree | 0.02 | 0.02 | 0.03 | 0.02 | 0.03 | 0.03 | harness: tree = parse + visit now (tree/parse ratio ~1); reuse does not apply |
| rust-hl7-2 | tree | 0.96 | 0.84 | 1.01 | 0.96 | 0.85 | 0.91 | reuse: cold message |
| rust-hl7-parser | tree | 0.01 | 0.01 | 0.01 | 0.01 | 0.01 | 0.02 | harness: tree = parse + visit now (tree/parse ratio ~1); reuse does not apply |
| rust-hl7-parser-0.3 | tree | 0.02 | 0.02 | 0.05 | 0.03 | 0.02 | 0.06 | harness: tree = parse + visit now (tree/parse ratio ~1); reuse does not apply |
| rust-hl7v2 | tree | 0.15 | 0.09 | 0.14 | 0.11 | 0.12 | 0.15 | harness: tree = parse + visit now (tree/parse ratio ~1); reuse does not apply |
| rust-hl7v2-parser | tree | 0.09 | 0.05 | 0.05 | 0.06 | 0.05 | 0.07 | harness: tree = parse + visit now (tree/parse ratio ~1); reuse does not apply |
| rust-rusthl7 | tree | 0.01 | 0.01 | 0.04 | 0.02 | 0.02 | 0.03 | harness: tree = parse + visit now (tree/parse ratio ~1); reuse does not apply |
| dotnet-nhapi | validate | 0.22 | 1.00 | 0.88 | 0.23 | 0.23 | 0.75 | reuse (cold message) + JIT: t1 prefix pass on waveform; small classes lower (noise or pinning) |
| hl7apy | validate | 1.02 | 1.00 | 1.11 | 3.55 | 1.03 | 1.00 | sample: row-deadline prefix of 1-7 messages (t1: 57-59), noise; rate includes untimed parse where marked |
| java-hapi-hl7v2 | validate | 0.88 | 1.82 | 20 | 1.90 | 0.28 | 1.77 | reuse (cold message) + JIT: t1 prefix pass on waveform; small classes lower (noise or pinning) |
| rust-hl7-2 | validate | 0.86 | 0.79 | 1.29 | 0.83 | 0.88 | 0.84 | reuse: cold message |
| dotnet-hl7-dotnetcore | render | 0.27 | 0.32 | 0.86 | 0.45 | 0.24 | 0.56 | reuse: cold message (parsed set > L3); .NET objects large |
| dotnet-hl7-v2 | render | 0.24 | 0.22 | 0.50 | 0.27 | 0.20 | 0.32 | reuse: cold message (parsed set > L3); .NET objects large |
| dotnet-nhapi | render | 0.28 | 0.26 | 1.10 | 0.86 | 0.17 | 1.66 | reuse (cold message) + JIT: t1 prefix pass on waveform; small classes lower (noise or pinning) |
| go-bugs5382-hl7 | render | 0.98 | 1.14 | 1.23 | 1.08 | 1.03 | 1.11 | no reuse (go-bugs5382) / noise |
| hl7apy | render | 1.02 | 0.95 | 1.10 | 3.85 | 1.04 | 1.01 | sample: row-deadline prefix of 1-7 messages (t1: 57-59), noise; rate includes untimed parse where marked |
| java-hapi-hl7v2 | render | 0.58 | 1.17 | 1.83 | 1.25 | 0.19 | 1.02 | reuse (cold message) + JIT: t1 prefix pass on waveform; small classes lower (noise or pinning) |
| node-hl7 | render | 0.91 | 0.95 | 1.02 | 0.93 | 0.87 | 0.98 | no reuse (go-bugs5382) / noise |
| python-hl7 | render | 4.52 | 5.15 | 5.55 | 5.21 | 4.18 | 5.01 | t1 rate included the untimed parse (seconds = pass wall); t2 reuse removes it (p50 unchanged) |
| rust-er7 | render | 0.49 | 0.31 | 0.57 | 0.68 | 0.38 | 0.47 | reuse: cold message (<1); waveform/large >1 not separated from noise |
| rust-hl7-2 | render | 0.48 | 0.33 | 0.59 | 0.53 | 0.39 | 0.44 | reuse: cold message |
| rust-hl7-parser-0.3 | render | 0.75 | 0.73 | 0.95 | 0.62 | 0.69 | 0.79 | reuse: cold message (<1); waveform/large >1 not separated from noise |
| rust-hl7v2 | render | 1.13 | 1.01 | 1.05 | 1.24 | 0.97 | 1.00 | reuse: cold message (<1); waveform/large >1 not separated from noise |
| cpp-split-baseline | extract | 1.02 | 1.02 | 1.21 | 1.13 | 1.02 | 1.03 | harness: value count left the timer (waveform 2.5x) |
| dotnet-hl7-dotnetcore | extract | 0.37 | 0.41 | 0.63 | 0.51 | 0.32 | 0.52 | noise or core pinning of runtime threads (JIT/GC share the pinned core); hypothesis |
| dotnet-hl7-v2 | extract | 0.95 | 0.64 | 0.69 | 1.08 | 0.50 | 0.95 | noise or core pinning of runtime threads (JIT/GC share the pinned core); hypothesis |
| dotnet-nhapi | extract | 0.34 | 0.25 | 0.78 | 0.39 | 0.25 | 0.89 | noise or core pinning of runtime threads (JIT/GC share the pinned core); hypothesis |
| hl7apy | extract | 0.99 | 0.96 | 1.09 | 3.63 | 1.01 | 0.99 | sample: row-deadline prefix of 1-7 messages (t1: 57-59), noise; rate includes untimed parse where marked |
| hl7core-py | extract | 1.05 | 1.13 | 0.99 | 1.06 | 1.08 | 1.14 | new: tokenize-pure parse row now runs |
| java-hapi-hl7v2 | extract | 0.46 | 1.01 | 1.38 | 1.53 | 0.50 | 1.00 | noise or core pinning of runtime threads (JIT/GC share the pinned core); hypothesis |

Summary of causes:
- parse/extract: every Rust, Go, Node, Python, hl7lite and hl7core row is within +-10% (most within +-3%), so the noise floor of a pinned
  run is about 3%. Movers are the runtime-hosted libraries: dotnet-nhapi, dotnet-hl7-v2, dotnet-hl7-dotnetcore (0.3-0.7x) and HAPI (0.5x on adt
  and hl7-2-small). Hypothesis, not verified: since bf3ec28 the row is pinned to one core, so the JIT/GC threads of the JVM and .NET share the
  benchmark's core inside the timed window. t1's dotnet-hl7-v2/-dotnetcore rows come from a separate session after a laptop sleep
  (t1b). Check: rerun these four with a two-core mask. cpp-split-baseline waveform 2.5x = the value count left the timer.
- reuse (cold message): hl7core get 0.57-0.72x on adt/vitals/mixed/large (hl7-2-small 0.99); rust-er7, rust-hl7-2, rust-hl7-parser, HL7-V2,
  HL7.Dotnetcore get/render 0.3-0.8x. These are the rows where t1's hot-message figure overstated what a message parsed earlier delivers.
- harness: all `tree_in_parse` tree rows fall to their parse rate (tree/parse 0.9-1.0 for er7, hl7-parser, hl7v2, node-hl7, esequiel378,
  rusthl7; node-health-level-seven-parser 0.5-0.7 because its CR -> LF stays in the timer; python-hl7 0.85). HAPI/NHapi get and tree rise
  (encode left the timer; t1 waveform/mixed were single JIT-cold prefix passes); rust-rusthl7 get rises (last OBX index at parse).
- t1 defect, fixed in t2 (F2): python-hl7 get/render (x4-x27) and hl7lite tree (x1.5-x1.9) rose because t1's rate used the pass wall time,
  which included the untimed parse (t1 python-hl7 get adt: p50 55.9 us per message but 1,734 msg/s = 577 us/msg). t2 p50 is unchanged
  (57.0 us) and the rate now matches it (16,873 msg/s).
- hl7apy: prefix of 1-7 messages per row (t1: 57-59 for mixed), so mixed rows (0.5x to 3.9x) are sample noise.

### Rows now wall_capped or not reused
- `wall_capped` (new flag, ISS-352; 42 rows): hl7core-py parse and extract, all six classes (12; passes 93-202, rate from the cut pass);
  hl7apy all ops on vitals, waveform, mixed, hl7-2-large (24; one pass of 1-7 messages); hl7lite x3 parse waveform and tree hl7-2-large
  (6; the latter all rejected).
- `reuse_parsed` true on 270 rows (get 66, tree 114, render 60, validate 30), false on 42: `go-bugs5382-hl7` get/tree/render and `hl7apy`
  get/tree/validate/render (not eligible, SPEC: lazy split / proxies filled on first access). Tree and validate rows of `tree_in_parse` and
  raw-record libraries carry the flag but parse nothing untimed. Parse and extract rows carry no flag. 242 reuse rows that have a full-pass t1 row
  (no reuse) have identical `checks`, `errors`, `messages` and `bytes`; every reuse row equals its own t2 parse row in segments and OBX.

### Findings (surfaced; F1-F3 need an owner decision)
- F1 (FIXED 2026-11-18, ISS-381: `_file_job` returns the timed-call sum for `seconds`; regression test
  `test_python_op_rate_excludes_the_untimed_prep`; hl7apy rows rerun into `operations_class_t2_hl7apy_fix.json`, tables above updated; the
  "vs t1" ratio columns below still hold the pre-fix hl7apy values). Original finding: Python-child rows without parse reuse (hl7apy get/render/validate; any Python row the memory guard
  excludes) report `seconds` = `busy` = wall of the whole file pass, which includes the untimed per-record parse (`_file_job`
  `busy = perf_counter() - t0` around `_work`, lines 1133-1138; summed at 1161-1194; `seconds` at 1327), while p50/p99 come from the timed
  calls. Impact: hl7apy get/render/validate rates (and t1's python-hl7/hl7lite rows) are understated; the t2 hl7apy get waveform row shows 0.5 msg/s
  against a p50 in microseconds. Fix: for operation tasks set `seconds` to the sum of the timed call durations (as the native runners do); keep
  the wall time for the caps; rerun hl7apy get/render/validate (12 rows). Regression test: a fake Python contestant whose untimed prep takes
  50 ms and whose operation takes 1 ms; assert `1e6 / msgs_per_s` is within 2x of `p50_us` (tests/test_bench_operations.py or a new
  tests/test_bench_python_timing.py). Owner to decide whether to add it.
- F2: t1 python-hl7 get/render and hl7lite tree rows are affected by the same defect (the t1 tables overstate the gap to the others); the t2
  rows replace them.
- F3 (explained 2026-11-18, ISS-382; fix in progress): hl7core get on hl7-2-large is 429,259 msg/s, 0.6x of rust-hl7-parser (714,272), whereas
  t1 had 684,678 vs 315,409 (2.2x ahead). Cause (build/meas/iss382/): hl7-2-large messages have 602 segments and no PV1, so the get's
  `first_seg(m, "PV1")` scans every segment, each step reading four index arrays and the segment bytes; with parse reuse the message is cold
  (37 x 29 KB exceeds L2), so the scan runs from L3 (p50 1.47 us hot, 2.17 us reused). Not a harness artifact (no extra work in the timer).
  rust-hl7-parser answers from a name -> segments map built in its untimed parse (O(1)), which hl7core's `Message` lacks: a capability gap,
  not a fairness bug. Fixed 2026-11-18 (473702d, 487e7f5): `Message::find_segment` scans `seg_begin_` + 4 body bytes and confirms (no new array),
  and parse_impl's block loop keeps its values in registers. Measured base -> fixed, same session (build/meas/iss382exp/): get hl7-2-large
  cold ~+95%; parse instructions -13.0/-2.7/-9.8% (hl7-2-large/small/adt). In the benchmark (hl7core and hl7core-py rows rerun 2026-11-18,
  `operations_class_t2_hl7core_iss382.json`, 0 equivalence mismatches; competitors and harness unchanged, so not rerun): get hl7-2-large
  429K -> 775K msg/s (1.80x; now 1.1x rust-hl7-parser), parse 1.10-1.32x, extract 1.02-1.14x; hl7core-py within noise except parse
  hl7-2-large 1.25x. The tables and ratios in this document carry the rerun values for hl7core and hl7core-py.

## Equivalence (8 mismatches; all known, no bug)
`operations_class_t2.equiv.json` lists 8 mismatch sets, all hl7lite, hl7lite-0.1.5 and hl7lite-0.2.0 (the three agree) against the other
19-21 contestants on hl7-2-large, tasks tree and extract:

| # | scope | task | check | hl7lite x3 | all others |
|--:|---|---|---|--:|--:|
| 1 | full | extract | segments | 0 | 22,274 |
| 2 | full | extract | obx | 0 | 7,400 |
| 3 | full | extract | values | 0 | 7,400 |
| 4 | prefix100 | tree | segments | 0 | 22,274 |
| 5 | prefix100 | tree | obx | 0 | 7,400 |
| 6 | prefix100 | extract | segments | 0 | 22,274 |
| 7 | prefix100 | extract | obx | 0 | 7,400 |
| 8 | prefix100 | extract | values | 0 | 7,400 |

Verdict: known difference, not an ISS-372 bug. The hl7lite tree and extract rows on hl7-2-large have `errors` = 37 = `messages` (every
record rejected: `HierarchicalMessage` requires a PV1 segment (`ValueError: missing some keywords {'PV1'}`); hl7-2's ORU^R01 messages have none,
which HL7 allows, and their OBX segments follow their OBR (owner check 2026-11-18); `error_positions` [0, 0, 29104, 602] = file 0, record 0, 29,104 B,
602 segments); counts of accepted records are 0 by construction. The earlier explanation ("an OBX before any OBR", which applies to the records_edge fixture, not to this class) is corrected in t1.md; and t1 had the same set (without reuse). The extract rows never reuse (not a pre-parsed task), the tree
rows (`reuse_parsed` true) parse tokens untimed and fail in the timed build identically each pass, and none of the 242 reuse rows with a
full-pass t1 row differs in `checks`, `errors`, `messages` or `bytes`. No regression test needed (the all-rejected rows are already printed as
`rejected` by `summarize.py`).

## Methods

### Environment
- CPU: Intel Core i7-11850H (Tiger Lake-H, 2.50 GHz base, AVX-512), 8 logical CPUs seen by the WSL2 VM (rows record `machine`: same CPU,
  8 cores, Linux 6.18.33.2-microsoft-standard-WSL2, glibc 2.39); L1d 48 KiB, L2 1.25 MiB per core, L3 24 MiB shared; 47 GiB visible.
- OS: Ubuntu 24.04.5 LTS on WSL2 (Hyper-V guest).
- Toolchains (as t1, from the row versions): g++ 13.3.0, CMake 3.28.3; rustc 1.99.0 (b940084d7 2026-09-28), release; go1.26.11; Node
  v22.22.2; .NET 10.0.15 runtime (SDK 10.0.404); OpenJDK 21.0.13; CPython 3.12.3 (`.venv`).

### Run conditions
- Command (`build/night/run.sh`, function `bench_rerun`): `flock -x timing.lock run_bench.py --all --threads 1 --call-modes 1 --task parse get tree
  validate render extract --group <class> ... --budget 3 --no-ledger --out bench/results/operations_class_t2.json`. One process per row, call mode
  `group` = 1 (one message per timed call, one clock pair per call).
- Pass rule: see header. Wall cap = max(budget, 2 s) x 3 = 9 s (run_bench.py, `harness.hpp`, `rust/src/lib.rs`, `Runner.java`). Slow Python
  contestants (python-hl7, hl7apy) run min-passes 1; hl7apy is capped to the first 300 KB per class. Python children apply the row deadline.
- Pinning: every sequential single-thread row is pinned to `sequential_core()` (lowest core of the affinity mask). Go sets `GOMAXPROCS(1)`; Node
  runs the work in one worker thread.
- Parse reuse: `--reuse-parsed` for get/tree/render/validate when the contestant is eligible and stream_bytes x copies x AMP <= MemAvailable / 2.
- Corpus classes as t1: `bench/corpus_sample/{adt,vitals,waveform,mixed}.hl7` (1,826 / 234 / 29 / 574 messages) and
  `bench/corpus_repro/repro-hl7-2-{small,large}.hl7` (5,925 / 37 messages). Records are split on blank lines outside the timer.

### Operations (`bench/SPEC.md` "Operation tasks")
| task (tag) | timed | untimed | checksum of equal work |
|---|---|---|---|
| parse (parse/2) | the library's parse of one message (+ its own segment/OBX count where it has one) | file read, record split, lexical `values` count | `segments:obx:values` |
| get (get/3) | 6 reads of the cold parsed message: MSH-10, PID-3.1, PID-5.1, PV1-3, OBR-4.1, OBX-5 of the last OBX; value length into a sink; libraries with a model return it (HAPI/NHapi field, hl7apy attribute) | parse (once per row); last OBX index; pre-built paths | `found:raw_len` |
| tree (tree/3) | build the navigable tree (hl7lite `HierarchicalMessage`, hl7-2 `tree()`, lazy split of go-bugs5382) and visit every leaf; `tree_in_parse` libraries: parse + visit | parse (once per row) except `tree_in_parse` | `leaves:leaf_len` |
| validate (validate/2) | the library's own validation call; HL7-V2/HL7.Dotnetcore: `new Message(text).ParseMessage(false)` on the raw record | parse | `errors:warnings` (NON-COMPARABLE) |
| render (render/3) | write the unmodified parsed message to ER7 (length into a sink) | parse (once per row) | `exact:bytes` |
| extract (extract/5) | parse + every PID/PV1/OBR field read + number test of every OBX-5 token by OBX-2 | segment/OBX/value counts | `numeric:touched:sum_bits` |

Checksums are compared untimed with the lexical oracle (`tests/bench_support.py` `op_oracle`; `tests/test_bench_operations.py`,
`tests/test_bench_extract_equal_work.py`); rows carry `segments`/`obx`/`values` of accepted records. Parsed messages are freed after the timer in Rust.

### Contestants
Version (from the t2 rows) and the library function timed per operation (P = parse, G = get, T = tree, V = validate, R = render).
`tree_in_parse`: T times parse + visit.

| contestant | version | P | G / T / V / R |
|---|---|---|---|
| hl7core | repo C++20, g++ 13.3 `-O3 -march=x86-64-v3`, f32 | `hl7core::parse` into one reused `Message` | G: `Message::field` of the first segment of a name + last OBX index (counted at prep) + `for_each_repetition/component`; extract `--eq`; T/V/R n/a |
| cpp-split-baseline | g++ 13.3 `-O2`, no library | string_view split | n/a (value count after the timer) |
| hl7core-py | repo pybind11 binding over the C ABI, version "unknown" | `tokenize-pure` scan | extract: `hl7core.bench.EqExtract.run`; others n/a |
| hl7lite, -0.1.5, -0.2.0 | v0.1.0 (25c5e25), v0.1.5 (eea9488), v0.2.0 (f1b819e); Cython, `build/refs/` | `tokenize_hl7_message` | T: `HierarchicalMessage(*tokens)` build + visit |
| python-hl7 | 0.4.5 (pure Python) | `hl7.parse` | G: `segments(name)` + index; T: parse + visit (`tree_in_parse`); R: `str(msg)` |
| hl7apy | 1.3.5 | `parse_message(find_groups=False, validation_level=2)` | G: attribute access (`msg.obx[-1]`); T: parse + visit of stored values (`tree_in_parse`); V: re-parse `find_groups=True` + `Validator.validate` (TOLERANT, owner); R: `to_er7` |
| rust-hl7-parser | hl7-parser 0.2.0 (`opt-level=3`, no LTO, default codegen-units) | `ParsedMessage::parse(rec, true)` | G: `query_value` x5 + last of its OBX list; T: parse + visit |
| rust-hl7-parser-0.3 | hl7-parser 0.3.0 | `Message::parse_with_lenient_newlines(rec, true)` | G: `query("OBX[n].5")`; T: parse + visit; R: `MessageBuilder::from(m).to_string()` (owned copy first) |
| rust-hl7-2 | hl7-2 0.3.2 (generic, over er7 0.2.2) | `hl7_2::parse` | G: `m.get(path)`; T: `tree()` + visit (visit only timed); V: `validate()`; R: `to_er7()` |
| rust-er7 | er7 0.2.2 | `er7::parse` | G: `query_path_raw` with a pre-parsed `Path`; T: parse + visit; R: `to_er7()` |
| rust-rusthl7 | rust-hl7 0.5.0 | `Message::try_from` in `catch_unwind` | G: `query` per read in `catch_unwind` (last OBX index at parse); T: parse + visit |
| rust-hl7v2 | hl7v2 1.5.0 (AGPL, default features off) | `hl7v2::parse` | T: parse + visit of decoded lengths; R: `hl7v2::write` (UTF-8 copy in the checksum) |
| rust-hl7v2-parser | hl7v2-parser 1.2.0 (AGPL) | `hl7v2_parser::parse` | T: parse + visit |
| go-esequiel378-hl7 | esequiel378/hl7 v0.1.0, go1.26.11, GC 100 | `hl7.ParseGeneric` | T: parse + visit (+ `&` split of components) |
| go-bugs5382-hl7 | Bugs5382/go-hl7 v1.1.1 | `builder.NewMessage{Text: string(rec)}` (copy kept) | G: `Get(path).Raw()`; T: lazy node tree visit; R: `String()` (†); no reuse |
| node-hl7 | hl7 1.1.1 (amida), Node v22.22.2 | `parseString` | T: parse + visit; R: `serializeJSON` |
| node-hl7-parser | hl7-parser 0.2.1 | `parse(rec).raw` | T: parse + visit |
| node-health-level-seven-parser | health-level-seven-parser 1.2.2 | `getHl7Model(rec.replace(/\r/g,'\n'))` (CR -> LF timed) | T: parse + visit (+ `&` split) |
| dotnet-nhapi | NHapi 3.2.3 (generic), .NET 10.0.15 | `PipeParser.Parse` -> GenericMessage | G: `Terser.GetSegment` + `GetField`; T: model walk of primitive values; V: `MessageValidator(DefaultValidation)`; R: `PipeParser.Encode` |
| dotnet-hl7-v2 | HL7-V2 3.8.1 (Efferent), .NET 10.0.15 | `new Message(rec).ParseMessage(true)` | G: `Fields(n).UndecodedValue` + `GetValue`; T: `UndecodedValue` walk; V: timed `ParseMessage(false)`; R: `SerializeMessage(false)` |
| dotnet-hl7-dotnetcore | HL7-dotnetcore 2.39.1, .NET 10.0.15 | as HL7-V2 | as HL7-V2 |
| java-hapi-hl7v2 | hapi-base 2.3, OpenJDK 21.0.13 (default JVM flags) | `PipeParser` no validation + `GenericModelClassFactory` | G: `Terser.getSegment` + `getField`; T: walk of primitive values; V: `DefaultValidator` with a counting handler; R: `p.encode(m)` |

## Discussion

### Where hl7core stands per operation (t2)
hl7core has parse, get and extract; tree, render and validate are n/a (no such operation). Ratio = hl7core / the fastest third-party contestant
that runs the operation (excludes cpp-split-baseline, hl7core-py, hl7lite, go-bugs5382 render †, hl7apy ‡ rows, rejected rows).

| class | op | hl7core | fastest competitor | its rate | hl7core / it |
|---|---|--:|---|--:|--:|
| adt | parse | 1,586,742 | rust-er7 | 41,320 | 38.4x |
| vitals | parse | 239,870 | node-health-level-seven-parser | 3,452 | 69.5x |
| waveform | parse | 119,382 | go-esequiel378-hl7 | 1,332 | 89.6x |
| mixed | parse | 672,045 | node-health-level-seven-parser | 8,675 | 77.5x |
| hl7-2-small | parse | 5,536,990 | rust-er7 | 133,932 | 41.3x |
| hl7-2-large | parse | 114,285 | node-health-level-seven-parser | 954 | 119.8x |
| adt | get | 4,364,213 | rust-hl7-parser | 601,218 | 7.3x |
| vitals | get | 2,950,820 | rust-hl7-parser | 561,531 | 5.3x |
| waveform | get | 3,454,437 | rust-hl7-parser | 562,386 | 6.1x |
| mixed | get | 3,635,880 | rust-hl7-parser | 590,567 | 6.2x |
| hl7-2-small | get | 6,727,542 | rust-hl7-parser-0.3 | 616,457 | 10.9x |
| hl7-2-large | get | 774,691 | rust-hl7-parser | 714,272 | 1.1x |
| adt | extract | 1,350,140 | rust-er7 | 40,838 | 33.1x |
| vitals | extract | 70,735 | node-health-level-seven-parser | 3,056 | 23.1x |
| waveform | extract | 11,529 | go-esequiel378-hl7 | 686 | 16.8x |
| mixed | extract | 208,035 | node-health-level-seven-parser | 7,245 | 28.7x |
| hl7-2-small | extract | 4,180,018 | rust-er7 | 130,758 | 32.0x |
| hl7-2-large | extract | 35,944 | node-health-level-seven-parser | 862 | 41.7x |
| adt | tree | n/a | java-hapi-hl7v2 | 199,264 | - |
| vitals | tree | n/a | java-hapi-hl7v2 | 20,505 | - |
| waveform | tree | n/a | java-hapi-hl7v2 | 5,037 | - |
| mixed | tree | n/a | java-hapi-hl7v2 | 55,435 | - |
| hl7-2-small | tree | n/a | java-hapi-hl7v2 | 686,807 | - |
| hl7-2-large | tree | n/a | dotnet-hl7-v2 | 3,666 | - |
| adt | render | n/a | rust-hl7-2 | 169,099 | - |
| vitals | render | n/a | rust-hl7-2 | 11,300 | - |
| waveform | render | n/a | rust-hl7-2 | 2,815 | - |
| mixed | render | n/a | rust-hl7-2 | 37,901 | - |
| hl7-2-small | render | n/a | rust-hl7-2 | 414,956 | - |
| hl7-2-large | render | n/a | rust-hl7-2 | 4,817 | - |
| adt | validate | n/a | java-hapi-hl7v2 | 437,037 | - |
| vitals | validate | n/a | java-hapi-hl7v2 | 333,464 | - |
| waveform | validate | n/a | java-hapi-hl7v2 | 508,727 | - |
| mixed | validate | n/a | java-hapi-hl7v2 | 434,688 | - |
| hl7-2-small | validate | n/a | java-hapi-hl7v2 | 191,479 | - |
| hl7-2-large | validate | n/a | dotnet-nhapi | 49,449 | - |

- parse: 38x (adt) to 120x (hl7-2-large) the fastest competitor (after ISS-382; t2 before it: 33x-91x); the leader is rust-er7 on the small-message classes (adt, hl7-2-small) and
  node-health-level-seven-parser on vitals, mixed and hl7-2-large (go-esequiel378 on waveform), so the fastest competitor changes with the class and
  never exceeds 134K msg/s (hl7core 114K on hl7-2-large to 5.5M on hl7-2-small).
- extract: 17x (waveform) to 42x (hl7-2-large); the same leaders as parse. Extract costs hl7core more than the others (waveform: 11.5K vs
  119K parse; competitors' extract is ~parse), which narrows the lead on the number-heavy classes.
- get (cold message, new): 5.3x-10.9x on five classes and 1.1x on hl7-2-large (F3: was 0.6x, a full segment scan for the absent PV1 on a cold message; fixed in ISS-382). The competitors' get is mostly 0.5-0.6 M/s (rust-hl7-parser
  and -0.3 lead); hl7core's 3.0-7.2 M/s sits near the per-call clock floor (p50 ~0.2 us). The reuse change lowered hl7core get by 0.3-0.4 on
  adt/vitals/mixed/large vs t1, the lead remains large; on hl7-2-large it is now narrow (1.1x).
- tree, render, validate: no hl7core row. The leaders are not like for like: HAPI tree (model walk, parse untimed) 199K on adt vs
  parse + visit rows of the others (best: rust-er7 and hl7-parser at parse rate, 41K adt); render leader rust-hl7-2 (`to_er7`, 169K adt);
  validate (HAPI/NHapi) is non-comparable.
- Python bindings: hl7core-py parse 503K (adt) vs hl7lite 34.7K and python-hl7 1.9K (wall_capped rows, cut-pass rates); extract 468K vs hl7lite 25K.
- Caveats that apply to every reading above: the Python-child rate defect F1 (hl7apy only in t2); the hypothesised pinning effect on the
  JVM/.NET parse rows; t1 -> t2 comparisons mix harness changes, reuse and noise ("Changes vs t1").

### Other points carried over from t1
The message-size, runtime-effect, hl7-2 claim and "other library functions" discussions of `operations_class_t1.md` still hold with the t2 rates;
the get/tree/render/validate caveats about warm messages no longer apply (reuse makes them cold), and the per-call clock-pair floor
(~tens of ns per pair) still bounds rows above ~1 M msg/s (hl7core parse/get, rust-er7/hl7-parser get).
