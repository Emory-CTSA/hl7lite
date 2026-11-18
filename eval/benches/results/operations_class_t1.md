# Competitor benchmark: operations per size class (2026-11-17)

**The result tables are from the earlier run: unpinned, harness before bf3ec28, tags `parse/1` (`tokenize/4`), `get/1`, `tree/1`,
`validate/1`, `render/1`, `extract/4`.** The current harness (Methods, "Harness now") changes what several rows time; a full pinned
rerun with the new tags is scheduled ("Rerun list"). The header lines below describe the earlier run.

Synthetic data only. Single thread, one message per call, quiet machine under the timing lock, budget 3 s per row with the wall-clock cap.
Units: messages per second (higher is better). n/a = the library has no such operation (minimal-glue rule, bench/SPEC.md).
Classes: identical ~2 MB samples of whole messages per class (bench/corpus_sample) and hl7-2's own benchmark messages (bench/corpus_repro).
get/tree/validate/render time only the operation on an already-parsed message (parse untimed); validate is per library, not comparable.
Java HAPI, dotnet-nhapi (9 rows: waveform, mixed render, hl7-2-large) and the Python libraries run a time-budget prefix of the sample when slow; compare them per class.
† go Bugs5382 render: String() of an unmodified message returns its stored text without re-serializing; kept (owner), not comparable to libraries that serialize.

Logs: build/meas/operations_class_t1.part1.log (all but two .NET contestants; run stopped for laptop sleep) + operations_class_t1b.log (dotnet-hl7-v2, dotnet-hl7-dotnetcore).

## adt (average 1,095 B per message)

| contestant | parse | get | tree | validate | render | extract |
|---|--:|--:|--:|--:|--:|--:|
| hl7core | 1,345,258 | 5,715,699 | n/a | n/a | n/a | 1,147,076 |
| cpp-split-baseline | 473,248 | n/a | n/a | n/a | n/a | 464,030 |
| hl7core-py | n/a | n/a | n/a | n/a | n/a | 446,028 |
| rust-er7 | 41,038 | 1,108,450 | 2,105,011 | n/a | 338,494 | 40,526 |
| node-health-level-seven-parser | 36,421 | n/a | 88,160 | n/a | n/a | 35,660 |
| hl7lite-0.1.5 | 34,955 | n/a | 14,181 | n/a | n/a | 25,037 |
| hl7lite-0.2.0 | 34,456 | n/a | 13,937 | n/a | n/a | 25,509 |
| hl7lite | 34,295 | n/a | 13,741 | n/a | n/a | 22,941 |
| rust-hl7-2 | 29,778 | 714,100 | 10,725 | 28,854 | 352,909 | 29,561 |
| rust-hl7-parser-0.3 | 27,047 | 844,631 | 1,406,599 | n/a | 31,442 | 27,359 |
| rust-hl7v2 | 23,029 | n/a | 139,113 | n/a | 92,061 | 22,288 |
| rust-hl7v2-parser | 21,690 | n/a | 225,786 | n/a | n/a | 21,526 |
| rust-hl7-parser | 17,447 | 777,041 | 1,534,375 | n/a | n/a | 17,411 |
| node-hl7 | 16,843 | n/a | 508,166 | n/a | 40,265 | 16,086 |
| rust-rusthl7 | 15,798 | 112,040 | 1,208,547 | n/a | n/a | 15,714 |
| dotnet-hl7-dotnetcore | 14,523 | 68,862 | 389,583 | n/a | 36,486 | 14,786 |
| java-hapi-hl7v2 | 11,831 | 67,654 | 37,173 | 496,026 | 23,747 | 10,957 |
| node-hl7-parser | 11,199 | n/a | 340,089 | n/a | n/a | 11,484 |
| go-esequiel378-hl7 | 6,093 | n/a | 595,449 | n/a | n/a | 5,975 |
| dotnet-hl7-v2 | 4,483 | 78,745 | 381,981 | n/a | 55,421 | 5,593 |
| dotnet-nhapi | 3,840 | 48,071 | 24,828 | 340,920 | 17,712 | 3,750 |
| go-bugs5382-hl7 | 3,791 | 118,646 | 12,639 | n/a | 6,838,695 † | 3,740 |
| python-hl7 | 1,887 | 1,734 | 1,598 | n/a | 1,531 | 1,778 |
| hl7apy | 76 | 73 | 62 | 65 | 67 | 76 |

## vitals (average 8,533 B per message)

| contestant | parse | get | tree | validate | render | extract |
|---|--:|--:|--:|--:|--:|--:|
| hl7core | 197,561 | 5,339,784 | n/a | n/a | n/a | 67,723 |
| cpp-split-baseline | 41,925 | n/a | n/a | n/a | n/a | 39,968 |
| hl7core-py | n/a | n/a | n/a | n/a | n/a | 12,298 |
| hl7lite-0.2.0 | 3,419 | n/a | 1,303 | n/a | n/a | 2,189 |
| hl7lite | 3,359 | n/a | 1,287 | n/a | n/a | 2,125 |
| hl7lite-0.1.5 | 3,259 | n/a | 1,296 | n/a | n/a | 2,167 |
| node-health-level-seven-parser | 3,187 | n/a | 5,438 | n/a | n/a | 3,016 |
| rust-er7 | 2,729 | 276,353 | 145,801 | n/a | 34,936 | 2,574 |
| rust-hl7-2 | 2,493 | 433,963 | 1,084 | 2,583 | 34,739 | 2,504 |
| go-esequiel378-hl7 | 2,255 | n/a | 53,908 | n/a | n/a | 2,178 |
| rust-hl7-parser-0.3 | 1,816 | 442,536 | 77,468 | n/a | 2,862 | 1,799 |
| rust-hl7v2 | 1,710 | n/a | 18,955 | n/a | 10,262 | 1,625 |
| rust-hl7v2-parser | 1,593 | n/a | 32,682 | n/a | n/a | 1,544 |
| dotnet-hl7-dotnetcore | 1,198 | 29,188 | 26,422 | n/a | 3,066 | 1,135 |
| rust-rusthl7 | 1,168 | 201,491 | 84,328 | n/a | n/a | 1,163 |
| java-hapi-hl7v2 | 1,146 | 23,587 | 3,091 | 182,990 | 1,926 | 996 |
| rust-hl7-parser | 1,098 | 479,532 | 108,090 | n/a | n/a | 1,095 |
| node-hl7 | 1,066 | n/a | 24,655 | n/a | 3,442 | 1,015 |
| dotnet-hl7-v2 | 901 | 38,563 | 28,013 | n/a | 7,350 | 873 |
| node-hl7-parser | 792 | n/a | 8,515 | n/a | n/a | 737 |
| go-bugs5382-hl7 | 536 | 47,342 | 771 | n/a | 2,706,423 † | 446 |
| dotnet-nhapi | 387 | 16,339 | 1,470 | 271,550 | 1,191 | 369 |
| python-hl7 | 133 | 130 | 115 | n/a | 112 | 127 |
| hl7apy | 5 | 5 | 4 | 4 | 5 | 5 |

## waveform (average 67,609 B per message)

| contestant | parse | get | tree | validate | render | extract |
|---|--:|--:|--:|--:|--:|--:|
| hl7core | 87,586 | 3,612,807 | n/a | n/a | n/a | 10,848 |
| cpp-split-baseline | 8,773 | n/a | n/a | n/a | n/a | 2,541 |
| hl7core-py | n/a | n/a | n/a | n/a | n/a | 5,147 |
| hl7lite-0.1.5 | 1,617 | n/a | 211 | n/a | n/a | 219 |
| hl7lite-0.2.0 | 1,581 | n/a | 211 | n/a | n/a | 221 |
| hl7lite | 1,554 | n/a | 208 | n/a | n/a | 217 |
| go-esequiel378-hl7 | 1,356 | n/a | 7,468 | n/a | n/a | 700 |
| rust-rusthl7 | 651 | 155,391 | 14,523 | n/a | n/a | 546 |
| rust-hl7-parser-0.3 | 478 | 305,469 | 8,684 | n/a | 307 | 418 |
| node-health-level-seven-parser | 417 | n/a | 437 | n/a | n/a | 262 |
| rust-er7 | 372 | 28,903 | 10,903 | n/a | 4,690 | 328 |
| rust-hl7-2 | 367 | 19,726 | 127 | 17,740 | 4,777 | 318 |
| node-hl7 | 328 | n/a | 9,268 | n/a | 1,675 | 226 |
| rust-hl7v2 | 296 | n/a | 2,410 | n/a | 1,198 | 265 |
| rust-hl7v2-parser | 285 | n/a | 5,684 | n/a | n/a | 261 |
| rust-hl7-parser | 283 | 307,928 | 19,734 | n/a | n/a | 259 |
| node-hl7-parser | 211 | n/a | 2,047 | n/a | n/a | 135 |
| dotnet-hl7-v2 | 174 | 59,793 | 5,381 | n/a | 1,236 | 148 |
| dotnet-hl7-dotnetcore | 101 | 37,148 | 4,890 | n/a | 184 | 91 |
| go-bugs5382-hl7 | 61 | 43,093 | 111 | n/a | 881,941 † | 43 |
| python-hl7 | 18 | 18 | 16 | n/a | 15 | 16 |
| dotnet-nhapi | 16 | 22 | 164 | 233,666 | 3 | 14 |
| java-hapi-hl7v2 | 8 | 7 | 227 | 25,319 | 1 | 1 |
| hl7apy | 0 | 0 | 0 | 0 | 0 | 0 |

## mixed (average 3,479 B per message)

| contestant | parse | get | tree | validate | render | extract |
|---|--:|--:|--:|--:|--:|--:|
| hl7core | 546,708 | 5,273,748 | n/a | n/a | n/a | 196,352 |
| cpp-split-baseline | 121,680 | n/a | n/a | n/a | n/a | 78,527 |
| hl7core-py | n/a | n/a | n/a | n/a | n/a | 47,844 |
| hl7lite-0.2.0 | 11,209 | n/a | 3,591 | n/a | n/a | 5,210 |
| hl7lite-0.1.5 | 11,128 | n/a | 3,632 | n/a | n/a | 5,211 |
| hl7lite | 10,985 | n/a | 3,537 | n/a | n/a | 5,230 |
| node-health-level-seven-parser | 8,622 | n/a | 12,738 | n/a | n/a | 7,096 |
| rust-er7 | 6,951 | 447,976 | 301,576 | n/a | 55,074 | 6,663 |
| rust-hl7-2 | 6,465 | 375,382 | 2,491 | 9,587 | 71,925 | 6,187 |
| rust-hl7-parser-0.3 | 5,670 | 650,581 | 190,365 | n/a | 6,955 | 5,476 |
| rust-hl7v2 | 4,689 | n/a | 43,759 | n/a | 20,354 | 4,458 |
| rust-hl7v2-parser | 4,496 | n/a | 76,291 | n/a | n/a | 4,326 |
| go-esequiel378-hl7 | 4,362 | n/a | 139,626 | n/a | n/a | 4,175 |
| rust-rusthl7 | 4,085 | 122,065 | 229,460 | n/a | n/a | 3,994 |
| node-hl7 | 3,644 | n/a | 100,325 | n/a | 11,742 | 3,214 |
| rust-hl7-parser | 3,600 | 643,748 | 298,399 | n/a | n/a | 3,538 |
| node-hl7-parser | 2,598 | n/a | 35,699 | n/a | n/a | 2,314 |
| dotnet-hl7-dotnetcore | 1,911 | 50,869 | 80,877 | n/a | 5,984 | 2,387 |
| dotnet-hl7-v2 | 1,577 | 62,640 | 87,326 | n/a | 18,189 | 1,434 |
| go-bugs5382-hl7 | 1,236 | 72,788 | 2,059 | n/a | 4,546,571 † | 1,009 |
| dotnet-nhapi | 596 | 1,270 | 4,192 | 335,746 | 234 | 531 |
| java-hapi-hl7v2 | 428 | 333 | 6,813 | 228,541 | 112 | 82 |
| python-hl7 | 368 | 357 | 321 | n/a | 311 | 340 |
| hl7apy | 19 | 20 | 18 | 17 | 17 | 18 |

## hl7-2-small (average 177 B per message)

| contestant | parse | get | tree | validate | render | extract |
|---|--:|--:|--:|--:|--:|--:|
| hl7core | 5,108,974 | 7,288,262 | n/a | n/a | n/a | 4,093,725 |
| cpp-split-baseline | 2,602,188 | n/a | n/a | n/a | n/a | 2,216,378 |
| hl7core-py | n/a | n/a | n/a | n/a | n/a | 681,911 |
| rust-er7 | 134,655 | 1,664,231 | 5,031,792 | n/a | 1,055,174 | 130,628 |
| rust-hl7-2 | 122,955 | 803,154 | 26,759 | 70,471 | 1,072,398 | 119,261 |
| node-health-level-seven-parser | 119,420 | n/a | 246,164 | n/a | n/a | 114,102 |
| rust-hl7v2 | 116,684 | n/a | 965,424 | n/a | 423,084 | 102,180 |
| rust-hl7-parser-0.3 | 115,244 | 935,334 | 4,961,240 | n/a | 128,673 | 114,314 |
| rust-hl7v2-parser | 106,568 | n/a | 2,104,400 | n/a | n/a | 96,837 |
| hl7lite-0.2.0 | 101,481 | n/a | 40,211 | n/a | n/a | 57,303 |
| hl7lite-0.1.5 | 101,261 | n/a | 39,394 | n/a | n/a | 57,418 |
| hl7lite | 101,067 | n/a | 35,209 | n/a | n/a | 57,557 |
| rust-rusthl7 | 84,470 | 126,529 | 5,169,828 | n/a | n/a | 84,405 |
| rust-hl7-parser | 74,806 | 931,483 | 4,820,079 | n/a | n/a | 74,401 |
| dotnet-hl7-dotnetcore | 65,354 | 88,795 | 1,305,662 | n/a | 184,419 | 65,267 |
| node-hl7 | 61,580 | n/a | 1,484,998 | n/a | 94,547 | 59,817 |
| dotnet-hl7-v2 | 55,480 | 105,676 | 1,213,530 | n/a | 312,557 | 38,703 |
| node-hl7-parser | 41,580 | n/a | 1,169,045 | n/a | n/a | 38,692 |
| java-hapi-hl7v2 | 39,591 | 70,765 | 138,093 | 681,955 | 66,648 | 28,712 |
| go-bugs5382-hl7 | 13,489 | 151,793 | 35,390 | n/a | 9,556,097 † | 13,385 |
| dotnet-nhapi | 11,421 | 51,111 | 95,384 | 387,236 | 49,329 | 10,358 |
| go-esequiel378-hl7 | 6,273 | n/a | 1,646,287 | n/a | n/a | 7,164 |
| python-hl7 | 6,145 | 5,210 | 5,059 | n/a | 4,855 | 5,112 |
| hl7apy | 165 | 156 | 135 | 159 | 145 | 162 |

## hl7-2-large (average 29,104 B per message)

| contestant | parse | get | tree | validate | render | extract |
|---|--:|--:|--:|--:|--:|--:|
| hl7core | 81,820 | 684,678 | n/a | n/a | n/a | 33,493 |
| cpp-split-baseline | 15,841 | n/a | n/a | n/a | n/a | 14,002 |
| hl7core-py | n/a | n/a | n/a | n/a | n/a | 6,732 |
| hl7lite-0.1.5 | 992 | n/a | 1,015 | n/a | n/a | 1,028 |
| hl7lite | 997 | n/a | 912 | n/a | n/a | 1,024 |
| hl7lite-0.2.0 | 1,008 | n/a | 1,021 | n/a | n/a | 1,024 |
| node-health-level-seven-parser | 934 | n/a | 1,849 | n/a | n/a | 838 |
| rust-er7 | 877 | 30,459 | 29,631 | n/a | 10,179 | 854 |
| rust-hl7-2 | 818 | 134,904 | 230 | 775 | 10,839 | 808 |
| rust-hl7v2 | 804 | n/a | 5,299 | n/a | 3,675 | 668 |
| go-esequiel378-hl7 | 782 | n/a | 19,634 | n/a | n/a | 782 |
| rust-hl7v2-parser | 740 | n/a | 10,016 | n/a | n/a | 637 |
| rust-rusthl7 | 412 | 45,168 | 13,911 | n/a | n/a | 422 |
| node-hl7 | 407 | n/a | 4,763 | n/a | 1,249 | 382 |
| rust-hl7-parser | 403 | 315,409 | 19,069 | n/a | n/a | 403 |
| rust-hl7-parser-0.3 | 401 | 129,294 | 10,478 | n/a | 846 | 383 |
| node-hl7-parser | 297 | n/a | 2,212 | n/a | n/a | 250 |
| dotnet-hl7-dotnetcore | 277 | 7,368 | 6,287 | n/a | 610 | 267 |
| dotnet-hl7-v2 | 174 | 8,462 | 6,295 | n/a | 1,423 | 175 |
| go-bugs5382-hl7 | 132 | 38,895 | 300 | n/a | 1,538,845 † | 96 |
| java-hapi-hl7v2 | 75 | 51 | 671 | 18,290 | 514 | 71 |
| python-hl7 | 43 | 42 | 37 | n/a | 36 | 39 |
| dotnet-nhapi | 12 | 40 | 266 | 66,138 | 214 | 12 |
| hl7apy | 2 | 2 | 1 | 1 | 2 | 2 |

## Rerun list: full pinned rerun (owner 2026-11-17; scheduled, not run)

Every row (all contestants, operations and classes), single thread, pinned, with the new tags `parse/2`, `get/2`, `tree/2`,
`render/2`, `extract/5`, `tokenize/5` (`validate/1` kept). Owner: the Python libraries (python-hl7, hl7apy, hl7core-py) are capped per
row. Every row of the tables above carries an old tag, so `stale_tag` makes `--resume` and the frozen tier rerun it, and `summarize.py`
lists old-tag rows as superseded, never compared with the new tags. The rows whose timed work changed are listed in Methods, "Harness
now"; the rest change only by pinning. All-rejected rows (hl7lite x3 tree/extract on hl7-2-large) will show as `rejected` ("time to
reject, not throughput", `summarize.py` `all_rejected`).

## Methods

### Environment
- CPU: Intel Core i7-11850H (Tiger Lake-H, 2.50 GHz base, AVX-512). The WSL2 VM sees 8 logical CPUs (lscpu: 4 cores x 2 threads),
  L1d 48 KiB, L2 1.25 MiB per core, L3 24 MiB shared. Memory visible to the VM: 47 GiB.
- OS: Ubuntu 24.04.5 LTS on WSL2, kernel 6.18.33.2-microsoft-standard-WSL2 (Hyper-V guest; TSC flagged reliable).
- Toolchains: g++ 13.3.0 (Ubuntu), CMake 3.28.3; rustc 1.99.0 (stable); go1.26.11 (`bench/third_party/go1.26.11`, `GOTOOLCHAIN=local`);
  Node v22.22.2; .NET SDK 10.0.404 (runtime Microsoft.NETCore.App 10.0.15, `global.json` rollForward disable); OpenJDK 21.0.13;
  CPython 3.12.3 (`.venv`, Cython 3.3.1, numpy 2.4.6).

### Run conditions
- One process per row, `--threads 1`, call mode `group` = 1 (one message per timed call, one clock pair per call); `--budget 3`.
- Pass rule (`bench/SPEC.md` "Runner CLI"): one warm-up pass, then passes until >= 2 s timed and >= 3 passes, or timed total >= 3 s
  (budget). Wall cap: also stop once passes >= 3 and wall time since the first measured pass, untimed prep included, reaches
  max(3 s, 2 s) x 4 = 12 s (`run_bench.py:123`, `harness.hpp:398`, `rust/src/lib.rs:485`, `Runner.java:689`). Reported rate = messages
  of the median pass / its timed seconds. 240 of the 539 measured rows ended with < 2 s timed in total (wall cap or budget prefix).
- Slow contestants (`slow`: python-hl7, hl7apy, HAPI) run min-passes 1 and no separate warm-up for the Python two (`run_bench.py:115-119`);
  a pass cut by the 3 s budget is reported as a prefix (`msgs_subset`): hl7apy 36 rows, HAPI 9, and also dotnet-nhapi 9 (waveform,
  mixed render, hl7-2-large), which is not flagged `slow`. hl7apy is further capped to the first 300 KB of each class.
- Quiet machine: run under `flock build/meas/timing.lock` (header). CPU pinning: none in this run. The harness of this run pinned
  children (`os.sched_setaffinity`) only in the ledger's parallel frozen phase with `--parallel` >= 2; the logs have no "parallel
  phase" line and no row carries `parallel`, so every row ran sequentially and unpinned. Since bf3ec28 every sequential single-thread
  row is pinned to `sequential_core()` (the lowest core of `os.sched_getaffinity(0)`); multi-thread rows stay unpinned. Go sets
  `GOMAXPROCS(1)` (`go/main.go:449`); Node runs the work in one worker thread (`runner.cjs:481`).
- Corpus classes: `bench/corpus_sample/{adt,vitals,waveform,mixed}.hl7` = the first ~2 MB of whole messages of each 22 MB class file
  in `bench/corpus` (1.96-2.00 MB each; 1,826 / 234 / 29 / 574 messages). `bench/corpus_repro/repro-hl7-2-{small,large}.hl7` from
  `bench/gen_repro_corpus.py`: hl7-2 0.3.2's own `benches/parse.rs` messages (177 B ADT^A08, 29,104 B ORU^R01), copied verbatim
  and repeated to >= 1 MiB (5,925 and 37 identical messages). Records are split on blank lines outside the timer.

### Harness now (bf3ec28 + the in-tree tag bump; not yet measured)
Owner rule 2026-11-17 (bench/SPEC.md "Timer footprint"): the timer holds the library's function for the operation, directly (plus its
parse when that function parses), and as little harness work as possible, even where return types then differ; re-escaping, text
rendering and value counting for the checksum run after the clock. Changes against this run:
- Pinned sequential single-thread rows (Run conditions).
- Moved out of the timer: cpp-split-baseline `values` count (parse/extract); rust-hl7-2, rust-hl7v2, rust-hl7v2-parser tree escape
  (the visit sums decoded leaf text); rust-hl7v2 render UTF-8 copy; HAPI/NHapi `encode` in get and tree; hl7apy `to_er7` in get and tree.
- get returns models: HAPI/NHapi `Terser` segment + `getField` (the field model); hl7apy attribute access (`msg.obx[-1]` for the last
  OBX). rust-rusthl7 finds the last OBX index at parse (untimed).
- tree = parse + visit where the tree comes from the library's parse call (`tree_in_parse`, SPEC "Parse inside the timer"): rust-er7,
  rust-hl7-parser 0.2/0.3, rust-rusthl7, rust-hl7v2, rust-hl7v2-parser, node-hl7, node-hl7-parser, node-health-level-seven-parser,
  go-esequiel378-hl7, python-hl7, hl7apy. Visit-only (parse untimed): rust-hl7-2 (separate `tree()`), go-bugs5382 (lazy tree),
  HAPI, NHapi, HL7-V2, HL7.Dotnetcore (model walks), hl7lite (`HierarchicalMessage` build, timed).
- validate: dotnet-hl7-v2 / dotnet-hl7-dotnetcore now run: timed `new Message(text).ParseMessage(false)` (their only validation is
  inside the parse; an HL7Exception = one error, errors = failing messages). hl7apy stays at `validation_level=2` = TOLERANT (owner).
- hl7core-py parse runs (`tokenize-pure` scan; the maker took only `tokenize` before, so n/a here).
- Kept inside the timer because the library needs them: node-health-level-seven-parser CR->LF before `getHl7Model` (parse, extract,
  tree); go-bugs5382 `[]byte`->`string` copy. go-bugs5382 render kept with the † note.
- Tags (`run_bench.py` `SEMANTICS`): `parse/2`, `get/2`, `tree/2`, `render/2`, `extract/5`, `tokenize/5`; `validate/1` kept. A row with
  an older tag is stale (`stale_tag`): rerun by `--resume`/frozen tier, listed as superseded by `summarize.py`.
- `summarize.py` prints an all-rejected row (errors = messages) as `rejected`: time to reject, not throughput.
- `bench/glue/CMakeLists.txt` now compiles `c_api.cpp` into `libhl7core_c` (hidden visibility, exports `hl7c_*` only); no contestant
  in this table uses it.

### Operations (`bench/SPEC.md` "Operation tasks"; as in this run, old tags)
| task | timed | untimed | checksum of equal work (`--op-checksum`) |
|---|---|---|---|
| parse | the library's parse of one message (+ its own segment/OBX count where it has one) | file read, record split, lexical `values` count | `segments:obx:values` |
| get | 6 reads of the parsed message: MSH-10, PID-3.1, PID-5.1, PV1-3, OBR-4.1, OBX-5 of the last OBX; value length into a sink | parse; last OBX index; path objects where the adapter pre-builds them | `found:raw_len` |
| tree | build the library's navigable tree (or, when the parse already is one, `tree_in_parse`, only the visit) and visit every leaf (count + length) | parse | `leaves:leaf_len` |
| validate | the library's own validation call | parse | `errors:warnings` (NON-COMPARABLE) |
| render | write the unmodified parsed message to ER7 (length into a sink) | parse | `exact:bytes` |
| extract | parse + every PID/PV1/OBR field read + number test of every OBX-5 token by OBX-2 (`extract/4`) | segment/OBX/value counts | `numeric:touched:sum_bits` |

The operation checksums are not row fields: `tests/test_bench_operations.py` compares every runner's `--op-checksum` with the lexical
oracle `tests/bench_support.py` `op_oracle`; `tests/test_bench_extract_equal_work.py` does the same for extract. Every timed row
carries `segments`/`obx`/`values` of the accepted records; `operations_class_t1.equiv.json` has one mismatch set only: hl7lite x3
tree/extract on hl7-2-large (every record rejected, below). Parsed messages are freed after the timer in Rust (`lib.rs:421`); in the
GC runtimes the garbage of the untimed parse can be collected inside a timed call.

### Contestants
Versions and build flags; harness calls per operation (P = parse, G = get, T = tree, V = validate, R = render) as in this run;
file:line references point at the pre-bf3ec28 sources. "visit" = a walk of the library's own parsed structure (`tree_in_parse`;
this run timed the visit only, now parse + visit). **Now:** = the current harness where it differs (Harness now).

| contestant | version, dependencies, build | P | G / T / V / R | harness additions inside the timer |
|---|---|---|---|---|
| hl7core | repo C++20 core, g++ 13.3 `-O3 -march=x86-64-v3` (CMake Release, `CMakeLists.txt:53-56`); extract with `--eq` | `hl7core::parse` into one reused `Message` (`hl7core_runner.cpp:341-366`) | G: `Message::field` of the first segment of a name + `for_each_repetition/component` (`:545-571`); T/V/R n/a | none (string_view reads) |
| cpp-split-baseline | `g++ -O2 -std=c++17`, no library | string_view split into fields | n/a | counts OBX-5 values (`split_baseline.cpp:65`). **Now:** none (count after the timer) |
| hl7core-py | repo pybind11 binding `hl7core._core` over the C ABI (`bindings/python`), row version "unknown" | n/a: `unsupported_op`, although `PY_TASKS` lists parse (`run_bench.py:62`); the maker maps only `tokenize` (`:824`). **Now:** the `tokenize-pure` scan | extract only: `hl7core.bench.EqExtract.run` per message | array sum in Python |
| hl7lite, -0.1.5, -0.2.0 | tags v0.1.0 / v0.1.5 / v0.2.0, Cython extensions built in `build/refs/` | `tokenize_hl7_message` | T: `HierarchicalMessage(*tokens)` build + visit (`run_bench.py:380`) | tree build is timed (not `tree_in_parse`) |
| python-hl7 | hl7 0.4.5 (pure Python) | `hl7.parse` | G: `segments(name)` + index; T: visit; R: `str(msg)` (`run_bench.py:458-476`) | none. **Now:** T = parse + visit |
| hl7apy | 1.3.5 | `parse_message(find_groups=False, validation_level=2)` (`:488`) | G: attribute access + `to_er7` per repetition (`:548`); T: visit with `to_er7` per leaf (`:560`); V: re-parse with `find_groups=True`, `Validator.validate` (`:572-579`); R: `to_er7` | `to_er7` of each leaf/value. **Now:** G attribute access only (last OBX `msg.obx[-1]`), T parse + visit of stored leaf values, `to_er7` in the checksum only; V unchanged (TOLERANT) |
| rust-hl7-parser | hl7-parser 0.2.0; all Rust: `opt-level=3`, no LTO, default codegen-units, no target-cpu (`Cargo.toml`), 41 crates in `Cargo.lock` | `ParsedMessage::parse(rec, true)` | G: `query_value` x5 + last of its OBX list (`hl7_parser_02.rs:86-93`); T: visit | none. **Now:** T = parse + visit |
| rust-hl7-parser-0.3 | hl7-parser 0.3.0 | `Message::parse_with_lenient_newlines(rec, true)` | G: `query("OBX[n].5")` (`hl7_parser_03.rs:70`); T: visit; R: `MessageBuilder::from(m).to_string()` (`:88`) | R builds an owned builder copy first. **Now:** T = parse + visit |
| rust-hl7-2 | hl7-2 0.3.2 (default features off, generic) over er7 0.2.2 | `hl7_2::parse` | G: `m.get(path string)` (`er7_tree.rs:141-146`); T: `tree()` + visit (`:148-152`); V: `validate()`; R: `to_er7()` | T: `er7::escape::escape` of every leaf (allocates). **Now:** T sums decoded leaf text; escape in the checksum only; T stays visit-only |
| rust-er7 | er7 0.2.2 | `er7::parse` | G: `query_path_raw` with pre-parsed `Path` (`er7_tree.rs:181,208`); T: visit; R: `to_er7()` | none. **Now:** T = parse + visit |
| rust-rusthl7 | rust-hl7 0.5.0 | `Message::try_from` in `catch_unwind` (`rust_hl7.rs:106`) | G: `query("MSH.F9" ...)` each in `catch_unwind` (`:80`) + `Segment::query("F5")`; T: visit | `catch_unwind` per read. **Now:** last OBX index found at parse (untimed); T = parse + visit |
| rust-hl7v2 | hl7v2 1.5.0 (AGPL, default features off) | `hl7v2::parse` | T: visit (`hl7v2.rs:107`); R: `hl7v2::write` (`:154`) | T: `escape_text` only where `needs_escaping` (`:19`); R: `from_utf8_lossy(..).into_owned()` copy. **Now:** none (escape and copy in the checksum); T = parse + visit of decoded lengths |
| rust-hl7v2-parser | hl7v2-parser 1.2.0 (AGPL) + hl7v2-model/escape 1.2.0 | `hl7v2_parser::parse` | T: visit | as rust-hl7v2 T. **Now:** as rust-hl7v2 T |
| go-esequiel378-hl7 | esequiel378/hl7 v0.1.0 (go.mod patched to go 1.22), x/text v0.40.0; `go build` defaults; `SetGCPercent(100)` | `hl7.ParseGeneric` (`main.go:210`) | T: visit + `&` split of components (`ops.go:74-121`) | T: the `&` split. **Now:** T = parse + visit (split kept) |
| go-bugs5382-hl7 | Bugs5382/go-hl7 v1.1.1 | `builder.NewMessage{Text: string(rec)}` (`bugs5382.go:37`) | G: `Get(path).Raw()`, last OBX via `Get("OBX")` SegmentList; T: lazy node tree visit; R: `String()` (`:176`) | P: `[]byte`->`string` copy; G/T: lazy splitting on first access. **Now:** unchanged (copy kept: the library takes a string; T visit-only) |
| node-hl7 | hl7 1.1.1 (amida), no other packages | `parseString` | T: visit; R: `serializeJSON` (writes ER7, `runner.cjs:250`) | none. **Now:** T = parse + visit |
| node-hl7-parser | hl7-parser 0.2.1 | `parse(rec).raw` | T: visit (`runner.cjs:267-281`) | none. **Now:** T = parse + visit |
| node-health-level-seven-parser | health-level-seven-parser 1.2.2 | `getHl7Model(rec.replace(/\r/g,'\n'))` (`runner.cjs:189`) | T: visit + `&` split (`:286-298`; CR->LF untimed here, `:288`) | P: CR->LF conversion. **Now:** T = parse + visit, CR->LF included (kept: the library splits on `\n` only) |
| dotnet-nhapi | NHapi.Base 3.2.3 (+3 System.* 8.0 transitive, `packages.lock.json`); Release, workstation GC, `InvariantGlobalization` | `PipeParser.Parse` -> GenericMessage by MSH-12 (`Program.cs:537`) | G: `Terser.GetSegment` (paths built at prep, `:489-499`) + `PipeParser.Encode` (`:469-477`); T: model walk, `Encode` per primitive (`:479-484`); V: `MessageValidator(DefaultValidation)` bool (`:526`); R: `PipeParser.Encode(m)` | `Encode` per value/leaf. **Now:** G `GetSegment` + `GetField` (the field model), T reads each primitive's `Value`; `Encode` in the checksum only |
| dotnet-hl7-v2 | HL7-V2 3.8.1 (Efferent) | `new Message(rec).ParseMessage(true)` (bypass validation, `:413`) | G: `Fields(n).UndecodedValue` (whole fields) + `GetValue("PID.3.1")` (`:378-393`); T: `UndecodedValue` walk; R: `SerializeMessage(false)` | none. **Now:** V = timed `new Message(text).ParseMessage(false)` |
| dotnet-hl7-dotnetcore | HL7-dotnetcore 2.39.1 | as HL7-V2 (`:456`) | as HL7-V2 (`:420-448`) | none. **Now:** V as HL7-V2 |
| java-hapi-hl7v2 | hapi-base 2.3 + slf4j-api 1.7.36 (no binding); `javac` defaults, JVM defaults (no flags) | `PipeParser` with `noValidation` + `GenericModelClassFactory` (`Runner.java:395-399`) | G: `Terser.getSegment` (paths built at prep, `:279-289`) + `PipeParser.encode`; T: walk, `encode` per primitive; V: `DefaultValidator(defaultValidation)` with a counting handler; R: `p.encode(m)` (`:323-350`) | `encode` per value/leaf; CR normalisation untimed (`:609-612`). **Now:** G `getSegment` + `getField` (the field model), T reads each primitive's `getValue()`; `encode` in the checksum only |

## Discussion

### Message size and fixed costs
- Rates fall with message size for every contestant (hl7-2-small 177 B to waveform 67,609 B), but not in proportion: per byte, most
  libraries run faster on large messages (hl7lite parse 17.9 MB/s on hl7-2-small, 105 MB/s on waveform), so fixed per-message costs
  (object setup, call and clock overhead, allocation of the message object) dominate small messages. Rankings change with class:
  go-esequiel378 parse is near the bottom on adt (6,093) and near the top on waveform (1,356, above all Rust parsers); hl7lite moves
  from mid-table on adt/hl7-2-small to the top non-hl7core group on vitals/waveform/mixed. Hypothesis: libraries with a high fixed
  cost and a cheap per-delimiter cost gain on large messages; owned trees (one allocation per component or subcomponent, e.g. er7's
  String + Vec per component) lose on waveform, whose OBX-5 holds thousands of `^` components.
- hl7core parses into one reused `Message` (`hl7core_runner.cpp:341-366`), so no allocation per message; its get is string_view reads
  with no copy. Other libraries build a fresh owned or borrowed structure per message. This is a library design difference, not a
  harness one.

### Per operation
- parse: ≈ extract for almost every library (extract adds one walk), so parse dominates their extract rows. HAPI and NHapi drop far
  below the others on waveform/hl7-2-large (HAPI 8 / 75 msg/s; NHapi 16 / 12): hypothesis, generic-model parsing of fields with many
  components scales poorly; not profiled.
- get: measured on an already-parsed message that was parsed immediately before the timed call, so it is cache-resident; rates of
  0.1-7 M/s are close to the per-call clock cost (below). Lazy libraries pay their splitting here: go-bugs5382 get includes the split
  of the segments it touches. Path-string libraries parse the path inside the timer (hl7-2 `get("...")`, `er7_tree.rs:142`), while
  the er7 adapter pre-parses `er7::Path` untimed (`er7_tree.rs:208`); in this run HAPI/NHapi re-encoded whole fields with
  `PipeParser.encode` (waveform OBX-5: HAPI 7, NHapi 22 msg/s) and hl7apy ran `to_er7` per repetition. Now those get rows return the
  library's model (field model, attribute access) with the encode in the checksum, so their rates should rise; rust-rusthl7 now finds
  the last OBX at parse.
- tree: not one kind of work. In this run `tree_in_parse` rows (er7, hl7-parser, rust-hl7, hl7v2, hl7v2-parser, node-hl7,
  node-hl7-parser, health-level-seven-parser, esequiel378, python-hl7, hl7apy) only visited a structure already built, so they often
  exceeded their own parse rate; now they time parse + visit, so tree ≤ parse for them. hl7-2 `tree()` builds a named node tree per
  call (adt 10,725 vs parse 29,778; waveform 127); in this run the adapter also re-escaped every leaf with an allocating
  `er7::escape::escape` (`er7_tree.rs:151`) inside the timer (now in the checksum; hl7v2/hl7v2-parser `escape_text` likewise), so the
  rerun shows that share. hl7lite builds `HierarchicalMessage` in the timer. go-bugs5382 splits its lazy tree in the timer (adt
  12,639). HAPI/NHapi encoded each primitive in this run; now they read each primitive's value.
- validate: NON-COMPARABLE across libraries. HAPI/NHapi on a GenericMessage run DefaultValidation with no typed model, which may check
  few rules (hypothesis: rates of 18K-680K/s, up to 25K/s on waveform, far above their parse); hl7-2 validates against its v2.x
  dictionaries; hl7apy re-parses with `find_groups=True` at TOLERANT before validating (`run_bench.py:579`), and that parse is
  untimed. HL7-V2/HL7.Dotnetcore had no validate row here; now validate = timed `ParseMessage(false)`, so it includes their parse.
- render: go-bugs5382 `String()` returns the stored text (†), not comparable; kept with that note (owner). rust-hl7-parser-0.3 builds
  a `MessageBuilder` copy first (`hl7_parser_03.rs:88`; the library's own render path, kept), so render ≈ its parse rate. rust-hl7v2
  added a `from_utf8_lossy(..).into_owned()` copy in this run (`hl7v2.rs:154`; now in the checksum). HAPI/NHapi drop trailing empties
  (`exact` < records) and are slowest on large messages (HAPI waveform 1/s).
- extract on hl7-2-large for hl7lite x3: all 37 records raise (HierarchicalMessage requires a PV1 segment: `ValueError: missing some keywords {'PV1'}`; hl7-2's ORU^R01 has none, which HL7 allows; corrected 2026-11-18), and the time of the
  failing call is still recorded (`run_bench.py:905-917`); the tree/extract cells (912-1,028) are a time to reject, not throughput.
  The equivalence file flags them (segments/obx/values 0); `summarize.py` now prints such all-rejected rows as `rejected`.

### Runtime effects (hypotheses unless stated)
- JIT warm-up: Java and .NET get one warm-up pass. HAPI/NHapi on large classes run one measured pass (prefix), possibly before tiered
  compilation settles; .NET tiered PGO is on by default. V8 (Node) optimises after a few hundred calls, reached on all but waveform/
  hl7-2-large (29 / 37 messages per pass).
- GC: Go (GOGC 100), Java (default G1, default heap), .NET (workstation, concurrent) and V8 may collect garbage from the untimed parse
  inside a timed call, adding noise to get/tree/render rows. Rust frees the parsed messages after the timer (`lib.rs:421`), so
  tree/get rows exclude the drop; its parse rows include it.
- Interpreters: python-hl7 and hl7apy pay CPython object creation per token; hl7apy additionally builds a typed element per field.
- Repeated-message microbenchmarks vs this corpus: hl7-2-small is 5,925 copies of one 177 B message (a 1 MiB file within L2), close
  to a hot-cache Criterion loop; the corpus_sample classes are ~2 MB of distinct messages (fits L3, not one core's L2).

### hl7-2's claim
hl7-2's ~350K msg/s figure for parse/small vs 122,955 here on its own 177-byte message. ISS-337 (`.frugal/items/ISS-337.md`, result
2026-11-17) records: hl7-2's own Criterion `parse/small` = 157K msg/s on this machine (so the machine accounts for ~2.2x), our
harness 122.5K = 78% of Criterion (per-call clock pair, distinct copies), and an LTO fat + codegen-units 1 + target-cpu native build
+7% (130.9K). `bench/RESULTS_NOTES.md` "hl7-2 gap" records the same result (since bf3ec28).

### Does the harness affect results
- Per-call clock pair: at 1 message per call, rows above ~1 M msg/s (hl7core parse/get, rust-er7/hl7-parser get and tree, go-bugs5382
  render) spend a material share of each call in two clock reads plus loop bookkeeping (vDSO `clock_gettime`/`Instant`/`nanoTime`;
  hypothesis: tens of ns per pair on this VM). 36 rows have p50 < 1 µs per call. ISS-337 measured the harness loop at ~1.3x vs a
  tight Criterion loop for hl7-2-small. Batched rows (`group` 100) would show the bound; not run here.
- Untimed prep and the wall cap: get/tree/validate/render parse every record untimed each pass, so fast operations hit the 12 s wall
  cap before 2 s timed (hl7core get adt: 2,837 passes x 0.32 ms = 0.9 s). The median pass is still reported; the rate is less precise,
  not biased (hypothesis).
- Conversions inside the timer in this run: node-health-level-seven-parser CR->LF on parse/extract (`runner.cjs:189`); go-bugs5382
  `string(rec)` copy (`bugs5382.go:37`); hl7-2 tree escape; HAPI/NHapi/hl7apy encoding per value; rust-hl7v2 render copy;
  cpp-split-baseline counts OBX-5 values (`split_baseline.cpp:65`). Each is a small or unmeasured share; only hl7-2 tree and the
  HAPI/NHapi encodes plausibly matter. Now (owner rule: minimal timer footprint, the library's functions called directly) only the
  first two stay, because the library needs them; the rest run in the untimed checksum.
- `catch_unwind` (rust-hl7 parse and each get read) costs little on the non-panic path (hypothesis).
- No pinning and WSL2: the scheduler may migrate the process between the VM's vCPUs and Hyper-V may migrate vCPUs; turbo clocks vary
  with laptop thermals. The rerun pins each row to one vCPU, which removes the first (not Hyper-V's vCPU migration or turbo). Runs were sequential under the timing lock; one run was split by laptop sleep (header), so its two parts may
  differ in machine state.

### Other library functions that may fit better
- get: hl7-2 could read through `m.raw()` (er7) with a pre-parsed `er7::Path` as rust-er7 does (`er7_tree.rs:105,208`), but that is
  er7's API, not hl7-2's. HAPI/NHapi `Terser.get("/.OBX(n)-5")` returns one primitive; whole-field text needs `encode` (this run timed it; now
  get returns the field model and `encode` runs in the checksum).
  python-hl7 `msg.extract_field` / `msg['PID.F5.R1.C1']` are its path API (the adapter indexes directly, `run_bench.py:440-462`).
  node-hl7-parser has index accessors (its `get` is a stub). esequiel378 typed-struct unmarshal and hl7lite `get_with_default`
  convert types, so they are a different operation.
- parse: HAPI `PreParser` reads selected fields without building a message (relevant to extract, not to get on a parsed message);
  er7 has a streaming reader, hl7v2-parser `parse_batch`, hl7-2 a batch split (`lib.rs:300` of the crate), python-hl7
  `parse_batch`/`parse_file`: batch or streaming APIs would amortise per-message costs and fit the `group` 100 mode. HAPI already
  runs non-validating with the generic model; NHapi has no equivalent switch in this adapter (its MSH-12 picks the generic version and
  a message without a valid MSH-12 throws).
- validate: HAPI/NHapi with typed structure packages (hapi-structures-v2x, NHapi.Model.V2x) would check message structure; the generic
  model limits what DefaultValidation can check. hl7v2's `profile` feature stays off (owner decision). hl7apy parses at
  `validation_level=2`, which is TOLERANT in hl7apy 1.3.5 (`hl7apy/consts.py:75-77`), not STRICT; the owner keeps TOLERANT.
  HL7-V2/HL7.Dotnetcore validate only inside `ParseMessage`, hence the timed `ParseMessage(false)` rows now.
- tree: hl7-2's tree is named; for a positional visit its `m.raw()` er7 tree is the rust-er7 row.
