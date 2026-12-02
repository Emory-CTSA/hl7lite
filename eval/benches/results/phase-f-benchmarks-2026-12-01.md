# Phase F record benchmarks (2026-12-01)

HEAD 6118813 + docs (build/release, Release, HL7CORE_JCC_ALIGN ON), Xeon E3-1230 v5 LXC, cores 0-3, quiet host (hl7spec paused),
synthetic corpora only. Driver `tmp/phase_f_bench.sh`, 12:47-13:27 UTC. Compared with the phase E records on the same machine
(req083/req034 2026-11-30 quiet, operations t4 2026-11-29). All runs: errors 0, equivalence mismatches 0.

## 1. Phase record, pstat phase-e-done (cf5f25f) vs HEAD, best of 7 (instructions / cycles per message)

| corpus | row | A instr | B instr | B/A | A cycles (spread) | B cycles (spread) | B/A | busy |
| vitals20 | new g100 | 37,615 | 37,870 | 1.007 | 19,465 (811) | 19,397 (559) | 0.997 | 4% run 0% |
| vitals20 | new g1 | 53,956 | 51,376 | 0.952 | 28,996 (768) | 26,747 (1,408) | 0.922 | 9% run 0% |
| vitals20 | bed g100 | 37,576 | 36,433 | 0.970 | 15,219 (885) | 14,917 (1,442) | 0.980 | 0% run 0% |
| mixed | new g100 | 58,072 | 53,477 | 0.921 | 29,304 (1,119) | 27,860 (341) | 0.951 | 33% run 0% |
| mixed | new g1 | 73,800 | 66,317 | 0.899 | 40,016 (693) | 35,797 (785) | 0.895 | 6% run 0% |
| mixed | bed g100 | 60,224 | 54,624 | 0.907 | 25,597 (299) | 24,247 (1,133) | 0.947 | 4% run 0% |
| mixed | parse | 6,054 | 6,172 | 1.020 | 3,004 (138) | 2,665 (67) | 0.887 | 7% run 0% |
| mixed | get | 1,311 | 1,322 | 1.008 | 881 (113) | 872 (66) | 0.990 | 22% run 0% |
| mixed | validate | 19,343 | 19,613 | 1.014 | 7,064 (284) | 6,813 (122) | 0.964 | 5% run 0% |
| mixed | store | 29,604 | 29,786 | 1.006 | 13,322 (332) | 12,973 (318) | 0.974 | 4% run 0% |
| waveform | new g100 | 73,876 | 66,061 | 0.894 | 35,324 (746) | 32,575 (1,388) | 0.922 | 4% run 0% |
| waveform | new g1 | 90,054 | 79,388 | 0.882 | 45,402 (1,144) | 40,260 (1,889) | 0.887 | 1% run 0% |
| waveform | bed g100 | 76,680 | 67,697 | 0.883 | 30,864 (1,089) | 28,242 (903) | 0.915 | 5% run 0% |
| stays-vitals20 | new g100 | 27,160 | 27,322 | 1.006 | 12,407 (355) | 12,436 (374) | 1.002 | 8% run 0% |
| stays-vitals20 | new g1 | 42,060 | 38,495 | 0.915 | 20,852 (815) | 18,031 (827) | 0.865 | 1% run 0% |
| stays-vitals20 | bed g100 | 37,560 | 36,430 | 0.970 | 15,272 (1,320) | 14,977 (206) | 0.981 | 5% run 0% |
| stays-mixed | new g100 | 47,838 | 43,120 | 0.901 | 22,120 (742) | 20,920 (816) | 0.946 | 6% run 0% |
| stays-mixed | new g1 | 62,125 | 53,681 | 0.864 | 31,737 (531) | 26,688 (469) | 0.841 | 11% run 0% |
| stays-mixed | bed g100 | 60,258 | 54,652 | 0.907 | 25,491 (785) | 24,172 (368) | 0.948 | 3% run 0% |
| hl7-2-large | parse | 108,404 | 111,145 | 1.025 | 39,805 (2,116) | 35,098 (1,735) | 0.882 | 1% run 0% |
| hl7-2-large | get | 2,398 | 2,415 | 1.007 | 1,681 (49) | 1,677 (58) | 0.998 | 4% run 0% |
| hl7-2-large | validate | 965,705 | 979,848 | 1.015 | 302,147 (29,198) | 277,782 (6,865) | 0.919 | 17% run 0% |
| hl7-2-large | store | 1,197,698 | 1,197,405 | 1.000 | 501,733 (3,759) | 499,257 (5,235) | 0.995 | 4% run 0% |

## 2. Extract (msg/s, higher is better; REQ-083 and REQ-034 runs)

| contestant | class | 2026-11-30 g1 / g100 | 2026-12-01 g1 / g100 | ratio |
|---|---|---|---|---|
| hl7core | adt | 1,421,256 / 1,461,327 | 1,516,636 / 1,555,419 | 1.067 / 1.064 |
| hl7core | alarm | 496,887 / 500,675 | 530,840 / 534,393 | 1.068 / 1.067 |
| hl7core | lab | 252,550 / 253,656 | 242,214 / 246,658 | 0.959 / 0.972 |
| hl7core | mixed | 258,371 / 259,217 | 261,305 / 264,964 | 1.011 / 1.022 |
| hl7core | vitals | 77,582 / 77,556 | 75,369 / 76,138 | 0.971 / 0.982 |
| hl7core | waveform | 14,327 / 14,327 | 17,039 / 17,076 | 1.189 / 1.192 |
| hl7core-py | adt | 742,822 / 919,785 | 773,451 / 964,393 | 1.041 / 1.048 |
| hl7core-py | alarm | 341,203 / 367,742 | 362,830 / 389,764 | 1.063 / 1.060 |
| hl7core-py | lab | 102,061 / 102,455 | 100,999 / 103,445 | 0.990 / 1.010 |
| hl7core-py | mixed | 142,723 / 145,740 | 141,469 / 144,504 | 0.991 / 0.992 |
| hl7core-py | vitals | 47,253 / 47,183 | 45,865 / 46,462 | 0.971 / 0.985 |
| hl7core-py | waveform | 7,479 / 7,507 | 8,265 / 8,324 | 1.105 / 1.109 |

The REQ-083 run (adt, lab, vitals, waveform) agrees within 1-3% (hl7core waveform 1.195, vitals 0.978-0.989, lab 0.983-0.992).
Third-party contestants, same rows, 2026-12-01 / 2026-11-30: median 1.001 (216 rows, 0.64-2.05: the slow interpreted
contestants run few passes in 3 s), so host drift is small.

Reading: waveform +19%, adt and alarm +4-7%; vitals -2..-3% and hl7core lab -3..-4%. Section 4 shows the vitals and lab
losses are not the ISS-571 flag (an earlier reading here said they were).

## 3. Operations (msg/s; t5 vs t4 2026-11-29, one message per call)

| contestant | task | class | t4 | t5 | ratio |
|---|---|---|---|---|---|
| hl7core | get | hl7-2-large | 3,533,906 | 3,919,076 | 1.109 |
| hl7core | validate | adt | 564,092 | 560,583 | 0.994 |
| hl7core | validate | hl7-2-large | 12,996 | 14,462 | 1.113 |
| hl7core | validate | hl7-2-small | 1,494,447 | 1,554,840 | 1.040 |
| hl7core | validate | mixed | 148,730 | 147,028 | 0.989 |
| hl7core | validate | vitals | 37,224 | 38,840 | 1.043 |
| hl7core | validate | waveform | 452,136 | 398,693 | 0.882 |
| hl7core-py | get | adt | 550,368 | 566,748 | 1.030 |
| hl7core-py | get | hl7-2-large | 427,064 | 450,449 | 1.055 |
| hl7core-py | get | hl7-2-small | 569,962 | 520,137 | 0.913 |
| hl7core-py | get | mixed | 513,869 | 523,598 | 1.019 |
| hl7core-py | get | vitals | 458,521 | 481,957 | 1.051 |
| hl7core-py | get | waveform | 358,235 | 401,299 | 1.120 |
| hl7core-py | validate | adt | 404,412 | 424,593 | 1.050 |
| hl7core-py | validate | hl7-2-large | 12,880 | 14,166 | 1.100 |
| hl7core-py | validate | hl7-2-small | 743,740 | 810,968 | 1.090 |
| hl7core-py | validate | mixed | 132,349 | 133,634 | 1.010 |
| hl7core-py | validate | vitals | 34,792 | 38,474 | 1.106 |
| hl7core-py | validate | waveform | 279,725 | 315,321 | 1.127 |

hl7core and hl7core-py have no tree operation (n/a in t4 and t5); parse rows have no t4 counterpart (they are in the t5 json). The t4 base is
dcab1a8 (phase E, before its final fixes), so these ratios mix phase E's last commits with phase F.

## 4. Follow-up: the alignment flag ON vs OFF on the benchmark rows (same day, 15:12-15:23)

HEAD, build/release toggled ON, OFF, ON (`tmp/jcc_bench_ab.sh`; jccab_extract_*_2026-12-01.json). Extract, msg/s, ON = mean of
the two ON runs; ON2/ON1 is the drift check.

| row | OFF | ON | ON/OFF | ON2/ON1 |
|---|---|---|---|---|
| hl7core adt g1 / g100 | 1,433,033 / 1,457,300 | 1,547,289 / 1,606,518 | 1.080 / 1.102 | 1.011 / 1.001 |
| hl7core lab g1 / g100 | 226,820 / 227,382 | 247,749 / 248,622 | 1.092 / 1.093 | 1.000 / 1.002 |
| hl7core mixed g1 / g100 | 241,619 / 242,034 | 263,135 / 264,874 | 1.089 / 1.094 | 1.003 / 1.002 |
| hl7core vitals g1 / g100 | 68,445 / 68,320 | 75,895 / 76,142 | 1.109 / 1.114 | 1.002 / 1.002 |
| hl7core waveform g1 / g100 | 16,431 / 16,431 | 17,043 / 17,066 | 1.037 / 1.039 | 1.003 / 1.000 |
| hl7core-py, all classes | | | 0.99-1.06 | 0.93-1.03 |
| get / validate (waveform, hl7-2-small) | | | 0.97-1.04 | 0.91-1.01 |

Reading: on the benchmark's extract task the flag is a gain (hl7core +4..+11%), unlike the pstat extraction rows (+0.6..+5.3%
cycles). So the vitals and lab losses against phase E are **not** the flag: built without it, HEAD's hl7core vitals extract is
68,4xx msg/s against phase E's 77,5xx (about -12%) and lab 227k against 253k (-10%); the flag hides most of it. The cause is
somewhere in phase F's commits and not found yet (the pstat phase record shows no such loss on its rows). The two operation
rows that dropped against t4 are not the flag either (ON/OFF 0.97-1.03).

## 5. Contestant rerun after the ISS-570 rules-path fix (2026-12-02, 655a433, JCC ON, 17:13-17:36)

`req034_2026-12-02.json`: same rows as section 2, 240 rows, errors 0, equivalence mismatches 0. Third-party rows against 2026-12-01:
median 1.001. msg/s, one message per call (g1) / 100 per call (g100), ratio against phase E (2026-11-30 quiet):

| contestant | class | g1 | g100 | vs phase E g1 / g100 |
|---|---|---|---|---|
| hl7core | adt | 1,589,238 | 1,639,721 | 1.118 / 1.122 |
| hl7core | alarm | 543,884 | 547,074 | 1.095 / 1.093 |
| hl7core | lab | 296,498 | 296,164 | 1.174 / 1.168 |
| hl7core | mixed | 304,474 | 306,351 | 1.178 / 1.182 |
| hl7core | vitals | 94,186 | 96,175 | 1.214 / 1.240 |
| hl7core | waveform | 17,079 | 17,099 | 1.192 / 1.193 |
| hl7core-py | adt | 787,139 | 966,760 | 1.060 / 1.051 |
| hl7core-py | alarm | 364,431 | 393,282 | 1.068 / 1.069 |
| hl7core-py | lab | 103,703 | 108,128 | 1.016 / 1.055 |
| hl7core-py | mixed | 151,934 | 155,951 | 1.065 / 1.070 |
| hl7core-py | vitals | 52,467 | 53,116 | 1.110 / 1.126 |
| hl7core-py | waveform | 8,249 | 8,208 | 1.103 / 1.093 |

hl7core is first of 20 on every class (g1): 17-32x the best third-party contestant (node-health-level-seven-parser; waveform
go-esequiel378-hl7), hl7core-py 8-20x; 1.8-5.2x cpp-split-baseline; 34-72x hl7lite. The vitals and lab losses of sections 2 and 4
are gone: they were ce73af0's rules path, which the benchmark's extract task uses (--eq).
