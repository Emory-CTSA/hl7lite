# Pre-refactor throughput baseline (ISS-296)

Ledger rows with corpus_note "pre-refactor baseline 2026-11-15 (step 5, API review 5.3)" in `bench/results/ledger.jsonl`: 465 rows, commit 3e53d5c (dirty tree), harness 1, one pinned core, one thread, N = 5 repeats per cell. Synthetic corpora bench/data/synth (g1 Python and C ABI cells on a calibrated prefix; see `messages`).

Latency is per timed call: a gN call covers N messages, so per message = value / N. Peak RSS is the whole process.


## mixed

| layer | task | u | group | messages | msgs/s best | msgs/s median | MB/s median | p50 us/call | p99 us/call | p50 us/msg | peak RSS MB | earlier (msgs/s median) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| C++ runner | extract-bed | 0 | 1 | 50,000 | 36,533 | 36,197 | 86.6 | 26.3 | 52.6 | 26.25 | 122.3 | not comparable: binding changed in 5a-5c |
| C++ runner | extract-bed | 0 | 8 | 50,000 | 78,518 | 77,020 | 184.3 | 101.3 | 163.3 | 12.67 | 122.4 | - |
| C++ runner | extract-bed | 0 | 64 | 50,000 | 105,366 | 104,606 | 250.3 | 607.1 | 777.8 | 9.49 | 123.2 | - |
| C++ runner | extract-bed | 0 | 100 | 50,000 | 106,635 | 104,507 | 250.1 | 945.9 | 1,329.4 | 9.46 | 123.6 | not comparable: binding changed in 5a-5c |
| C++ runner | extract-bed | 0 | 512 | 50,000 | 109,719 | 108,534 | 259.7 | 4,668.0 | 5,454.2 | 9.12 | 128.3 | - |
| C++ runner | extract-bed | 1 | 1 | 50,000 | 34,557 | 34,328 | 82.2 | 28.0 | 55.8 | 28.01 | 122.3 | not comparable: binding changed in 5a-5c |
| C++ runner | extract-bed | 1 | 8 | 50,000 | 70,749 | 69,964 | 167.4 | 112.0 | 184.3 | 13.99 | 122.4 | - |
| C++ runner | extract-bed | 1 | 64 | 50,000 | 92,951 | 91,102 | 218.0 | 692.7 | 976.9 | 10.82 | 123.4 | - |
| C++ runner | extract-bed | 1 | 100 | 50,000 | 94,373 | 93,382 | 223.5 | 1,064.4 | 1,414.3 | 10.64 | 124.1 | not comparable: binding changed in 5a-5c |
| C++ runner | extract-bed | 1 | 512 | 50,000 | 97,848 | 95,031 | 227.4 | 5,300.0 | 7,658.7 | 10.35 | 128.9 | - |
| C++ runner | full-take |  | 1 | 50,000 | 32,417 | 32,160 | 77.0 | 29.0 | 56.8 | 29.04 | 123.5 | ISS-228 28,802 (1.12x) |
| C++ runner | full-take |  | 8 | 50,000 | 74,079 | 73,916 | 176.9 | 105.0 | 181.6 | 13.12 | 123.5 | - |
| C++ runner | full-take |  | 64 | 50,000 | 108,965 | 106,881 | 255.8 | 589.2 | 809.9 | 9.21 | 124.8 | - |
| C++ runner | full-take |  | 100 | 50,000 | 111,134 | 108,614 | 259.9 | 906.3 | 1,463.9 | 9.06 | 125.0 | ISS-228 97,787 (1.11x) |
| C++ runner | full-take |  | 512 | 50,000 | 117,345 | 115,107 | 275.4 | 4,426.9 | 5,544.4 | 8.65 | 130.3 | - |
| C ABI (cffi) | full-take |  | 1 | 4,077 | 694 | 684 | 1.6 | 1,440.2 | 1,849.2 | 1,440.19 | 66.8 | - |
| C ABI (cffi) | full-take |  | 8 | 50,000 | 4,337 | 4,295 | 10.3 | 1,814.4 | 2,538.3 | 226.80 | 381.8 | - |
| C ABI (cffi) | full-take |  | 64 | 50,000 | 23,188 | 22,598 | 54.1 | 2,701.2 | 5,048.9 | 42.21 | 382.0 | - |
| C ABI (cffi) | full-take |  | 512 | 50,000 | 61,614 | 60,623 | 145.1 | 8,163.4 | 16,828.3 | 15.94 | 386.0 | - |
| C ABI (nanobind) | full-take |  | 1 | 4,077 | 1,690 | 1,666 | 4.0 | 550.5 | 938.7 | 550.54 | 65.5 | - |
| C ABI (nanobind) | full-take |  | 8 | 50,000 | 10,243 | 10,191 | 24.4 | 715.4 | 1,220.8 | 89.43 | 381.4 | - |
| C ABI (nanobind) | full-take |  | 64 | 50,000 | 44,282 | 44,233 | 105.8 | 1,368.8 | 2,847.5 | 21.39 | 381.7 | - |
| C ABI (nanobind) | full-take |  | 512 | 50,000 | 84,262 | 82,549 | 197.5 | 5,933.5 | 13,460.9 | 11.59 | 383.6 | - |
| Python | full-rows |  | 1 | 4,077 | 4,568 | 4,496 | 10.7 | 213.3 | 321.6 | 213.31 | 69.2 | - |
| Python | full-rows |  | 8 | 50,000 | 14,093 | 13,900 | 33.3 | 561.0 | 842.4 | 70.13 | 385.0 | - |
| Python | full-rows |  | 64 | 50,000 | 31,475 | 31,232 | 74.7 | 2,025.0 | 2,559.9 | 31.64 | 384.5 | - |
| Python | full-rows |  | 512 | 50,000 | 40,577 | 39,810 | 95.3 | 12,699.8 | 16,163.3 | 24.80 | 393.0 | - |
| Python | full-take |  | 1 | 4,077 | 2,161 | 2,131 | 5.1 | 455.9 | 662.5 | 455.88 | 69.0 | - |
| Python | full-take |  | 8 | 50,000 | 13,121 | 13,092 | 31.3 | 598.8 | 841.4 | 74.85 | 383.8 | - |
| Python | full-take |  | 64 | 50,000 | 49,575 | 49,178 | 117.7 | 1,287.2 | 1,640.3 | 20.11 | 384.1 | - |
| Python | full-take |  | 512 | 50,000 | 80,556 | 80,034 | 191.5 | 6,289.2 | 7,440.3 | 12.28 | 386.8 | - |

## vitals

| layer | task | u | group | messages | msgs/s best | msgs/s median | MB/s median | p50 us/call | p99 us/call | p50 us/msg | peak RSS MB | earlier (msgs/s median) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| C++ runner | extract-bed | 0 | 1 | 10,000 | 65,096 | 64,654 | 30.8 | 14.7 | 32.0 | 14.72 | 11.2 | not comparable: binding changed in 5a-5c |
| C++ runner | extract-bed | 0 | 8 | 10,000 | 141,127 | 139,732 | 66.6 | 55.9 | 92.6 | 6.99 | 11.4 | - |
| C++ runner | extract-bed | 0 | 64 | 10,000 | 173,836 | 171,916 | 81.9 | 366.9 | 458.0 | 5.73 | 11.6 | - |
| C++ runner | extract-bed | 0 | 100 | 10,000 | 177,783 | 176,542 | 84.1 | 561.3 | 707.0 | 5.61 | 11.8 | not comparable: binding changed in 5a-5c |
| C++ runner | extract-bed | 0 | 512 | 10,000 | 182,482 | 178,776 | 85.2 | 2,829.7 | 3,145.0 | 5.53 | 12.6 | - |
| C++ runner | extract-bed | 1 | 1 | 10,000 | 62,675 | 60,400 | 28.8 | 15.5 | 33.1 | 15.45 | 11.2 | not comparable: binding changed in 5a-5c |
| C++ runner | extract-bed | 1 | 8 | 10,000 | 123,796 | 123,222 | 58.7 | 63.6 | 104.9 | 7.95 | 11.4 | - |
| C++ runner | extract-bed | 1 | 64 | 10,000 | 150,682 | 149,323 | 71.2 | 422.0 | 604.3 | 6.59 | 11.9 | - |
| C++ runner | extract-bed | 1 | 100 | 10,000 | 153,601 | 152,811 | 72.8 | 648.3 | 804.9 | 6.48 | 12.1 | not comparable: binding changed in 5a-5c |
| C++ runner | extract-bed | 1 | 512 | 10,000 | 154,283 | 153,711 | 73.2 | 3,332.6 | 3,518.4 | 6.51 | 13.9 | - |
| C++ runner | full-take |  | 1 | 10,000 | 40,703 | 40,064 | 19.1 | 23.5 | 45.3 | 23.54 | 12.6 | ISS-228 37,192 (1.08x) |
| C++ runner | full-take |  | 8 | 10,000 | 126,946 | 126,483 | 60.3 | 61.8 | 107.0 | 7.73 | 12.8 | - |
| C++ runner | full-take |  | 64 | 10,000 | 181,390 | 178,481 | 85.0 | 349.3 | 494.2 | 5.46 | 13.1 | - |
| C++ runner | full-take |  | 100 | 10,000 | 183,730 | 180,992 | 86.2 | 537.4 | 759.6 | 5.37 | 13.3 | ISS-228 174,562 (1.04x) |
| C++ runner | full-take |  | 512 | 10,000 | 195,155 | 193,840 | 92.4 | 2,622.9 | 2,788.4 | 5.12 | 14.6 | - |
| C ABI (cffi) | full-take |  | 1 | 4,363 | 700 | 691 | 0.3 | 1,422.6 | 1,786.2 | 1,422.57 | 45.0 | - |
| C ABI (cffi) | full-take |  | 8 | 10,000 | 5,237 | 5,208 | 2.5 | 1,514.3 | 1,830.7 | 189.29 | 53.1 | - |
| C ABI (cffi) | full-take |  | 64 | 10,000 | 31,879 | 31,724 | 15.1 | 1,986.6 | 2,359.7 | 31.04 | 53.4 | - |
| C ABI (cffi) | full-take |  | 512 | 10,000 | 90,940 | 88,767 | 42.3 | 5,646.0 | 6,386.0 | 11.03 | 54.7 | - |
| C ABI (nanobind) | full-take |  | 1 | 4,363 | 1,712 | 1,684 | 0.8 | 539.2 | 904.0 | 539.16 | 43.7 | - |
| C ABI (nanobind) | full-take |  | 8 | 10,000 | 12,628 | 12,437 | 5.9 | 588.2 | 1,100.5 | 73.52 | 52.7 | - |
| C ABI (nanobind) | full-take |  | 64 | 10,000 | 62,683 | 60,490 | 28.8 | 995.9 | 1,756.4 | 15.56 | 51.8 | - |
| C ABI (nanobind) | full-take |  | 512 | 10,000 | 130,896 | 127,171 | 60.6 | 3,920.7 | 4,807.6 | 7.66 | 53.4 | - |
| Python | full-rows |  | 1 | 4,363 | 4,803 | 4,737 | 2.3 | 201.8 | 308.5 | 201.79 | 47.2 | - |
| Python | full-rows |  | 8 | 10,000 | 22,162 | 22,010 | 10.5 | 349.3 | 530.6 | 43.66 | 56.6 | - |
| Python | full-rows |  | 64 | 10,000 | 43,374 | 43,144 | 20.6 | 1,467.0 | 1,827.5 | 22.92 | 56.9 | - |
| Python | full-rows |  | 512 | 10,000 | 51,125 | 50,164 | 23.9 | 10,056.6 | 11,358.2 | 19.64 | 59.5 | - |
| Python | full-take |  | 1 | 4,363 | 2,187 | 2,168 | 1.0 | 449.5 | 678.4 | 449.46 | 47.1 | - |
| Python | full-take |  | 8 | 10,000 | 15,487 | 15,261 | 7.3 | 511.7 | 713.1 | 63.97 | 55.3 | - |
| Python | full-take |  | 64 | 10,000 | 66,210 | 65,847 | 31.4 | 955.0 | 1,259.8 | 14.92 | 55.6 | - |
| Python | full-take |  | 512 | 10,000 | 116,581 | 115,899 | 55.2 | 4,370.5 | 4,899.0 | 8.54 | 57.0 | - |

## waveform

| layer | task | u | group | messages | msgs/s best | msgs/s median | MB/s median | p50 us/call | p99 us/call | p50 us/msg | peak RSS MB | earlier (msgs/s median) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| C++ runner | extract-bed | 0 | 1 | 10,000 | 44,859 | 44,625 | 166.0 | 21.8 | 44.3 | 21.82 | 42.4 | not comparable: binding changed in 5a-5c |
| C++ runner | extract-bed | 0 | 8 | 10,000 | 79,085 | 78,061 | 290.4 | 99.7 | 167.0 | 12.46 | 42.6 | - |
| C++ runner | extract-bed | 0 | 64 | 10,000 | 83,775 | 82,654 | 307.5 | 769.7 | 990.1 | 12.03 | 43.7 | - |
| C++ runner | extract-bed | 0 | 100 | 10,000 | 86,102 | 85,514 | 318.2 | 1,152.3 | 1,486.0 | 11.52 | 44.5 | not comparable: binding changed in 5a-5c |
| C++ runner | extract-bed | 0 | 512 | 10,000 | 87,967 | 87,294 | 324.8 | 5,931.1 | 6,288.9 | 11.58 | 50.1 | - |
| C++ runner | extract-bed | 1 | 1 | 10,000 | 42,225 | 41,977 | 156.2 | 23.1 | 46.1 | 23.15 | 42.3 | not comparable: binding changed in 5a-5c |
| C++ runner | extract-bed | 1 | 8 | 10,000 | 70,236 | 69,694 | 259.3 | 112.2 | 185.3 | 14.03 | 42.8 | - |
| C++ runner | extract-bed | 1 | 64 | 10,000 | 77,410 | 76,257 | 283.7 | 826.5 | 1,056.6 | 12.91 | 43.9 | - |
| C++ runner | extract-bed | 1 | 100 | 10,000 | 77,573 | 77,259 | 287.4 | 1,288.9 | 1,595.4 | 12.89 | 44.8 | not comparable: binding changed in 5a-5c |
| C++ runner | extract-bed | 1 | 512 | 10,000 | 78,555 | 77,897 | 289.8 | 6,526.0 | 7,446.9 | 12.75 | 52.6 | - |
| C++ runner | full-take |  | 1 | 10,000 | 32,674 | 32,143 | 119.6 | 29.8 | 58.0 | 29.84 | 43.9 | ISS-228 28,380 (1.13x) |
| C++ runner | full-take |  | 8 | 10,000 | 73,966 | 73,842 | 274.7 | 105.3 | 190.6 | 13.17 | 44.0 | - |
| C++ runner | full-take |  | 64 | 10,000 | 91,068 | 89,238 | 332.0 | 709.0 | 870.5 | 11.08 | 45.1 | - |
| C++ runner | full-take |  | 100 | 10,000 | 87,357 | 86,264 | 320.9 | 1,131.1 | 1,880.6 | 11.31 | 46.0 | ISS-228 80,512 (1.07x) |
| C++ runner | full-take |  | 512 | 10,000 | 93,566 | 91,486 | 340.4 | 5,473.5 | 6,572.1 | 10.69 | 53.9 | - |
| C ABI (cffi) | full-take |  | 1 | 4,172 | 693 | 686 | 2.6 | 1,439.5 | 1,807.9 | 1,439.47 | 84.0 | - |
| C ABI (cffi) | full-take |  | 8 | 10,000 | 5,127 | 5,062 | 18.8 | 1,559.4 | 1,851.7 | 194.93 | 146.7 | - |
| C ABI (cffi) | full-take |  | 64 | 10,000 | 26,229 | 25,845 | 96.2 | 2,446.3 | 3,330.4 | 38.22 | 147.3 | - |
| C ABI (cffi) | full-take |  | 512 | 10,000 | 58,949 | 57,582 | 214.2 | 8,761.1 | 9,642.5 | 17.11 | 152.6 | - |
| C ABI (nanobind) | full-take |  | 1 | 4,172 | 1,700 | 1,661 | 6.2 | 555.2 | 878.4 | 555.16 | 82.7 | - |
| C ABI (nanobind) | full-take |  | 8 | 10,000 | 11,577 | 11,386 | 42.4 | 645.1 | 1,079.3 | 80.64 | 145.2 | - |
| C ABI (nanobind) | full-take |  | 64 | 10,000 | 43,707 | 43,577 | 162.1 | 1,389.2 | 2,587.4 | 21.71 | 145.4 | - |
| C ABI (nanobind) | full-take |  | 512 | 10,000 | 71,846 | 71,325 | 265.4 | 7,011.7 | 8,639.8 | 13.69 | 151.1 | - |
| Python | full-rows |  | 1 | 4,172 | 4,403 | 4,351 | 16.3 | 219.8 | 362.9 | 219.85 | 86.2 | - |
| Python | full-rows |  | 8 | 10,000 | 18,759 | 18,711 | 69.6 | 418.6 | 565.6 | 52.32 | 148.9 | - |
| Python | full-rows |  | 64 | 10,000 | 32,995 | 32,510 | 121.0 | 1,938.2 | 2,619.7 | 30.28 | 149.3 | - |
| Python | full-rows |  | 512 | 10,000 | 38,019 | 37,259 | 138.6 | 13,580.3 | 15,364.6 | 26.52 | 160.3 | - |
| Python | full-take |  | 1 | 4,172 | 2,159 | 2,138 | 8.0 | 458.6 | 620.1 | 458.61 | 86.1 | - |
| Python | full-take |  | 8 | 10,000 | 14,136 | 14,085 | 52.4 | 559.3 | 733.5 | 69.92 | 148.7 | - |
| Python | full-take |  | 64 | 10,000 | 45,923 | 44,835 | 166.8 | 1,380.6 | 1,911.7 | 21.57 | 149.5 | - |
| Python | full-take |  | 512 | 10,000 | 68,440 | 67,956 | 252.8 | 7,370.7 | 8,867.1 | 14.40 | 154.6 | - |

## Bridge: task `full` on bench/corpus vs 2026-10-29 ("ISS-149 after schema bump")

Not comparable: the 2026-10-29 rows carry no semantics tag (before tagging) and `full` is now `full/3` (the measured work was redefined
since, ISS-183 and later), so the ratios below are different work, not speed-ups. Shown for the record only; the post-refactor run
compares with this baseline's own bridge rows (run 20261115T144924Z-84bbe32f).

| corpus | layer | msgs/s now | msgs/s 10-29 | p50 us now | p99 us now | peak RSS MB now |
|---|---|---|---|---|---|---|
| mixed | C++ runner | 65,269 | 22,605 | 4.473 | 106.491 | 46.8 |
| mixed | Python | 55,990 | 7,686 | 0.35 | 1.33 | 121.1 |
| vitals | C++ runner | 22,102 | 5,931 | 40.316 | 91.391 | 97.1 |
| vitals | Python | 20,878 | 1,556 | 0.44 | 1.34 | 138.5 |
| waveform | C++ runner | 7,398 | 1,929 | 125.585 | 229.106 | 101.3 |
| waveform | Python | 7,508 | 1,719 | 0.5 | 1.33 | 146.6 |
