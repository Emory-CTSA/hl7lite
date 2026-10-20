# P2 plan: tokenizer and message core, measured against REQ-034 (ISS-006)

## Context
P0b and P1 are committed. P1 gave the contract layer (schema, record batches, C ABI, Python binding) but no parser. P2
builds the parser, the piece REQ-034 judges: at least 5x hl7lite on `extract` at 1 thread (4x on waveform), at least 2x the
fastest third-party library, and at least 3x lower peak RSS on waveform, measured on the synthetic corpus. Real-data
baselines (docs/BENCHMARKS_REALDATA.md) put those bars at about 126 MB/s (ADT) and 135 MB/s (mixed); the unoptimized C++
split baseline runs 435 and 218 MB/s, so the bars are reachable on ADT and tight on mixed, where about 1.2 billion OBX.5
values make number decoding the cost that matters. P2 delivers a tokenizer that is fast and correct, a `Message` model that
the later phases (profiles P3, kind handlers P4) build on, and a benchmark runner that proves or refutes the targets.
No records are produced yet (P4), and no Python binding is added (CON-009: nothing without a consumer).

## Decisions (mine, to confirm at approval)
- `Message` is a view over the caller's buffer plus flat `uint32_t` offset arrays; `parse(sv, Message&)` is a pure
  function that reuses the Message's vector capacity (steady state: zero allocations per message), so it is thread-safe
  by construction (REQ-033) and there is no Parser class.
- Two-level eager index, rest lazy: segments and fields are indexed in one pass; repetitions, components,
  subcomponents and escape decoding happen on demand through allocation-free helpers. This is what the harness's
  `tokenize` and `extract` tasks measure, and it avoids the Python cost of one string per piece.
- Segment terminators are the run of CR/LF bytes after a segment (stored as its length), so empty segments never appear
  in the index and re-emission is exact (matches the harness's "non-empty pieces split on CR and LF" definition).
- Errors are values: `Status{code, pos}` with `pos` a byte offset, never input text (CON-006). Codes: empty, not-MSH,
  MSH too short, bad separators, too large (> 4 GiB). Leading UTF-8 BOM and MLLP framing (0x0B ... 0x1C 0x0D) are
  stripped before the MSH check (REVIEW R-08).
- MSH numbering: `field(seg, n)` uses HL7 numbering, so MSH-1 is the separator byte and MSH-2 the encoding characters
  (kept whole, CON-003); every other segment's field 1 is the first token after the name. MSH-2 must supply component,
  repetition and escape characters (subcomponent defaults to `&`, truncation character ignored); `MSH|^~` fails with
  an error value (REQ-013).
- Escape decoding (`\F\ \S\ \T\ \R\ \E\ \.br\ \Xhh..\`, others left literal) runs only when a field contains the escape
  character and writes into a caller-provided buffer.
- Numeric decode in the library: `for_each_number(obx5, seps, f)` walks repetitions and components without allocating
  and parses with a fast path for plain decimals (up to 15 significant digits and an exponent range where the result is
  exact in double) and `std::from_chars` as the fallback. Samples are `double`, matching `list<float64>` in the P1 schema.
- Scalar and portable first: a byte-class table loop plus `memchr`, Release at the rapids default `-O3
  -march=x86-64-v3` (overridable). Hand-written SIMD only if measurement shows the bars missed (CON-007, CON-009).
- The benchmark runner shares the existing harness: the threading, budget, report and prefix-check code in
  `bench/runners/cpp/split_baseline.cpp` moves into `bench/runners/cpp/harness.hpp`, used by the baseline and by a new
  `hl7core` runner. The baseline's output must stay identical (checked by diffing its report on the synthetic corpus
  before and after), and the hl7core runner uses the library's canonical splitter, so the manifest-driven conformance
  tests (`tests/test_bench_conformance.py`) check that splitter against the SPEC.

## Library additions (all under `core/`, zero third-party dependencies)
| file | content |
|---|---|
| `include/hl7core/message.hpp`, `src/message.cpp` | `Separators`, `Status`, `Message` (index, accessors, `emit()` for L1), `parse()` |
| `include/hl7core/text.hpp` (header-only) | allocation-free `for_each_repetition/component/subcomponent`, `unescape()`, `for_each_number()` |
| `include/hl7core/corpus.hpp`, `src/corpus.cpp` | `RecordSplitter`: canonical record split (bench/SPEC.md) over a buffer or an mmap'd file, counts by separator type, trailing partial record kept (REQ-016) |
| `core/tests/message_test.cpp`, `text_test.cpp`, `corpus_test.cpp`, `fuzz_test.cpp` | Catch2 tests (below) |
| `bench/runners/hl7core/hl7core_runner.cpp`, `bench/runners/cpp/harness.hpp` | runner and shared harness; manifest entry `hl7core` |

Batch API for REQ-015: `parse_batch(span<sv>, Message&, F on_ok, G on_error)` calls back per message; an error yields a
quarantine record (index, offset, length, Status) that points into the caller's buffer, and later messages still parse.

## Tests (ctest names equal Catch2 TEST_CASE names so `frugal test` selects them)
- Separators and MSH: default and custom encoding characters (`#*~\&`), truncated MSH, BOM, MLLP framing, not-MSH with the
  error position (REQ-013, REQ-010).
- L1 round trip (REQ-014): `emit()` rebuilt from the index equals the input for the synthetic fixtures from
  `tests/fixtures` and `bench/gen_corpus.py` output, including empty segments, CR, LF and CRLF terminators, trailing
  terminators.
- Escapes and numbers: each escape sequence, unknown sequences, invalid hex; number parsing against `from_chars` on a
  large seeded set (integers, decimals, exponents, signs, empties, junk) so the fast path never disagrees.
- Corpus reader (REQ-016): LF LF, CRLF CRLF, mixed, longer runs, junk pieces, partial trailing record, empty file, counts by
  separator type.
- Errors and batches (REQ-015): corpus with malformed messages mid-stream yields every good message.
- No leakage (new REQ-036): a canary string present in the input never appears in a `Status`, its formatted text, or a
  quarantine record's metadata, under valid, malformed and fuzzed input.
- Fuzz and property tests (ISS-006): no libFuzzer here (g++ only), so a seeded deterministic mutator (bit flips, truncation,
  splice, delimiter insertion, random separators) over thousands of messages under ASan/UBSan, asserting no crash, index
  invariants (offsets monotone and inside the buffer, field counts consistent), and `emit()` equal to the input whenever
  parsing succeeds. Iteration counts are test parameters.
- Existing suites stay green: ctest (38), binding pytest (14), `tests/test_bench_conformance.py` with the new runner built.

## Benchmark and acceptance (REQ-034)
1. Build the runner under the Release preset (add a `release` preset) and register it in `bench/runners/manifest.json`.
2. Run `bench/run_bench.py` on `bench/corpus` (synthetic, regenerate with `bench/gen_corpus.py` if absent) for tokenize and
   extract at 1 thread and at the machine's core count; summarize with `--synthetic` into `docs/BENCHMARKS.md`.
3. Compare per class against hl7lite and the best third party: at least 5x (4x waveform) and at least 2x; peak RSS at least
   3x lower on waveform. If a bar is missed, profile (perf is available in WSL? otherwise gprof or manual timers), fix the
   hot spot, and re-measure; two optimization rounds, then report the gap and revisit the design with you (REQ-034's own
   wording) rather than lowering the bar.
4. Real data stays yours: I add the exact commands (`--plan`, run, `summarize.py`) and the expected comparison to
   `docs/BENCHMARKS_REALDATA.md` as a section to fill, and I never touch the PHI corpus.

## Items (register with frugal-capture after approval; proposed, `--by claude-code:sonnet-5-5`, you approve at the prompt)
Reused: ISS-006, REQ-010, REQ-013, REQ-014, REQ-015, REQ-016, REQ-034, DES-006, CON-003, CON-006, CON-007, CON-009.
New, one `part_of` each: DES "Message index: flat offset arrays reused per thread, terminator runs preserved, MSH
numbering rule" (implements REQ-013 and REQ-014, part_of CAP-001); DES "Lazy components, on-demand escape decoding,
numeric decode with exact fast path and from_chars fallback" (implements REQ-034, part_of CAP-001); REQ-036 "Errors and
quarantine metadata carry codes and positions, never input bytes" (part_of CAP-006, needs impl and test).

## Steps (one agent per step, sequential; each ends with ctest and asan green and `frugal index`)
1. **S1** `message.hpp/.cpp`, `text.hpp`, tests for separators, L1, escapes, numbers, errors, leakage.
2. **S2** `corpus.hpp/.cpp` canonical splitter and tests; `parse_batch` and quarantine; fuzz and property tests under ASan.
3. **S3** `bench/runners/cpp/harness.hpp` extraction (baseline output unchanged), `hl7core` runner, manifest entry, release
   preset, conformance tests pass for the new runner.
4. **S4** synthetic measurement against REQ-034, optimization rounds if needed, `docs/BENCHMARKS.md` regenerated.
5. **S5** frugal markers on symbols, DES/REQ edits, docs (ARCHITECTURE, DESIGN, TESTING), `frugal verify`, usage collect
   and phase label P2; commits only when you say so.

## Verification
- `cmake --preset dev && cmake --build build && ctest --test-dir build --output-on-failure`; `cmake --preset asan` and
  ctest; `pytest bindings/python/tests`; `frugal verify`; `frugal annotate check`; `frugal tree OBJ-001`.
- `python bench/run_bench.py --task tokenize extract --corpus bench/corpus/*.hl7 --out bench/results/hl7core.json`, then
  `python bench/summarize.py` and compare the table against REQ-034's bounds.
- Negative checks: an input with the canary in every field never leaks into any error value; a message with `MSH|^~` returns
  an error value; a corrupt message in the middle of a corpus does not stop the batch.

## Risks
- mixed `extract` is tight (bar about 62 percent of the split baseline's speed on real data): the number fast path is
  the lever, and the plan allows two measured optimization rounds before reporting a gap.
- Refactoring the working baseline runner into a shared harness could change its output; guarded by a before/after
  report diff and the existing conformance tests.
- `from_chars` for double needs GCC 11 or later (here 13.3); the fast path removes most calls anyway.
- File offsets are `uint32_t`: messages over 4 GiB return a too-large error value (the corpus splitter hands out records,
  not whole files).
