# ISS-409/ISS-421 framing-out plan (planner 2026-11-19; owner answers pending)

Lead note: the planner's AGENTS.md stale-path finding is wrong (S8 already updated it).

I've finished the ISS-409 + ISS-421 plan (branch phase-d at 3cd6768). It was read-only: nothing was edited, built or run. Two things need you before work starts: CON-010 conflicts with keeping `hl7c_split_buffer` working until ABI 8 (Q1), and AGENTS.md has stale paths (issue 3).

# Plan: move buffer splitting and MLLP framing out of libhl7core (ISS-409 D9, ISS-421 I13)

## Issues found while planning

1. **CON-010 conflicts with keeping `hl7c_split_buffer` alive.** CON-010 says "no logic in cabi/; cabi sources include only hl7core_c.h and core public headers". Once splitting leaves core, any ABI 7 implementation breaks that rule, either through byte logic in cabi or through an include from tools/io. It needs a time-limited exception from you (Q1).
2. **The planned header edit would fail `abi_surface`.** `eval/tests/core/abi_surface_test.cpp` (lines 149-207) reads the header text:
   - Every object-like `#define` becomes an entry. A new `#define HL7C_DEPRECATED ...` with no arguments therefore changes the surface.
   - The function signature is captured from `HL7C_API` up to `;`. An attribute placed after `HL7C_API` changes the recorded return type.
   - What passes unchanged: a function-like macro, `HL7C_DEPRECATED(msg)`, placed before `HL7C_API`.
   - Also, `[[deprecated]]` is not valid C before C23. The macro has to pick `[[deprecated(msg)]]` for C++/C23, `__attribute__((deprecated(msg)))` for GCC/Clang C, and `__declspec(deprecated(msg))` for MSVC.
3. **AGENTS.md has stale paths.** The "hl7lite rules" cite `tools/test_matrix.sh`, `tools/slow_tests.cmd`, `tools/bench_tests.cmd` and `tools/packaging_test.cmd`. These files are in `eval/perf/`. The fix is to edit those four paths in `AGENTS.md` (your section).
4. **`HL7CORE_WERROR` is ON only in the `test-avx2` preset** (`build/avx2`). Deprecation warnings from a missed caller show up only there.

## Items involved
- Served: ISS-409 (D9) and ISS-421 (I13, `depends_on` ISS-409), both under ISS-391 > OBJ-001. This reverses ISS-309 (R17, framing into core) for splitting.
- These move with the code and will go suspect, so re-check and `frugal req baseline` them: REQ-016, DES-032, DES-051, ISS-307, ISS-309, ISS-132.
- Constraints touched: CON-010 (Q1) and CON-011 (the Python extensions include only `.h` headers; `bench_py_c_only` enforces it for `bench.cpp`).
- Related: ISS-390 (nanobind rewrite: the design keeps `_testing` a C-only client) and the ABI 8 bundle (removes `hl7c_split_buffer`).
- New markers:
  - `frugal: ISS-409` on `split_buffer`/`SplitStats`, `hl7io_split_buffer`, the ABI 7 split body, the deprecation macro, and the Python `split_buffer`/`add_buffer` helpers.
  - `frugal: ISS-421` on the MSH scan and on the code that writes spans into the caller's arrays.
  - Tests: `frugal: verifies ISS-409` and `frugal: verifies ISS-421`.
  - The existing markers (ISS-307, DES-051, DES-032, REQ-016, ISS-309, ISS-132) move with their symbols.

## 1. Target location, names and API

| What | Today | After |
|---|---|---|
| C++ header | `core/parse/framing/include/hl7core/parse/framing/framing.hpp` | `tools/io/include/hl7core/io/split.hpp` (git mv + edit) |
| C++ source | `core/parse/framing/framing.cpp` (in `hl7core`) | `tools/io/split.cpp` |
| C header | none | `tools/io/include/hl7core/io/split.h` (new; does not depend on `hl7core_c.h`) |
| CMake | part of `hl7core` | new static `hl7core_split` in `tools/io/CMakeLists.txt`, PIC, `PUBLIC hl7core` (for `kernels/simd.hpp`, `HL7CORE_HAVE_AVX2` and `HL7CORE_FORCE_SCALAR`). Configured under the same condition as `hl7core_io` (PROFILE_TOOL, TESTS, BENCH or MICROBENCH). The wheel build (TESTS and BENCH off) never compiles it. |
| Namespace | `hl7core` | `hl7core`, as `MappedFile` already does, so callers only change the include and the link |

**C++ API (`split.hpp`):**
- Unchanged: `RecordSplitter`, `SeparatorCounts`, `detail::find_boundary<T>` and `kBoundaryTiers`.
- `struct SplitStats { std::int64_t ignored_bytes = 0; std::int64_t unterminated_frames = 0; };`
- `enum class SplitMode : std::int32_t { automatic, blank, mllp, msh }`: values tied to `HL7IO_SPLIT_*` by a `static_assert` in `split.cpp`.
- `bool split_buffer(std::string_view buf, SplitMode mode, std::vector<std::pair<std::int64_t, std::int64_t>>& spans, SplitStats* stats = nullptr);`: today's signature plus an optional `stats`.

**C API (`split.h`):**
- `HL7IO_SPLIT_AUTO 0`, `_BLANK 1`, `_MLLP 2`, `_MSH 3`
- `typedef struct hl7io_split_stats { int64_t ignored_bytes; int64_t unterminated_frames; } hl7io_split_stats;`
- `int32_t hl7io_split_buffer(const char* buf, int64_t len, int32_t mode, int64_t* offsets, int64_t* lengths, int64_t cap, int64_t* n, hl7io_split_stats* stats);`
  - Returns 0 ok, 1 bad argument, 2 unknown mode.
  - Writes up to `cap` spans straight into the caller's arrays and counts the rest in `*n` (I13).
  - `stats` may be NULL.
- The `hl7io_` prefix keeps it out of the `hl7c_*` export map. The prefix is your call (Q6).

**Inside `split.cpp`:** one internal scan template that takes an "emit" step. The vector API appends; the C API writes into the arrays below `cap` and counts above it. So there is one scan and no temporary vector.

**D9 (MLLP mode):**
- A frame starts at 0x0B and ends at the first 0x1C, the next 0x0B, or the end of the buffer. One 0x0D after 0x1C is consumed.
- A frame that does not end at 0x1C adds 1 to `unterminated_frames`.
- Bytes outside frames add to `ignored_bytes`. Which bytes count is open (Q3).
- Auto mode is unchanged (Q4).

**I13 (MSH mode):** find line ends with memchr (one cursor for the next CR and one for the next LF, merged), then test for "MSH" only at the start of the buffer and after a line end. Output must equal the current per-byte loop.

**`hl7c_split_buffer` during ABI 7** (libhl7core must not contain splitting):

| Option | How | For | Against |
|---|---|---|---|
| **A: link the helper** | `split.cpp` compiled into `hl7core_c` and `hl7core_c_shared` as an OBJECT library (a static lib would have to join the install export set). The forwarder lives in a non-lint file, or the lint's PUBLIC list gains `tools/io/include`. | One implementation; D9 also reaches the C ABI | `tools/io` must then be configured in every build, including the wheel, and the staged sdist in `eval/tests/python/packaging/clean_install_test.py` must copy `tools/io` (a packaging change, reverted at ABI 8). Needs a CON-010 exception. Changes ABI 7 behaviour on malformed MLLP. |
| **B: frozen private copy (recommended)** | New `cabi/src/split_abi7.cpp`: today's `split_buffer` + `RecordSplitter` logic, scalar boundary search only (about 90 lines, same results as the AVX2 tier by the tier tests), plus the `hl7c_split_buffer` body moved out of `c_api.cpp`. Compiled into both cabi targets. | No build or packaging change. ABI 7 behaviour stays exactly as it is, so the abi7 compat client and the capi pins are untouched. Deleted at ABI 8 with one file and one CMake line. `c_api.cpp` stays lint-clean (the lint scans only `c_api.cpp`). | About 90 duplicated lines for one ABI version. Needs a CON-010 exception scoped "until ABI 8, ISS-409". |
| C: call the deprecated function from tests until ABI 8 | — | — | Doesn't solve where the implementation lives |

Recommendation: **B**. Option A spreads tools/ into the shipped build to serve a deprecated function whose only remaining callers are tests.

**How Python test code reaches splitting:**

| Option | For | Against |
|---|---|---|
| **P1: extend the existing `hl7core._testing`** (`bindings/python/src/testing.cpp`, test-only, not in the wheel) with `split_buffer(buffer, split="auto")`. It binds `hl7io_split_buffer` (C header only, so CON-011 holds and the nanobind port is mechanical). The numpy arrays are allocated at `len/256+1` and passed as `offsets`/`lengths`; one resize and second call only on overflow. (recommended) | Module already exists; one Python call; spans written straight into numpy memory | Rare second scan on overflow; tests only, and I13 speed is not gated |
| P2: keep `_core.split_buffer` on the deprecated call until ABI 8 | No new code | Contradicts "the wheel loses them" |
| P3: new pybind/nanobind module under eval/ | — | A second test module with no reason over `_testing` |
| P4: pure-Python split | — | Diverges from C++ |

**`hl7core_testing` (`eval/tests/support/python/hl7core_testing`):**
- `split_buffer(buf, split="auto") -> (off, ln)`
- `add_buffer(session, buf, *, split="auto") -> Report`: encodes str to UTF-8, splits, calls `session.add_list([data[o:o+n] ...], off)`, then `session.report()`. Uses only the public API, so it survives ISS-390.
- `split_messages` and `read_hl7_file` move onto these.
- Mode names are mapped locally; an unknown name raises `ValueError` as today.

## 2. Callers

| File | Today | After |
|---|---|---|
| `core/CMakeLists.txt` | `parse/framing/framing.cpp` in `hl7core`; `parse/framing/include` in the module dirs (installed) | Both removed; installed headers lose `parse/framing/framing.hpp` |
| `cabi/src/c_api.cpp` | includes `framing.hpp`; `hl7c_split_buffer` (608-628); SplitMode static_asserts (178-179) | include, body and those asserts removed. `kSplitNames` and its assert (174-175) stay. (Option B) |
| `cabi/src/split_abi7.cpp` (new), `cabi/CMakeLists.txt` | — | Frozen ABI 7 split plus `hl7c_split_buffer`, in both `hl7core_c` and `hl7core_c_shared` |
| `cabi/include/hl7core/cabi/hl7core_c.h` | plain declaration; comment "(corpus.hpp RecordSplitter)" | `HL7C_DEPRECATED(msg)` function-like macro before `HL7C_API`; comment fixed (closes the TODO.md 17-18 item); HL7C_SPLIT_* comment says "deprecated, removed in ABI 8" |
| `tools/io/CMakeLists.txt` | `hl7core_io` | + `hl7core_split` |
| `tools/io/include/hl7core/io/mapped_file.hpp` | line-1 comment names framing.hpp | names split.hpp |
| `eval/benches/c/src/scan.cpp` (+ `eval/benches/c/CMakeLists.txt`, `scan_c.h` comment) | `hl7c_scan_buffer` calls `hl7c_split_buffer` twice | one `hl7core::split_buffer` call; `hl7core_bench_c` links `hl7core_split` PUBLIC; split values are `HL7IO_SPLIT_*` |
| `eval/benches/c/tests/scan_test.cpp` | `hl7c_split_buffer` at 66-68 | `hl7core::split_buffer` |
| `bindings/python/src/bench.cpp` | `split_mode` maps to `HL7C_SPLIT_*` | `#include "hl7core/io/split.h"`, maps to `HL7IO_SPLIT_*` (a `.h`, so `bench_py_c_only` passes) |
| `bindings/python/src/bindings.cpp` | `split_mode`, `split_spans` (196-217), `m.def("split_buffer")` (538-543), `.def("add_buffer")` (621-642); `split_names` (522) | all removed; `split_names` per Q5 |
| `bindings/python/hl7core/session.py` | `add_buffer` (184-189); mentions at 7 and 32 | removed |
| `bindings/python/src/testing.cpp`, `bindings/python/CMakeLists.txt` | `fixture_batch` | + `split_buffer`; `_testing` links `hl7core_split` |
| `eval/tests/support/python/hl7core_testing/files.py`, `__init__.py` | `_core.split_buffer`, `Session.add_buffer` | `_testing.split_buffer`, the local `add_buffer`; export `split_buffer` and `add_buffer` |
| `eval/benches/runners/hl7core/hl7core_runner.cpp` (+ `eval/benches/runners/hl7core/CMakeLists.txt`) | `File::records` uses `RecordSplitter` | include `hl7core/io/split.hpp`; link `hl7core_split`; code unchanged |
| `eval/stats/digit_stats.cpp`, `eval/stats/CMakeLists.txt` | `RecordSplitter` | include + link |
| `eval/benches/micro/{simd_bench,kernel_bench,dispatch_bench}.cpp` | `RecordSplitter`, `detail::find_boundary` | include; `core/CMakeLists.txt` links `hl7core_split` to `hl7core_simd_bench`, `hl7core_kernel_bench`, `hl7core_dispatch_bench` |
| `eval/tests/core/{corpus_test,message_test,perf_hash_test,number_digest}.cpp`, `test_util.hpp`, `eval/tests/core/CMakeLists.txt` | framing.hpp | split.hpp; `hl7core_tests`, `hl7core_cabi_tests` and `number_digest` link `hl7core_split` |
| `eval/tests/core/capi_test.cpp` | `hl7c_split_buffer` at 562/566, 905-927, 1160, 1209 | 562/1160/1209 switch to `hl7core::split_buffer`. The 905 case stays as the one intended deprecated caller, inside `#pragma GCC diagnostic push/ignored "-Wdeprecated-declarations"/pop`. |
| `eval/tests/core/compat/abi*/compat_client.c` | pinned headers | unchanged |
| `eval/tests/bindings/python/test_abi.py` | `test_split_buffer_spans_match_core_per_mode` (74-96); `split_names` (17) | test moves to `eval/tests/python/hl7core_py/test_testing.py` on `hl7core_testing.split_buffer`; line 17 per Q5 |
| `eval/tests/python/hl7core_py/test_session.py` | `add_buffer` tests at 197, 312-326, 344-361; `_core.split_buffer` | use `hl7core_testing.add_buffer` / `split_buffer` (or move to `test_testing.py`) |
| `eval/benches/glue/c_ref.c`, `cffi_glue.py` | `hl7c_split_buffer` BLANK (own CMake, out of tree, no -Werror) | unchanged until ABI 8; c_ref warns (Q7) |
| `.frugal/impact.json` | `tools/io/*` in "core" | add `tools/io/split.cpp`, `split.hpp`, `split.h` to core; `cabi/src/split_abi7.cpp` to cabi srcs |

## 3. Commits (each: `frugal index`, `frugal annotate check`)

**C1. Move with no behaviour change (ISS-409).**
- Scope: `core/parse/framing/framing.cpp`, `core/parse/framing/include/hl7core/parse/framing/framing.hpp` → `tools/io/split.cpp`, `tools/io/include/hl7core/io/split.hpp`; `tools/io/CMakeLists.txt`, `tools/io/include/hl7core/io/mapped_file.hpp`, `core/CMakeLists.txt`, `cabi/CMakeLists.txt`, `cabi/src/c_api.cpp`, `cabi/src/split_abi7.cpp`, `eval/benches/c/CMakeLists.txt`, `eval/benches/c/src/scan.cpp`, `eval/benches/c/include/hl7core/eval/benches/c/scan_c.h`, `eval/benches/c/tests/scan_test.cpp`, `eval/benches/runners/hl7core/hl7core_runner.cpp`, `eval/benches/runners/hl7core/CMakeLists.txt`, `eval/stats/digit_stats.cpp`, `eval/stats/CMakeLists.txt`, `eval/benches/micro/simd_bench.cpp`, `eval/benches/micro/kernel_bench.cpp`, `eval/benches/micro/dispatch_bench.cpp`, `eval/tests/core/CMakeLists.txt`, `eval/tests/core/corpus_test.cpp`, `eval/tests/core/message_test.cpp`, `eval/tests/core/perf_hash_test.cpp`, `eval/tests/core/number_digest.cpp`, `eval/tests/core/test_util.hpp`, `eval/tests/core/capi_test.cpp`, `.frugal/impact.json`
- Gates:
  - `frugal test --all` (CMake is class "all")
  - `abi_surface`, `abi_surface_shared` and `abi_compat_*` green with no snapshot regen
  - `test_cabi_wrapper`
  - bench tests (`pytest -m bench`)
  - dev preset `core:kernel_bench_check` and `core:simd_bench_time_smoke`
  - packaging (installed headers change)
  - `nm -C` on libhl7core shows no `RecordSplitter`, `split_buffer` or `find_boundary`
  - `objdump` of `RecordSplitter::next` before and after: if identical, no instruction screen; if it differs, run the screen

**C2. D9 resync and counters, plus the C API (ISS-409).**
- Scope: `tools/io/split.cpp`, `tools/io/include/hl7core/io/split.hpp`, `tools/io/include/hl7core/io/split.h`, `eval/tests/core/corpus_test.cpp`
- Tests (corpus_test, `verifies ISS-409`):
  - an MLLP buffer with a missing end block gives 2 messages and `unterminated_frames == 1`
  - out-of-frame junk counted in `ignored_bytes`
  - existing line 328 (one unterminated frame to the end) gives 1 message and 1 unterminated
  - NULL stats
  - C API: count-then-fill, cap < n, bad argument 1, unknown mode 2
- Gate: `frugal test` (narrow core).

**C3. I13 (ISS-421).**
- Scope: `tools/io/split.cpp`, `eval/tests/core/corpus_test.cpp`
- Test (`verifies ISS-421`): MSH mode equals the old per-byte algorithm, kept in the test as a reference like `RefSplitter`, on seeded random CR/LF/"MSH" soups, including CR-only, LF-only, mixed, "MSH" at offset 0 and at the end, and buffers under 3 bytes. Speed is not gated.
- Gate: `frugal test` (narrow).

**C4. Python move (ISS-409).**
- Scope: `bindings/python/src/bindings.cpp`, `bindings/python/hl7core/session.py`, `bindings/python/src/testing.cpp`, `bindings/python/src/bench.cpp`, `bindings/python/CMakeLists.txt`, `eval/tests/support/python/hl7core_testing/files.py`, `eval/tests/support/python/hl7core_testing/__init__.py`, `eval/tests/bindings/python/test_abi.py`, `eval/tests/python/hl7core_py/test_session.py`, `eval/tests/python/hl7core_py/test_testing.py`, `docs/MIGRATION.md`, `docs/HL7CORE_PY.md`
- Tests: the moved split/add_buffer tests; a guard that `hc.Session` has no `add_buffer` and `_core` has no `split_buffer` (proposed; your call).
- Gates: `frugal test --all`; packaging (`bindings/python/CMakeLists.txt` edit; the wheel's surface changes); bench tests (`_bench` changed); `bench_py_c_only`.

**C5. Deprecation (ISS-409).**
- Scope: `cabi/include/hl7core/cabi/hl7core_c.h`, `eval/tests/core/capi_test.cpp`, `docs/ABI_CHANGES.md`, `TODO.md`
- Gates:
  - `abi_surface`, `abi_surface_shared` and `abi_compat_*` green with no regen (this proves the macro form)
  - build the `test-avx2` preset (`build/avx2`, -Werror) so every in-tree caller is shown to be gone or pragma'd
  - `frugal test`
  - then the stage-end `eval/perf/test_matrix.sh stage` once
- `c_api.cpp` is untouched here.

**C6. Docs (may fold into C4/C5).**
- Scope: `docs/TESTING.md` (corpus_test now covers `hl7core_split`; the `hl7core_testing` split/add_buffer helpers), `docs/ARCHITECTURE.md` (if it lists the framing module), `docs/SIMD_BASELINE.md` (optional: framing.cpp path at 1117)
- Gate: none (doc only).

Order: C1 before everything. C2 before C3 (I13 depends on D9). C4 needs C2 (the C API). C5 last, after every in-tree caller is migrated.

## 4. Risks and open questions

**Risks**
- A missed caller breaks the `test-avx2` -Werror build. Mitigation: C5 gate plus a whole-repo search for `hl7c_split_buffer`.
- Header form: any other macro form changes the abi_surface (issue 2). C5 proves it.
- `hl7core_testing.add_buffer` goes through `add_list`:
  - the warning label becomes "add_list"
  - str input becomes bytes slices (a copy, tests only)
  - the Report is the same
  - test_session line 197 (≤ 1 warning) still holds. Check the row/offset parity test at 344-361.
- `RecordSplitter` now builds in another library. Same TU and global `-march`; the objdump check in C1 confirms no codegen change (DES-032 numbers).
- D9 changes `hl7c_scan_buffer` (bench_c) results only for malformed MLLP. The bench corpora are blank/msh.
- Six items go suspect after C1 and need re-check and baseline.
- D10's `kJump` literal leaves core with framing; the D10 task list no longer covers it.

**Open questions**

| # | Question | Options | Recommendation |
|---|---|---|---|
| Q1 | ABI 7 `hl7c_split_buffer` implementation and CON-010 | A link helper / B frozen copy in `cabi/src/split_abi7.cpp` | B, plus a CON-010 note "exception until ABI 8 (ISS-409)" |
| Q2 | Python access | P1 `_testing` binding of the C API / P2 deprecated call / P3 new module | P1 |
| Q3 | What `ignored_bytes` counts | every out-of-frame byte / every byte except CR/LF / except whitespace | every byte except CR and LF (line breaks between frames are normal in files; the 0x0D trailer is CR) |
| Q4 | Auto mode on a stray 0x0B | keep "any 0x0B → MLLP" (the counters expose it) / MLLP only if the first non-whitespace byte is 0x0B | keep (as decided); tightening is a separate change |
| Q5 | `_core.split_names` and `HL7C_ENUM_SPLIT`/`HL7C_SPLIT_*` | remove `split_names` from the wheel now and the enum/defines at ABI 8 / keep both | remove `split_names` with `split_buffer` now; list `HL7C_ENUM_SPLIT` and `HL7C_SPLIT_*` in the ABI 8 bundle |
| Q6 | C names | `hl7io_split_buffer`/`HL7IO_SPLIT_*` / `hl7split_*` | `hl7io_` (beside `hl7core/io`) |
| Q7 | Glue prototype (`c_ref.c`, `cffi_glue.py`) | migrate now (add `split.cpp` to the glue .so and export `hl7io_*`) / migrate at ABI 8 | at ABI 8 (out-of-tree prototype; one warning until then) |
| Q8 | Python split stats | return a 3-tuple with stats / C++ tests only | C++ tests only; add to Python on request |
| Q9 | Guard that core holds no splitting | a pytest that `core/` has no `RecordSplitter`/`split_buffer` / none | optional; your call |

## Files
- Plan sources: `/home/tpan/src/hl7lite/.frugal/plans/review-2026-11-19-code.md`, `/home/tpan/src/hl7lite/docs/reviews/2026-11-19-code-review.md`
- Code moving out: `/home/tpan/src/hl7lite/core/parse/framing/framing.cpp`, `/home/tpan/src/hl7lite/core/parse/framing/include/hl7core/parse/framing/framing.hpp`
- C ABI: `/home/tpan/src/hl7lite/cabi/src/c_api.cpp`, `/home/tpan/src/hl7lite/cabi/include/hl7core/cabi/hl7core_c.h`
- Checks that constrain the design: `/home/tpan/src/hl7lite/eval/tests/core/abi_surface_test.cpp`, `/home/tpan/src/hl7lite/eval/tests/python/test_cabi_wrapper.py`, `/home/tpan/src/hl7lite/eval/tests/python/packaging/clean_install_test.py`
- Python: `/home/tpan/src/hl7lite/bindings/python/src/bindings.cpp`, `/home/tpan/src/hl7lite/bindings/python/src/testing.cpp`, `/home/tpan/src/hl7lite/eval/tests/support/python/hl7core_testing/files.py`

I can record this plan as items (a DES for "splitting is test/bench support in `tools/io`", the CON-010 exception, and the C1-C6 tasks under ISS-409/ISS-421) with the `frugal-capture` skill if you want.

## Owner answers 2026-11-19
Q1 frozen private copy cabi/src/split_abi7.cpp (scalar), deleted at ABI 8; CON-010 note: exception until ABI 8 (ISS-409). Q2 keep _core.split_buffer and Session.add_buffer in the wheel on the deprecated hl7c_split_buffer until ABI 8 (changes the earlier decision "move to hl7core_testing now": they move at ABI 8).
Q3 ignored_bytes = every out-of-frame byte except CR and LF. Q4 auto mode picks MLLP only when the first non-whitespace byte is 0x0B (moved helper only; the frozen ABI 7 copy keeps today's rule). Q5 _core.split_names and HL7C_ENUM_SPLIT/HL7C_SPLIT_* stay until ABI 8 (listed in the bundle). Q6 hl7io_split_buffer / HL7IO_SPLIT_*.
Q7 glue prototype migrates at ABI 8. Q8 Python gets the split stats too: since _core.split_buffer stays on the deprecated ABI 7 call (no stats), the stats come through the test-only hl7core._testing module binding hl7io_split_buffer (hl7core_testing.split_buffer returns spans + stats); at ABI 8 hl7core_testing takes over split_buffer/add_buffer. Q9 yes: pytest guard that core/ holds no RecordSplitter/split_buffer.
