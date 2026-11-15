# ISS-237 batch reuse (#1) and runs on empty batches with capacity (#2)

Planner draft 2026-11-15 at f2ba7a7 (read-only); owner review pending. Part of the step 5 optimization round
(.frugal/plans/step5-refactor.md: path 1+2, then 3 and 6; gate new >= 0.95 x old).

## Findings
1. `tools/pstat.py`: `taskset -c 7` (:29) and load < 2.0 (:23) are hardware literals; no old-engine rows; mean of `perf stat -r N` in an
   A-then-B block, not best-of-N interleaved; temp dir leaks; runs at import (untestable).
2. `open_run` zeroes validity and fixed-width data to capacity (`core/src/batch_runs.cpp`:20-24, 40): with reuse, capacity is the stream's
   high-water mark, so a 1-row message pays the peak; G-keep on mixed g1 must catch it.

## #1 ISS-237: reuse whole column tables through a per-builder pool
- The pool keeps a freed batch's `std::vector<Column>` (validity, data, offsets, children, with capacity); reuse resets lengths (offsets
  back to {0}, rows_ and run_token_ 0) with no allocation and no make_column. Also removes `fresh()`'s construction cost from take().
- Return only when the owner is destroyed: `RecordBatch` gains `std::shared_ptr<BatchPool> home_`, `std::uint32_t slot_`; `~RecordBatch`
  and move-assignment over a linked batch give cols_ back; a move transfers the link; a copy does not carry it. C ABI: hl7c_batch_free;
  Python: numpy view base -> hl7py::Batch -> hl7c_batch_free; Arrow py_buffer keeps the ndarray. No binding change.
- One slot per output (bed kinds, then 4 fixed), at most one spare per slot at the capacity it had (keep the larger). Bound: one spare set
  the size of the largest batch set handed out (derived from the stream). Miss: construct + reserve_like as today.
- take() in both builders via one helper: (Session) trim_runs; o = move(out_); out_ batches = pool.make(slot, kind, &o.batch).
- Threads: a batch may be freed on any thread, before or after its builder; BatchPool has a mutex; give() is noexcept and allocates nothing;
  builder destructor close()s the pool (spares freed; later gives just free).
- ASan: poison spare storage in the pool, unpoison on reuse (check _GLIBCXX_SANITIZE_VECTOR in the asan presets).
- ABI: none (comment in hl7core_c.h); C++ RecordBatch grows 24 bytes and gets user-declared dtor/move/copy.
Edit scope: `core/include/hl7core/batch.hpp`, `core/src/batch_pool.hpp` (new), `core/src/batch_pool.cpp` (new; own TU for inlining),
`core/CMakeLists.txt`, `core/src/session.cpp`, `core/include/hl7core/bed_rows.hpp`, `core/src/bed_rows.cpp`,
`core/include/hl7core/hl7core_c.h` (comment), tests `core/tests/bed_rows_test.cpp`, `core/tests/capi_test.cpp`,
`tests/hl7core_py/test_session.py`, `tests/hl7core_py/test_threading.py`.
Tests (verifies ISS-237): reuse happens (take3 data pointer == take1's after take1 dropped); kept take1 byte-identical over 5 cycles;
outputs outlive the builder; results equal with and without reuse (canon); C: kept batch spans memcmp-equal over 5 take/free cycles,
session freed before batches (ASan), batches freed on another thread (TSan); Python: kept numpy views and zero-copy Arrow table equal a copy
made at take time; Outputs dropped on another thread.
Gates: G-keep (target g1 per engine -1% outside spread, no row +0.5%, canons byte-identical); malloc/free under 10% of g1 cycles in both
engines. Expected: g1 vitals ~60k -> 22-30k cycles/msg, mixed ~77k -> 32-42k (2-2.7x, both engines); g100 ~-0.3k; new/old g1 ratio
falls toward ~0.85 until #2. Size ~150 core + ~200 test lines.

## #2: open runs on an empty batch whose run columns have room
`set_view(b.rows() != 0 || runs_fit(b, nrows))` (`core/src/extract.cpp`:1942); `RecordBatch::run_capacity(c) const` = rows the capacities
hold from length (varlen offsets.capacity()-1-length; fixed data.capacity()/w - length; nullable min with validity.capacity()*8 - length).
Byte-identical results (run and append paths already have equality tests). Contract: a single store into a reserved batch leaves runs open
(ISS-273 already allows it from the second call); C ABI/Python use logical lengths.
Edit scope: `core/include/hl7core/batch.hpp`, `core/src/batch_runs.cpp`, `core/src/extract.cpp`, `core/include/hl7core/extract.hpp`, tests
`core/tests/batch_test.cpp`, `core/tests/extract_test.cpp`, `core/tests/capi_test.cpp`.
Gate: G-keep on new g1 (target -1.5k to -3k cycles/msg); watch new g100 and bed g100. Size ~20 core + ~80 test lines.

## pstat.py fix (bug)
main(); core = highest CPU in os.sched_getaffinity(0); load threshold = a fraction of the allowed CPUs; old g1/g100 rows; -r 1 alternating
A/B, min and spread; remove the temp dir. Scope `tools/pstat.py`, `tests/test_tools_pstat.py` (new).

## Owner decisions
D1 whole column tables via a pool, instead of the 2026-11-08 Buffer type with detach/adopt [whole tables; Buffer type a separate item].
D2 pool bound: one spare per output at high-water capacity [yes].
D3 #2 for every PlanExtractor caller, not only Session [every caller].
D4 ASan poisoning of spare buffers [yes].
D5 pstat load threshold 25% of allowed CPUs; add best-of-N and old rows now [yes].
D6 apply #1 to BedRowBuilder too (C ABI and Python run on it; fair comparison) [yes].

## Trace map
#1: ISS-237 > REQ-034 > CAP-001 > OBJ-001. #2 and pstat: ISS-202 > REQ-068 > CAP-001 > OBJ-001. Related: ISS-154, ISS-236, ISS-273/274,
ISS-298, DES-013, DES-014.

## Owner answers (2026-11-15)
D1 whole tables via the pool (Buffer type a separate item); D2, D4 yes; D3, D6 yes (all PlanExtractor callers; BedRowBuilder too);
D5 25% of allowed CPUs, best-of-9 interleaved, old rows. Plan approved; order: pstat fix, #1, #2, each committed when green and kept
only under G-keep.
