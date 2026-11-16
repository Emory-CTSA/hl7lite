# ISS-302: Buffer type with detach/adopt for column storage — plan only, owner decisions needed

Draft 2026-11-16 (overnight rule, .frugal/plans/step5-refactor.md). Not implemented: the recorded design (owner 2026-11-08, ISS-237
body) has two parts that conflict or lost their caller after ISS-237; questions below.

## Recorded design (owner 2026-11-08)
Replace std::vector in Column (validity, data, offsets) with a small Buffer: pointer/size/capacity, 64-byte aligned allocation, realloc
growth, append(p, n) and grow_uninit(n) without zero-fill, detach/adopt so take() can hand buffers out and a pool can recycle them.
C ABI unaffected (pointer + size views). Owner 2026-11-15 (D1): ISS-237 recycles whole column tables through a pool; Buffer is its own
item, measured on its own under G-keep.

## State after ISS-237 / ISS-236
- `BufVec<T>` = std::vector with `DefaultInitAllocator` (no zero-fill on resize: ISS-236 already gives grow_uninit's effect).
- `BatchPool` recycles whole tables with capacity: after warm-up a stream's columns do not grow, so realloc growth rarely runs.
- Column members are used through the vector interface in batch.cpp (73 uses), batch_runs.cpp (22), batch_pool.cpp (4), batch.hpp (3),
  session.cpp (2). Because `BufVec` is an alias, a Buffer class with the used vector subset (size, capacity, data, resize, reserve,
  clear, push_back, insert(end, p, p+n), operator[], begin/end, back, shrink?) replaces it with no edit to session.cpp/bed_rows.cpp.

## Conflicts that need a decision
1. 64-byte alignment vs realloc growth: glibc `realloc` keeps only 16-byte alignment (mmap'd large blocks: page + 16), so a realloc'd
   buffer is not 64-aligned; keeping 64 means aligned_alloc + memcpy on growth (what std::vector does today, minus nothing).
   Options: (a) 64-aligned, copy on growth; (b) realloc, 16-aligned (malloc's guarantee; AVX2 loads in core are unaligned anyway);
   (c) own mmap/mremap for buffers above a page threshold derived from the page size, 64-aligned below it.
2. detach/adopt: after ISS-237 no caller needs them (take() hands whole batches out; the pool recycles whole tables; the C ABI and
   Python view batch memory in place). Building them now is unused API (AGENTS: don't overbuild).
3. Expected gain: growth is rare with the pool; vector's zero-fill is already gone (ISS-236). The G-keep target (-1% outside the
   spread) is unlikely to be met unless growth or alignment shows in a profile.

## Proposed design (if kept)
`core/include/hl7core/buffer.hpp` (new): `template <class T> class Buffer` (trivially copyable T), the vector subset above, growth
(b) by realloc or (a) by aligned copy per Q1, copy constructor/assignment deep-copying (RecordBatch copies), move noexcept;
`BufVec<T>` becomes `Buffer<T>`; `DefaultInitAllocator` removed. Edit scope: `core/include/hl7core/buffer.hpp`,
`core/include/hl7core/batch.hpp`, `core/src/batch.cpp`, `core/src/batch_runs.cpp`, `core/src/batch_pool.cpp` (only if a call is
outside the subset), tests `core/tests/buffer_test.cpp` (new: growth keeps contents, alignment per Q1, copy/move, insert, resize
without zero-fill visible only under the documented contract), `core/tests/CMakeLists.txt`. ASan: container-overflow annotations of
std::vector are lost; poison [size, capacity) with ASAN_POISON_MEMORY_REGION in sanitizer builds (as batch_pool does).
Gates: G-keep against the commit before it, both engines (pstat.py rows, best of 9: column storage is on the hot path (owner 2026-11-16); target -1% outside the spread, no row +0.5%
with changed instructions); builds; frugal test (full); tools/test_matrix.sh (all presets); canons byte-identical.

## Owner questions (with recommendations)
Q1 Alignment vs realloc: (a), (b) or (c)? [recommend (b): realloc growth, malloc alignment; the kernels use unaligned loads, and
nothing in the C ABI promises 64]
Q2 detach/adopt: leave out until a caller exists (e.g. Arrow C data export) [recommend leave out]
Q3 Measure first: a perf profile of the pstat rows for the time in vector growth (memmove, _M_realloc_insert/_M_default_append,
malloc/free from Column) decides whether ISS-302 can reach -1%; if under 1% retire ISS-302 [recommend measure, then decide]

## Trace map
ISS-302 > REQ-034; follows ISS-237 (D1), ISS-236; API_REVIEW_2026-11-14 stage 8.

## Owner decisions 2026-11-16
Q3 first: profile the pstat rows for time in column-buffer growth (memmove, vector realloc/append paths, malloc/free from Column).
Under 1%: retire ISS-302. Otherwise Q1 (b) realloc growth with malloc alignment, Q2 leave detach/adopt out.
