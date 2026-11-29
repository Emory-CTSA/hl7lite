# Phase F plan (draft for owner review, 2026-11-29)

## Context
Phase F starts after phase E closes (owner 2026-11-26). Its queue is the "Phase F queue" row of `api-review-stages.md`
(ISS-263, ISS-276, ISS-278, ISS-279, ISS-460, REQ-047, ISS-547, ISS-551, ISS-552), plus the wheel decisions of 2026-11-29
(section 3) and one real-feed count task. Order follows the owner's priorities: dev loop, then dev work, then benchmarks last;
speed items gate on the instruction screen first and on cycles only on a quiet machine.

## 0. Phase E close (prerequisite, not phase F work)
- Before timing: ISS-551 (restart: time-fold state) and ISS-488 (re-check of the 13 suspect items); both may change code.
- Quiet-machine timing batch: gate.py reg vs f09ea83; ISS-436 A/B; ISS-415 cycles; ISS-416 store-loop row; the two pstat cycle
  flags from ISS-496 (mixed new g100, hl7-2-large store; instructions flat). Closes REQ-083.
- Then: finalise `docs/history/2026-11-21-phase-e-review-fixes.md` (TBD rows), close ISS-391 and ISS-447, tag the phase.

## 1. ADT follow-ups
- ISS-551 (TimeResolver fold state on restart) moved into phase E (owner 2026-11-29: restart support started in phase E
  finishes there); it lands before the phase E timing batch.
- **F-count** (new task) real-feed counts script for the owner (counts only, no IDs or text): A03 -> A13 delay histogram
  (< 1 h, 1-24 h, 1-3 d, > 3 d; A13 with no earlier A03), merges per day, and how long after a merge a prior ID is still named.
  Inputs to the `adt_closed_window_ns` default and to ISS-552.
- **ISS-552** merge-group LRU eviction: starts only when the owner's counts exist (blocked on F-count).

## 2. Python and packaging
- **ISS-547** free-threaded CPython: `FREE_THREADED` on the nanobind modules, audit binding statics, threading tests under TSan,
  contract "one Session per thread" documented.
- **F-wheel-tag** (decision 2026-11-29) release wheels as manylinux_2_28 x86_64, built in the pypa manylinux_2_28 image
  with cibuildwheel. Needs a container tool on the build host (podman via apt: the owner installs; not present today).
  Host-built wheels (manylinux_2_39 here) stay development-only.
- **F-wheel-abi** (decision 2026-11-29) one abi3 wheel (cp312, covers 3.12+ GIL builds) per platform; no per-version wheels.
  Free-threaded wheels (cp314t, later abi3t on 3.15) are added by ISS-547; no other per-version builds.
- **F-store-dist** (decision 2026-11-29) the store becomes its own distribution `hl7core-store` (module `hl7core_store`,
  libduckdb and libsqlite bundled by auditwheel), pinned to the same hl7core version; `hl7core[store]` requires it, so the base
  wheel stays small (today's store wheel is 22.9 MB against the plain wheel) and `pip install hl7core[store]` works. The store
  talks to `_core` only through the C ABI 10 `hl7c_adt_store` table (ABI version checked at import).
  `hl7core.store` stays as the import path (re-exports `hl7core_store` when installed, else a clear ImportError).
- ISA: wheels keep the x86-64-v3 floor (AVX2, `CMakeLists.txt` HL7CORE_MARCH default; ISS-406 refuses cleanly on older CPUs)
  until REQ-047 lands; then the floor drops to x86-64-v2 with AVX2 kernels picked at run time.
- ISS-109 (packaging follow-ups) is folded into F-wheel-tag / F-store-dist where it overlaps (sdist, clean install path).

## 3. Runtime CPU dispatch
- **REQ-047** (deferred requirement, now scheduled): one binary built without -mavx2 selects the AVX2 scan and decode kernels on
  an AVX2 CPU; forced scalar and SSE2 switches for tests; parity tests on every kernel. Needs a design item first (function
  multi-versioning was the phase C answer, R-review "x86-64-v2 baseline"). Gates: instruction screen on the AVX2 host
  (dispatch must cost nothing measurable), the matrix presets.

## 4. NTE ownership (design first)
- **ISS-460**: generate the abstract message structures per version from the spec source; an NTE annotates the group whose
  structure includes it. Design item and owner review before code; the Session column shape follows it. May wait for the
  hl7 spec update (stage 12) if the structure source is part of it.

## 5. Speed refactors (last; each: profile, instruction screen, cycles on a quiet machine)
- Order from the earlier attempts (patches in build/meas/):
  1. **ISS-263** S5-R5: profile mixed first; the 2026-11-12 premise did not hold.
  2. **ISS-278** S6: one field path for both extras modes (each mode keeps its counts, owner 2026-11-12).
  3. **ISS-276** S4: after S6 (store_text and extras unified); settle order judged by the canon.
  4. **ISS-279** S7: retire the repeat-appender family (bed_rows is gone, ISS-235); after S4/S6 remove the last users.

## Decisions for the owner before the run (batched)
1. Approve the order (1 restart, 2 packaging, 3 dispatch, 4 NTE, 5 speed) or reorder.
2. Install podman on this host (apt) for manylinux_2_28 builds, or keep release builds for later.
3. REQ-047 in phase F (as queued), with a design item first.
4. ISS-460: does it wait for the spec update (stage 12)?
5. When C ABI 10 is released (after ISS-551 at the earliest).

## Trace map
- REQ-080 > ISS-552 (eviction), blocked on F-count.
- REQ-068 (Python API) > ISS-547, F-wheel-tag, F-wheel-abi, F-store-dist (store part_of REQ-084).
- REQ-047 > design item (new, when scheduled). ISS-460 > design item (new). ISS-263/276/278/279 under their S-series parent.
- New items (proposal `phase-f-items.json`): F-count, F-wheel-tag, F-wheel-abi, F-store-dist.
