# Phase F plan (owner decisions 2026-11-29)

## Context
Phase F starts after phase E closes (owner 2026-11-26). Its queue is the "Phase F queue" row of `api-review-stages.md`
(ISS-263, ISS-276, ISS-278, ISS-279, ISS-460, REQ-047, ISS-547) plus the wheel items ISS-559, ISS-560, ISS-561 (decisions
2026-11-29). Order follows the owner's priorities: dev loop, then dev work, then benchmarks last; speed items gate on the
instruction screen first and on cycles only on a quiet machine.

## 0. Phase E close (prerequisite, not phase F work)
- Owner 2026-11-29: the ADT restart and merge work finishes in phase E: ISS-551 (TimeResolver fold state on restart), ISS-552
  (merge-group LRU eviction) and ISS-558 (real-feed counts script). ISS-552 is built with its cap as a session option and evicts
  only with a store attached (an evicted group comes back through the reader reload); the owner's ISS-558 counts set the default
  later without a code change.
- Also before timing: ISS-488 (re-check of the 13 suspect items: done, 6 pass, 6 item texts reworded, no code change).
- Quiet-machine timing, two parts (owner 2026-11-29):
  1. Gates (about 2 h, after ISS-552): gate.py reg vs f09ea83; ISS-436 A/B; ISS-415 cycles; ISS-416 store-loop row; the two
     pstat cycle flags from ISS-496 (mixed new g100, hl7-2-large store; instructions flat).
  2. Benchmarks (2-3 h, overnight): tree/4 and hl7core-py rows, REQ-034 re-measured, ISS-220 kernel record. Closes REQ-083.
- Then: finalise `docs/history/2026-11-21-phase-e-review-fixes.md` (TBD rows), close ISS-391 and ISS-447, tag the phase.

## 1. Python and packaging
- **ISS-547** free-threaded CPython: `FREE_THREADED` on the nanobind modules, audit binding statics, threading tests under TSan,
  contract "one Session per thread" documented.
- **ISS-560** retired (owner 2026-11-30): superseded by ISS-486 (per-version wheels cp312-cp314 plus the cp312-abi3 fallback;
  abi3 is 4-7% slower on takes). Free-threaded wheels come with ISS-547.
- **ISS-561** the store becomes its own distribution `hl7core-store` (module `hl7core_store`, libduckdb and libsqlite bundled
  by auditwheel), pinned to the same hl7core version; `hl7core[store]` requires it, so the base wheel stays small (today's store
  wheel is 22.9 MB) and `pip install hl7core[store]` works. It reaches `_core` only through the C ABI `hl7c_adt_store` table
  (ABI version checked at import). `hl7core.store` stays the import path.
- **ISS-559** manylinux_2_28 release wheels (pypa image, cibuildwheel): waits (owner 2026-11-29: release builds wait; no
  container tool on this host). Host-built wheels (manylinux_2_39 here) stay development-only; ISS-560 and ISS-561 are built and
  tested with host wheels meanwhile.
- ISA: wheels keep the x86-64-v3 floor (AVX2, `CMakeLists.txt` HL7CORE_MARCH default; ISS-406 refuses cleanly on older CPUs);
  owner 2026-11-30: R14 kept, no v2 floor.
- ISS-109 (packaging follow-ups) is folded into ISS-561 / ISS-559 where it overlaps (sdist, clean install path).

## 2. Runtime CPU dispatch (removed from phase F, owner 2026-11-30)
- REQ-047 rescoped to AVX-512 kernels picked at run time on the v3 baseline, deferred until AVX-512 hardware (R14 kept;
  R24 without an SSE4 tier). Design draft kept as a record: `.frugal/plans/req047-runtime-dispatch.md`.
- Original scope, superseded: one binary built without -mavx2 selects the AVX2 scan and
  decode kernels on an AVX2 CPU; forced scalar and SSE2 switches for tests; parity tests on every kernel. Gates: instruction
  screen on the AVX2 host (dispatch must cost nothing measurable), the matrix presets.

## 3. NTE ownership
- **ISS-460**: waits for the hl7 spec update (stage 12; owner 2026-11-29). Then: generate the abstract message structures per
  version from the spec source (an NTE annotates the group whose structure includes it); design item and owner review before
  code; the Session column shape follows it.

## 4. Speed refactors (last; each: profile, instruction screen, cycles on a quiet machine)
- Order from the earlier attempts (patches in build/meas/):
  0. **ISS-567** float decode kernels (21-31% of instructions on mixed) and **ISS-568** per-batch cost at g1 (9-11%):
     profile first, filed 2026-11-30 after ISS-263's profile (owner: option b).
  1. **ISS-263** retired 2026-11-30: the profile showed at most 0.02-0.08% (no bad or empty tokens; eval/benches/results/iss263-profile-2026-11-30.md).
  2. **ISS-278** S6: one field path for both extras modes (each mode keeps its counts, owner 2026-11-12).
  3. **ISS-276** S4: after S6 (store_text and extras unified); settle order judged by the canon.
  4. **ISS-279** S7: retire the repeat-appender family (bed_rows is gone, ISS-235); after S4/S6 remove the last users.

## Owner decisions 2026-11-29
1. New items ISS-558..561: accepted.
2. Order: packaging, dispatch, NTE, speed; ISS-551, ISS-552 (and ISS-558) finish in phase E.
3. Release builds (ISS-559) wait.
4. REQ-047 in phase F, design item first; superseded 2026-11-30: R14 kept, REQ-047 rescoped to AVX-512 and deferred.
5. ISS-460 waits for the hl7 spec update.
6. C ABI 10 is released later (not tied to ISS-551).

## Trace map
- Phase E: REQ-084 > ISS-551, ISS-558; REQ-080 > ISS-552.
- REQ-068 (Python API) > ISS-547, ISS-559, ISS-560 (ISS-560 depends_on ISS-559); REQ-084 > ISS-561.
- REQ-047 > design item (new, at the start of section 2). ISS-460 > design item (after stage 12).
- ISS-263/276/278/279 under their S-series parent.

## Update 2026-11-30
- Done: ISS-547, ISS-561, ISS-567, ISS-568. Retired: ISS-560, ISS-263, ISS-276, ISS-278, ISS-279 (profiles in eval/benches/results/).
- New: ISS-569 (extract path with extras: field-to-item matching and plan lookup), profile first.
- Waiting: ISS-559 (container tool), ISS-460 (hl7 spec update).

## Update 2026-12-01 (phase close)
- Done: ISS-569 (kept after its cycles investigation; V1 dropped), ISS-570 (ED/RP warning on both plan paths, rule-result memo),
  ISS-571 (JCC alignment flag, default ON by the owner after the quiet measurement), ISS-023, ISS-247 (not pushed).
- Housekeeping 2026-11-30: ISS-155, ISS-082, ISS-083 retired; ISS-179 closed.
- Carried to phase G (owner 2026-12-01): ISS-559, ISS-460, ISS-022, ISS-247 (push).
- Phase record: `docs/history/2026-11-30-phase-f.md`; tag `phase-f-done`.
