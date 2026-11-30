# Phase E review fixes, validate, ABI 8, nanobind, ADT log and restart: record (2026-11-19 .. 2026-11-30)

Branch `phase-e`, commits `f09ea83..phase-e-done` (f09ea83 is the phase D close; tag `phase-e-done` marks the end). Plans:
`.frugal/plans/review-2026-11-19-code.md`, `review-2026-11-19-ops.md`, `abi8-nanobind.md`, `api-review-stages.md` (open work).
Later plans: `adt-mrg.md`, `adt-state-redesign.md`, `phase-e-final-review-fixes.md`, `concurrent-humming-giraffe.md` (ISS-496),
`phase-e-timing.md`, `phase-f.md`, `req047-runtime-dispatch.md`.
Reviews: `docs/reviews/2026-11-19-*.md`, `2026-11-22-*.md`, `2026-11-24-phase-e-final-review.md`; frugal issues seen:
`docs/reviews/2026-11-21-frugal-issues.md` (entries 1-19).
frugal usage phase label: `phase-e` (246 tasks, 1,148,389,818 tokens; collected 2026-11-30, from dbb2c66 at 2026-11-20T01:40Z;
176 tasks and 561,718,339 tokens at the 2026-11-27 collection).

## Scope and owner decisions
- Phase E starts from phase D f09ea83 on a new branch (owner, 2026-11-19); starting commit dbb2c66 (REQ-077).
- Order from the code review plan: security, S1 matcher, correctness, framing out of core (D9), design (D2 last), speed (gated), docs;
  then ISS-390 (nanobind). The ops review adds validate (REQ-076) and message parse/get in C ABI 8 and Python (REQ-077).
- Owner decisions recorded in the plan: ABI 8 and nanobind in one night, owner review in the morning (9102f8e); S1 rewrite
  memory, S6b cost and constants, S5 cap (0cb4231, 62fb350); ISS-410 core literals with owner answers (2c3315d).
- Owner 2026-11-20/21: ISS-436 accepted at its parse cost, redo cheaper before commit; ISS-437 tree/4; ISS-435 operation gate
  rows move from phase F into phase E, with a C-ABI store-loop row that gates I6 (5c80b01, a274391).
- ISS-388 decided: a runner flag skips the lexical check in gate runs; benchmark runs keep it (fd6d198).
- Owner 2026-11-21/22: the first-only review (docs/reviews/2026-11-22-first-only-review.md), the phase E code review and the
  store/bindings review all fixed in phase E (ISS-460 later); store handling affects benchmark times, so gates follow real usage.
- Owner 2026-11-22: the ADT log, patient-to-bed changes and MRG merges stage (design first, `.frugal/plans/adt-mrg.md`; REQ-078..082);
  Python package targets (REQ-083 bounds after the binding-overhead profile).
- Owner 2026-11-23/24: ADT state redesign (128-bit identities with the ID text, visit_to_bed in ABI 9, stale rule, sweep);
  the phase E final review (docs/reviews/2026-11-24-phase-e-final-review.md) fixed in phase E.
- Owner 2026-11-26: phase F queue fixed (S-series speed refactors, NTE ownership, runtime dispatch, free-threaded CPython);
  ISS-540 follow-ups.
- Owner 2026-11-28: ISS-496 and ISS-497 close in phase E (identity hashes the ID text only, one assigning authority; a shared
  store behind a C ABI vtable with DuckDB and SQLite adapters; one merge writer, readers reload on a miss; checkpoint plus
  re-feed); review of C ABI 10 (extractor wiring, the binding rule and format_time into core; ISS-554..557).
- Owner 2026-11-29: closed stays live in the store only with a session lookback window; ISS-551, ISS-552 and ISS-558 finish in
  phase E; the whole-phase gate is a record and item gates use their own before/after builds; the cost walk follow-ups
  ISS-562..566 (churn cost of two change rows per message accepted); timing in two parts (gates, then benchmarks overnight).
- Owner 2026-11-30: REQ-047 design review (R14 kept, R24 without an SSE4 tier, REQ-047 rescoped to AVX-512 and deferred);
  ISS-558 counts keep the 24 h window and no merge-group cap; phase E tagged `phase-e-done`, phase F on a new branch from it.

## What landed

### Security (S1, S3-S10)
- S1 ISS-392: linear-time regex (parser, NFA, Pike VM, formatter, lazy DFA bounded by program size) replaces `std::regex` on
  message text (4111bd4, 2a0bf7d, 4c37082, bbefb57); rewrites stay linear (46fce8c); dead-bit memory capped at
  `max_message_bytes` and released after outliers (ef994f4).
- S3 ISS-394 nested LIST and element-type validation (d0c6a75); S4 ISS-395 dispatch ref tags resolved once per message (f91a7a3);
  S5 ISS-396 per-process `text_hash` seed and OBX-3 memo cap (54c2c6c).
- S6 ISS-397: opt-in `max_message_bytes` (ba80333), tables freed after outliers (b63b58d), BatchPool spares zeroed (8d73581),
  outlier constants documented (834089c).
- S7 ISS-398 `guard()` on every C entry (d134d45); S8 ISS-399 fold debug name check (b1fc446); S9 ISS-400 `.h7ct` always
  verified (cd0b616); S10 ISS-401 reject-row text on a reused string (a9ff580); D6 ISS-406 runtime ISA check (ed015fc).
- e597714: `hl7c_enum_name` read the group as an integer (UBSan invalid enum load, found by ASan+UBSan).

### Framing out of core (D9, ISS-409)
- Buffer splitting and MLLP moved into `tools/io` with resync and counters, `hl7io_split_buffer` C API (452ae92, 87e2c89);
  memchr line ends (d47c1d7, ISS-421); `hl7c_split_buffer` deprecated (3a6d182) then removed in ABI 8 (ccbd7fb);
  Python split API removed from `_core` (d782cb3); testing helpers `split_buffer`/`add_buffer` (c5d9dee); docs 81d6b72.

### Correctness
- ISS-411 empty spec from a null table (963283f); ISS-418 and ISS-408 routing tables capped at 255 plans, bad built-in table
  aborts (acdeacb); ISS-419 handles allocated before taking batches (8fa992b); ISS-414 lean store row rolls back on a
  throw (db64e0a); ISS-404 per-batch epoch for open runs (9bf773f); ISS-407 `Session::bed_kinds()` (10f8bc3);
  ISS-420 ASCII-only lower-casing of unit names (8ab58e6).
- ISS-393, 423, 427, 429, 430 docs and test fixes (373c4e6 and the commits it groups).

### Design (D2-D10, I-items)
- ISS-403 coding-table pins checked at tool time only (cad264c); ISS-413 `Site::trusted_` removed (2b87d2c); ISS-417 one tag
  packer, UTF-8 rule and hash mix (ec79831); ISS-428 "site" instead of "profile" in C++ comments (fb9faf9).
- ISS-410 core literals from the spec or site profile: MSH-9 component map generated (a96c100), `default_version` (d272b20),
  error-text cap named (2c3a4fe), memo size derived and `memo_entries` option (1c6358a), period units with UCUM defaults
  (1c0c24d), `kJump`/`kLinearMax` calibrated at configure time (a36e816).
- ISS-402 (D2) header cycles: `site_types.hpp`, `batch_report.hpp`, `parse_batch.hpp`, `parsers/time_zone.hpp` (944f12d).

### ABI 8, nanobind, Python Message and Validator
- ABI 8 (ccbd7fb, dfe2bbf): `hl7c_message_*` over core `Message`/`field_part` (REQ-077, ISS-432); `HL7C_NO_EXTRAS` (D5, ISS-405);
  split API removed; `abi_surface` regenerated once with `--allow-breaking`; compat baseline `compat/abi8` pinned (1485b2b).
- `hl7c_validate_*` over a parsed message (61f87f7). Python migration notes (7f59c0f).
- ISS-390 nanobind port (f66dd9e): `_core`, `_testing`, `_bench` on nanobind, abi3 wheel (cp312), S2 view lifetime (views own the
  Batch, `store_*` raise `BufferError` while views exist), I7 zero-copy input from str, bytes or buffers. Extras column maps to
  `large_list<struct>` in `Records.to_arrow` (1c70616).
- Python `Message`, `Validator` and `set_extras(None)` (1c11b6c; ISS-433, REQ-076, ISS-405).

### Validate (REQ-076, DES-058)
- Field-rule table generator, SHA pinned (060e006, ISS-424, ISS-431); `FieldRuleTable` and `Validator` in core/parse
  (f13cd68, ISS-425); bench runner validate task (3c96c5b, ISS-426); `max_issues` capped at 2^20 with a warning (3656a06).

### ADT log, ADT state, restart and persistence (REQ-078..084, owner 2026-11-22..29)
- ADT log, visit_to_bed change rows and MRG merges (a293b8a, ISS-474..479, REQ-078..082); first-only review fixes
  ISS-439..446. ADT state redesign (plan adt-state-redesign.md): 128-bit identities with the ID text kept (ISS-523), name tables
  (ISS-501, c24b787..8a9a4f8), visit_to_bed in ABI 9 (ISS-506), stale rule and sweep (ISS-515, a3f072a..e942591), synth_churn and
  shifted vitals20 corpora (ISS-518, ISS-519). ISS-497 write-up `docs/ADT_IDENTIFIERS.md` (2c2dc63..e8def3b).
- ISS-496 restart (REQ-084, DES-059; plan concurrent-humming-giraffe.md): AdtSnapshot export/import and core store hooks
  (8a29d4d, 02ec614); C ABI 10 store table (0ac4e5f; owner review moved extractor wiring, the binding rule and format_time into
  core, ISS-554..557); hl7store with DuckDB and SQLite adapters (cfdb9a9); Python store bindings and the store wheel (a222f1a,
  98b1cce). Owner 2026-11-29: closed stays live in the store only, lookback window a session option (8aed698); closed-stay rows
  versioned by commit seq and rolled back on load (0126fe4). ISS-551 time-fold state in the checkpoint (c7a0fef); ISS-552 LRU
  eviction of merge groups backed by the store (5f68af3) and merge groups versioned by seq (cfaa0b4); ISS-558 owner-run real-feed
  counts script (eb872d0). Restored sessions emit the same rows as uninterrupted ones (core:adt_restore and core:adt_eviction_*).

### Phase E cost walk (owner 2026-11-29)
- The gate screen vs f09ea83 failed on Session rows (mixed g1 +15%). The attribution walk over 22 commits (tmp/phase-e-walk.md)
  traced it to a293b8a (two change rows per message on synth_churn, where every message changes the bed: +13-19%) and 8d73581
  (ISS-397 c BatchPool zeroing: +7-10% at g1). On realistic stays (synth_stays) HEAD ran at 0.88-0.99 of f09ea83; the owner
  accepted the churn cost of the change rows.
- Fixes: ISS-562 gate.py time-shifts repeated corpus copies (fbcb521; the unshifted copies had hidden the vitals/waveform rise);
  ISS-563 one scrub walk per returned table (d1ca943; g1 vitals 68,255 -> 57,229 instructions per message, back to before the
  zeroing); ISS-565 zero the bytes of cut rows (5853a15); ISS-566 synth_stays Session rows in pstat and gate.py (8175d21);
  ISS-564 profile and cuts (77dc42c: ASCII fast path before valid_utf8, direct null append, 4x sweep growth).
- Instructions per message vs 59725174 after the walk: churn Session rows 0.95-0.98 (g100), 0.81-0.88 (g1); stays rows 0.99
  (g100), 0.79-0.85 (g1); extractor and operation rows 1.000.

### Speed items and gate outcome so far
| item | result | state |
|---|---|---|
| ISS-412 I2 slice_field fallback dropped (e544674) | instructions B/A 0.999-1.000 on 9 rows; escape-heavy rows unmeasured | implemented |
| ISS-422 O1 skip valid_utf8 for ASCII | bed rows over the 0.2% limit | dropped (7d5df60) |
| ISS-415 I5 one Outcome per site (460ed7d) | instructions -0.4..-0.9% on Session rows (walk: -0.2..-0.6%); timed gate 1485b2b vs 460ed7d: no measurable cycle gain (Timing results); owner 2026-11-29: kept as a neutral simplification | implemented, gate closed |
| ISS-416 I6 store binding cache per (binding, version, batch) (3d806af) | the store row arrived with ISS-435 (e708511); timed gate e708511 vs e708511 with ISS-416 reverted (0ca2c30, refs/gate/iss416-revert): store instructions 0.991, cycles inconclusive, no row worse; owner 2026-11-29: kept | implemented, gate closed |
| ISS-436 find_segment 4-byte heads (772061f) | hl7-2-large get -75% instructions, parse +3.6% (HEAD vs f09ea83: get 0.363, parse 1.028; owner accepted the parse cost); timed gate 4419b97 vs 772061f: mixed get +7.4% (lost inlining of Message::field), cut in 43c2b98 (head scan out of line): mixed get 1.001 vs 4419b97, hl7-2-large get 0.377 | implemented, gate closed |
Gate outcome (2026-11-29): no item reverted; ISS-391 closed (dcab1a8).

## Benchmarks
- tree/4: every contestant times parse plus visit; `--reuse-parsed` removed from tree; earlier tree rows superseded (8625bfb, ISS-437).
- hl7core-py rows for parse, get and validate; op checksums equal `hl7core_runner` (34a01fc, ISS-434).
- ISS-435 operation gate rows (parse, get, validate x corpora, plus store-loop row): e708511. Realistic-stays Session rows beside synth_churn: ISS-566 (8175d21).

## Dev loop and agent workflow
- Slow ctests skipped by default, narrower component rules, bench trees rebuilt by a fixture (d1573e9); pre-check step
  `eval/perf/precheck.cmd` and `docs/AGENT_PROMPT.md` (ba9a4a6); ccache sized from presets, worktrees share it (44fbc4d);
  linked worktrees use the main checkout's build/refs (98f40b4); timing lock taken in the main checkout and median-of-5
  calibration (80fdb91); tests find paths through one `source_root()` (4ae0a6b); `tools/io` builds on request (f68aed9).
- Agent template: no heredoc edits, absolute worktree paths (2080c2e); worktree isolation with baseRef head (41a9c2c);
  frugal report entries 12-15 (7b73d20). 11 frugal issues recorded (f576afa, now 16 entries in the report).
- d8aa045: `session_test` modified `n` twice in one expression (`-Wsequence-point` UB), fixed.

## Open and why
- ISS-558 counts (owner, 2026-11-30): A13 within 24 h of its A03 for 269 of 272 (none in 1-3 d), so adt_closed_window_ns stays
  24 h; no merge events in 173 days of the real ADT feed, so adt_max_groups stays 0. Open for later: merges made in the source
  system do not reach hl7core through that feed (docs/ADT_IDENTIFIERS.md).
- Stage 12 (spec YAML update) waits for the hl7 spec update; ISS-460 (NTE ownership) waits for it too.
- REQ-083's bound 2 passed with a thin margin (0.398 vs 1/3) on a host slightly over the busy limit; a fully quiet rerun of
  eval/benches/results/req083_2026-11-29_quiet.json would firm it up.
- Phase F queue: .frugal/plans/phase-f.md (owner decisions 2026-11-29).
- Waiting for the owner: ISS-108, ISS-275 (see `frugal plan status`).

## Timing results
| check | result |
|---|---|
| Phase D -> E record, pstat f09ea83 vs 461ffbe (2026-11-29; a record, not a pass/fail gate; instructions B/A, cycles B/A) | realistic stays: stays-vitals g100 0.870 / 0.871, g1 0.771 / 0.822; stays-mixed g100 0.921 / 0.931, g1 0.840 / 0.878. synth_churn (a bed change every message): vitals g100 1.160 / 1.259, g1 0.967 / 1.067; mixed g100 1.097 / 1.165, g1 0.984 / 1.068; waveform g100 1.076 / 1.158, g1 0.992 / 1.055. Extractor (bed) rows 0.997-0.999; mixed parse 0.975, get 1.056; hl7-2-large parse 1.028, get 0.365 (tmp/phase-e-record.log; the first gate.py reg run, before ISS-562/563/564, failed its screen and led to the cost walk) |
| ISS-415 item gate, 1485b2b vs 460ed7d (keep, Session rows) | instructions -0.2..-0.6%; cycles not lower (mixed g1 med 1.011, vitals g1 1.018: FAIL clear after 5 pairs); other rows equal instructions. Host busy 3-33% during pairs |
| ISS-436 item gate, 4419b97 vs 772061f (keep, get rows) | hl7-2-large get instructions 0.366 (cycles 0.374); mixed get 1.074 (FAIL screen: short messages pay about 96 instructions more per get); hl7-2-large parse 1.047 (accepted by the owner), mixed parse 1.003 |
| ISS-416 item gate, 0ca2c30 (e708511 with ISS-416 reverted) vs e708511 (keep, store rows) | mixed store instructions 0.991, cycles med 0.996 (inconclusive at 9 pairs); hl7-2-large store 1.000; every other row equal instructions, cycles within the layout band or unclear |
| Benchmark run t4, 2026-11-29 (Xeon E3-1230 v5, dcab1a8, calibration OFF; eval/benches/results/operations_class_t4.md) | changed rows only: get hl7-2-large (hl7core 3,533,906 msg/s), validate, hl7core-py get, tree/4 (24 contestants x 6 classes). Equivalence 0 mismatches except the 4 known hl7lite tree rejects. t3 was on the i7, so t3 -> t4 is not an A/B. cpp-split-baseline rows were missing_runner (manifest typo since a5dfb3b, fixed in 3ed29f1) |
| REQ-034 (C++ hl7core), req034_2026-11-29.json | PASS on every bound: min 28.8x hl7lite (lab), 23.8x the fastest third party (waveform), waveform RSS 5.17x lower. Host busy (3.0-3.7 vs limit 1.75) |
| REQ-083 (hl7core-py), req083_2026-11-29_quiet.json, req083_lab_2026-11-29.md | t4 run: lab missed bounds 1 and 2 under host load; instruction counts per message equal f1888ef vs HEAD (lab +-0.07%), so no regression. Near-quiet rerun (1.7-2.4 busy): PASS, min 12.73x hl7lite, min 0.398 of C++, waveform RSS 3.64x lower. Closed (827cf3a) |
| Quiet reruns 2026-11-30 (owner; 1534399, host 0.4-1.4 busy CPUs, under the 1.75 limit) | REQ-083 (req083_2026-11-30_quiet.json): min 11.91x hl7lite (lab mode 1), min 0.397 of C++ (lab mode 1), waveform RSS above the floor 3.81x lower: PASS, agreeing with the near-quiet 2026-11-29 run; the lab margin on bound 2 is real (Python reaches about 40% of C++ msg/s on lab). REQ-034 (req034_2026-11-30_quiet.json, 20 contestants incl. cpp-split-baseline after the manifest fix): min 28.2x hl7lite (vitals mode 100), min 14.7x the fastest third party (waveform mode 100), waveform peak RSS 5.2x lower: PASS. 0 equivalence mismatches |
| ISS-220 kernel record, kernel_2026-11-29_v3/v2.jsonl | Xeon record added beside the i7 one in docs/KERNEL_SELECTION.md (--check 0 mismatches); lower tier wins on both machines for valid_utf8_as short, for_each_split short, number_walk_f64 na_list (v3), find_boundary message (v3): measurements only (CON-007) |
| Phase E close-out, 2026-11-30 (98dcd87; Xeon E3-1230 v5, GCC 15.2, cores 0-3) | matrix 7/7 PASS with the slow tests (scalar, sse2, x86-64-v2, asan 775; asan-avx2 776; tsan 774; test-avx2 739); slow ctest 9/9; slow pytest 13 passed; bench 936 passed, 1 skipped; packaging PASS; `--remap-due` done |
| test_matrix.sh (7 presets), slow, bench, packaging (machine move check) | 2026-11-27 on the Xeon E3-1230 v5 LXC machine, GCC 15.2, cores 0-3: matrix 7/7 PASS (scalar, sse2, x86-64-v2, asan, tsan 720; asan-avx2 721; test-avx2 684, after the GCC 15 false-positive fixes in c9c7754); full suite 2226 passed; slow pytest 13 passed, slow ctest 6/6; bench 923 passed, 1 failed (`test_records_row_carries_the_checksum[java]`, passes alone: load-sensitive at `--budget 0.05`); packaging PASS; `--remap-due` done |

## Process lessons
- Machine move (2026-11-27, Xeon E3-1230 v5 LXC, Ubuntu 26.04, GCC 15.2): GCC 15 raised two false-positive warnings that
  `-Werror` made fatal in the test-avx2 preset (`-Wmaybe-uninitialized` on `resolve()` out-pointers, `-Warray-bounds` on short
  literals in `text_test.cpp`); fixed in c9c7754. A new compiler is a matrix run before anything else.
- The memory copy in `tools/migrate_setup.sh` went to `~/.claude` while the session read another config dir (`CLAUDE_CONFIG_DIR`),
  so the working rules were missing until restored by hand; the script now copies into every Claude config dir.
- In the LXC container `/proc/stat` is the host's, so the 10 s idle check sees the whole host (load 4 to 10 during the
  close-out); the owner limits work to cores 0-3 (`taskset -c 0-3`). Timing runs wait for a quiet host
  (`eval/benches/results/machines/Xeon-E3-1230-v5-lxc-libvirt/profile.md`).
- `test_records_row_carries_the_checksum[java]` failed once under that load and passed alone (`--budget 0.05`); filed as ISS-553 (under ISS-171).
- An agent wrote into the main checkout after the shell cwd reset between Bash calls; use absolute worktree paths only
  (2080c2e) and the write guard proposed as frugal issue 13.
- Builds were started twice after a `sleep` returned while the first still ran; wait for the completion notice (AGENTS.md rule).
- Load from overlapping builds and tests disturbed timing; timing runs take the lock in the main checkout (80fdb91).
- Agent reports were lost when a run ended without a report file; frugal issue 14 (enforce at SubagentStop), report file in 7b73d20.
- A whole-phase gate against the previous phase's end is a record, not a pass/fail check: the 0.2% reg limit suits one
  correctness item, not a phase that changed semantics. The 2026-11-29 run failed at the screen; the commit walk then found the
  causes in one pass. Item gates compare each item's own before and after builds.
- Gate corpora must look like real use. synth_churn (a bed change on every message) is the worst case; synth_stays rows were
  added (ISS-566). gate.py repeated corpus copies without shifting their times, so the stale rule skipped the copies and hid
  the vitals rise (0.946 shown, 1.215 real; ISS-562).
- A security fix can cost more in its loop structure than in its work: ISS-397 c's memset was 0.2%, the per-column walks
  (zero, reset, a release-build no-op poison walk) were about 20% at g1 (ISS-563).
- Sanitizer runs in agent loops took 20-60 min, mostly the slow corpus tests under TSan; agents now run ASan only (TSan for
  threads or the store) with HL7_MATRIX_SLOW=0, and the stage-end matrix keeps the slow tests (4a5241b).
- frugal 0.4.0 refuses `frugal test --all` from agents and from the lead when an edit reaches many tests; `--changed` widens to
  the full selection by itself. It also writes files as mode 755 (frugal issues 17-19).
- frugal problems seen (set-status groups, stale worktree trace links, one-label ctest exclusion, commit hook judging the
  whole command line, no index in a new worktree) are sent upstream in `docs/reviews/2026-11-21-frugal-issues.md`.
