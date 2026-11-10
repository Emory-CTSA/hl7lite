# Step 7b plan: R11 (bindings.cpp) and R12 (session.py)

Status: draft 2026-11-09, owner questions Q1-Q10 open (section 4). Baseline: the pinning tests (test_session.py,
test_extras_select.py, test_abi.py) pass, 32 passed.

## 1. Current state

### bindings.cpp (578 lines)
- `extras_table` L146-193, registered L312-313: the set_id x field pivot. Its reader `ExtrasView` (src/extras_view.hpp) is
  shared with bench.cpp:79, :106. Only non-test user: bench/records_glue.py:210-223, behind `hl7core.HAS_EXTRAS_TABLE`
  (__init__.py:20-22). Pinned by test_extras_select.py. No pivot exists in C or C++ core, and core does not need one.
- `add_list` L510-546: already one `hl7c_session_add_many`, `o.patient_to_bed` per message (4b8ba2e, ISS-208). No change.
- The split runs twice: `split_buffer` L464-473 (count call, then fill call); `Session.add_buffer` L547-559 (the same two
  calls, then n `hl7c_session_add` calls). C side (c_api.cpp:645-663) re-runs `split_spans` in full each call.
- Name tables: mostly done (ISS-225): `enum_index` L74-81, `type_from`, `split_mode` L234-237, `names` L266-274 read
  `hl7c_enum_name`. Leftovers: `fam[]` L431 copies `HL7C_FAMILY_*`; literal `i < 10` in `time_error_names` L454-463;
  `report()` pre-creates its groups (L243) — the report's shape, stays.

### session.py (614 lines)
- Type constants L28-34: from `_core.type_names()`, but the 14 names are written out by hand.
- Warning logic: `_REJECTS` / `_WARN_KEYS` / `_warn_counts` L66-74 duplicate the core's reject set; `Session._warn`
  L480-488 builds the full `report()` dict and diffs 5 keys; called from `add_list` L511 and `take` L539; reset at L552.
- Two Arrow paths: `to_arrow` L336-367 (zero-copy) and `_to_arrow_copy` L374-397; plus `_arrow_extras` L369-372.
- Python-object views: `to_columns` L275-297 (per-row loop for lists), `to_row_dicts` L299-333, `to_pandas` L399-404.
- Dead extras code: `Records.extras` L262-273 and its branches (no Session record has an extras column; only the
  schema/common.yaml:26-27 trailer).
- `patient_to_segment`: L442, L6, L428; HL7CORE_PY.md:18, :53, §3.9 :271, R2 :429, Q37 :439; test_session.py:55.
- `format_time` L584-614: `_fmt_one` per element through `zoneinfo`.
- R22 aliases: `KindInfo.output` L83-86, `Records.schema_kind` L193-196, `KindBatch` L410.

### C ABI
- `hl7c_outcome` (hl7core_c.h:236-244) already gives per-message `rows` and `patient_to_bed`.
- Missing: a cheap way to read warning counts. The only route is the sparse string enumeration `hl7c_session_counter`
  (c_api.cpp:694-708), which rebuilds about 20 `std::string` names after every add (`build_counters`, :249-256).
  - Addition 1 (ABI 6, additive): `hl7c_session_warn_counts(const hl7c_session*, int64_t* out, int32_t n)`,
    `HL7C_WARN_COUNT 5`, `HL7C_ENUM_WARN = 10` (dropped_no_pid, pid_conflict, no_period, unknown, errors). Body is
    wrapper-only (R17/CON-010) over a core `warn_counts(const BedReport&)` in bed_rows.hpp; `BedReport` is shared by
    `BedRowBuilder` and the new `hl7core::Session`, so it works for either engine. The reject set becomes a flag in the
    `BedErr` X-macro (bed_rows.hpp:59-78).
- Optional (Q5, Q10): `HL7C_ENUM_FAMILY = 11`; `hl7c_profile_fixed_offset`.
- Not needed: an ABI change for the split (S1 sizes from the buffer length) or the pivot (S2 moves it to the bench).

### Bug
- `format_time(zone="profile")` on a fixed-offset profile formats UTC with "Z". Cause: c_api.cpp:544 returns "" for a
  fixed offset; session.py:605 falls back to UTC; profile.hpp:264 (`TzSpec::fixed_offset_minutes`) is not exposed.
- Fix: `hl7c_profile_fixed_offset(p, int32_t* minutes)`; `Profile.fixed_offset`; `datetime.timezone`. Files: hl7core_c.h,
  c_api.cpp, bindings.cpp, session.py. Regression test: a fixed -05:00 profile in test_session.py.

## 2. Sub-steps, in order
Python-visible behaviour is unchanged except where a step says otherwise (owner approval).

### S1. Split once (R11)
- bindings.cpp L464-473, L547-559: one helper, one `hl7c_split_buffer` call with room for `len/256 + 1` entries; a second,
  exact call only if n is larger; then trim. `add_buffer`: one `hl7c_session_add_many(ptrs, lens, off, NULL)`.
- Keep green: test_session.py:264, test_testing.py, bench `scan_buffer` parity.
- New test: more than `len/256` tiny messages; spans and `add_buffer` rows/offsets equal to count-then-fill, all four
  split modes. Done when: one call when n fits, identical outputs.

### S2. `extras_table` to the bench (R11)
- bindings.cpp: remove L146-193, L312-313. bench.cpp: `m.def("segment_field_table", batch, col, segment, fields=None,
  row=-1)`. hl7core/bench/__init__.py: export it, `HAS_SEGMENT_FIELD_TABLE`. hl7core/__init__.py: remove
  `HAS_EXTRAS_TABLE`. records_glue.py:210-223: call the new function. Docs: HL7CORE_PY.md:150-157,
  ABI_CHANGES.md:142-146, API_REVIEW :349/:369/:576/:610.
- Python-visible change: `Batch.extras_table` and `HAS_EXTRAS_TABLE` leave the public API (Q2).
- Tests: test_extras_select.py moves to the bench tests. Keep green: tests/test_bench_records*.py,
  test_bench_extract_equal_work.py. Done when: records checksums equal on all fixtures; `_core` has no `ExtrasView`.

### S3. Warning counts from the C report (R11/R12)
- bed_rows.hpp/.cpp (reject flag; `warn_counts`); hl7core_c.h, c_api.cpp (wrapper + `HL7C_ENUM_WARN` case);
  abi_surface.txt, capi_test.cpp, c/conformance_client.c, ABI_CHANGES.md; bindings.cpp (`Session.warn_counts()` /
  `warn_names()`); session.py (`_warn` becomes a 5-int mark; delete L66-74).
- Order: after the 5e phase-1 commit (overlaps bed_rows.hpp and c_api.cpp).
- Keep green: test_session.py:111, :124, :140 (exact warning text), test_conformance.py:42, test_threading.py.
- New tests: capi_test.cpp (equals the counter-enumeration sums, before and after `reset_report`; n != 5 ->
  `HL7C_E_RANGE`); test_session.py (`warn_counts()` agrees with `report()`). Done when: no `report()` call on the
  `add_list`/`take` path.

### S4. One Arrow path, shared decoder (R12)
- session.py: delete `_to_arrow_copy`, `_arrow_extras`, `Records.extras` and the extras branches; `copy=True` = a cast of
  the zero-copy table to string/binary (Q3); one column decoder (C++ `strings`, `tolist`, list-value slicing) for
  `to_row_dicts` and `to_columns` (`to_columns` keeps its zero-copy fixed-width views); `to_pandas` stays Arrow first;
  `T = IntEnum` from `_core.type_names()`, `TYPE_NAMES` kept (test_abi.py:21); drop `patient_to_segment`.
- Python-visible changes: `patient_to_segment` and `Records.extras` removed. Update test_session.py:55 and HL7CORE_PY.md
  §2, §3.9, R2, Q37.
- Keep green: test_session.py:322, :338, :364, :401, :437, :459 (5x guard); tests/differential; test_threading;
  testing/join.py:20. New test: `copy=True` gives string/binary/large_list types, values equal to zero-copy.
- Done when: one Arrow builder, no per-row loop, `to_row_dicts` no slower (S7).

### S5. Vectorized `format_time` (R12)
- local = ns + offset as `datetime64[ns]` -> `np.datetime_as_string` -> vectorized `np.char` trimming and offset text;
  offsets per unique UTC hour bucket via `zoneinfo`, per-element only where a bucket's start and end offsets differ
  (exact for transitions not on a minute, e.g. Monrovia 1972).
- Keep green: test_session.py:312. New test: against the old `_fmt_one` (test-side only) on random ns, nulls, New York
  DST both ways, Monrovia 1972, UTC; iso and hl7 styles. Done when: identical output; no per-element loop outside
  transition buckets.

### S6. Fixed-offset bug fix (if approved; after S5)

### S7. Close-out
- Docs: HL7CORE_PY.md, API_REVIEW R11/R12 (mark the `add_list` bullet done in 4b8ba2e), ABI_CHANGES.md. `wc -l` against
  Q6. Speed check (section 3). `frugal annotate check`, `frugal index`.

## 3. Performance
Measured (taskset -c 7, host not idle, smoke): `Session.add_list` g1 14.4 us/msg; raw `_core` `add_list` 6.0 us/msg;
`_warn` 4.9 us/call; `report()` 2.8 us; `split_buffer` 4.8 MB / 10 000 msgs 10.0 ms (two scans).

`to_row_dicts` (us/row), today vs through Arrow (results identical):

| Corpus | Today | Arrow `to_pylist` | Arrow per column |
|---|---|---|---|
| vitals | 3.0-3.4 | 27.6 | 23-28 |
| waveform | 17.5-18.6 | 191 | 190-196 |
| adt | 2.3 | 19.6 | 17-20 |

Expected: `add_list` g1 about 8-9 us/msg; `full-take` g1 about 10 us/msg less in total (no `take` warning either); g100
noise; split time about halves.

Measure: `run_bench.py --contestant hl7core-py --task full-take --group-size 1 100`, plus `full-rows`, on synth
vitals/mixed/waveform; base and head `build/python` trees alternated run by run, `taskset -c 7`, one thread, best of 9
(gate_ab.py pattern; add a Python mode in S7). glue_bench covers `_core` only: use it for S1. Gates: g100 not slower; g1
faster; `full-rows` within noise. Owner runs on an idle pinned core.

## 4. Questions for the owner (recommendations)
- Q1. "Derived from Arrow" is 7-10x slower and makes pyarrow required (REQ-069 offline clean install). Recommend: Arrow
  only for `to_arrow`/`to_pandas`, one shared decoder; reword R12.
- Q2. D3 (keep `extras_table` in the binding) vs R11. Recommend: R11 supersedes D3; move to the bench.
- Q3. `copy=True`. Recommend: keep, as a cast.
- Q4. Warning mark. Recommend: in Python (5 ints); C stays stateless.
- Q5. `HL7C_ENUM_FAMILY`. Recommend: yes.
- Q6. "Under 250 lines" for one file or all the Python? After S3-S5 about 430-460 lines. Recommend: split into
  records.py / session.py / profile.py, each under 250, total about 400; drop the R22 aliases now.
- Q7. Remove `Records.extras`. Recommend: yes.
- Q8. `len/256` first-call size: worst case equals today, about 6% memory. Recommend: accept.
- Q9. 5e: S3 lands after phase 1; phase 2 re-points `s->rb`. No step depends on the engine; ISS-238 is not blocked.
- Q10. Fix the fixed-offset bug in this step. Recommend: yes.

### Owner answers 2026-11-09
Q1 yes; Q2 R11 supersedes D3 (move to the bench); Q3 yes; Q4 per-message counts in hl7c_outcome, no marker on either side, single add() warns, take() no longer warns (ISS-242 rewritten); Q5 yes;
Q6 split records.py / session.py / profile.py, drop the R22 aliases; R12's "under 250 lines" is aspirational, not a gate;
Q7 yes; Q8 yes; Q9 okay; Q10 yes. Items ISS-239..246 created and approved.

## 5. Trace map
- Main chain: OBJ-001 > CAP-001 > REQ-068. Also: CON-011, CAP-004 / REQ-069, REQ-073, REQ-034. Related: ISS-138, 145,
  156, 181, 208, 219, 225, 234.
- Markers: `frugal: <id>` on `warn_counts`, `hl7c_session_warn_counts`, `Session._warn` (S3), `segment_field_table`
  (S2), the split helper (S1), `format_time` (S5), the offset getter (S6); `frugal: verifies <id>` on each new test.
- No hardware constants added (`len/256` comes from the data; core 7 is a measurement setting).
- Items: step7b-r11-r12-items.json.
