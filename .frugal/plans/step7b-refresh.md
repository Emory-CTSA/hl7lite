# Step 7b refresh (ISS-239..246) against phase-d @ 44c618f plus the uncommitted S3b work

Read-only review 2026-11-14 (planner) of `step7b-r11-r12.md` for the owner's morning review. Nothing built or edited.

## New facts
- `hl7c_session` still runs on BedRowBuilder (`c_api.cpp:50`); the 5e phase-2 switch has not happened. The new
  `hl7core::Session` reuses `BedRowBuilder::Outcome` (`session.hpp:30`) and `BedReport`, so ISS-242's Outcome additions must
  be filled by both engines.
- ISS-245 is done (af57e09). Its tests (`capi_test` "c abi 6: hl7c_profile_fixed_offset...", `abi_surface_test::run_compat`)
  are never-run in frugal; run them and baseline. Its implements link is the whole PYBIND11_MODULE, so every 7b edit to
  bindings.cpp re-flags it suspect.
- S3b (ISS-283/284) is uncommitted in bindings.cpp, hl7core_c.h, c_api.cpp, abi_surface.txt, capi_test.cpp,
  conformance_client.c, ABI_CHANGES.md, session.cpp, extract.hpp. ISS-275's note "C ABI/Python after step 7b S3" is stale.
- Enum groups 10 and 11 are free (`hl7core_c.h:88-104`).

## Per item
- ISS-239 (umbrella): valid; update body (ISS-245 done; phase 2 pending so ISS-242 fills both engines; S3b first).
- ISS-240 (split once): valid; lines moved: split_buffer `bindings.cpp:499-508`, add_buffer `:584-596` (n calls to
  hl7c_session_add with NULL outcome), C split `c_api.cpp:690-705`. ISS-242 later turns add_buffer's NULL into an outcome
  array.
- ISS-241 (extras_table to the bench): valid; lines: `bindings.cpp` ExtrasView :32, function :165-211, registration :332;
  `bindings/python/hl7core/__init__.py:8, :20-22`; `bench/records_glue.py:210-223` (flag -> hb.HAS_SEGMENT_FIELD_TABLE);
  docs `HL7CORE_PY.md:150-157`, `ABI_CHANGES.md:187-191`, `API_REVIEW.md` :349 :369 :421 :576 :578 :610 :611 (D3 rows
  "superseded by R11"). depends_on ISS-240 is ordering only.
- ISS-242 (per-message warning counts): needs changes:
  1. `warn[5]` grows `hl7c_outcome` 56 -> 80 (int32) / 96 (int64) bytes; the pinned `core/tests/compat/abi6/hl7core_c.h:236-244`
     makes it a compat break: re-pin under the "ABI 6 unreleased" exception (as ISS-212/232).
  2. Counts in core `BedRowBuilder::Outcome` (`bed_rows.hpp:263-268`), filled in `BedRowBuilder::add` and
     `Session::State::add` (`session.cpp:1065-1076`); `fill_outcome` (`c_api.cpp:279`) only copies. The per-message
     patient_to_bed snapshot diff in the wrapper (`c_api.cpp:649, :675`) could move into Outcome too (Q4).
  3. Python: `Session.add_many` (`session.py:503`) loops `_s.add`; add_buffer (:519) never warns; binding add/add_list/
     add_buffer return the counts (add_buffer: n + 5 sums); take (:544) loses `_warn`; delete `_warn`, `_warned`,
     `_REJECTS`, `_WARN_KEYS`, `_warn_counts` (:66-74, :483-493, :557).
  4. 7 test sites, not 3: `tests/hl7core_py/test_session.py:115, :128, :134, :140-153, :204`.
  5. `conformance_client.c:91` enum loop stops at HL7C_ENUM_TIME (skips 8-9 today; capi_test.cpp:666 covers them): extend
     to the last group, add WARN and FAMILY counts.
  6. `HL7C_ENUM_FAMILY = 11` (owner Q5 yes earlier) replaces `fam[k.family]` at `bindings.cpp:466` (no bounds check today).
  7. Touches every S3b file: start after S3b is committed.
- ISS-243 (one Arrow path, shared decoder): valid; add scope: R22 aliases `KindInfo.output` :84, `Records.schema_kind` :199,
  `KindBatch` :415, `__init__.py:4, :8`, `test_session.py:22, :59`, `HL7CORE_PY.md:230`; module-split importers
  `hl7core/testing/{join,parquet,files}.py`, `bindings/python/tests/test_abi.py` (TYPE_NAMES), `tests/hl7core_py/compat.py`.
  New modules are picked up by the CONFIGURE_DEPENDS glob (`bindings/python/CMakeLists.txt:29`): reconfigure; REQ-073
  staged-module check applies. Split as 243a (Arrow path) and 243b (module split).
- ISS-244 (vectorized format_time): `session.py:605-622`, `_fmt_one` :589-601; keep the ISS-245 fixed-offset branch
  (:611-612) and add a fixed-offset equality case; keep `test_session.py:312, :322` green.
- ISS-246 (close-out): `bench/gate_ab.py:31` default `--core "7"` is a literal hardware constant (rule 2): derive from
  `os.sched_getaffinity(0)`. The Python A/B mode goes in `bench/gate_ab.py` (`tools/phase2.py` is the engine gate).
  Re-measure the base (2026-11-09 numbers predate ISS-27x).

## Updated order
0. Owner: commit S3b (ISS-283/284); run ISS-245's tests, baseline it.
1. ISS-240: `bindings/python/src/bindings.cpp`, `tests/hl7core_py/test_session.py`. Test: > len/256 tiny messages, 4 split
   modes; spans and add_buffer offsets/rows equal count-then-fill.
2. ISS-241: `bindings/python/src/bindings.cpp`, `bindings/python/src/bench.cpp`, `bindings/python/hl7core/bench/__init__.py`,
   `bindings/python/hl7core/__init__.py`, `bench/records_glue.py`, `bindings/python/tests/test_extras_select.py` ->
   `tests/test_bench_segment_field_table.py`, docs. Keep `tests/test_bench_hl7core_py.py`,
   `tests/test_bench_extract_equal_work.py` green; records checksums unchanged.
3. ISS-242: `core/include/hl7core/bed_rows.hpp`, `core/src/bed_rows.cpp`, `core/src/session.cpp`,
   `core/include/hl7core/hl7core_c.h`, `core/src/c_api.cpp`, `core/tests/abi_surface.txt`, `core/tests/compat/abi6/hl7core_c.h`
   (re-pin), `core/tests/capi_test.cpp`, `core/tests/c/conformance_client.c`, `core/tests/session_diff_test.cpp`,
   `bindings/python/src/bindings.cpp`, `bindings/python/hl7core/session.py`, `tests/hl7core_py/test_session.py`,
   `bindings/python/tests/test_abi.py`, `docs/ABI_CHANGES.md`. Tests: outcome counts = counter deltas (add, add_many, across
   reset_report); WARN/FAMILY names; both engines equal; Python warnings at add/add_list/add_buffer/add_many, none at take.
4. ISS-243a then 243b: `bindings/python/hl7core/session.py`, new `records.py`, `profile.py`, `__init__.py`,
   `testing/{join,parquet,files}.py`, `tests/hl7core_py/compat.py`, `bindings/python/tests/test_abi.py`,
   `tests/hl7core_py/test_session.py`, `docs/HL7CORE_PY.md`. Test: copy=True types and values equal zero-copy; keep
   differential, test_threading, the 5x guard green; 243b runs the packaging test.
5. ISS-244: the module holding format_time after 243b + test_session.py.
6. ISS-246: `bench/gate_ab.py`, docs; close-out asan + slow tests.
Overlap with uncommitted S3: steps 1-3 edit bindings.cpp; step 3 also the other S3 files. Steps 4-6 do not.

## Risks
Grown hl7c_outcome overflows an old ABI-6 client's add_many array (only acceptable while ABI 6 is unreleased); warnings move
from take to add (approved); engine drift if one engine fills the counts (session_diff guards); stale build after 243b
(reconfigure); ISS-245 suspect churn.

## Owner questions
Q1 Re-pin compat/abi6 for the hl7c_outcome growth? Recommend yes (unreleased-ABI exception, as ISS-212/232).
Q2 Warning count type? Recommend int64 (as rows, patient_to_bed; 96 bytes); int32 = 80 bytes.
Q3 Python: append a `warnings` 5-tuple to `Outcome` (names from `_core.warn_names()`), one (n,5) array on `Outcomes`?
   Recommend yes (breaks 4-way unpacking of Outcome; no such use in the repo).
Q4 Move the per-message patient_to_bed snapshot from the C wrapper into core Outcome in the same step? Recommend yes.
Q5 Commit S3b before 7b? Recommend yes.
Q6 gate_ab.py core from CPU affinity instead of literal 7? Recommend yes.

Owner answers 2026-11-14: all recommendations accepted (Q1-Q6). S3b committed c88949b.
