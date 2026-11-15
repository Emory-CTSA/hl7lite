# Step 5 refactor: Session on PlanExtractor (API_REVIEW_2026-11-14 section 5.3 step 5)

Planner draft 2026-11-15 at e036983 (read-only); approved part by part with the owner (decisions recorded at the end).

## Already decided (not re-asked)
Q1 ABI 6 freezes at the phase-2 switch + R10; Q2 extractor handle public (R10: doc row only); Q9 line target is an aspiration, the
gate is speed + one engine; Q10 Bed* -> Session* renames, C and C++ together at 5f, before the freeze. Owner rules: Session is a thin
wrapper; extractor speed within its design goals; no benchmark shortcuts in core. 2026-11-12 (ISS-234): "accept the gap for now".
Kept S0-S3, S5, G1, G2; deferred S4, S6, S5-R5, G3 (ISS-276/278/263/282); retired S5-R0 (ISS-260).

## State
`hl7c_session` still holds `BedRowBuilder` (`core/src/c_api.cpp`:48-57); the runner's full/full-take use it unless `--new-session`;
conformance session.canon from it unless HL7CORE_CONFORMANCE_SESSION=new. Last phase-2 gate (c978663, best of 9) new/old full-take
mixed/vitals/waveform: g100 0.929/0.916/0.917, g1 0.926/0.946/0.949: fails; nothing on the hot path landed since. The pre-refactor
baseline's full-take, C ABI and Python rows measured the old Session.

## Gates
- G-reg: a Session median below baseline median minus the baseline min-max spread is a regression.
- G-phase2: new >= old within the spread, full-take g1 and g100 on 3 corpora (tools/phase2.py: interleaved, best of 9).
- G-keep: a speed change needs cycles/msg -1% on its target engine and <= +1% elsewhere.
- G-bed (ISS-236): extract-bed u0 >= 0.95x Session full-take at g1 and g100.
- Invariants: ctest + frugal test green; extract.canon byte-identical; session.canon = reviewed expected; session_diff green; one unit
  test per new logic path.

G-reg thresholds (median -> median minus spread, msgs/s):
| row | mixed | vitals | waveform |
|---|---|---|---|
| C++ full-take g1 | 32,160 -> 31,157 | 40,064 -> 35,069 | 32,143 -> 31,379 |
| C++ full-take g100 | 108,614 -> 105,472 | 180,992 -> 176,639 | 86,264 -> 84,412 |
| nanobind full-take g1 | 1,666 -> 1,635 | 1,684 -> 1,648 | 1,661 -> 1,587 |
| nanobind full-take g512 | 82,549 -> 79,866 | 127,171 -> 119,595 | 71,325 -> 69,348 |
| Python full-take g1 | 2,131 -> 2,033 | 2,168 -> 2,126 | 2,138 -> 2,079 |
| Python full-take g512 | 80,034 -> 78,049 | 115,899 -> 111,543 | 67,956 -> 63,850 |
| Python full-rows g512 | 39,810 -> 36,306 | 50,164 -> 48,516 | 37,259 -> 35,256 |
| C++ extract-bed u0 g100 | 104,507 -> 100,357 | 176,542 -> 173,269 | 85,514 -> 84,644 |
Expected: at new/old 0.92-0.95 the C++ full-take g100 and nanobind g512 rows fail G-reg; Python/C ABI g1 pass (glue dominates).

## Part A: phase-2 measurement and the switch (ISS-234)
A0: phase2.py at HEAD on an idle core; port `core/tests/bed_rows_test.cpp` (52 cases) to run on both builders (templated like
conformance_test's run_session<T>), allowed R25 differences encoded per case. A1 switch: `core/src/c_api.cpp` member type, fill_outcome,
Outcome vectors; `core/tests/conformance/conformance_test.cpp` default Session (env selects old until 5f);
`tests/fixtures/conformance/expected/session.canon` + digests.txt regenerated, diff reviewed against the R25 list (02 DTM/TM/CWE/CE value
null, TM value_text, 03 NA value null); `core/tests/perf_hash_test.cpp` moved to Session and re-pinned; runner default Session with
`--old-session` until B; `docs/ABI_CHANGES.md` behaviour note (OBX-5 typed by OBX-2); Python expectations asserting old OBX-5 values.
Gates: full suite, abi_compat_abi6*, ported tests on both builders, session_diff, G-phase2 + G-reg (recorded in D).
Risks: speed gate fails (A1); Python/hl7lite expectations; the reviewed 5e canon lives only in build/5e-expected (regenerate, commit).

## Part B: 5f, delete bed_rows, rename, freeze ABI 6 (ISS-235)
Delete `core/src/bed_rows.cpp` (1357), `core/include/hl7core/bed_rows.hpp` (396), `core/tests/session_diff_test.cpp` (B3), runner
`--old-session`, tools/phase2.py, HL7CORE_CONFORMANCE_SESSION, CMake entries. Move BedErr, bed_err_name, bed_err_is_reject, kBedErrCount,
BedOptions, BedReport, WarnSnap, for_each_counter, clamp_source_length, BedFixedOutput, kBedFixedOutputs, BedOutputs (minus find),
bed_schema_kind, Outcome into session.hpp/.cpp; time_counter_name to time.cpp. Rename (Q10, names per B1) in hl7core_c.h, c_api.cpp,
bindings.cpp, session.py, capi_test, conformance_client.c, abi_surface.txt, perf_hash_test, conformance_test, test_session.py,
HL7CORE_PY.md. Ported tests -> session_test.cpp. Freeze: compat/abi6 re-pin, README "no further exception", ABI_CHANGES "ABI 6 frozen".
Gates: completeness search (BedRowBuilder ... HL7C_BED_ ... bed_error_names ... new-session ... HL7CORE_CONFORMANCE_SESSION: nothing
outside history docs), full suite, abi_compat_*, packaging test, test_matrix asan + slow tests; canons byte-identical.
Size about -3,600 lines; renames in about 25 files.

## Part C: S5 speed items
None needed for the gates. ISS-261: delivered by S1/S2/S3/S5 (implemented). ISS-262: premise retired (R0) -> retire. ISS-264: after B,
removes TextMemo from Session (~-3%), drop its ISS-263 link. ISS-265: condition already false -> retire. ISS-279: after B, re-scope or
keep deferred. ISS-237 (malloc/free 40-45% of g1): follow-up plan. ISS-238: after B, own plan; R10 question answered by Q2.

## Part D: after-run (ISS-296)
After B: `bench/step5_baseline.py --note "<post>" --g1-messages mixed=4077 --g1-messages vitals=4363 --g1-messages waveform=4172`, then
`bench/baseline_report.py`; add a compare mode (second NOTE: baseline median, ratio, G-reg pass/fail) with a test.

## Bugs and inconsistencies (fix with the parts)
1 ISS-234/ISS-279 cite DES-004 for the bed_rows retirement (wrong item) -> "retires at 5f (ISS-235)". 2 ISS-235 body "C names unchanged"
vs the Q10 addendum -> strike. 3 ISS-264 blocked by deferred ISS-263 -> unlink. 4 ISS-262 premise retired. 5 ISS-279 blocked by deferred
ISS-276. 6 ISS-265 condition false. 7 ISS-238 stale R10 question. 8 Q1 vs Q10 timing (A2). 9 session.hpp:14-15 "Q7" -> Q10 (B).
10 tools/phase2.py core "7" and tools/pstat.py `taskset -c 7`, fixed load < 2.0: derive the core (sched_getaffinity) and scale the load
(phase2.py retires in B; fix pstat.py; regression test). 11 bed_rows_test covers only BedRowBuilder (A0 port). 12 time_counter_name
declared as defined in bed_rows.cpp (move in B). 13 perf_hash_test pins BedRowBuilder hashes (A). 14 reviewed 5e canon only in the build
tree (A). 15 no before/after compare tool (D).

## Order
A0 -> decisions A1-A3 -> A -> B -> D -> C leftovers (ISS-264, ISS-279) -> ISS-238, ISS-237 as their own plans.

## Trace map
OBJ-001 > CAP-001 > REQ-068 > ISS-202: ISS-234 (A; S5 items ISS-261/262/264/279 ...), ISS-235 (B; ISS-288 done), ISS-238, ISS-296 (D),
ISS-231 > ISS-236 > ISS-265. Outside: ISS-237 (REQ-034), ISS-191 (N3), ISS-208 (freeze), ISS-216.

## Owner decisions (2026-11-15)
- A1: not yet: one more round of profiling and optimization first; the optimization plan goes to the owner before any change.
- A2: ABI 6 freezes at the end of B.
- A3: the runner keeps the old default until B.
- A0: port bed_rows_test to run on both engines first; filed as its own item under ISS-235.
- B1: the proposed names (C HL7C_SESSION_OK/_UTF8/_PARSE/_MULTIPLE_MSH/_UNKNOWN_KIND/_MISSING_PID, HL7C_ENUM_SESSION_ERROR; Python
  _core.session_error_names; C++ SessionOptions, SessionOutputs, SessionReport, SessionErr, SessionFixedOutput, session_err_name).
- B2: keep the bed-domain names. B3: delete session_diff_test with bed_rows. B4: keep dispatch_bench a_direct until D; decide at step 8.
- C1: ISS-261 implemented, ISS-262 and ISS-265 retired, ISS-264 unlinked from ISS-263 (after B); DES-004 references and ISS-238's R10
  question fixed. D1: no semantics bump; compare mode in baseline_report.py (item under ISS-296).
