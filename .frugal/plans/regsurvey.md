# Register-pressure fixes from the 2026-11-18 survey (ISS-385..387)

Survey: `build/meas/regsurvey/report.md` (not committed; build/). Owner 2026-11-18: all three, in order; ISS-388 filed, decide later.

## Trace map
REQ-034 (throughput targets) > ISS-385, ISS-386, ISS-387. REQ-032 > ISS-388 (no work now).

## Steps (each: variants, durability check, gate, one commit)
1. ISS-385: `core/include/hl7core/engines/f32.hpp`: ListMark::bad's append out of line (noinline, never cold), `[[unlikely]]` at
   the call in decode_floats_marked.
2. ISS-386: `core/src/extract.cpp`: store_program/row_program keep `typed` (and the row counter) in locals written back on
   return; op_sib and the plan_for/utf8 text tails noinline + `[[unlikely]]`.
3. ISS-387: `core/src/extract.cpp`: put_fit's time branch into a noinline helper.

Keep rule (ISS-382 method): check the hot loop in objdump for rsp/rbp spills before and after; instruction screen first
(perf stat instructions, REG_INSTR); durability: the gain holds at -O2, at another -march, and after an unrelated edit; then
`.venv/bin/python tools/gate.py reg --rows auto --base-sha BASE HEAD_RUNNER`. Drop a step that fails; record numbers in the
commit body. Canons stay byte-identical.
