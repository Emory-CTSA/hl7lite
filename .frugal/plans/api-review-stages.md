# API review refactor: open stages

Closed stages (1-7, 9-11, competitor benchmarks, fast dev loop, ISS-238) and the full status at close are recorded in
`docs/history/2026-11-19-phase-d-api-review.md` (phase-d-api-review, closed 2026-11-19). This file keeps the open work.
Phase E (review fixes, validate, ISS-390) started 2026-11-19 on branch `phase-e`, from phase-d f09ea83 (owner).

## Stages

| Stage | Items | Note |
| --- | --- | --- |
| 8. R14 + R24: kernel measurement record | ISS-220 | kernel_bench --check in (0144bce); the measured record waits for a quiet-machine slot (docs/KERNEL_SELECTION.md) |
| 12. R15: spec YAML update | | waits for the hl7 spec update |
| Deferred / scheduled (owner 2026-11-19) | ISS-300, ISS-388 | ISS-388 decided: runner flag skips the lexical check in gate runs (benchmark runs keep it); ISS-300 stays deferred: planner designs the "open only needed rows" contract change after the speed items (I2, I5, I6, O1) |
| Code review 2026-11-19 (Fable): security, correctness, design, speed | ISS-391, ISS-392, ISS-393, ISS-394, ISS-395, ISS-396, ISS-397, ISS-398, ISS-399, ISS-400, ISS-401, ISS-402, ISS-403, ISS-404, ISS-405, ISS-406, ISS-407, ISS-408, ISS-409, ISS-410, ISS-411, ISS-412, ISS-413, ISS-414, ISS-415, ISS-416, ISS-417, ISS-418, ISS-419, ISS-420, ISS-421, ISS-422, ISS-423, ISS-390, ISS-428, ISS-429, ISS-430 | plan review-2026-11-19-code.md (owner walkthrough 2026-11-19); order: security, S1 matcher, correctness, framing out of core (D9), design (D2 last), speed (gated), docs; ISS-390 nanobind C-ABI binding (S2, I7) after |
| Operations review 2026-11-19: validate + message parse/get | REQ-076, DES-058, ISS-424, ISS-425, ISS-426, ISS-427, ISS-431, REQ-077, ISS-432, ISS-433, ISS-434 | plan review-2026-11-19-ops.md: validate opt-in C++ (field rules + datatypes, bytes/warning), C/Python in ABI 8; tree no, render deferred; owner 2026-11-19: Python parity for parse/get (REQ-077): hl7c_message_* in ABI 8, nanobind wrappers with ISS-390, bench rows on the shipped API |
| First-only review 2026-11-22 (owner 2026-11-21) | ISS-447, ISS-439, ISS-440, ISS-441, ISS-442, ISS-443, ISS-444, ISS-445, ISS-446 | report docs/reviews/2026-11-22-first-only-review.md; all in phase E (owner 2026-11-21: store handling affects benchmark times and speed gates; do not gate on logic that does not match usage): ISS-439 A17 both PID/PV1 pairs + counters, ISS-440 scoped bind (C ABI/Python, rows under OBX take their own OBR), ISS-441 count dropped data without extras, ISS-442 NTE per OBX row, ISS-443 value rules read the parent OBR, ISS-444 vendor codes under every OBR, ISS-445 Python adt kind label check, ISS-446 get(comp) vs SEG-N.C docs; C4 = the per-OBX store gate row (ISS-435 follow-up) |
| Phase E additions (owner 2026-11-20/21): get fix, tree/4, operation gate rows, extras write path | ISS-436, ISS-437, ISS-435, ISS-438 | ISS-436 find_segment heads (owner accepted the parse cost; gate.py on a quiet machine before implemented); ISS-437 tree/4 parse inside the timer for every contestant (done; tree rows rerun with the phase E timing batch); ISS-435 operation rows (parse/get/validate x corpora incl. hl7-2-large) in pstat/gate.py plus a C-ABI store-loop row that gates I6 (ISS-416), moved from phase F (owner 2026-11-21) |
