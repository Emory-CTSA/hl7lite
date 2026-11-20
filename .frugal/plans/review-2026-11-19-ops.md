# Operations review 2026-11-19: owner decisions

Source: `docs/reviews/2026-11-19-operations-review.md`. Owner walkthrough 2026-11-19. Implement after the code-review items
(ISS-391..423), before ISS-390.

## Findings (no change)
- parse: clean (one job, zero-copy index). get: clean (public Message primitives; thin runner glue). extract: a scenario.

## Decisions
| topic | decision |
|---|---|
| validate | build: opt-in C++ layer; generated field-rule table from profiles/hl7/hl7_structures (sibling of the routing tables, SHA-pinned); parse/get/extract never call it; counts + positions only (no message text) |
| v1 scope | field rules (unknown non-Z segment, required empty, too long, too many reps/components) + datatype values: NM, SI, DT/DTM/TS, ID/IS format, SN, CQ via the existing decoders and TimeParser; coded values out (no table rows, no code engine) |
| length | count UTF-8 bytes; "too long" is a warning |
| ABI | validate's C call (hl7c_validate_*) and Python wrapper planned into ABI 8, together with ISS-390 |
| seg_term_ | keep (REQ-014 round-trip/fuzz tests); revisit with render |
| tree | do not build; benchmark row stays unsupported |
| render | defer until a use case (de-identification, redaction, ACK, forwarding with edits); benchmark row stays unsupported |
| bench labels | tree/render unlisted in the manifest (unsupported_op) + one SPEC.md note; fix SPEC.md:435 stale message.hpp citations |
| bench/ dir | owner moves the phi_* files; then the lead removes the rest (rm -rf approved for after the move) and re-runs the REQ-014 tests to refresh its evidence |

## Build sequence (validate)
1. Items: REQ (validate), DES (rule table), tasks (generator, Validator + validate_test.cpp, runner hook + manifest/SPEC rows).
2. Generator in tools/codegen emitting the rule table into core/generated, with a pin test.
3. Validator in core/parse (sibling of plan_routing), frugal markers, eval/tests/core/validate_test.cpp (synthetic messages).
4. Runner: generalize the harness get_task hook to op_task; kHasValidate + validate() in hl7core_runner; manifest tasks; SPEC.md row.
5. Gates: frugal test, speed gate (parse/get/extract unchanged), ASan stage; bench tests.
