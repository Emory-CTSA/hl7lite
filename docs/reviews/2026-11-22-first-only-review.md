# First-only review (2026-11-22)

Scope: every place that keeps only the first occurrence (segment, repetition, component, rule match, list value) and drops it,
sends it to extras or types it from the first only. Read-only review; no code changed. Trigger: the `--c-store` gate row
(`eval/benches/runners/hl7core/hl7core_runner.cpp` `CStore`) binds OBX-5 with `row_segment` NULL (store_message), so only the
first OBX is typed and every other OBX goes to extras.

Summary: C 9, B 11, A 9.

## C: suspicious (most severe first)

| # | Where | Scenario -> what is lost | Severity |
|---|---|---|---|
| C1 | C ABI `hl7c_parse_plan_extractor_bind` (`cabi/src/c_api.cpp:436`), Python `ParsePlanExtractor.bind`/`store_rows` (`bindings/python/src/bindings.cpp:524`); core `prepare_rows` (`core/parse/extract_prepare.cpp:162`), `store_rows(row_tag)` builds rows with parent kNoSegment (`core/parse/extract.cpp:735`) | Message `OBR(t1) OBX OBX OBR(t2) OBX`, OBR-7 and OBX-5 bound, `store(..., "OBX")`: OBR-7 is message scope, so all 3 rows get t1; the third OBX's own OBR-7 (t2) goes to row-0 extras. The C ABI and Python have no scope / parent parameter, so a C or Python caller cannot get per-OBR values. Documented only as "items of other segments are message-level" (`docs/EXTRACT_WIRING.md:39-44`). | wrong value, silently |
| C2 | `store_segment` "every binding is used" (`core/parse/extract.cpp:425-427`), program path `done_` skips (`extract.cpp:668,689`) | kNoExtras binding (C `set_extras(e, HL7C_NO_EXTRAS)`, Python `set_extras(None)`) or `store_unbound=false`, `store_message` with OBX-5 bound, 5 OBX: OBX 2..5 are neither stored nor counted (no `undecoded`). `hl7core_c.h:187` says "undecoded parts and unbound fields are counted"; for repeats of a used binding and for unbound fields (segments not visited when `visit_all` is false, `extract.cpp:896`) they are not. | data loss, not counted; doc mismatch |
| C3 | Session ADT header (`core/parse/extract_site.cpp:1160-1168`, `header()` 662-700, ADT branch 1220-1245) | ADT^A17 (swap: two PID/PV1 pairs): only the first pair gives the adt_event / patient_to_bed row; the second patient's bed is lost. A34/A40 MRG ignored. `h.dup` only switches the field-supply path; nothing is counted. Known as F11 in `docs/HL7CORE_REVIEW.md:166-168`, no item tracks the A17 part. | data loss, not counted |
| C4 | Gate row `store` (`eval/perf/pstat.py:53-54`, runner `CStore` 87-114) | Every message stores one row: OBX-5 of the first OBX typed, all other OBX whole to extras. Real use is one row per OBX (`row_segment "OBX"`). The gate times an unrealistic shape (fewer typed decodes, more extras pushes) and invites copying the binding. Same binding in `eval/tests/core/capi_test.cpp:208` (fine as a store_message unit test). | perf-measurement shape only |
| C5 | `store_rows` non-row segments (`docs/EXTRACT_WIRING.md:43-44`; `extract.cpp:943-946`) | `OBX NTE OBX NTE`: the NTE notes are not attached to their OBX row; with extras both sit in row 0 extras; a bound NTE-3 is message scope (first NTE typed, repeated on every row). Session's bed kinds do not bind NTE (store_unbound off): OBX notes are not captured at all. Documented, but a user expects per-OBX notes. | data association lost (with extras), dropped (Session) |
| C6 | Value rules (`docs/PROFILES.md:376-379`, `Resolver::plan_for`) | A rule for OBX.5 testing `OBR.4` reads the FIRST OBR, not the OBX's parent: in a multi-OBR message the engine (f32 vs f64) of OBX under OBR 2..N follows OBR 1. Latent: no shipped profile has `value_rules`. Dispatch already has the per-OBR form (`kind_for(message, seg)`). | wrong engine (precision), latent |
| C7 | Session vendor OBX patient codes (`extract_site.cpp:905` `ob == first ? pat : nullptr`, 1255-1258) | Only the first OBR of the first `obx_codes` group is scanned; codes in OBX under a later OBR are ignored (no patient_to_bed source-2 row), not counted. Not stated in `docs/PROFILES.md:365`. | data loss in rare shapes, not counted |
| C8 | Python `Session._adt_kind` (`bindings/python/hl7core/session.py:141`) | A site with two adt-family kinds labels all adt_event rows with the first kind name. Verify whether Records exposes the label per row or per batch. | wrong label (low) |
| C9 | API defaults: `get` vs bindings (`text.hpp:35-58`, `hl7core_c.h:368-372` vs `extract.hpp:277-278`, `profiles/records/common.yaml:35`) | `get(seg, f, rep=0, comp=2)` on `a^b~c^d` returns `b~c` (comp split across repetitions, by the "0 = not split" rule), while a binding / profile `SEG-N.C` means component C of the FIRST repetition. Same words, two meanings. | wrong value for a caller who expects either rule (low) |

Fix plans and regression tests:
- C1: add a scope to the C bind (`hl7c_parse_plan_extractor_bind_scoped(e, seg, field, col, ncols, scope)` with HL7C_SCOPE_ROW/MESSAGE/PARENT,
  ABI 8 additive) and build the row list with parents (last OBR before each row) in `store_record` when a parent-scope item exists;
  Python `bind(..., scope=)`. Files: `cabi/include/hl7core/cabi/hl7core_c.h`, `cabi/src/c_api.cpp`, `core/parse/extract.cpp`
  (`store_rows(row_tag)` parents), `bindings/python/src/bindings.cpp`, `docs/EXTRACT_WIRING.md`, `docs/ABI_CHANGES.md`. Test: capi_test
  and test_extract.py, a 2-OBR message, OBR-7 parent scope -> rows carry t1, t1, t2.
- C2: in kNoExtras / store_unbound=false count each skipped repeat (and unbound field, if intended) in `undecoded`, or fix the header
  text to say what is counted. Files: `core/parse/extract.cpp` (425-427, 668, 689), `cabi/include/hl7core/cabi/hl7core_c.h:187`,
  `core/parse/include/hl7core/parse/extract.hpp:319-326`. Test: capi_test, NO_EXTRAS + store_message, 3 OBX -> undecoded == 2.
- C3: owner decision: one adt_event row per PID/PV1 pair (A17) and MRG handling, or count `errors.shape`/a new `multiple_pid` when
  `h.dup` on an ADT. Files: `core/parse/extract_site.cpp`, `profiles/records/adt_event.yaml`, `docs/HL7CORE_PY.md`. Test:
  test_session.py, an A17 with two beds -> two rows (or the counter).
- C4: bind OBX-5 per row: store with `row_segment "OBX"` (and OBX-14/MSH-7 as now); re-baseline the store row. Files:
  `eval/benches/runners/hl7core/hl7core_runner.cpp`, `eval/perf/pstat.py` comment, the pinned baseline. Test: bench-harness test that
  the store row's rows equal the OBX count (`pytest -m bench`).
- C5: decide: attach NTE (any non-row segment between rows) to the preceding row's extras, and/or a `notes` text column in
  numeric_sample. Files: `core/parse/extract.cpp` (extras placement), `docs/EXTRACT_WIRING.md`, records yaml. Test: `OBX NTE OBX NTE`
  -> each NTE in its OBX row's extras.
- C6: a test on a field of the parent segment reads the row's parent (`plan_for(message, seg, field)` resolves OBR via the
  preceding OBR). Files: `core/parse/sites/*` (Resolver::plan_for), `docs/PROFILES.md:378`. Test: profile example with 2 OBR, rule on
  OBR.4 -> per-OBR engine.
- C7: scan every OBR of every obx_codes group (first value per role still wins) or document first-OBR-only. Files:
  `core/parse/extract_site.cpp:905,1255`, `docs/PROFILES.md:365`. Test: codes under OBR 2 only -> source-2 row.
- C8: label per row, or reject a site with two adt kinds. Files: `bindings/python/hl7core/session.py`. Test: two adt kinds.
- C9: document the difference side by side (HL7CORE_PY.md get, PROFILES.md source paths); no code change.

## B: deliberate, documented trade-offs

| Where | Rule and documentation |
|---|---|
| `store_message`: first non-empty occurrence of a bound field typed, rest whole to extras | `extract.hpp:259-262`, `docs/EXTRACT_WIRING.md:35-38` ("a message with several OBX needs a row per OBX") |
| Scope `message` in `store_rows`: first occurrence decoded once, repeated down rows | `extract.hpp:290-293`; Session uses it only for MSH/PID/PV1/EVN |
| Scalar target: tokens beyond the first (repetitions) -> extras, or counted `undecoded` without extras | `extract.hpp:16-18`, `docs/EXTRACT_WIRING.md:31` |
| Text item `first_rep`, `comp` c = component c of the first repetition; plan item `first_rep`/`comp` only in kNoExtras | `extract.hpp:277-288`; `extract_prepare.cpp:17` enforces |
| Profile sources `SEG-N[1]`, `SEG-N.C` (OBR-21[1], OBX-2[1], MSH-10[1], MSH-11.1, PV1-2.1, PV1-19.1, OBR-4.1) | `profiles/records/common.yaml:35-39`; the whole field is kept where it matters (OBR-4 W, PV1-3 W, PID-3 W) |
| numeric_sample `value` = first number of OBX-5; `value_text` keeps the whole field when more than one token | `profiles/records/numeric_sample.yaml:23-24` |
| Session `first_rep` / `dtime`: first repetition, `errors.shape` counted | `extract_site.cpp:461-467,504-512` (ISS-119/199) |
| PID-3 / PID-5 `select`: preferred repetition, else the first | `docs/PROFILES.md:152` (ISS-142); F12 |
| Waveform period unit: OBX-6 component 1, else 2 | `docs/PROFILES.md:58` (ISS-410) |
| partition_key: MSH-9.1/9.2 typed, 9.3+ to extras | `extract.hpp:274-275` |
| Bench `get/3`: first segment of a name, `.1` = first rep / first comp, OBX-5 of the last OBX; `extract` waveform class from the first MSH-9 / OBR-4; `--extract-bed` batch chosen by the first OBX-2 | `eval/benches/SPEC.md:90,137,176`; runner comment 649-657 |

## A: correct by HL7 or by design

- `Message::find_segment(tag, from)`, C `hl7c_message_find_segment`, Python `find_segment(name, start=0)`: first match from `from` by
  contract; callers iterate (`run_bench.py:772-774`).
- Dispatch rules, recipe rules, vendor `match`: first rule that holds (`docs/PROFILES.md:175,329-341`); dispatch is per OBR
  (`kind_for(message, seg)`, `extract_site.cpp:551,1197`).
- Vendor by first OBR-21 (`vendor_for(m)`): one sending system per message.
- MSH, PID, PV1, EVN once per message (ORU^R01, ADT A01-A08); a second MSH is rejected by default (`multiple_msh`, `docs/PROFILES.md:60`).
- Message kind reported as the first routed OBR's kind (`extract_site.cpp:1209`): rows carry their own kind.
- `channel_type`: first value of the table row (`docs/PROFILES.md:366`): a one-value table.
- `ambiguous_default: first` (DST fold) is a time rule, not an occurrence.
- Regex matcher leftmost-first (`docs/PROFILES.md:233`): ECMAScript semantics.
- Bench `extract` / `records`: every OBX (`SPEC.md:90-91`).

## Repetition / component defaults

| Layer | rep 0 | comp 0 | comp c with rep 0 |
|---|---|---|---|
| C++ `field_part`, `nth_split` (`text.hpp:35`, `split.hpp:134`) | whole field | whole repetition | split of the unsplit text (crosses `~`) |
| C `hl7c_message_get` (`hl7core_c.h:368`) | whole | whole | same as C++ |
| Python `Message.get/span` (defaults 0, 0, 0) | whole | whole | same as C++ |
| StoreBinding item (`extract.hpp:277`) | `first_rep=false`: all repetitions | whole | component c of the FIRST repetition |
| C ABI / Python `bind` | whole field only (no rep/comp/scope) | - | - |
| Profiles `SEG-N`, `[1]`, `.C` | whole | whole | `.C` = first repetition |

0 means "whole" everywhere; consistent across C++, C and Python. The one inconsistency is C9 (comp without rep).
