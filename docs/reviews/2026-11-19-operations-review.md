Blueprint: hl7core operations review (phase-d, d036b2f). Read-only; no builds or tests run.

Summary: parse is clean. get is made of public primitives with a runner-local composition. Validate is worth building as an opt-in C++ layer. Tree and render should not be built now.

## Section 1. Operations today

| op | entry points | shared machinery | verdict | fix |
|---|---|---|---|---|
| parse (C++) | `hl7core::parse(buf, Message&[, ParseOptions])` message.cpp:336-345, header message.hpp:356-357. It goes to `parse_as` (message.cpp:320) and then `Message::parse_impl<Scan,Esc>` (:119-317). The scan tier is picked at compile time by `__AVX2__`/SSE2, with no runtime dispatch (kernels/simd.hpp:15,57; owner Q1 2026-11-16). | Used by Session/PlanExtractor (core/parse/extract.cpp:197), `parse_batch` and the runner. | clean | None. It does one job: strip BOM/MLLP, validate MSH and separators, then build the offset index (zero copy; `body_` is a view of the caller's buffer). It decodes no values. Escape and repetition flags come from the same scan, and `ParseOptions::escape_flag` can switch them off. |
| parse (benchmark) | hl7core_runner.cpp:353-367 (`process`, extract=false): `hl7core::parse` plus `g_sink += segment_count()`. `--task parse` sets `g_tokenize` (:916). Segments, OBX and values are counted lexically after the timer (`untimed_counts` :576, `lexical_counts` :253). | Same `process()` as extract. The extract branches are after the early return. | clean | None. The `#if HL7CORE_RUNNER_LEGACY_LIB` branches (:342-365) are A/B glue for an old library, not core. |
| parse (Python) | No `Message` handle exists. The product module `_core` (bindings.cpp:280-661) exposes only Batch, Extractor, Profile, Session and split_buffer. Parse reaches Python only through the bench module `_bench` (bench.cpp:228-265, `scan`/`scan_one`/`scan_buffer`), which wraps the C++ `hl7c_scan_messages` function. That function lives in the bench component `hl7core_bench_c`, outside ABI 7 (hl7core_c.h:329). | none | benchmark-only | Intended. SPEC.md:436 and run_bench.py:69 (`PY_TASKS` is `("parse",)`) already say so. Nothing to fix. |
| parse (C ABI) | No `hl7c_parse*` function. ABI 7 has only Session and extractor calls, and those parse internally. | none | absent by design | none |
| get (core) | There is no `get` function. A caller composes `Message::field(i,n)` (message.hpp:198), `FieldCursor`/`fields(i)` (:212-242), `for_each_field` (:248), `find_segment(tag,from)` (:167), `is_segment`/`tag`/`exact_tag`, `segment_tag("PID")` (:331), `for_each_repetition`/`for_each_component` (kernels/split.hpp:135-136) and `Separators`. | find_segment is used only by the runner and tests (message_test.cpp:531-579). No product code calls it. | clean (public primitives) | None. An absent segment gives `SIZE_MAX`, and `field(SIZE_MAX,n)` returns empty because it is bounds-checked, so a missing read is safe. |
| get (benchmark) | hl7core_runner.cpp:549-575. `prep` (:550) is the untimed parse plus a last-OBX scan. `first_seg` (:558) calls `find_segment`. `comp1` (:561) takes the first repetition and first component by calling the library splitters. `get` (:569) does the 6 reads. Harness hook: runners/cpp/harness.hpp:84-88 (`kHasGet`, `Parsed`, `prep`, `get`), set at hl7core_runner.cpp:281. | Only public Message API. The only glue is "first repetition, first component" and "last OBX", which are paths in the benchmark spec. | clean (thin glue) | None needed. Offer as an option only: a core helper for "first component of first repetition" is small. Do not add it unasked. |
| get (Python) | not exposed (SPEC.md:436 says "no message-level get"). | none | absent | To add one it would need a new C call, so ABI 8. Not recommended (see 2). |
| extract/records | Run through PlanExtractor and the Session routing. These are scenarios (parse + get + decode), not operations. | | out of scope here | |

I found no case where get is implemented through the extract or plan machinery. get reads the index directly.

Bugs found: none confirmed in parse or get. Observations, each stated tersely:
1. SPEC.md:435 cites stale lines (`message.hpp:1-5,137`, `:185`). The current locations are `body()` :129, `find_segment` :167, `has_rep` :190, `field` :198. Fix: update the citation when SPEC.md is next edited. Impact: documentation only.
2. `seg_term_` is filled in a separate pass after the scan (message.cpp:296-303, ISS-382). It exists for REQ-014 (L1 round trip). The only consumer is `testutil::emit` (eval/tests/core/text_helpers.hpp:70), because `Message::emit` was removed from the product by R13/ISS-207 (docs/API_REVIEW_2026-11-14.md:629). `body()` already holds the exact bytes, so the round trip is lossless without `seg_term_`. Impact: a small parse cost and memory for an index that only a test reads. Fix plan: this is Q3 below, not something to do now.
3. `frugal trace-req REQ-014` reports NOT PROVEN with stale-pass evidence and a link to `bench/records.py::`, which is gone. Git status shows an untracked top-level `bench/` (only `__pycache__`, glue, results, runners). It looks like a leftover of the eval/benches move. Fix: the owner moves or removes `bench/`, then re-run the REQ-014 tests and `frugal req baseline REQ-014`.

## Section 2. Design cards

### validate: IMPLEMENT (C++ only first)
- Definition: given a parsed `Message`, return a list of position-only issues (segment index, field number, issue code, byte offset) plus counts per issue class. No input text is held, matching the Status/Quarantine/BatchReport style (REQ-036) and keeping data out of reports.
- Who uses it: ingest gates and data-quality counters, the same people who read `BatchReport` and the Session reject classes. It also covers the benchmark's `validate` operation, which is NON-COMPARABLE across libraries (SPEC.md:187), so partial coverage is acceptable.
- Spec source (`.frugal` items checked: REQ-055 and DES-044 for the router, which `parse()` never calls):
  - Use `profiles/hl7/hl7_structures/vNN.yaml` (11 versions, from HAPI). It holds `datatypes: NAME: [component types]` and `segments: SEG: [{n, type, reps, len, req}]`. docs/API_REVIEW.md:683-684 says it is "extracted but never used by the product", so this is its first consumer.
  - `profiles/records/*.yaml` is not a message spec. It describes the output columns of extracted records (for example adt_event: field names, types, nullable). The Session builders and reject classes already enforce it on the output side, so it should not drive message validation.
  - The router tables (field_engines.v2.h7fe, `RoutingTable`, router.hpp:110-160) give version, segment tag, field to engine plan. They carry no req, len or reps, so they cannot validate alone.
- Pattern to reuse, not a new abstraction: follow `RoutingTable`. That is a generated, SHA-checked, immutable table with a perfect hash on `(version via MSH-12, segment tag, field)`, built by `tools/codegen/gen_routing_tables.py` and read by `version_index`/`field_plan_id`. Add a sibling generated table of field rules ({req, max reps, max length, datatype id, component count}) from the same YAML, loaded the same way, with the generator test pattern in eval/tests/python/unit/test_engine_policy.py:424. It stays opt-in, and parse, get and extract never call it.
- Checks, in order of value, v1 first:
  - unknown segment (non-Z);
  - required field empty or missing;
  - field longer than `len`;
  - too many repetitions, checked only when `has_rep(i)` is true, so a segment without the repetition separator costs nothing;
  - too many components or subcomponents.
- Deferred checks, with reasons:
  - Segment order and cardinality. The structures YAML has no message structures (no groups or order), only datatypes and segments. This needs a new extraction from the HAPI source (`gen_hl7_structures.py --hapi-src`, external), so it is an owner decision.
  - Datatype value checks (NM, DT/TS, SI). These could reuse the engines and TimeParser, but they cost more per field.
  - Coded values. `profiles/coding/hl7_value_coding.csv` has no data rows yet, the `code` engine is not built, and the `tables` section of hl7_spec.lock is only a hash.
- API (C++): a `Validator`/rule-table class built from the generated bytes, with `validate(const Message&, ValidationReport&)`. The report holds counts per issue class and a caller-provided bound for retained issues. Reuse `RoutingTable::version_index(MSH-12)`; an unknown version gives an `unknown_version` issue. No literal cap and no per-hardware constant: a count-only mode is the default and the retained-issue capacity is a caller argument.
- API (C ABI): C++ only for v1. A C call needs ABI 8 (additive, ABI 7 stays frozen) and docs/ABI_CHANGES.md. Python is a thin wrapper over `hl7c_*`, so a Python `validate` also needs that C call. Recommend ABI 8 only when a Python or C consumer exists.
- Cost: parse, get and extract are unaffected. The new work is one walk over segments with `for_each_field` or `FieldCursor`, a size comparison per field, and a memchr for the component separator. Length is in bytes versus characters; see Q2.
- Hardware constants: none, as designed above.
- Items: `frugal trace-req REQ-014` showed nothing for validate. No existing REQ covers message-level validation (DES-054 is the benchmark design). A new REQ and DES need `needs:` test coverage, and the implementation adds `frugal: REQ-nnn` markers on the table class, the generator and the Validator. I did not create or check item IDs for this.
- Tests:
  - new `eval/tests/core/validate_test.cpp` (core, registered in the eval/tests CMake), using synthetic messages and no phi_* files;
  - a generator pin test next to test_engine_policy.py;
  - a perf check that parse and get did not change (`frugal select` and eval/perf/gate.py).
- Recommendation: implement as a C++ opt-in layer. The spec data exists. The runner can call it, and it gives hl7core a real `validate` row.

### tree: DON'T (leave unsupported)
- Definition: the benchmark's tree is "the library's navigable, named or typed tree of the whole message" (SPEC.md:137, :426). hl7core has a flat offset index at field granularity. Repetitions, components and subcomponents are split on demand by `for_each_split`. There is no named or typed model, because the product's typed output is columnar (Batch).
- Who would use it: nobody identified. The owner says the same (TODO.md:12-16).
- If forced: a view over `Message` (no copy), such as `for_each_leaf(msg, f)` walking segment, field, repetition, component, subcomponent with the existing splitters. It would be a visitor, not a tree type. It adds no data, only convenience. That does not meet "a new abstraction needs a reason."
- API (C ABI): none. Python: none.
- Cost: none on parse.
- Benchmark: keep `tree` as ✗ (SPEC.md:435 already says "flat index"). Some libraries count as partial, such as rust-hl7-parser (SPEC.md:439), but there it is a direct library feature. For hl7core it would be harness-written glue, which breaks the "tool's direct function per operation" rule.
- Recommendation: don't build. Revisit only if a named-path accessor (for example `get("PID-5.1")`) is ever wanted, since a visitor is then trivial.

### render: DEFER (not now)
- Definition: the benchmark wants "write the parsed, unmodified message back to ER7 text", and `exact` compares with every terminator normalized to `\r` (SPEC.md:184).
- What hl7core already has: `Message::body()` is the exact buffer minus BOM/MLLP, held as a view. So for an unmodified message render is already free and byte-exact. This is the same situation as go-bugs5382's `String()`, which the owner kept with a note (SPEC.md:447). Timing `body()` would measure nothing.
- What was removed: `Message::emit` (rebuild from the index) was deleted as test-only code (R13, ISS-207, API_REVIEW_2026-11-14.md:629). It survives as `testutil::emit` (text_helpers.hpp:70), which asserts that the index reproduces the body and verifies REQ-014 (message_test.cpp:150-184). Putting `emit` back into the product would reverse that decision without a user.
- Real render needs mutation: set a field or build a message. Message is an immutable view, and no setter or builder exists (it is a separate feature, outside OBJ-001 parse/extract scope). Mutation also needs the inverse of `unescape`, which was removed from the product too, so a setter must escape the field, component, repetition, escape and subcomponent separators.
- If built later:
  - Byte-exact mode: `body()` plus the stored terminator runs (`seg_term_`, which parse already pays for). BOM and MLLP are not restored, since parse strips them.
  - Canonical mode: `\r` terminators.
  - Both modes would need `seg_term_` exposed through a public accessor (today it is only reachable through `detail::MessageAccess`).
  - Escapes are untouched for an unmodified message (raw bytes pass through).
- Python and C: a new C call, so ABI 8. Not needed.
- Recommendation: defer until a use case exists (de-identification, redaction, ACK building, forwarding with edits). Keep render ✗ in the benchmark for now.

## Section 3. Benchmark runner glue (minimal rule)

- Harness change. harness.hpp has `has_get` (:87-88), the `--op-checksum` branch (:108-134: `task == "get"`) and `get_task` branches at :215, :248, :304-378. `op_checksum` prints `found:raw_len` for get. To add validate, generalize the `get_task` bool to an `op_task` hook, once, instead of copying it per operation. Add `kHasValidate` plus `static void validate(const Parsed&, OpSum&)` with `a` = errors and `b` = warnings, which is the `errors:warnings` checksum of SPEC.md:138. Reuse `Parsed`/`prep` (the parse stays untimed).
- hl7core_runner.cpp: add `kHasValidate = true` near :281 and the `validate()` function near :569 that calls the Validator directly (the tool's own function). Add `validate` to the manifest `tasks` for hl7core (runners/manifest.json) and to the table in SPEC.md ("Operations per contestant", hl7core row: validate becomes ✓ or partial, with a note about the field-rule scope and that structure order is not checked).
- render and tree: leave `render` and `tree` unlisted in manifest `tasks`. They then give `skipped` rows with `skip_reason` `unsupported_op` (SPEC.md:193-194). No glue.
- hl7core-py: stays at `parse` only. If ABI 8 exists later, validate would be `_core.validate` as a thin wrapper, a separate decision.
- Tests: eval/benches/tests/test_bench_operations.py compares each runner's `--op-checksum` with an oracle. Validate is NON-COMPARABLE and has no oracle in `op_oracle` (bench_support.py), so add only a smoke check that the checksum prints and the error count is stable on fixtures. Bump `validate/2` in `SEMANTICS` (run_bench.py) only if the work definition changes. Per the owner rules, run the bench tests with `frugal test --cmd-file tools/bench_tests.cmd`, and re-run only the changed rows.

## Section 4. Open questions for the owner

1. Scope of validate v1. Options: (a) field facts only (req, len, reps, components, unknown segment); (b) also message structure (segment order and cardinality), which needs the HAPI message-structure extraction, an external source; (c) also datatype and coded values. Recommend (a). It uses data already in the repo, has no external dependency and gives a real benchmark row. (b) later if wanted.
2. Length unit and severity. HAPI `len` can be bytes or characters, and some versions (2.5 and later) deprecate maximum length. Options: count in UTF-8 bytes and report as a warning; or characters and an error. Recommend counting bytes and reporting "too long" as a warning, because HL7 lengths are advisory and bytes is cheap and exact on the index. Needs the owner's call.
3. `seg_term_` (cost without a product consumer). Options: (a) keep it and promote `emit` to the product, which is render and needs a use case; (b) keep it as the index invariant that `testutil::emit` tests, as now; (c) remove it and the fill pass (message.cpp:296-303) and replace the emit tests with a `body()` identity check, saving a short pass per parse. Recommend (b) now (REQ-014 and its fuzz tests depend on it) and revisit when render is decided.
4. ABI 8. Needed only if Python or C must call validate or render. Recommend no ABI change now (C++ only), and add `hl7c_validate_*` in ABI 8 when a consumer exists.
5. Benchmark labels. Recommend `tree` and `render` stay unsupported, with a one-line SPEC.md note ("hl7core: no tree model, no writer; body() is the stored text"). Alternative: record a render row timing `body()` with a note, which measures nothing and is not recommended.
6. Stray `bench/` directory at the repo root (untracked). The owner moves or removes it; the REQ-014 stale link above probably comes from it.

## Build sequence if validate is approved

1. The new REQ/DES via the frugal-capture skill (Q1 and Q2 answered first).
2. Generator: extend `tools/codegen` (or a sibling of gen_routing_tables.py) to emit the field-rule table from the structures YAML into core/generated, with its SHA pin test.
3. Core: the table reader and Validator in core/parse (a sibling of router.hpp) with `frugal: REQ-nnn` markers, then `validate_test.cpp`.
4. Runner: the harness hook generalization, then the hl7core_runner `validate()`, manifest `tasks` and SPEC.md rows.
5. Verify, in this order: `frugal select --policy .frugal/impact.json`, `frugal test`, the perf gate (parse, get and extract unchanged), then at the stage end `tools/test_matrix.sh stage` (ASan+UBSan), and at phase close the full matrix plus the bench tests.

Relevant files: /home/tpan/src/hl7lite/core/parse/parsers/include/hl7core/parse/parsers/message.hpp, /home/tpan/src/hl7lite/core/parse/parsers/message.cpp, /home/tpan/src/hl7lite/core/parse/dispatch/include/hl7core/parse/dispatch/router.hpp, /home/tpan/src/hl7lite/profiles/hl7/hl7_structures/v25.yaml, /home/tpan/src/hl7lite/eval/benches/runners/hl7core/hl7core_runner.cpp, /home/tpan/src/hl7lite/eval/benches/runners/cpp/harness.hpp, /home/tpan/src/hl7lite/eval/benches/SPEC.md, /home/tpan/src/hl7lite/eval/tests/core/text_helpers.hpp, /home/tpan/src/hl7lite/bindings/python/src/bench.cpp, /home/tpan/src/hl7lite/cabi/include/hl7core/cabi/hl7core_c.h.

Offer: if the plan is approved, I can record it as items (REQ for validate, DES for the rule table, tasks for generator, core, runner, and a note recording the tree and render decisions) with the `frugal-capture` skill; you decide, I will not create any.
