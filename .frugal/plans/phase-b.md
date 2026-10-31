# Phase B plan (2026-10-31): benchmark definition. Items exist (ISS-194, 193, 201, 206, 189, 197); no new items.

Trace: ISS-194/193/206/189/197 -> REQ-034 (DES-006/016/017/018/019); ISS-201 -> REQ-055 (DES-041), also DES-035/REQ-053, DES-034.
Runs are sequential (one build tree). Tests: `frugal test --changed` after `cmake --build build -j 8`.

## Order
1. Run A (Sonnet, medium): ISS-194 then ISS-193 (both touch bindings.cpp extras_epoch_ns, run_bench.py, records_glue.py; 194 first so 193 deletes it).
2. Run B (Sonnet, small): ISS-197 (checksum_mode hl7core_runner.cpp:578-648 -> `number_digest` tool + ctest; drop --checksum/--cast-f32; update tools/e2e_bench.sh, docs).
3. Run C (design by lead/stronger, glue Sonnet, large): ISS-201+206.
4. Run D (Sonnet, large, two passes: harness+C++/Python, then Go/Rust/Java): ISS-189.

## Acceptance
- 194: no benchmark epoch routine/copy (`rg 'epoch_ns|epoch_token|epoch_parts|--epoch-ns|records_golden'` only tests/TimeParser/docs); records checksum equal on explicit-offset data; golden and offset-less cases in ctest/pytest; test that corpus/fixtures have no offset-less MSH-7/OBX-14.
- 193: extras_numbers, extras_epoch_ns, decimal_token gone from bindings.cpp; thin wrappers in hl7core.bench (decode_numbers_f64 / TimeParser); HAS_EXTRAS_* flags move there; keep extras_table (ISS-190); checksums bit-identical; no C ABI change.
- 201+206: extract/4 in SPEC; waveform+NA float32 via static parse_plan, other classes float64 plan; sums agree on float32-exact waveform data; test of that restriction; FIELD_PLANS/ENGINES/engine_policy.yaml document it.
- 189: every comparable contestant/task emits group=1 and 100 rows; partial tail flushed and timed; ledger key includes group; summaries show both; `--budget 0` tests.
- 197: no --checksum in runner; tool + ctest with fixed digests.

## Owner answers 2026-10-31
a. float64 is a plan-level setting (parse_plan), not a bench path.
b. If the contestant's library returns a typed number, use that return type; if the library returns strings and the benchmark converts, convert to a 32-bit float where the plan is float32 (np.float32 in Python; float32/f32/float natively in Go/Rust/Java), widen to double only for the sum.
c. Each language's native facility for the epoch value; the benchmark does only simple conversion with the language's own functions and types.
d. f32 vs f64 exponent-form variance (f32 `bad`, f64 accepts via parse_double): document it (ENGINES.md, FIELD_PLANS.md, SPEC).
e. REQ-053 must require error emission: f32 too_wide (beyond float range/rules) emits an error with position, not just a count; update REQ-053 text, implement in the plan layer, add the test and implementing-symbol marker (run C).
f. float_token: classification is not on the fast path (the <=8-digit byte loop; float_round/float_slow are NOINLINE); the planner's "per-token classify" claim is corrected, verify the fast-path body (text.hpp after float_slow) and SIMD kernels in run C.

g. Run A follow-ups (owner 2026-10-31): Rust keeps its hand-written epoch_parts (no offline datetime facility; accepted exception); benchmark timestamp rule caps fractional seconds at 6 digits; instants after year 2262 are documented as undefined for the benchmark and left alone.

h. Run C design (owner 2026-10-31): reuse profile `value_rules`/`plan_for` wired into `PlanExtractor` (optional per-thread Resolver, consulted only when rules exist). (1) The float32 rule keys on corpus class AND datatype: class from message dispatch (MSH-9 ORU^R01 is shared by vitals/alarm/lab/waveform in bench/gen_corpus.py; waveform messages are told apart by OBR-4 `69121^MDC_OBS_WAVE_*`, via the profile dispatch), datatype OBX-2 = NA; NOT NA alone. If value_rules cannot condition on kind/OBR-4, report it; extending it is a design decision, ask. (2) extract/4 keeps NO OBX-2 gate in the benchmark? NO: owner says check OBX-2, and contestants convert accordingly (plan by OBX-2 type; float32 for waveform+NA, float64 otherwise). Rewrite the extract/4 definition and every contestant's conversion to dispatch on OBX-2; the audit/test must show who converts what. (3) REQ-053 reworded to the REQ-066 mechanism (count, then BatchReport error with record index and field byte offset, value stored as nearest float, no text echoed; f32 exponent forms `bad`, f64 accepts). (4) Session/bed_rows too_wide error flag: separate issue, not in run C.

## (resolved) open owner questions
a. Where the float64 plan setting lives (plan-level numeric_type vs nm_f64 in engine_policy.yaml; reuse mo_f64/cp_f64?).
b. Python contestants and float32: numpy float32 rounding vs native type.
c. Per-contestant epoch facility for ISS-194 (Go/Rust/Java native fixed-offset arithmetic; fractional-second agreement unverified).

## Findings (from code, planner)
- f64 `number_walk` scalar: exponent/range handling off hot path (falls to parse_double). OK for ISS-195 constraint.
- f32 `float_token` (text.hpp ~1985-2039): per-token wide/round classification plus from_chars + isfinite on the scalar path (feeds too_wide). On the hot path; SIMD kernels (floats_lock, floats_window) unchecked.
- f32 treats exponent forms as bad; f64 accepts them via parse_double: engines disagree on `1e3`; document.
- REQ-053 possible gap: decode_floats stores too-wide/inf values and counts too_wide; check the plan layer turns it into an error. REQ-053 has no implementing symbol or test (uncovered).
