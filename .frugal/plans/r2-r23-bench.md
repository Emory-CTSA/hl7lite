# R2 / R23 measurement plan (dispatch overhead, Session vs Extractor, Python glue)

Owner runs it on an idle, pinned core (same pre-flight as Q6, `.frugal/plans/roadmap-2026-10-31.md`). Decides R2 (one row engine
on `PlanExtractor` or a cheaper plan lookup), R10 (extractor handle status) and R23 (Python glue; whether the C ABI stays).
Source: `docs/API_REVIEW.md` section 5 (R2, R10, R23, R24).

## Trace map
Serves OBJ-001, CAP-001, CAP-006, REQ-034 (throughput targets), REQ-068 (Python binding), CON-009 (simple and performant),
CON-011 (bindings are clients of the C ABI, proposed). Items: one `task` issue per bench below, part_of ISS-202 (A, B), ISS-208
(C), plus the kernel bench part_of REQ-058 (D, feeds R24). Proposed in `r2-r23-bench-items.json` after the owner confirms the design.

## Corpus
Synthetic, PHI-free (`bench/gen_corpus.py`, seeded): vitals (NM, 1-4 OBX), alarm, waveform (NA, 125-500 samples), ADT; one
"mixed" file at the production ratio and one per kind. Explicit offsets, float32-exact waveform tokens (ISS-206 rules). Sizes:
10k messages per kind; the mixed file 50k. Every bench reports ns/message and ns/OBX (or ns/sample for waveform), min of 5 runs,
`--budget 0`, group 1 (per message) and group 100 (batched).

## A. dispatch_bench (C++, eval/benches/micro; today core/bench)
Same OBX-5 fields decoded three ways:
- (a) direct: `detail::float_token` / `decode_floats` as bed_rows.cpp:1104-1155 does today;
- (b) routed: `RoutingTable::obx5(first_rep(OBX-2))` lookup + engine `decode()` (engine.hpp), with and without a per-message-type cache of the plan;
- (c) extractor: `PlanExtractor::store_rows` with bed-kind `StoreBinding`s (message columns MSH-7/9/10/3/4/11/21, PV1-3; per-OBX OBX-2/3/4/5/6/7/8/11/14/21).
Report (b)-(a) and (c)-(a) per OBX. Decision rule (R2): (b) within about 5% of (a) -> Session on `PlanExtractor`; otherwise
fix the lookup (cache, table layout) first, then re-measure.

## B. session_vs_extractor (C++ runner, eval/benches)
`hl7core_runner` tasks `full` (Session: parse -> dispatch -> bed rows -> take) against `extract` configured with the same bed
columns (new runner flag `--extract-bed`), same corpus, group 1 and 100. Also `full-take` for the take() cost. Rows: ns/message,
ns/OBX, rows/s, peak RSS. Gives the end-to-end gap that A explains.

## C. glue_bench (Python, eval/benches/python)
`Session.add` per message and `add([..])` in groups of 100, plus `take()`, through:
- pybind11 (`_core` today),
- nanobind (a prototype `_core_nb` with the same four entry points: create, add, take, report),
- cffi ABI mode (a prototype `_core_cffi` generated from `hl7core_c.h`, numpy views via `np.frombuffer` on the span pointers).
Report us/call overhead = Python time minus the C ABI time measured in B for the same messages; and import time, wheel size,
build requirements. Decision rule (R23): glue choice by overhead at group 100 (production call mode) with group 1 as the tie
breaker; C ABI stays unless all of (a) Python is the only non-C++ consumer, (b) rapids shares the core toolchain, (c) the
compiled-glue advantage is material.

## D. kernel_bench (C++, eval/benches/micro) - feeds R24, can run later
Every implementation of every tiered kernel (5.4.1 table) on short fields (< 16 B), long NA lists, long messages; per ISA level
(v2 build: scalar/SSE2/SSE4; v3 build: + AVX2). Output: the per-kernel selection table checked in with its measurements; run on at
least two v3 machines before an entry is fixed (CON-007).

## Pre-flight
Release build, `HL7CORE_BUILD_MICROBENCH=ON`, `HL7CORE_BUILD_BENCH=ON`, `-march=x86-64-v3` (default) and a second build
`HL7CORE_MARCH=x86-64-v2` for D; `_bench` and `_testing` copied into the venv by the owner; one pinned core, turbo off if possible;
record CPU model, kernel, compiler in the ledger (`bench/ledger.py`). Rows go to `bench/RESULTS_NOTES.md` with `--no-ledger --out`
for the sweeps.

## Deliverables
A, B, C, D code and a results table in `docs/API_REVIEW.md` 5.2 (Review cells of R2, R10, R23, R24) with the decisions.
