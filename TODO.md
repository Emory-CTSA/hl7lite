# TODO

## Site tables
- **Bed name mapping.** A site table maps the PV1.3 location (point of care^room^bed^facility) and device-feed bed/monitor names to one canonical bed id. It loads at run time with the site. It is site data passed by path, never stored in the repo; tests use synthetic names.
- **CAPSULE code semantic mapping.** A site table maps OBX.3 codes in the `CAPSULE` coding system (for example `1930^^CAPSULE`) to their meaning: quantity, unit, value kind, or "identifier, do not decode". It feeds `value_rules` (engine per code) and flags codes whose OBX.5 carries PHI, so extraction and statistics skip them. Related: the pinned coding tables (REQ-038) and the planned `code` engine.

* revise and update documentation.  include API documentation and  examples, overall workflow, specific optimization approach documentation.
* reorganize and consolidate code for benchmark and tests into appropriate directories.  tools should also be split.  Goal is to have a clear grouping of minimal core package, core binding packages, testing package, and benchmarking, and tools packages including io, for deployment.
* reorg repo so that schema handling, site loading, parse_plan_routing, and value generators (parsers) are placed in logically organized directories, IF they can be considered as modules.
* clean up and simplify code.  should engine.hpp and engine.cpp be split into multiple engines?
* build the API documentation.
* tree, render and validate operations for hl7core (owner 2026-11-18; the competitor benchmark has them, hl7core does not): add
  each only if it makes sense.
  - validate: probably useful; the YAML specification (profiles/records/*.yaml, the hl7 spec) may drive it.
  - tree: unsure what an hl7core tree would be or who would use it.
  - render: useful for round-tripping (lossless L1 round-trip, REQ-014); likely needs a real use case first.
* next edit of cabi/include/hl7core/cabi/hl7core_c.h (owner 2026-11-19): its comment "(corpus.hpp RecordSplitter)" should name
  hl7core/parse/framing/framing.hpp (corpus.hpp became tools/io mapped_file.hpp in step-10 S7). Comment only; pinned abi7 copy stays.
* register-pressure audit of the other hot loops (owner 2026-11-18). ISS-382 found that parse_impl's block loop kept its values on
  the stack because an inlined cold helper (`grow`) could allocate; moving it out of line (noinline, never `cold`), marking its call
  `[[unlikely]]`, carrying one fewer value between blocks and filling seg_term after the scan cut parse instructions 3-13%
  (487e7f5). Are there similar opportunities elsewhere (number/time kernels, store_rows / store_segment, the site walk,
  extract_site.cpp, RecordSplitter)? Use profiling to find them: per hot function, perf annotate + objdump for rsp-relative spills inside
  loops and inlined allocation/slow paths, then the same isolate-by-variant method and a durability check (`-O2`, another march, an
  unrelated edit) before keeping a change; gate each with eval/perf/gate.py.

## Plan outline (owner 2026-11-10; status 2026-11-16; stage table: `frugal plan status`, `.frugal/plans/api-review-stages.md`)
File/DB output is out of scope for A. Order of work: `docs/API_REVIEW_2026-11-14.md` section 5.3.

- **A. HL7 v2 processor: parsing, typed output records, input framing** (OBJ-001; CAP-001..008)
  - **A.1 Code refactor and clean-up** (API_REVIEW_2026-11-14 steps 1-12)
    - Done: steps 1-4, 6, 7 (7a R8, 7b binding slimming, Python A/B gate cb6936d), environment (one Python, `.venv`, ISS-293),
      pre-refactor throughput baseline (ISS-296/297, `bench/results/pre_refactor_baseline.md`).
    - **A.1.1 Step 5, Session on ParsePlanExtractor** (`step5-refactor.md`, approved part by part 2026-11-15). Optimization round
      (`iss237-reuse.md`): ISS-237 batch reuse and ISS-264 kept; ISS-300, ISS-303 deferred. Post-round gate failed (new/old
      0.90-0.97). Row program (`compiled-store-program.md`): S1 ISS-304 kept (vitals new g100 -2%), S2 ISS-300 and S3 ISS-305 not
      kept. **Owner 2026-11-16: switch at the measured ratios (alternative A).** Done: ISS-306 + ISS-322 (d64ff0f), ISS-321
      (0fa375a), A = ISS-234 switch (e309b39), B = ISS-235 (old engine deleted, renames, NumberCount alias gone, ABI 6 frozen).
      Next: D = after-run vs the baseline (ISS-299; record = bench/step5_baseline.py + bench/baseline_report.py; phase2.py retired 2026-11-18, owner); ISS-202;
      Session speed work on Session alone (gate.py).
    - **A.1.2 Step 8, kernels** (stage 8): ISS-291 and ISS-087 (text.hpp split, 4c9543b) done. ISS-307 per-call SimdTier
      (`iss307-simd-tier.md`, approved; also fixes ISS-210 and the HAVE_* macro bug) before ISS-309; ISS-220 kernel_bench waits for
      ISS-307 (`iss220-kernel-bench.md`); ISS-308 v2 preset; ISS-302 Buffer type: profile first, retire under 1% (`iss302-buffer-type.md`).
    - **A.1.3 Step 9, framing, cabi lint, build targets** (`stage9-framing-cabi-lint.md`, approved): ISS-309 framing.hpp,
      ISS-310 whole store sequence into core (after the switch), ISS-311 cabi lint, ISS-312 shared libhl7core-c, ISS-313 _bench and wheel.
    - **A.1.4 Step 10, directory move** (ISS-207, no plan yet), ISS-289 (`iss289-bench-over-c-abi.md`, accepted), ISS-290
      (`iss290-extract-split.md`, waits for ISS-207); step 11 docs (ISS-200, ISS-010); step 12 spec validation (waits for the spec YAML).
  - **A.2 Competitor benchmarks** (`bench-contestants.md`, approved 2026-11-16): ISS-314..320, 13 contestants (Rust hl7-2,
    hl7v2 (AGPL, own binary), hl7v2-parser, rust-hl7, hl7-parser 0.3, er7; Node hl7, hl7-parser, health-level-seven-parser; Go
    Bugs5382/go-hl7 on go1.26; .NET NHapi, HL7-V2, HL7.Dotnetcore on a repo-local .NET 10 SDK); one-time fetch ISS-315 first.
  - **A.3 Test runtime reduction** (REQ-074, `test-modules.md`): ISS-248..257; CI job ISS-247 once a CI service exists.
- **Speed-gate rules** (owner 2026-11-16, `step5-refactor.md`): median of 9 decides the switch gate; identical disassembly needs no
  timing gate; best of 5 off the hot path, 9 on it; instruction screen first; profile before building; quiet machine while timing;
  ASan once per stage.
- **Small open items**: conftest hardening (a stale staged build fails, not skips); `eval/perf/test_matrix.sh` leaks its temp log on a
  failed build (fix not decided); proposed gate command wrapping pstat.py/gate.py (not decided); frugal bugs: 9 (open by choice),
  12 likely fixed in 0.3.3, frugal-capture skill example uses `"ref": "two"` (CLI needs `$name`).
- **Phase close-out** (AGENTS.md): `frugal usage collect` + phase label, `eval/perf/test_matrix.sh asan`, slow tests, packaging.

### Plan files by outline node (paths under `.frugal/plans/`)
| Node | Plan | Items |
|---|---|---|
| A.1 overall | `api-review-stages.md`; `docs/API_REVIEW_2026-11-14.md` | stage table |
| A.1.1 step 5 | `step5-refactor.md`, `iss237-reuse.md`, `compiled-store-program.md` | `compiled-store-program-items.json` (DES-050, ISS-304..306) |
| A.1.2 step 8 | `iss087-text-split.md`, `iss307-simd-tier.md`, `iss220-kernel-bench.md`, `iss302-buffer-type.md` | `iss307-simd-tier-items.json` (DES-051), `iss220-kernel-bench-items.json` (ISS-307, ISS-308) |
| A.1.3 step 9 | `stage9-framing-cabi-lint.md` | `stage9-framing-cabi-lint-items.json` (ISS-309..313) |
| A.1.4 step 10 | `iss289-bench-over-c-abi.md`, `iss290-extract-split.md` | |
| A.2 | `bench-contestants.md` | `bench-contestants-items.json` (DES-052, ISS-314..320) |
| A.3 | `test-modules.md` | `test-modules-items.json` (REQ-074, DES-048, ISS-248..257) |
| earlier steps | `roadmap-2026-10-31.md`, `r2-r23-bench.md`, `night/step3-abi6.md`, `r4-r5-reports-tables.md`, `night/step6.md`, `step7b-r11-r12.md`, `pre-refactor-baseline.md` | |

## Roadmap
Order of work, owner decisions and open questions: `.frugal/plans/roadmap-2026-10-31.md` (items ISS-189 to ISS-208; API placement, names and deprecations: `docs/API_REVIEW.md`; renames: `docs/GLOSSARY.md`). The reorganization bullets above (packages, directories, engine split, documentation) belong to phase D of that roadmap and have no items yet.

## History
Earlier status notes (phases A-C, 2026-11-02 and 2026-11-07) are in git history (`git log -p TODO.md`) and
`.frugal/plans/roadmap-2026-10-31.md`.
