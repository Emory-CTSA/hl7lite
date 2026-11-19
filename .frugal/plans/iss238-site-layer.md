# ISS-238: site layer into the engine (plan, draft 2026-11-17, planner; owner answers 2026-11-17: Q1 (a) header + rejects; F1 test-only reference; F2/F3 filed as ISS-353/ISS-354, fix now as S0; Q2/Q3 open)

Trace: ISS-238 > REQ-068 > CAP-001 > OBJ-001 (depends_on ISS-235, done).

## Site layer today
`Session::State` (`core/src/session.cpp:274-1180`) around `PlanExtractor::store_rows`: rejects (utf8, parse, multiple_msh,
missing_pid; add_impl 1013-1056), dispatch memo over `Resolver::kind_for` (530-575), OBR grouping (1061-1085, group 836-935),
waveform walk (walk 794-831, period_value 757-790), header recipes (hrecipe 518, header 652; names compiled in kHdrSet/kHdrOut
216-219), Fill items via ScopeFill (366), hand-written ADT / patient_to_bed / message rows (691-753, 1104-1177). The profile
already declares dispatch and kinds (rows, map, channel_type, sample_value_type, sample_period; `profile.hpp:201-227`).

## Findings
- F1 the 5e differential test was deleted at B3 (`core/tests/session_diff_test.cpp`): recreate a test-only reference for the
  stages, delete at S5 (owner decision).
- F2 bug: period_value decodes only f32; an SI/IS period counts numbers.bad (session.cpp:765-772). Fix: PlanExtractor number
  decode for any numeric engine.
- F3 bug: sample selection compares OBX-2 first repetition (session.cpp:827); the router uses the whole field (extract.hpp:166).
- F4 ADT, patient_to_bed, message rows skip plan routing (raw text): stage S4.
- F5 header recipe names are compiled in; the profile schema does not declare them.

## Open questions (owner)
- Q1 profile schema: (a, recommended) extend: `header` block (slot -> field, recipe, outputs) and a `rejects` list of the fixed
  codes, defaults equal today, profile_format stays 1; (b) a general rule language (not asked for). Owner: configurable rejects
  at all, and key names.
- Q2 engine name: (a, recommended) PlanExtractor; (b) a new name.
- Q3 facade vs rename: facade recommended (C and Python signatures unchanged, no ABI 7); a rename or public multi-output
  extractor calls need ABI 7.

## Decisions 2026-11-17 (owner, ABI 7 replan)
O1 the C site rename lands in S5, so ABI 7 is one bump frozen at the end of S6, before step-10 S5/S6. O2 every C profile
name: hl7c_profile* -> hl7c_site*, hl7c_profile_error -> hl7c_site_error, HL7C_E_PROFILE -> HL7C_E_SITE,
HL7C_ENUM_PROFILE_ERROR -> HL7C_ENUM_SITE_ERROR, hl7c_extractor_create's profile wording. O3 compat/abi6 stays unedited and is
skipped at 7 (ABI 5 precedent); an ABI 6 stand-in library must be refused. O4 the C extractor calls are renamed in the same bump:
hl7c_extractor_* -> hl7c_parse_plan_extractor_*; ISS-362 B3 is C++/Python only afterwards. O5 caller-provided batches: the
multi-output store takes N caller batches (no extractor-owned take).

## Public multi-output API (ABI 7, S5)
hl7c_parse_plan_extractor_open(site, outputs, n, &e) (outputs: site bed kinds + adt_event, patient_to_bed, message_unrouted,
message_error; NULL/0 = all in hl7c_session_take order; unknown name -> HL7C_E_RANGE at its index); _output_count; _output_name;
_store_outputs(e, msg, len, source_offset, batches[n], &outcome) (rejects and outcome as hl7c_session_add); _reset_stream;
free/counter/reset_report/set_debug_log reused (site counters = hl7c_session_counter). Plan-mode calls on a site extractor ->
HL7C_E_ARG and the reverse. Python: Extractor.open(site, outputs=None), .outputs(), .store_outputs(message, batches,
source_offset=0), .reset_stream(); report() has the Session.report shape with a site.

## Stages
Each: frugal test selection; session/extract canons byte-identical (S4 reviewed); ISS-355 differential test until S6;
abi_surface + live abi_compat; reg gate `.venv/bin/python tools/gate.py reg BASE HEAD --rows auto`.
- S0 ISS-353/354: `core/include/hl7core/extract.hpp`, `core/src/extract.cpp`, `core/src/session.cpp`, `core/tests/session_test.cpp`. reg.
- S1 ISS-355: `core/tests/session_ref.cpp`, `core/tests/session_diff_test.cpp`, `core/tests/CMakeLists.txt`.
- S2 DES-056 keys, defaults only: `core/include/hl7core/profile.hpp`, `core/src/profile.cpp`, `core/tests/profile_test.cpp`, `docs/PROFILES.md`.
- S3 ISS-356: `core/src/extract_site.cpp` (new), `core/CMakeLists.txt`, `bindings/python/hl7core_pybuild.py`. reg.
- S4 ISS-357: `tests/fixtures/conformance/README.md` if a canon changes. reg.
- S5 ISS-358 ABI 7 (paths after step-10 S3/S4): `cabi/include/hl7core/cabi/hl7core_c.h`, `cabi/src/c_api.cpp`,
  `cabi/CMakeLists.txt`, `core/tests/CMakeLists.txt`, `core/tests/capi_test.cpp`, `core/tests/abi_surface_test.cpp`,
  `core/tests/conformance/conformance_test.cpp`, `core/tests/c/conformance_client.c`, `core/tests/c/c_abi_test.c`,
  `core/tests/abi_surface.txt`, `core/tests/compat/abi7/*`, `core/tests/compat/abi6/README.md`,
  `core/include/hl7core/extract.hpp`, `core/include/hl7core/profile.hpp` (comments naming the C calls),
  `bindings/python/src/bindings.cpp`, `bindings/python/hl7core/session.py`, `bindings/python/tests/test_abi.py`,
  `tests/hl7core_py/test_session.py`, `tests/packaging/*` (ISS-384 consumer), `eval/benches/glue/c_ref.c`,
  `eval/benches/glue/cffi_glue.py`, `eval/benches/glue/nb/core_nb.cpp`, `eval/benches/c/include/hl7core/eval/benches/c/eq_c.h`,
  `eval/benches/c/src/eq.cpp`, `eval/benches/c/tests/eq_test.cpp`, `tests/fixtures/conformance/README.md`,
  `docs/ABI_CHANGES.md`, `docs/HL7CORE_PY.md`, `docs/EXTRACT_WIRING.md`, `docs/GLOSSARY.md`, `docs/DESIGN.md`, `docs/ENGINES.md`.
  Dated reviews (`docs/API_REVIEW*.md`) and `.frugal/` history keep the old names.
  Owner 2026-11-18 (S5 review): output selection lives in core, not C: `core/src/extract_site.cpp`, `core/include/hl7core/session.hpp`
  (a no-beds option if needed), `core/tests/extract_test.cpp`; the C calls forward. Also `eval/benches/glue/CMakeLists.txt`
  (HL7_INC for the ISS-384 include) and `tests/test_cabi_wrapper.py` (allowlist wording). The named-output form lives in
  `core/src/session.cpp` (code added to extract_site.cpp shifted GCC's inlining there: +0.2-0.45% Session instructions); S6 moved
  it into its own translation unit, `core/src/extract_named.cpp`.
  Gates: abi_compat_abi7 (+surface, detects_break), older-library detection (ABI 6 stand-in refused), version match, c_abi
  parity, packaging (SOVERSION 7), reg.
- S6 Session as a facade over S5: `core/include/hl7core/session.hpp`; delete S1 files. reg + `bench/gate_ab.py --python` +
  `tools/test_matrix.sh stage` + packaging. ABI 7 frozen here; ISS-342 depends on S6.
ABI 7 bookkeeping: HL7C_ABI_VERSION 7 (SOVERSION follows), abi_surface regenerated once with --allow-breaking, pin compat/abi7
per compat/abi6/README.md, `## ABI 7` in docs/ABI_CHANGES.md; ABI-literal test pins (test_abi.py, test_session.py) move to 7.

## S3/S4 design (planner 2026-11-17; owner Q1-Q5 open)
- S3: Session::State (session.cpp:274-1201) becomes PlanExtractor::Site in `core/src/extract_site.cpp`, moved as is (in-class
  bodies, member order, anonymous helpers 37-268 with it). extract.hpp: forward `struct Site;`, trailing unique_ptr member,
  out-of-line dtor, friend Session. Private facade API: open_site, store_outputs(msg, source_offset, span<RecordBatch*>),
  site_report, reset_site_report, reset_stream, set_debug_log. No LTO in the build: every per-OBX function stays in the site TU
  (S0 lesson); attributes only if a screen fails and perf annotate names the helper.
- Sub-steps, each screened with `tools/gate.py reg BASE HEAD --rows auto --max 1` (screen limit), cycles `--max 9` at S3 end:
  S3a hook + `tools/rowmap.py` / `.frugal/impact.json` entries; S3b move State into Site; S3c caller batches (O5); S3d header /
  rejects from the profile (after S2).
- S4: adt_event, patient_to_bed, message_unrouted/error as StoreBindings (text items for raw slices, fills for derived values,
  row metadata). Canons byte-identical if: nullable check on empty strings, errors.shape counted only in header()/dtime, first
  PID/PV1/EVN, no unescape, utf8 rule kept, text-only bindings add nothing to numbers. A canon diff is explained cell by cell in
  `tests/fixtures/conformance/README.md` and approved by the owner.
- Scope fixes: `hl7core_pybuild.py` (repo root) scans core/src, no edit; add `tools/rowmap.py`, `tests/test_tools_gate.py`,
  `.frugal/impact.json`, `core/tests/session_test.cpp` to S3; S4 adds `core/tests/session_test.cpp`.
- Risks: ADT rows may exceed the screen in S4 (~15 std::function fills vs ~25 direct writes); one extra call per message (S3b).
- Owner questions: Q1 only multiple_msh and missing_pid can be disabled? Q2 attach Site in S3a? Q3 raw-slice sources as a table in
  extract_site.cpp (no schema regen)? Q4 if S4 fails the screen on ADT rows: accept or keep the hand-written ADT row?
Owner answers 2026-11-17 (S3/S4): Q1 only multiple_msh and missing_pid can be disabled; Q2 attach Site in S3a; Q3 raw-slice sources
as `source:` entries in the schema yaml (regenerates schema/generated); Q4 if S4 fails the screen on ADT rows, stop and report the
numbers. Gates take the timing lock themselves since ISS-376: never wrap gate.py/gate_ab.py in flock.
