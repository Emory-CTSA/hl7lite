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

## Stages
Each stage: frugal test selection; `tests/fixtures/conformance/expected/{session,extract}.canon` byte-identical (S4: reviewed
change allowed); the F1 differential test; abi_compat_abi6; speed `flock build/meas/timing.lock .venv/bin/python tools/gate.py
reg BASE HEAD --rows auto`.
- S0 F2 + F3: `core/include/hl7core/extract.hpp`, `core/src/extract.cpp`, `core/src/session.cpp`, `core/tests/session_test.cpp`
  (after ISS-351). reg gate.
- S1 reference + differential test: `core/tests/session_ref.cpp`, `core/tests/session_diff_test.cpp`, `core/tests/CMakeLists.txt`.
- S2 Q1 keys, defaults only: `core/include/hl7core/profile.hpp`, `core/src/profile.cpp`, `core/tests/profile_test.cpp`,
  `docs/PROFILES.md`.
- S3 rejects, memo, grouping, walk, period into PlanExtractor: `core/src/extract_site.cpp` (new), `core/CMakeLists.txt`,
  `bindings/python/hl7core_pybuild.py`. reg gate.
- S4 ADT, patient_to_bed, message rows as StoreBindings; header recipes from Q1: `tests/fixtures/conformance/README.md` if a
  canon changes. reg gate.
- S5 Session becomes a facade: `core/include/hl7core/session.hpp`, `docs/ABI_CHANGES.md`; delete S1 files. reg gate +
  `bench/gate_ab.py --python`; stage ASan; packaging test.

Order: S0 after ISS-351; S5 after ISS-309; all of S0-S5 before relocation S5/S6 (ISS-342, ISS-290), never interleaved.
Proposed items: `.frugal/plans/iss238-site-layer-items.json`.
