# Plan: hl7lite baselines (v0.1.0, v0.1.5, v0.2.0) and an independent hl7core Python binding

## Context
Owner ruling 2026-10-28: hl7lite must stay the original program and serve as a measured baseline; it was instead turned
into a compatibility layer over hl7core (Group C) and its time handling was rewritten (ISS-120/123). The hl7core Python
binding must be implemented independently, following the same interface but without hl7lite's limitations (e.g. the three
hard-coded ORU OBR codes), and measured independently next to C++ hl7core. hl7lite and hl7core output may differ; every
difference is the owner's decision. This supersedes steps S5-S7 of the earlier plan (ISS-116/117/118) and the goal of
REQ-068 / ISS-093 ("hl7lite extraction replaced by hl7core"); S1-S4 (characterization, fixes, profile packaging, engine
parity) are done and their tests are reused below. ISS-107's C++ legacy row builder stays until the new binding replaces it.

Decisions from the owner (binding):
- v0.1.0 = commit 25c5e25 as is (tag `hl7lite-v0.1.0`).
- v0.1.5 = v0.1.0 + Group A (defect fixes) + Group B: zone source from the profile (no TZ env var), gap/fold rules
  (stateless: gap shifts forward, fold takes the first (DST) occurrence) and epoch-ns representation. No Group C, no Group B new code.
- v0.2.0 = v0.1.5 + Group B new code (hl7_time.py, hl7_time_fast.py, rewritten parse_time_tz.pyx / c_scan_time_batch)
  + resolution (per-message TimeStream, stateful walk-back fold). No Group C.
- Group D tests stay out of the baselines; they live on main and run against a baseline checkout.
- Baselines are git tags + branches built via worktrees. CHANGED (owner, after review): main does NOT carry v0.2.0.
  main keeps only the hl7core Python binding layer plus whatever compatibility layer is needed to run the Group D tests;
  `hl7lite/`, `io_utils/`, `emory/` leave main (they live in the tags/branches and are reached through worktrees).
- The hl7core binding handles ADT as well as ORU: ADT messages yield adt_event rows (event_code, event_time) and feed the patient-to-bed map.
- hl7core binding: patient-to-bed mapping is separate from bed-centric data (vitals, alarms, waveforms) and from
  patient-centric data (lab, orders, diagnoses). Patient-centric kinds are delayed (not in this plan beyond leaving room in the API).
  Parquet writers, file reading and convert_msg_to_json exist in hl7core only for testing.

Group A = R-02 key/epoch/sentinel fixes and empty patient infos, whitespace chunk skip, empty OBX.5 (R-04), unknown-OBR
signal init, verify_message repair, read_hl7_file_for_segment repeats, ISS-011 load_bed_parquets, get_file_list sort/depth,
hl7_type dedup, ISS-017 filename sanitization. Group C = hl7_core_path.py, `engine=`/HL7LITE_ENGINE/_CoreMsg/_convert_core
in hl7_io.py, packaged emory profile (setup.py, MANIFEST.in, hl7lite/data). Source of truth for what changed:
`git diff 25c5e25 HEAD -- hl7lite io_utils emory` (11 files, +1031/-89).

## Part 1: baselines (git state; approved by approving this plan)
Safety first: `git tag pre-baseline-restore HEAD` (everything stays recoverable). Then
- B1 `git tag hl7lite-v0.1.0 25c5e25`.
- B2 `git worktree add <scratch>/hl7lite-v0.1.5 -b hl7lite/v0.1.5 25c5e25`; in that worktree only hl7lite/, io_utils/, emory/
  (and the Cython build files) change: apply Group A hunks and the Group B zone/fold-gap/epoch subset by hand-merging from
  HEAD's versions (hunks are interleaved with Group C and B-new in hl7_io.py, hl7_ds.py, hl7_datatypes.py, parse_time_tz.pyx).
  Zone source: HL7LITE_PROFILE JSON `tz.zone`, else an `emory/` package-data default (America/New_York); no process TZ,
  Cython offset-less path replaced by zoneinfo in Python (stateless; v0.1.5 is slower on offset-less time parsing, ~110k/s
  class; that cost is what v0.2.0's fast path recovers). Commit(s) on the branch; tag `hl7lite-v0.1.5`.
- B3 `git worktree add <scratch>/hl7lite-v0.2.0 -b hl7lite/v0.2.0 hl7lite-v0.1.5`; add hl7_time.py, hl7_time_fast.py, the
  rewritten parse_time_tz.pyx, TimeStream resolution in hl7_ds.py/hl7_io.py/hl7_datatypes.py (from HEAD, minus Group C); tag `hl7lite-v0.2.0`.
- B4 Remove hl7lite/, io_utils/, emory/ from main with `git rm -r` (tracked deletions only; recover from the tags or
  `pre-baseline-restore`), after B5 so nothing that still needs them breaks. Known users outside those dirs (grep):
  pyproject.toml (hl7lite packaging; becomes the hl7core binding project metadata), bench/run_bench.py + bench/summarize.py
  (hl7lite contestant: runs from a ref worktree), tools/convert_emory.py and profiles/site/emory.yaml + emory_tables.yaml
  (generated from emory/ code: move the source tables the tool reads to profiles/site/source/ or have the tool read the
  v0.2.0 ref), tools/gen_profile_goldens.py and tools/profile_parity.py (use hl7lite as the Python oracle: read it from
  the ref), setup.py/MANIFEST.in (Group C profile copy goes away), and about 20 test files (Part 2).
- B5 Version pinning for tools: `tools/hl7lite_ref.sh VERSION` prints/creates the worktree path (idempotent, under `$TMPDIR` or `build/refs/`)
  and a `HL7LITE_REF` convention used by bench, tools and tests. Must land before B4.
- B6 Compatibility layer on main (test-support only, in the hl7core Python package, e.g. `hl7core.testing.compat`):
  implements the hl7lite functions the Group D tests call (read_hl7_file, hl7_data_factory/to_row_dicts, update_patient_info,
  parquet writers/loaders, convert_msg_to_json, get_file_list) on top of the hl7core binding, so the same test files run
  against any backend: an hl7lite ref (v0.1.0/v0.1.5/v0.2.0) or hl7core via the compat layer. Where hl7core intentionally
  differs, the difference is listed in the divergence register and the test asserts it per backend.

Verification: each baseline imports and builds (Cython .so built in its worktree, not committed); the applicable subset of
the hl7lite characterization tests passes with `HL7LITE_REF=<worktree>`; v0.1.0 fails exactly the Group A set (strict xfail
map per version in tests/hl7lite/versions.py); `git diff v0.1.0..v0.2.0 --stat` touches only hl7lite/, io_utils/, emory/.

## Part 2: tests separated from baselines
Group D tests move on main to `tests/hl7lite/` (test_legacy_app, test_time_dst, test_time_fast, test_time_engines pieces
that only need hl7lite, test_threading's hl7lite parts), `tests/hl7core_py/` (binding tests: test_core_rows, test_core_path,
test_e2e, test_extract, test_abi, test_threading) and `tests/differential/` (hl7lite vs hl7core). Backend selection:
`HL7LITE_REF=<version or path>` puts that worktree first on sys.path (hl7lite backends), `--backend=hl7core` routes the
same tests through the B6 compat layer; per-backend expected-failure map decides xfail/skip so a baseline's known defects are
explicit rather than masked. There is no default hl7lite on main. The `_oracle` masking in test_core_rows is removed.

## Part 3: hl7core Python binding, independent
Design doc first (H1, owner review before code): `docs/HL7CORE_PY.md`
- Interface mirrors hl7lite where meaningful (message -> typed records; row dicts via `to_row_dicts`, columnar numpy
  batches natively) but kind selection comes from the profile `dispatch` (any ORU service type), not three hard-coded codes.
- Outputs, never merged inside the binding: (1) bed-centric batches per kind (numeric samples/vitals, alarm, waveform,
  profile-defined kinds) carrying bed identity (hospital, unit, bed) + times, no patient columns; (2) the patient-to-bed
  map (pid/visit/name <-> bed, start/end epoch ns, INT64_MIN open-ended), from ADT/PV1/PID and OBX patient codes;
  (3) ADT events (adt_event kind: event_code, event_time, with the bed/patient keys of the event); (4) reserved slot for
  patient-centric kinds (lab/orders/diagnoses), delayed. An optional pure function
  `assign_patients(bed_batch, patient_bed_map)` (vectorized epoch-interval join) reproduces hl7lite's merged rows for testing.
- Times: profile zone, DST rules of ISS-119, epoch ns int64 everywhere; strings only on explicit output.
- Parquet writers, file reading, convert_msg_to_json: test-support module `hl7core.testing` only.
- C++ side (H2): a bed-centric row builder next to legacy_rows (profile-driven kinds, separated layout) and a patient-bed map
  extractor; schema changes (bed_common vs patient_common columns) go through the schema review, ABI version 5 (H3).
  ISS-107's legacy_rows/Rows (ABI 4) stays until the new interface is accepted, then is deprecated.
- Every hl7lite/hl7core difference found goes into `docs/HL7LITE_HL7CORE_DIVERGENCES.md` with status pending until the
  owner decides (accept as expected -> explicit test; reject -> fix). Seeds already known: empty OBX.5 (ISS-122), unknown
  signal name, bad-time file abort vs message drop (D8 accepted), A,B,A patient bounce, profile/hospital/visit_id/channel_id semantics.

## Part 4: independent measurement
Bench contestants (bench/runners/manifest.json, ledger): `hl7lite` stays v0.1.0 (frozen, its existing ledger rows remain
valid), new `hl7lite-0.1.5`, `hl7lite-0.2.0` (each runs from its own worktree via PYTHONPATH in a subprocess), existing C++
`hl7core`, new `hl7core-py` (tokenize, extract, full tasks over the binding). Quiet machine, core 5, same corpora; results
in docs/BENCHMARKS.md and bench/results. Throughput of hl7core-py vs C++ hl7core vs hl7lite versions reported per class.

## Items to register (frugal-capture, dry run then confirm; part_of REQ-068 or a new REQ the owner approves)
B1-B5 baselines; T1 test split + HL7LITE_REF harness; H1 design doc; H2 C++ bed-centric builder + patient-bed map; H3 ABI 5 +
Python binding; H4 differential harness + divergence register; H5 benches; H6 retire Group C leftovers (hl7_core_path users,
`hl7core.Rows` ABI 4 deprecation). Owner decisions needed as items: amend REQ-068 (its text says hl7lite extraction is
replaced by hl7core, now contradicted); retire ISS-093, ISS-116, ISS-117, ISS-118; fold ISS-122 into the divergence register.

## Order
B0 tag pre-baseline-restore -> B1 -> B2 -> B3 (agents, worktrees, one at a time) -> B5 (ref tooling) -> T1 harness
(parallel with H1 design) -> B6 compat layer -> B4 remove hl7lite/io_utils/emory from main -> H1 review (owner) -> H2/H3
-> H4 -> H5 (quiet machine).

## Verification
Baselines: per-version characterization run via HL7LITE_REF; tags and branch diffs scoped to hl7lite/ io_utils/ emory/.
Binding: C++ ctest, pytest (full), TSan/asan presets for new C++, differential harness output empty except approved
divergences; benchmarks per Part 4. `frugal test` plus full pytest at each step (frugal alone skips pytest).
