# ISS-010: deprecated Python shim, docs, migration note (stage 11)

Status: draft for owner review (2026-11-17). Nothing implemented.

## Context
- hl7lite (`hl7lite/`, `io_utils/`, `emory/`, `setup.py`, Cython) left `main` in ISS-129; tags v0.1.0/v0.1.5/v0.2.0 keep it.
- The hl7lite-shaped API exists today only as test code: `tests/hl7core_py/compat.py` (704 lines, R19: compat is
  test-only, moved out of `hl7core.testing.compat` at ABI 6). It rebuilds legacy names/shapes from hl7core rows.
- The wheel ships `hl7core` only (dependency: numpy; no pandas). No known downstream importer of `hl7lite` on `main`
  (rapids has none).

## The shim (option A; see Q1)
- What: a pure-Python package `hl7lite` in the hl7core wheel, `bindings/python/hl7lite/__init__.py`, exposing only the
  three entry points downstream code calls: `read_hl7_file`, `hl7_data_factory(...).to_row_dicts/.to_row_json`,
  `convert_msg_to_json`. Everything else (tokenizer, datatypes, `update_patient_info`, parquet helpers) stays
  test-only in compat.
- How it maps: the code of those three moves from `compat.py` into the shim; `compat.py` imports them back (one
  implementation). Calls go to `hl7core.Session` / `parse_message`; behavior differs where the divergence register says.
- Warning: `import hl7lite` emits one `DeprecationWarning` ("hl7lite is deprecated; use hl7core.Session; see
  docs/MIGRATION.md"), stacklevel at the importer.
- pandas: `read_hl7_file` returns DataFrames, so pandas is an optional extra `hl7core[hl7lite]`; the shim raises
  ImportError naming the extra when pandas is missing.

## Docs and migration note
- New `docs/MIGRATION.md` (short): hl7lite call -> hl7core call table (from `docs/HL7CORE_PY.md` section 5), column
  renames (HL7CORE_PY section 3), behavior differences = pointer to `docs/HL7LITE_HL7CORE_DIVERGENCES.md`, pinning
  the v0.2.0 tag for unchanged behavior, shim removal condition (Q4).
- `docs/ARCHITECTURE.md`, `docs/DESIGN.md`: lead with hl7core; hl7lite-era sections cut to a short "v0.2.0 (legacy)"
  section pointing to the tag. `docs/TESTING.md`: hl7lite baselines/compat described as legacy-parity suites.
- `docs/HL7CORE_PY.md`: section 5 points to the migration note; `README.md`: one link to it.
- Written after step 10 (ISS-207 S1-S10 move paths, e.g. tests -> eval/tests/python) and with the glossary names of
  ISS-200, so stage 11 docs carry final paths and terms.

## Tests to persist
- A only: `tests/hl7core_py/test_hl7lite_shim.py`: import warns DeprecationWarning once; the three entry points on
  `tests/fixtures` give the same rows as before the move (existing differential/hl7lite suites also cover them via
  compat). Packaging: `tests/packaging/clean_install_test.py` asserts the wheel contains `hl7lite` and import warns.
- A and B: `tests/test_migration_note.py`: each hl7core name in the migration table resolves (`getattr` on hl7core),
  so the note cannot drift. Optional; owner decides (Q5).

## Edit scope
Always: `docs/MIGRATION.md`, `docs/ARCHITECTURE.md`, `docs/DESIGN.md`, `docs/TESTING.md`, `docs/HL7CORE_PY.md`,
`README.md`, `.frugal/items/ISS-010.md`, `.frugal/plans/api-review-stages.md`, `tests/test_migration_note.py`.
A adds: `bindings/python/hl7lite/__init__.py`, `bindings/python/pyproject.toml`, `tests/hl7core_py/compat.py`,
`tests/hl7core_py/test_hl7lite_shim.py`, `tests/packaging/clean_install_test.py`.

## Owner questions (recommendation first)
Q1 Ship a shim at all? Rec: B, no shipped shim: migration note only, compat stays test-only (R19), ISS-010 reworded to
   "docs + migration note". Reasons: no known downstream; output already differs (DV register), so "runs unchanged"
   is only approximate; pinning v0.2.0 gives exact old behavior; A adds pandas extra + packaging surface. Choose A if
   a downstream caller cannot pin v0.2.0.
Q2 Timing: Rec: after step 10 and with ISS-200 names (above). Alternative: now, and step 10 rewrites paths.
Q3 Stale items: DES-004 (setup.py for Cython) and CON-004 (Cython parse_time_tz present) describe code gone since
   ISS-129. Rec: retire both now (your approval prompt). ISS-010 depends_on ISS-009, which is retired: drop the link.
Q4 (A only) Shim removal: Rec: one release after hl7core 0.2.0, stated in the note.
Q5 `tests/test_migration_note.py`: Rec: yes (small, stops doc drift).

## Trace map
- ISS-010 part_of OBJ-001; depends_on ISS-009 (retired, Q3). Stage 11 with ISS-200 (part_of CAP-001).
- Item changes (owner approves): reword ISS-010 per Q1; retire DES-004 (part_of CAP-001), CON-004 (CAP-001).
- Proposed new items: none.

## Owner decisions 2026-11-17
Q1 option B: no shipped shim; compat stays test-only; ISS-010 becomes "docs + migration note". Q2: write the migration note now (step 10 and ISS-200 update its paths/terms later). Q3: retire DES-004 and CON-004; drop ISS-010's dead depends_on ISS-009. Q4: n/a (no shim). Q5: add tests/test_migration_note.py.
