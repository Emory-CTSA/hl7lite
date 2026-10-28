# Overnight log 2026-10-28
- 0 DONE commits 6b11ae7, 0b38b13.
- 1 DONE verify: 32 DONE, ISS-009 PARTIAL (no Parquet/HDF5/SQL writers), ISS-010 NOT DONE (no shim, no migration note), ISS-082 NOT DONE (no date32 engine). Table: .frugal/plans/overnight-verify.md
- 2 DONE measure (docs/SIMD_BASELINE.md "Quiet-machine remeasure"): f32 gates waveform 1.99/2.0, mixed 1.17/1.2 (open); router on/off below 0.98 for vitals .964, lab .978, mixed .976, adt .949.
- 3 PARTIAL ISS-085: slice_field dispatch done (PlanRef shape/maxc; slice gate within 3% of best A/B; e2e router-on vitals 1.02 lab 1.01 mixed 1.02 adt 1.04; 519 tests pass). OPEN: the c==rep||c==comp test in number_walk (text.hpp, DES-038 mixed-separator rows) not touched.
- 4 SKIPPED ISS-087 (text.hpp split): precondition "f32 gates settled" not met (waveform 1.99/2.0, mixed 1.17/1.2 still open); refactor needs the full timing gate, not worth risk.
- 3b FIX 180d888 committed with a failing slicer test (empty field, How::dispatch): my frugal test run did not rebuild (stale binary). Fixed in slice_field (empty guard); LESSON: always `cmake --build build` before ctest/frugal test. ctest 295/295, pytest 759 pass.
- 6 DONE ISS-092 bindings: C ABI version 2 (hl7c_extractor_*, hl7c_column_spec, hl7c_report), Python Extractor/new_batch, capi Catch2 + test_extract.py.
