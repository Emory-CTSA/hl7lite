# Pinned ABI 9 baseline (ISS-186; ABI 9: ISS-506, ISS-507)

`hl7core_c.h` and `hl7core/generated/records/hl7core_schema.h` here are frozen copies of the headers as ABI 9 shipped them (the
schema header sits at the path the public header includes, `hl7core/generated/records/hl7core_schema.h`). Never edit them.
ABI 9 renamed the record `patient_to_bed` to `visit_to_bed` (record_version 4: `start_time_ns`, `prior_visit_id`, change 4),
`HL7C_SESSION_NO_PATIENT_TO_BED` to `HL7C_SESSION_NO_VISIT_TO_BED`, `hl7c_outcome.patient_to_bed` to `visit_to_bed` and the counters
`patient_to_bed.*` to `visit_to_bed.*` (docs/ABI_CHANGES.md). Each baseline directory holds its own old client and stand-ins, so an
earlier ABI's client stays as it was written:

- `compat_client.c`: built against ONLY this directory, run against the current library (ctest `abi_compat_abi9`): the ABI 8
  flows under the ABI 9 names; `abi_surface_test compat` checks that everything declared here still exists unchanged in the live
  header and library exports (`abi_compat_abi9_surface`, negative test `abi_compat_abi9_detects_break`).
- `older_lib_shim.c`, `detect_client.c`, `stand_ins.cmake`: the live client's feature detection against stand-in older
  libraries (`abi_compat_older_library_detection`): an ABI 8 library (refused by version), the ABI 9 shape, a non-hl7core module.

Pinning and skipping follow `../abi6/README.md`: CMake registers the `compat/abi*/` whose `HL7C_ABI_VERSION` equals the live one.
