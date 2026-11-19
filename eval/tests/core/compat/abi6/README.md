# Pinned ABI 6 baseline (ISS-186, ISS-208)

`hl7core_c.h` and `hl7core_schema.h` here are frozen copies of the headers as ABI 6 shipped them. Never edit them.
Each baseline directory holds its own old client and stand-ins, so an earlier ABI's client stays as it was written:

- `compat_client.c`: built against ONLY this directory, run against the current library (ctest `abi_compat_abi6`);
  `abi_surface_test compat` checks that everything declared here still exists unchanged in the live header and library
  exports (`abi_compat_abi6_surface`, negative test `abi_compat_abi6_detects_break`).
- `older_lib_shim.c`, `detect_client.c`, `stand_ins.cmake`: the live client's feature detection against stand-in older
  libraries (`abi_compat_older_library_detection`): an ABI 5 library (refused), an ABI 6 library without
  `hl7c_session_add_many` and the `HL7C_ENUM_SESSION_ERROR` group (falls back), the current shape, a non-hl7core module.

CMake registers every `compat/abi*/` whose `HL7C_ABI_VERSION` equals the live one and skips (and logs at STATUS) the others;
`compat/abi5/` (its client, shim and detect client moved in next to its headers at ABI 6) is skipped from ABI 6 on, and this
directory from ABI 7 on (`compat/abi7/` replaces it; ISS-369).

Pin the next baseline at the next bump (`HL7C_ABI_VERSION` N -> N+1): `mkdir eval/tests/core/compat/abi<N+1>`, copy the live
`cabi/include/hl7core/cabi/hl7core_c.h` and `schema/generated/hl7core_schema.h` into it, and add a `compat_client.c`,
`stand_ins.cmake` (and the shim / detect client it builds) written against that header. Additive changes inside an ABI never
touch this directory.

Exception, owner decision 2026-11-07: ABI 6 was unreleased when step 4 (ISS-222..225: `hl7c_extractor_counter`, enum groups
PROFILE_ERROR..TIME, the first-too_wide counters) grew it, so both headers were re-pinned from the live ones. Again 2026-11-08 (ISS-232): `hl7core_c.h` re-pinned for the enum groups
`HL7C_ENUM_SN_COMPARATOR` / `HL7C_ENUM_SN_SEPARATOR` (`hl7core_schema.h` unchanged). Again 2026-11-08 (ISS-212):
`hl7core_schema.h` re-pinned for the column type `HL7C_T_UINT32 = 14` (`hl7core_c.h` unchanged). Again (ISS-242, owner Q1 2026-11-13): `hl7core_c.h` re-pinned for `hl7c_outcome.warn` and the enum groups `HL7C_ENUM_WARN` / `HL7C_ENUM_FAMILY`. Again (ISS-287, owner Q1/Q3 2026-11-14): `hl7core_c.h` re-pinned for the removed `hl7c_report`, `hl7c_extractor_report`, `hl7c_extractor_store_message`, `hl7c_extractor_store_rows` and `hl7c_batch_rows` renamed `hl7c_batch_row_count` (`compat_client.c` follows). Last (ISS-235, 5f, owner A2 2026-11-15):
`hl7core_c.h` re-pinned for the session renames (`HL7C_BED_*` -> `HL7C_SESSION_OK` .. `HL7C_SESSION_MISSING_PID`,
`HL7C_ENUM_BED_ERROR` -> `HL7C_ENUM_SESSION_ERROR`; clients follow) and the ISS-237 / ISS-321 comments. ABI 6 is frozen from
5f on: no further exception; the rule above holds.
