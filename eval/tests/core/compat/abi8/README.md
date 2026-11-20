# Pinned ABI 8 baseline (ISS-186; ABI 8: ISS-409, ISS-405, ISS-403, REQ-077, REQ-076)

`hl7core_c.h` and `hl7core/generated/records/hl7core_schema.h` here are frozen copies of the headers as ABI 8 shipped them (the
schema header sits at the path the public header includes, `hl7core/generated/records/hl7core_schema.h`). Never edit them.
Each baseline directory holds its own old client and stand-ins, so an earlier ABI's client stays as it was written:

- `compat_client.c`: built against ONLY this directory, run against the current library (ctest `abi_compat_abi8`): the ABI 7
  flows minus split (the client splits its corpus itself), plus the message handle, validation and `HL7C_NO_EXTRAS`;
  `abi_surface_test compat` checks that everything declared here still exists unchanged in the live header and library
  exports (`abi_compat_abi8_surface`, negative test `abi_compat_abi8_detects_break`).
- `older_lib_shim.c`, `detect_client.c`, `stand_ins.cmake`: the live client's feature detection against stand-in older
  libraries (`abi_compat_older_library_detection`): an ABI 7 library (refused by version), the ABI 8 shape, a non-hl7core module.

Pinning and skipping follow `../abi6/README.md`: CMake registers the `compat/abi*/` whose `HL7C_ABI_VERSION` equals the live one.
