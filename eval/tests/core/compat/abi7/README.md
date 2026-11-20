# Pinned ABI 7 baseline (ISS-358, ISS-369)

`hl7core_c.h` and `hl7core/hl7core_schema.h` here are frozen copies of the headers as ABI 7 shipped them (the schema header sits
at the path the public header includes, `hl7core/hl7core_schema.h`: ISS-384). Never edit them.
Each baseline directory holds its own old client and stand-ins, so an earlier ABI's client stays as it was written:

- `compat_client.c`: built against ONLY this directory, run against the current library (ctest `abi_compat_abi7`);
  `abi_surface_test compat` checks that everything declared here still exists unchanged in the live header and library
  exports (`abi_compat_abi7_surface`, negative test `abi_compat_abi7_detects_break`).
- `older_lib_shim.c`, `detect_client.c`, `stand_ins.cmake`: the live client's feature detection against stand-in older
  libraries (`abi_compat_older_library_detection`): an ABI 6 library (refused: ABI 7 renamed every `hl7c_profile*` and
  `hl7c_extractor_*` call), the ABI 7 shape, a non-hl7core module.

Pinning and skipping follow `../abi6/README.md`: CMake registers the `compat/abi*/` whose `HL7C_ABI_VERSION` equals the live one.

Skipped from ABI 8 on (baseline `../abi8/`).
