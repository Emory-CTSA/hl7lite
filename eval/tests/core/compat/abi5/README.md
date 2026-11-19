# Pinned ABI 5 baseline (ISS-186)

`hl7core_c.h` and `hl7core_schema.h` here are frozen copies of the headers as ABI 5 shipped them. Never edit them.
`compat_client.c` (one level up until ABI 6, here with `older_lib_shim.c`, `detect_client.c` and `stand_ins.cmake` since;
skipped from ABI 6 on, see ../abi6/README.md) is built against ONLY this directory and run against the current library (ctest `abi_compat_abi5`);
`abi_surface_test compat` checks that everything declared here still exists unchanged in the live header and library exports.

Pin a new baseline at each ABI bump (`HL7C_ABI_VERSION` N -> N+1, once stability is declared):
1. `mkdir eval/tests/core/compat/abi<N+1>` and copy the live `cabi/include/hl7core/cabi/hl7core_c.h` and `schema/generated/hl7core_schema.h` into it.
2. Reconfigure: CMake registers every `compat/abi*/` whose `HL7C_ABI_VERSION` equals the live one and skips (and logs) the others.
3. Keep the old directory only if clients of that ABI must keep working across the bump; otherwise delete it with the bump entry in
   `docs/ABI_CHANGES.md`. Additive changes inside an ABI never touch this directory.
