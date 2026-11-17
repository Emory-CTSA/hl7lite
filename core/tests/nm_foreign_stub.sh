#!/bin/sh
# Stub nm for ctest abi_surface_detects_foreign_export (ISS-312): the real nm's output plus one defined dynamic symbol that is not
# hl7c_*, so abi_surface_test's foreign_exports() must report it. Real nm: $HL7C_REAL_NM (default nm).
"${HL7C_REAL_NM:-nm}" "$@" || exit $?
echo "0000000000001000 T stub_foreign_export"
