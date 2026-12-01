# frugal: ISS-571  JCC-erratum alignment: -Wa,-mbranches-within-32B-boundaries pads code so no jump crosses or ends on a 32-byte
# boundary. Skylake-derived Intel cores with the JCC-erratum microcode keep such jumps out of the decoded-uop cache (DSB), which
# makes the extractor frontend bound; on Ice Lake and later and on AMD Zen the flag only grows the code (a few percent).
# HL7CORE_JCC_ALIGN: default OFF (owner 2026-11-30: the screen showed parse/validate -5..-11% cycles but flat-to-worse extraction
# rows; a quiet-machine gate decides the default). 2026-12-01 quiet measurement (eval/benches/results/iss571-gate-2026-12-01.md):
# extraction rows +0.6..+5.3% cycles, parse/validate -4..-12%. Owner 2026-12-01: default ON; -DHL7CORE_JCC_ALIGN=OFF opts out. Applied on x86-64
# GNU/Clang when the assembler accepts the flag, skipped with a status message elsewhere. Applied with add_compile_options, so every C/C++ target configured after the include gets it.
include_guard(GLOBAL)
include(CheckCXXCompilerFlag)

option(HL7CORE_JCC_ALIGN "Pad branches off 32-byte boundaries (-Wa,-mbranches-within-32B-boundaries; JCC erratum, ISS-571)" ON)
if(HL7CORE_JCC_ALIGN)
    # a test compile and assemble: fails when the compiler is not x86 or the assembler (binutils < 2.34, clang < 10) lacks it
    check_cxx_compiler_flag("-Wa,-mbranches-within-32B-boundaries" HL7CORE_HAVE_JCC_ALIGN)
    if(HL7CORE_HAVE_JCC_ALIGN)
        add_compile_options(-Wa,-mbranches-within-32B-boundaries)
        set(HL7CORE_JCC_ALIGN_FLAG "-Wa,-mbranches-within-32B-boundaries")
    else()
        message(STATUS "HL7CORE_JCC_ALIGN: the compiler or assembler does not accept -mbranches-within-32B-boundaries; building without it")
        set(HL7CORE_JCC_ALIGN_FLAG "")
    endif()
else()
    set(HL7CORE_JCC_ALIGN_FLAG "")
endif()
