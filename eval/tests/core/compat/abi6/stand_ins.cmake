# ABI 6 stand-ins (ISS-186, ISS-208), included by eval/tests/core/CMakeLists.txt with `dir` = this directory. Variants
# name:SHIM_ABI:SHIM_ADD_MANY:SHIM_GROUPS (see older_lib_shim.c): an ABI 5 library (refused), an ABI 6 library without a
# later additive call and enum group (old), and one with both (cur).
foreach(v IN ITEMS abi5:5:0:1 abi6_old:6:0:1 abi6_cur:6:1:2)
    string(REPLACE ":" ";" vp ${v})
    list(GET vp 0 vname)
    list(GET vp 1 vabi)
    list(GET vp 2 vmany)
    list(GET vp 3 vgroups)
    add_library(compat_shim_${vname} MODULE ${dir}/older_lib_shim.c)
    target_include_directories(compat_shim_${vname} PRIVATE ${dir})
    target_compile_definitions(compat_shim_${vname} PRIVATE SHIM_ABI=${vabi} SHIM_ADD_MANY=${vmany} SHIM_GROUPS=${vgroups})
    set_target_properties(compat_shim_${vname} PROPERTIES C_STANDARD 11 C_EXTENSIONS OFF PREFIX "" C_VISIBILITY_PRESET hidden)
endforeach()
add_executable(compat_detect_client ${dir}/detect_client.c)
# detect_client.c (a pinned client) includes the live header as "hl7core/hl7core_c.h": a forwarder keeps that spelling until the
# ABI 7 bump (step-10 S4: the header moved to hl7core/cabi/).
file(WRITE ${CMAKE_CURRENT_BINARY_DIR}/compat_detect_include/hl7core/hl7core_c.h "#include \"hl7core/cabi/hl7core_c.h\"\n")
target_include_directories(compat_detect_client PRIVATE ${CMAKE_CURRENT_BINARY_DIR}/compat_detect_include
    ${PROJECT_SOURCE_DIR}/cabi/include ${HL7CORE_GENERATED_DIR})
target_link_libraries(compat_detect_client PRIVATE ${CMAKE_DL_LIBS})
set_target_properties(compat_detect_client PROPERTIES C_STANDARD 11 C_EXTENSIONS OFF)
add_dependencies(compat_detect_client compat_shim_abi5 compat_shim_abi6_old compat_shim_abi6_cur compat_shim_notlib)
add_test(NAME abi_compat_older_library_detection
    COMMAND compat_detect_client $<TARGET_FILE:compat_shim_abi5> $<TARGET_FILE:compat_shim_abi6_old>
            $<TARGET_FILE:compat_shim_abi6_cur> $<TARGET_FILE:compat_shim_notlib>)
