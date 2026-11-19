# ABI 5 stand-ins (ISS-186), included by eval/tests/core/CMakeLists.txt with `dir` = this directory; registered only while the
# live ABI is 5 (never again since ABI 6: kept with the baseline as written).
foreach(v IN ITEMS abi4:4:0 abi5_old:5:0 abi5_cur:5:1)
    string(REPLACE ":" ";" vp ${v})
    list(GET vp 0 vname)
    list(GET vp 1 vabi)
    list(GET vp 2 vslots)
    add_library(compat_shim_${vname} MODULE ${dir}/older_lib_shim.c)
    target_include_directories(compat_shim_${vname} PRIVATE ${dir})
    target_compile_definitions(compat_shim_${vname} PRIVATE SHIM_ABI=${vabi} SHIM_TAKE_SLOTS=${vslots})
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
add_dependencies(compat_detect_client compat_shim_abi4 compat_shim_abi5_old compat_shim_abi5_cur compat_shim_notlib)
add_test(NAME abi_compat_older_library_detection
    COMMAND compat_detect_client $<TARGET_FILE:compat_shim_abi4> $<TARGET_FILE:compat_shim_abi5_old>
            $<TARGET_FILE:compat_shim_abi5_cur> $<TARGET_FILE:compat_shim_notlib>)
