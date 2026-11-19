# ABI 7 stand-ins (ISS-186, ISS-369), included by eval/tests/core/CMakeLists.txt with `dir` = this directory. Variants name:SHIM_ABI
# (see older_lib_shim.c): an ABI 6 library (refused) and the ABI 7 shape.
foreach(v IN ITEMS abi6:6 abi7:7)
    string(REPLACE ":" ";" vp ${v})
    list(GET vp 0 vname)
    list(GET vp 1 vabi)
    add_library(compat_shim_${vname} MODULE ${dir}/older_lib_shim.c)
    target_include_directories(compat_shim_${vname} PRIVATE ${dir})
    target_compile_definitions(compat_shim_${vname} PRIVATE SHIM_ABI=${vabi})
    set_target_properties(compat_shim_${vname} PROPERTIES C_STANDARD 11 C_EXTENSIONS OFF PREFIX "" C_VISIBILITY_PRESET hidden)
endforeach()
add_executable(compat_detect_client ${dir}/detect_client.c)
# the client is built against the LIVE header (include dirs of hl7core_c: the source and the generated records include root; ISS-384)
target_include_directories(compat_detect_client PRIVATE $<TARGET_PROPERTY:hl7core_c,INTERFACE_INCLUDE_DIRECTORIES>)
target_link_libraries(compat_detect_client PRIVATE ${CMAKE_DL_LIBS})
set_target_properties(compat_detect_client PROPERTIES C_STANDARD 11 C_EXTENSIONS OFF)
add_dependencies(compat_detect_client compat_shim_abi6 compat_shim_abi7 compat_shim_notlib)
add_test(NAME abi_compat_older_library_detection
    COMMAND compat_detect_client $<TARGET_FILE:compat_shim_abi6> $<TARGET_FILE:compat_shim_abi7>
            $<TARGET_FILE:compat_shim_notlib>)
