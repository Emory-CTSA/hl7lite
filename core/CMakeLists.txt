# hl7core: C++20 library with no third-party dependencies, plus its plain-C ABI.
set(HL7CORE_GENERATED_DIR ${PROJECT_SOURCE_DIR}/schema/generated)

add_library(hl7core src/batch.cpp src/batch_runs.cpp src/batch_pool.cpp src/message.cpp src/corpus.cpp src/framing.cpp
            src/json.cpp src/profile.cpp src/recipe_compile.cpp src/recipe.cpp src/coding.cpp src/sha256.cpp src/time.cpp src/router.cpp src/extract.cpp
            src/session.cpp)
target_include_directories(hl7core PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<BUILD_INTERFACE:${HL7CORE_GENERATED_DIR}>
    $<INSTALL_INTERFACE:include/hl7core>
    $<INSTALL_INTERFACE:include>)
target_compile_features(hl7core PUBLIC cxx_std_20)
option(HL7CORE_FORCE_SCALAR "Disable the SIMD delimiter scan (scalar loop only); the scalar reference stays testable" OFF)
if(HL7CORE_FORCE_SCALAR)
    target_compile_definitions(hl7core PUBLIC HL7CORE_FORCE_SCALAR=1)
endif()

add_library(hl7core_c src/c_api.cpp)
target_link_libraries(hl7core_c PRIVATE hl7core)
target_include_directories(hl7core_c PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<BUILD_INTERFACE:${HL7CORE_GENERATED_DIR}>
    $<INSTALL_INTERFACE:include/hl7core>
    $<INSTALL_INTERFACE:include>)
set_target_properties(hl7core_c PROPERTIES CXX_VISIBILITY_PRESET hidden VISIBILITY_INLINES_HIDDEN ON)

# Shared C ABI library libhl7core-c (ISS-312), beside the static one: SOVERSION is HL7C_ABI_VERSION read from the header. It exports
# only hl7c_* on every platform: hidden visibility for c_api.cpp; the symbols of the static hl7core linked into it are hidden by a
# version script (ELF) or an exported-symbols list (Mach-O); on Windows HL7C_API is dllexport while building it and dllimport for
# its consumers (HL7C_BUILDING_SHARED / HL7C_SHARED), so the DLL exports the HL7C_API functions only. macOS/Windows: untested.
# frugal: ISS-312
file(STRINGS ${CMAKE_CURRENT_SOURCE_DIR}/include/hl7core/hl7core_c.h _hl7c_abi_line REGEX "^#define HL7C_ABI_VERSION [0-9]+")
string(REGEX MATCH "HL7C_ABI_VERSION ([0-9]+)" _hl7c_abi_m "${_hl7c_abi_line}")
if(NOT CMAKE_MATCH_1)
    message(FATAL_ERROR "HL7C_ABI_VERSION not found in include/hl7core/hl7core_c.h")
endif()
set(HL7C_ABI_SOVERSION ${CMAKE_MATCH_1})
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS ${CMAKE_CURRENT_SOURCE_DIR}/include/hl7core/hl7core_c.h)
add_library(hl7core_c_shared SHARED src/c_api.cpp)
target_link_libraries(hl7core_c_shared PRIVATE hl7core)
target_include_directories(hl7core_c_shared PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<BUILD_INTERFACE:${HL7CORE_GENERATED_DIR}>
    $<INSTALL_INTERFACE:include/hl7core>
    $<INSTALL_INTERFACE:include>)
set_target_properties(hl7core_c_shared PROPERTIES OUTPUT_NAME hl7core-c SOVERSION ${HL7C_ABI_SOVERSION}
                      CXX_VISIBILITY_PRESET hidden VISIBILITY_INLINES_HIDDEN ON)
if(WIN32)
    target_compile_definitions(hl7core_c_shared PRIVATE HL7C_BUILDING_SHARED INTERFACE HL7C_SHARED)
elseif(APPLE)
    set(_hl7c_exports ${CMAKE_CURRENT_BINARY_DIR}/hl7core-c.exports)
    file(WRITE ${_hl7c_exports} "_hl7c_*\n")
    target_link_options(hl7core_c_shared PRIVATE "LINKER:-exported_symbols_list,${_hl7c_exports}")
    set_property(TARGET hl7core_c_shared APPEND PROPERTY LINK_DEPENDS ${_hl7c_exports})
else()
    set(_hl7c_map ${CMAKE_CURRENT_BINARY_DIR}/hl7core-c.map)
    file(WRITE ${_hl7c_map} "{ global: hl7c_*; local: *; };\n")
    target_link_options(hl7core_c_shared PRIVATE "LINKER:--version-script=${_hl7c_map}")
    set_property(TARGET hl7core_c_shared APPEND PROPERTY LINK_DEPENDS ${_hl7c_map})
endif()

# Catch2 cases as ctest entries, one per TEST_CASE, named PREFIX + the TEST_CASE name with '_' for ' ' (frugal selects by name,
# ISS-371): tests/ctest_names.cmake rewrites the discovered names after catch_discover_tests' own POST_BUILD step; the TEST_CASE
# argument is unchanged. Callers include(Catch) first. frugal: implements ISS-248
set(HL7CORE_CTEST_NAMES_SCRIPT ${CMAKE_CURRENT_SOURCE_DIR}/tests/ctest_names.cmake)
function(hl7core_catch_tests target prefix)
    catch_discover_tests(${target} TEST_PREFIX "${prefix}" DISCOVERY_MODE POST_BUILD PROPERTIES LABELS unit)
    add_custom_command(TARGET ${target} POST_BUILD
        COMMAND ${CMAKE_COMMAND} -DMODE=rewrite -DDIR=${CMAKE_CURRENT_BINARY_DIR} -DTARGET=${target}
                -P ${HL7CORE_CTEST_NAMES_SCRIPT}
        VERBATIM)
endfunction()

if(HL7CORE_BUILD_TESTS OR HL7CORE_BUILD_PYTHON)
    add_subdirectory(testing)   # ISS-182: fixtures live outside the library
endif()
if(HL7CORE_BUILD_TESTS OR HL7CORE_BUILD_BENCH)   # Python alone needs no bench_c: _bench is built only with HL7CORE_BUILD_BENCH (ISS-313)
    add_subdirectory(${PROJECT_SOURCE_DIR}/eval/benches/c ${CMAKE_CURRENT_BINARY_DIR}/bench_c)   # ISS-184: scan hooks live outside hl7core_c
endif()
if(HL7CORE_BUILD_SCHEMAGEN)
    add_subdirectory(tools/schemagen)
endif()
if(HL7CORE_BUILD_PROFILE_TOOL OR HL7CORE_BUILD_TESTS)
    add_subdirectory(tools/profile)   # ISS-207: the coding compiler lib builds for tests; the yaml tool only with HL7CORE_BUILD_PROFILE_TOOL
endif()
if(HL7CORE_BUILD_MICROBENCH)
    # ISS-379: simd_bench.cpp compiles for 150-200 s and is rebuilt on any kernel-header edit; it leaves the default build and is
    # built on demand (`--target hl7core_simd_bench`, or by the ctest fixture core:simd_bench_build below).
    set(HL7CORE_MICROBENCH_DIR ${PROJECT_SOURCE_DIR}/eval/benches/micro)   # step-10 S2: sources moved out of core/bench; targets stay here
    add_executable(hl7core_simd_bench EXCLUDE_FROM_ALL ${HL7CORE_MICROBENCH_DIR}/simd_bench.cpp)
    target_link_libraries(hl7core_simd_bench PRIVATE hl7core)
    add_executable(hl7core_floats_bench ${HL7CORE_MICROBENCH_DIR}/floats_bench.cpp)
    target_link_libraries(hl7core_floats_bench PRIVATE hl7core)
    add_executable(hl7core_ints_bench ${HL7CORE_MICROBENCH_DIR}/ints_bench.cpp)
    target_link_libraries(hl7core_ints_bench PRIVATE hl7core)
    add_executable(hl7core_time_bench ${HL7CORE_MICROBENCH_DIR}/time_bench.cpp)
    target_link_libraries(hl7core_time_bench PRIVATE hl7core)
    add_executable(hl7core_doubles_bench ${HL7CORE_MICROBENCH_DIR}/doubles_bench.cpp)
    target_link_libraries(hl7core_doubles_bench PRIVATE hl7core)
    add_executable(hl7core_engines_bench ${HL7CORE_MICROBENCH_DIR}/engines_bench.cpp)
    target_link_libraries(hl7core_engines_bench PRIVATE hl7core)
    add_executable(hl7core_router_bench ${HL7CORE_MICROBENCH_DIR}/router_bench.cpp)
    target_link_libraries(hl7core_router_bench PRIVATE hl7core)
    add_executable(hl7core_dispatch_bench ${HL7CORE_MICROBENCH_DIR}/dispatch_bench.cpp)   # ISS-217
    target_link_libraries(hl7core_dispatch_bench PRIVATE hl7core)
    add_executable(hl7core_kernel_bench ${HL7CORE_MICROBENCH_DIR}/kernel_bench.cpp)  # ISS-220: kernel x tier x input record; HL7CORE_MARCH: provenance
    target_link_libraries(hl7core_kernel_bench PRIVATE hl7core)
    target_compile_definitions(hl7core_kernel_bench PRIVATE "HL7CORE_MARCH=\"${HL7CORE_MARCH}\"")
    if(HL7CORE_BUILD_TESTS)   # smoke: the time rows' premise (too-short input is rejected) still holds; dev preset only
        add_test(NAME core:simd_bench_build
                 COMMAND ${CMAKE_COMMAND} --build ${CMAKE_BINARY_DIR} --target hl7core_simd_bench)
        set_tests_properties(core:simd_bench_build PROPERTIES FIXTURES_SETUP simd_bench_built)
        add_test(NAME core:simd_bench_time_smoke
                 COMMAND hl7core_simd_bench --filter=time/ --reps=1 --warm-mb=1 --no-cold)
        set_tests_properties(core:simd_bench_time_smoke PROPERTIES FIXTURES_REQUIRED simd_bench_built)
        # ISS-220: every tier equals the scalar tier on the kernel_bench inputs (dev preset only, owner 2026-11-17 Q5)
        add_test(NAME core:kernel_bench_check COMMAND hl7core_kernel_bench --check)
    endif()
endif()
if(HL7CORE_BUILD_TESTS)
    add_subdirectory(tests)
endif()

# ── Install / export (REQ-069) ────────────────────────────────────────────────
# frugal: REQ-069
option(HL7CORE_INSTALL "Install hl7core (libraries, headers, CMake package)" ON)
if(HL7CORE_INSTALL)
    include(GNUInstallDirs)
    include(CMakePackageConfigHelpers)
    set_target_properties(hl7core PROPERTIES EXPORT_NAME hl7core VERSION ${PROJECT_VERSION})
    set_target_properties(hl7core_c PROPERTIES EXPORT_NAME hl7core_c VERSION ${PROJECT_VERSION})
    set_target_properties(hl7core_c_shared PROPERTIES EXPORT_NAME hl7core_c_shared)   # ISS-312
    install(TARGETS hl7core hl7core_c hl7core_c_shared EXPORT hl7core-targets
            ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
            LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
            INCLUDES DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
    install(DIRECTORY include/hl7core DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
            FILES_MATCHING PATTERN "*.h" PATTERN "*.hpp")
    # Generated headers (hl7core_schema.h, records.hpp) sit beside hl7core_c.h / batch.hpp.
    install(FILES ${HL7CORE_GENERATED_DIR}/hl7core_schema.h ${HL7CORE_GENERATED_DIR}/records.hpp
            DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/hl7core)
    install(EXPORT hl7core-targets NAMESPACE hl7core:: FILE hl7core-targets.cmake
            DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/hl7core)
    configure_package_config_file(${PROJECT_SOURCE_DIR}/cmake/hl7core-config.cmake.in
        ${CMAKE_CURRENT_BINARY_DIR}/hl7core-config.cmake
        INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/hl7core)
    write_basic_package_version_file(${CMAKE_CURRENT_BINARY_DIR}/hl7core-config-version.cmake
        VERSION ${PROJECT_VERSION} COMPATIBILITY SameMajorVersion)
    install(FILES ${CMAKE_CURRENT_BINARY_DIR}/hl7core-config.cmake
                  ${CMAKE_CURRENT_BINARY_DIR}/hl7core-config-version.cmake
            DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/hl7core)
endif()
