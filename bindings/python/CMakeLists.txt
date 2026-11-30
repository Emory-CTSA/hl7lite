# Python binding (DES-014): nanobind module hl7core._core over the plain-C ABI (ISS-390).
# frugal: ISS-390  abi3 (one cp312-abi3 wheel for CPython >= 3.12) unless HL7CORE_PY_STABLE_ABI=OFF; older Pythons build version-specific.
if(Python3_EXECUTABLE AND NOT Python_EXECUTABLE)
    set(Python_EXECUTABLE ${Python3_EXECUTABLE})
endif()
# frugal: ISS-547  a free-threaded interpreter (Py_GIL_DISABLED, e.g. python3.14t) has no abi3 before 3.15 (abi3t, PEP 803) and
# nanobind builds no linked-mode stable ABI there: such a configure builds version-specific modules (.cpython-314t-*.so) whatever
# HL7CORE_PY_STABLE_ABI says, instead of failing on Development.SABIModule.
if(NOT Python_EXECUTABLE)
    find_package(Python 3.9 REQUIRED COMPONENTS Interpreter)
endif()
execute_process(COMMAND ${Python_EXECUTABLE} -c "import sysconfig; print(int(bool(sysconfig.get_config_var('Py_GIL_DISABLED'))))"
                OUTPUT_VARIABLE _py_ft OUTPUT_STRIP_TRAILING_WHITESPACE)
set(_py_stable ${HL7CORE_PY_STABLE_ABI})
if(_py_ft STREQUAL "1")
    if(HL7CORE_PY_STABLE_ABI)
        message(STATUS "hl7core: free-threaded Python: version-specific modules (no abi3 before abi3t, Python 3.15)")
    endif()
    set(_py_stable OFF)
endif()
set(_py_components Interpreter Development.Module)
if(_py_stable)
    list(APPEND _py_components Development.SABIModule)
endif()
find_package(Python 3.9 REQUIRED COMPONENTS ${_py_components})
if(NOT nanobind_DIR)
    execute_process(COMMAND ${Python_EXECUTABLE} -m nanobind --cmake_dir
                    OUTPUT_VARIABLE _nb_dir OUTPUT_STRIP_TRAILING_WHITESPACE)
    list(APPEND CMAKE_PREFIX_PATH ${_nb_dir})
endif()
find_package(nanobind CONFIG REQUIRED)

# One definition for _core, _testing and _bench: nanobind shares the Batch type only between modules of identical flags.
# frugal: ISS-547  FREE_THREADED on every module (ignored by nanobind on a GIL interpreter): without it, importing any of them
# re-enables the GIL for the whole process on a free-threaded CPython. The binding's thread rules: docs/HL7CORE_PY.md section 2, Threads.
function(hl7core_nb_module name src)
    set(_abi)
    if(_py_stable)
        set(_abi STABLE_ABI)
    endif()
    nanobind_add_module(${name} NB_STATIC NOMINSIZE FREE_THREADED ${_abi} ${src})
    target_include_directories(${name} PRIVATE src)
endfunction()

hl7core_nb_module(_core src/bindings.cpp)
target_link_libraries(_core PRIVATE hl7core_c)
target_compile_definitions(_core PRIVATE HL7CORE_VERSION="${PROJECT_VERSION}")  # frugal: ISS-495
install(TARGETS _core DESTINATION hl7core)
# ISS-182: fixture_batch lives in hl7core._testing (wrapped by hl7core_testing), built only with the tests; not installed.
if(HL7CORE_BUILD_TESTS)
    hl7core_nb_module(_testing src/testing.cpp)
    target_link_libraries(_testing PRIVATE hl7core_testing hl7core_c hl7core_split)   # ISS-409: split_buffer on hl7io_split_buffer
endif()
# ISS-184: scan / scan_one / scan_buffer live in hl7core._bench (wrapped by hl7core_bench; bench component hl7core_bench_c); not installed. Built and staged
# only with HL7CORE_BUILD_BENCH (ON in the dev and release presets; ISS-313), so a wheel build never compiles it.
# frugal: ISS-313
if(HL7CORE_BUILD_BENCH)
    hl7core_nb_module(_bench src/bench.cpp)
    target_link_libraries(_bench PRIVATE hl7core_bench_c hl7core_split)   # ISS-409: HL7IO_SPLIT_* for scan_buffer
endif()
# frugal: ISS-561  the ADT store adapters (hl7core.store) are the separate distribution hl7core-store (module hl7core_store,
# bindings/python-store). In the dev tree (HL7CORE_BUILD_STORE, with hl7store built) its CMake stages <build>/python/hl7core_store
# next to hl7core for pytest and installs nothing, so the hl7core wheel never carries store code, whatever HL7CORE_BUILD_STORE says.
if(TARGET hl7store)
    add_subdirectory(${PROJECT_SOURCE_DIR}/bindings/python-store ${CMAKE_CURRENT_BINARY_DIR}/store)
endif()

# Stage an importable package <build>/python/hl7core: symlinks to the package sources (edits are live) plus the built
# extensions, so pytest (root conftest.py, env HL7CORE_PY_BUILD) tests exactly what `cmake --build` just produced.
set(HL7CORE_PY_STAGE ${CMAKE_BINARY_DIR}/python/hl7core)
file(MAKE_DIRECTORY ${HL7CORE_PY_STAGE})
# frugal: ISS-482  a link to a package entry since removed or renamed dangles (it broke gate_ab --python's copy): prune those
file(GLOB _staged LIST_DIRECTORIES true ${HL7CORE_PY_STAGE}/* ${CMAKE_BINARY_DIR}/python/*)
foreach(_s IN LISTS _staged)
    if(IS_SYMLINK ${_s} AND NOT EXISTS ${_s})
        file(REMOVE ${_s})
    endif()
endforeach()
file(GLOB _pkg_entries CONFIGURE_DEPENDS RELATIVE ${CMAKE_CURRENT_SOURCE_DIR}/hl7core ${CMAKE_CURRENT_SOURCE_DIR}/hl7core/*)
foreach(_e IN LISTS _pkg_entries)
    if(NOT _e STREQUAL "__pycache__")
        file(CREATE_LINK ${CMAKE_CURRENT_SOURCE_DIR}/hl7core/${_e} ${HL7CORE_PY_STAGE}/${_e} SYMBOLIC)
    endif()
endforeach()
# ISS-347: the wrappers of the two optional extensions live under eval/ (packages hl7core_testing, hl7core_bench), staged next to hl7core
# only with the extension they wrap; neither is part of the wheel or the sdist.
if(HL7CORE_BUILD_TESTS)
    file(CREATE_LINK ${PROJECT_SOURCE_DIR}/eval/tests/support/python/hl7core_testing ${CMAKE_BINARY_DIR}/python/hl7core_testing SYMBOLIC)
endif()
if(HL7CORE_BUILD_BENCH)
    file(CREATE_LINK ${PROJECT_SOURCE_DIR}/eval/benches/hl7core_bench ${CMAKE_BINARY_DIR}/python/hl7core_bench SYMBOLIC)
endif()
set(_stage_targets _core)
if(HL7CORE_BUILD_BENCH)
    list(APPEND _stage_targets _bench)
endif()
if(HL7CORE_BUILD_TESTS)
    list(APPEND _stage_targets _testing)
endif()
foreach(_t IN LISTS _stage_targets)
    set_target_properties(${_t} PROPERTIES LIBRARY_OUTPUT_DIRECTORY ${HL7CORE_PY_STAGE})
endforeach()
# ISS-390: a staged module of the other suffix (.cpython-3xx-*.so vs .abi3.so) from an earlier configure would win the import
# (the version-specific suffix is tried first): remove it, so the stage holds only what this configuration builds.
if(_py_stable AND Python_VERSION VERSION_GREATER_EQUAL 3.12)   # frugal: ISS-547  not on a free-threaded Python
    set(_keep_suffix ".abi3${CMAKE_SHARED_MODULE_SUFFIX}")
else()
    set(_keep_suffix ".${Python_SOABI}${CMAKE_SHARED_MODULE_SUFFIX}")
endif()
foreach(_t IN ITEMS _core _bench _testing _store)
    file(GLOB _old ${HL7CORE_PY_STAGE}/${_t}.*${CMAKE_SHARED_MODULE_SUFFIX})
    foreach(_f IN LISTS _old)
        # frugal: REQ-084  or no longer built; frugal: ISS-561  hl7core/_store is gone for good (now hl7core_store/_store)
        if(NOT _f STREQUAL "${HL7CORE_PY_STAGE}/${_t}${_keep_suffix}" OR NOT TARGET ${_t} OR _t STREQUAL "_store")
            file(REMOVE ${_f})
        endif()
    endforeach()
endforeach()
