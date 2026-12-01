# hl7core-store (ISS-561, REQ-084, DES-059; docs/HL7CORE_PY.md 3.7): the extension hl7core_store._store (hl7core.store.DuckDBStore,
# SQLiteStore) over the hl7store C face, a distribution of its own so the hl7core wheel stays small and `pip install hl7core[store]`
# adds it. It links the static hl7store library (tools/store: the DuckDB and SQLite adapters and the C face that fills an
# hl7c_adt_store table) and, through it, libduckdb and libsqlite3 (bundled by auditwheel in the wheel). From hl7core it takes headers
# only (the hl7c_adt_store table, HL7C_ABI_VERSION, the snapshot types): no libhl7core or libhl7core-c, so it holds no Session state.
# hl7core._core reads the table from the store's `_hl7c_adt_store` capsule (Session.attach_adt_store); hl7core_store/__init__.py
# checks the compiled HL7C_ABI_VERSION against the running _core's at import.
#
# Two ways in:
#   top level (the wheel and the sdist; pyproject.toml here): finds Python and nanobind, builds hl7store from HL7CORE_SRC_ROOT (the
#     repo, or the sdist's hl7src/ copy) and installs hl7core_store/_store;
#   from bindings/python/CMakeLists.txt (the dev tree, HL7CORE_BUILD_STORE): reuses its Python and nanobind setup and stages
#     <build>/python/hl7core_store (links to hl7core_store/*.py plus _store) next to hl7core for pytest; installs nothing, so no
#     hl7core wheel carries store code.
# frugal: ISS-561
cmake_minimum_required(VERSION 3.25)
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
    project(hl7core_store LANGUAGES C CXX)
    set(CMAKE_CXX_STANDARD 20)
    set(CMAKE_CXX_STANDARD_REQUIRED ON)
    set(CMAKE_POSITION_INDEPENDENT_CODE ON)
    if(EXISTS ${CMAKE_CURRENT_SOURCE_DIR}/hl7src/tools/store/CMakeLists.txt)
        set(HL7CORE_SRC_ROOT ${CMAKE_CURRENT_SOURCE_DIR}/hl7src)                   # the sdist (tools/stage_sdist.py store)
    else()
        get_filename_component(HL7CORE_SRC_ROOT ${CMAKE_CURRENT_SOURCE_DIR}/../.. ABSOLUTE)   # the repo
    endif()
    option(HL7CORE_PY_STABLE_ABI "Build for the stable ABI (abi3, CPython >= 3.12; ISS-390)" ON)
    # the same rule as bindings/python (ISS-547): a free-threaded interpreter has no abi3 before 3.15, so version-specific there
    find_package(Python 3.9 REQUIRED COMPONENTS Interpreter)
    execute_process(COMMAND ${Python_EXECUTABLE} -c "import sysconfig; print(int(bool(sysconfig.get_config_var('Py_GIL_DISABLED'))))"
                    OUTPUT_VARIABLE _py_ft OUTPUT_STRIP_TRAILING_WHITESPACE)
    set(_py_stable ${HL7CORE_PY_STABLE_ABI})
    if(_py_ft STREQUAL "1")
        set(_py_stable OFF)
    endif()
    set(_py_components Interpreter Development.Module)
    if(_py_stable)
        list(APPEND _py_components Development.SABIModule)
    endif()
    find_package(Python 3.9 REQUIRED COMPONENTS ${_py_components})
    execute_process(COMMAND ${Python_EXECUTABLE} -m nanobind --cmake_dir OUTPUT_VARIABLE _nb_dir OUTPUT_STRIP_TRAILING_WHITESPACE)
    list(APPEND CMAKE_PREFIX_PATH ${_nb_dir})
    find_package(nanobind CONFIG REQUIRED)
    add_compile_options(-Wall -Wextra)
    include(${HL7CORE_SRC_ROOT}/cmake/JccAlign.cmake)  # ISS-571: HL7CORE_JCC_ALIGN, as the root build
    add_subdirectory(${HL7CORE_SRC_ROOT}/tools/store ${CMAKE_CURRENT_BINARY_DIR}/hl7store)
    if(NOT TARGET hl7store)
        message(FATAL_ERROR "hl7core-store: neither SQLite (libsqlite3-dev) nor DuckDB (HL7STORE_DUCKDB_INCLUDE_DIR, "
                            "HL7STORE_DUCKDB_LIBRARY) found")
    endif()
    if(DEFINED SKBUILD_PROJECT_VERSION_FULL)
        set(_store_version ${SKBUILD_PROJECT_VERSION_FULL})
    else()
        set(_store_version "0+unknown")
    endif()
    set(_store_top ON)
else()
    set(HL7CORE_SRC_ROOT ${PROJECT_SOURCE_DIR})
    set(_store_version ${PROJECT_VERSION})
    set(_store_top OFF)
endif()

set(_abi)
if(_py_stable)
    set(_abi STABLE_ABI)
endif()
# frugal: ISS-547  FREE_THREADED: importing it keeps the GIL disabled on a free-threaded CPython
nanobind_add_module(_store NB_STATIC NOMINSIZE FREE_THREADED ${_abi} ${HL7CORE_SRC_ROOT}/bindings/python/src/store.cpp)
target_link_libraries(_store PRIVATE hl7store)
target_compile_definitions(_store PRIVATE HL7CORE_STORE_VERSION="${_store_version}")

if(_store_top)
    install(TARGETS _store DESTINATION hl7core_store)
    return()
endif()

# dev tree: stage <build>/python/hl7core_store (links to the package sources, edits live) with the built _store
set(_stage ${CMAKE_BINARY_DIR}/python/hl7core_store)
file(MAKE_DIRECTORY ${_stage})
file(GLOB _staged LIST_DIRECTORIES true ${_stage}/*)
foreach(_s IN LISTS _staged)
    if(IS_SYMLINK ${_s} AND NOT EXISTS ${_s})
        file(REMOVE ${_s})
    endif()
endforeach()
file(GLOB _entries CONFIGURE_DEPENDS RELATIVE ${CMAKE_CURRENT_SOURCE_DIR}/hl7core_store ${CMAKE_CURRENT_SOURCE_DIR}/hl7core_store/*)
foreach(_e IN LISTS _entries)
    if(NOT _e STREQUAL "__pycache__")
        file(CREATE_LINK ${CMAKE_CURRENT_SOURCE_DIR}/hl7core_store/${_e} ${_stage}/${_e} SYMBOLIC)
    endif()
endforeach()
set_target_properties(_store PROPERTIES LIBRARY_OUTPUT_DIRECTORY ${_stage})
# a staged _store of the other suffix (abi3 vs version-specific) from an earlier configure would win the import: keep only this one
if(_py_stable AND Python_VERSION VERSION_GREATER_EQUAL 3.12)
    set(_keep ${_stage}/_store.abi3${CMAKE_SHARED_MODULE_SUFFIX})
else()
    set(_keep ${_stage}/_store.${Python_SOABI}${CMAKE_SHARED_MODULE_SUFFIX})
endif()
file(GLOB _old ${_stage}/_store.*${CMAKE_SHARED_MODULE_SUFFIX})
foreach(_f IN LISTS _old)
    if(NOT _f STREQUAL _keep)
        file(REMOVE ${_f})
    endif()
endforeach()
