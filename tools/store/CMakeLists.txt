# hl7store (REQ-084, DES-059; option HL7CORE_BUILD_STORE, OFF by default): the ADT store adapters, an optional library outside
# libhl7core and its install set. Each adapter is built only when its library is found here (nowhere else in the tree):
#   SQLite: the system library (apt libsqlite3-dev; CMake's FindSQLite3, or pkg-config sqlite3)
#   DuckDB: the C library from the pinned release zip that `tools/migrate_setup.sh --store` puts in ~/.local/{include,lib}
#           (no Ubuntu package); -DHL7STORE_DUCKDB_INCLUDE_DIR=... -DHL7STORE_DUCKDB_LIBRARY=... point elsewhere.
# frugal: REQ-084
# frugal: DES-059
find_package(SQLite3 QUIET)
if(NOT SQLite3_FOUND)
    find_package(PkgConfig QUIET)
    if(PkgConfig_FOUND)
        pkg_check_modules(HL7STORE_SQLITE QUIET IMPORTED_TARGET sqlite3)
    endif()
endif()
find_path(HL7STORE_DUCKDB_INCLUDE_DIR duckdb.h HINTS $ENV{HOME}/.local/include DOC "Directory of duckdb.h (DuckDB C API)")
find_library(HL7STORE_DUCKDB_LIBRARY duckdb HINTS $ENV{HOME}/.local/lib DOC "libduckdb (DuckDB C API)")

set(_hl7store_srcs src/sql_store.cpp src/c_store.cpp)   # c_store.cpp: the C face (hl7store/hl7store_c.h, an hl7c_adt_store table)
set(_hl7store_built "")
if(SQLite3_FOUND OR HL7STORE_SQLITE_FOUND)
    list(APPEND _hl7store_srcs src/sqlite_store.cpp)
    list(APPEND _hl7store_built "SQLite")
endif()
if(HL7STORE_DUCKDB_INCLUDE_DIR AND HL7STORE_DUCKDB_LIBRARY)
    list(APPEND _hl7store_srcs src/duckdb_store.cpp)
    list(APPEND _hl7store_built "DuckDB")
endif()
if(NOT _hl7store_built)
    message(WARNING "HL7CORE_BUILD_STORE: neither SQLite (libsqlite3-dev) nor DuckDB (tools/migrate_setup.sh --store) found; "
                    "hl7store is not built")
    return()
endif()
string(REPLACE ";" ", " _hl7store_list "${_hl7store_built}")
message(NOTICE "hl7store: building the ${_hl7store_list} adapter(s)")

add_library(hl7store STATIC ${_hl7store_srcs})
target_include_directories(hl7store PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
# frugal: ISS-561  hl7store uses hl7core's headers only, never its code: the snapshot types (hl7core/parse/adt_snapshot.hpp and
# time_state.hpp, all inline) and the C ABI table (hl7core/cabi/hl7core_c.h, with the generated hl7core_schema.h). It links no
# libhl7core, so the separate hl7core-store distribution (bindings/python-store) builds it from these files alone and reaches the
# session only through the hl7c_adt_store table; a C caller links the C ABI library it attaches the table with. The roots are
# relative to this directory: the repo, or the hl7core-store sdist's hl7src/ copy (tools/stage_sdist.py).
get_filename_component(_hl7store_src_root ${CMAKE_CURRENT_SOURCE_DIR}/../.. ABSOLUTE)
target_include_directories(hl7store PUBLIC ${_hl7store_src_root}/cabi/include ${_hl7store_src_root}/core/generated/records/include
                           ${_hl7store_src_root}/core/parse/include ${_hl7store_src_root}/core/parse/parsers/include)
target_compile_features(hl7store PUBLIC cxx_std_20)
if(SQLite3_FOUND)
    target_link_libraries(hl7store PRIVATE SQLite::SQLite3)
    target_compile_definitions(hl7store PUBLIC HL7STORE_HAVE_SQLITE=1)
elseif(HL7STORE_SQLITE_FOUND)
    target_link_libraries(hl7store PRIVATE PkgConfig::HL7STORE_SQLITE)
    target_compile_definitions(hl7store PUBLIC HL7STORE_HAVE_SQLITE=1)
endif()
if(HL7STORE_DUCKDB_INCLUDE_DIR AND HL7STORE_DUCKDB_LIBRARY)
    # a system include: duckdb.h is not compiled with this tree's -Wpedantic
    target_include_directories(hl7store SYSTEM PRIVATE ${HL7STORE_DUCKDB_INCLUDE_DIR})
    target_link_libraries(hl7store PRIVATE ${HL7STORE_DUCKDB_LIBRARY})
    target_compile_definitions(hl7store PUBLIC HL7STORE_HAVE_DUCKDB=1)
endif()

if(HL7CORE_BUILD_TESTS)
    add_subdirectory(${PROJECT_SOURCE_DIR}/eval/tests/store ${CMAKE_CURRENT_BINARY_DIR}/tests)
endif()
