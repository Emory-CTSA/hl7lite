# ISS-219 (R23): glue prototypes over the C ABI. Not product code; see eval/benches/glue/README in .frugal/plans/night/iss-219.md.
#   cmake -S eval/benches/glue -B build/glue -G Ninja -DCMAKE_BUILD_TYPE=Release \
#         -DHL7CORE_C_BUILD=build/a-glue -Dnanobind_DIR=$(python -m nanobind --cmake_dir)
#   after `cmake --build build/a-glue --target hl7core hl7core_split` (hl7core_split is not built by default there)
# Produces build/glue/libhl7core_c.so (one shared C ABI library: cabi/src/c_api.cpp compiled here + the PIC static libhl7core.a),
# build/glue/_core_nb*.so (nanobind module, links the .so) and build/glue/c_ref (pure-C reference loop).
cmake_minimum_required(VERSION 3.25)   # $<LINK_LIBRARY:WHOLE_ARCHIVE> (3.24); the root build's minimum
project(hl7core_glue LANGUAGES C CXX)
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

get_filename_component(REPO ${CMAKE_CURRENT_SOURCE_DIR}/../../.. ABSOLUTE)
set(HL7CORE_C_BUILD "${REPO}/build/a-glue" CACHE PATH "build tree holding core/libhl7core.a (its hl7core target; c_api.cpp is compiled here)")
get_filename_component(HL7CORE_C_BUILD ${HL7CORE_C_BUILD} ABSOLUTE BASE_DIR ${REPO})
# hl7core_c.h includes "hl7core/generated/records/hl7core_schema.h" (ISS-384): the include root of the generated records headers
set(HL7_INC ${REPO}/cabi/include ${REPO}/core/generated/records/include)
# every include root of the core modules (core/CMakeLists.txt lists them per module; this build sits outside that tree)
file(GLOB HL7_CORE_INC ${REPO}/core/generated/*/include ${REPO}/core/parse/include ${REPO}/core/parse/*/include
     ${REPO}/core/parse/*/*/include)

# One self-contained shared library exporting only hl7c_*, built as core/CMakeLists.txt builds hl7core_c_shared (ISS-312): c_api.cpp
# compiled here with hidden visibility (on Windows HL7C_BUILDING_SHARED makes HL7C_API dllexport; consumers get HL7C_SHARED, dllimport),
# the static hl7core of HL7CORE_C_BUILD linked in and hidden by a version script (ELF) or an exported-symbols list (Mach-O).
# Not core's own hl7core_c_shared: the glue keeps its name libhl7core_c (cffi_glue.py, run_bench.py, glue_bench.py load it from
# build/glue). c_api.cpp takes the core tree's -march / HL7CORE_FORCE_SCALAR so its inline kernels match libhl7core.a. Windows: untested.
load_cache(${HL7CORE_C_BUILD} READ_WITH_PREFIX CORE_ HL7CORE_MARCH HL7CORE_FORCE_SCALAR)
if(NOT CORE_HL7CORE_MARCH)
    set(CORE_HL7CORE_MARCH "x86-64-v3")  # the root CMakeLists.txt default (ISS-291)
endif()
# ISS-409 (ABI 8): the corpus loaders split with hl7io_split_buffer (tools/io, libhl7core_split.a of HL7CORE_C_BUILD), exported beside hl7c_*.
add_library(hl7core_c_shared SHARED ${REPO}/cabi/src/c_api.cpp)
target_include_directories(hl7core_c_shared PUBLIC ${HL7_INC} ${REPO}/tools/io/include PRIVATE ${HL7_CORE_INC} ${REPO}/cabi/src)
target_compile_options(hl7core_c_shared PRIVATE -march=${CORE_HL7CORE_MARCH})
if(CORE_HL7CORE_FORCE_SCALAR)
    target_compile_definitions(hl7core_c_shared PRIVATE HL7CORE_FORCE_SCALAR=1)
endif()
set_target_properties(hl7core_c_shared PROPERTIES OUTPUT_NAME hl7core_c CXX_VISIBILITY_PRESET hidden VISIBILITY_INLINES_HIDDEN ON)
add_library(glue_hl7core_split STATIC IMPORTED)   # whole archive: nothing in c_api.cpp references hl7io_split_buffer
set_target_properties(glue_hl7core_split PROPERTIES IMPORTED_LOCATION
    ${HL7CORE_C_BUILD}/core/tools/io/${CMAKE_STATIC_LIBRARY_PREFIX}hl7core_split${CMAKE_STATIC_LIBRARY_SUFFIX})
target_link_libraries(hl7core_c_shared PRIVATE "$<LINK_LIBRARY:WHOLE_ARCHIVE,glue_hl7core_split>"
    ${HL7CORE_C_BUILD}/core/${CMAKE_STATIC_LIBRARY_PREFIX}hl7core${CMAKE_STATIC_LIBRARY_SUFFIX})
if(WIN32)
    target_compile_definitions(hl7core_c_shared PRIVATE HL7C_BUILDING_SHARED INTERFACE HL7C_SHARED)
elseif(APPLE)
    set(_hl7c_exports ${CMAKE_CURRENT_BINARY_DIR}/hl7core_c.exports)
    file(WRITE ${_hl7c_exports} "_hl7c_*\n_hl7io_*\n")
    target_link_options(hl7core_c_shared PRIVATE "LINKER:-exported_symbols_list,${_hl7c_exports}")
    set_property(TARGET hl7core_c_shared APPEND PROPERTY LINK_DEPENDS ${_hl7c_exports})
else()
    set(_hl7c_map ${CMAKE_CURRENT_BINARY_DIR}/hl7core_c.map)
    file(WRITE ${_hl7c_map} "{ global: hl7c_*; hl7io_*; local: *; };\n")
    target_link_options(hl7core_c_shared PRIVATE "LINKER:--version-script=${_hl7c_map}")
    set_property(TARGET hl7core_c_shared APPEND PROPERTY LINK_DEPENDS ${_hl7c_map})
endif()

# Pure-C reference: the same adds with no Python at all.
add_executable(c_ref ${CMAKE_CURRENT_SOURCE_DIR}/c_ref.c)
target_include_directories(c_ref PRIVATE ${HL7_INC})
target_link_libraries(c_ref PRIVATE hl7core_c_shared)
target_compile_options(c_ref PRIVATE -O2)

find_package(Python 3.9 COMPONENTS Interpreter Development.Module REQUIRED)
find_package(nanobind CONFIG REQUIRED)
nanobind_add_module(_core_nb NB_STATIC ${CMAKE_CURRENT_SOURCE_DIR}/nb/core_nb.cpp)
target_include_directories(_core_nb PRIVATE ${HL7_INC})
target_link_libraries(_core_nb PRIVATE hl7core_c_shared)
set_target_properties(_core_nb PROPERTIES BUILD_RPATH "$ORIGIN")
