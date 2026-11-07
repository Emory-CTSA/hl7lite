# ISS-219 (R23): glue prototypes over the C ABI. Not product code; see bench/glue/README in .frugal/plans/night/iss-219.md.
#   cmake -S bench/glue -B build/glue -G Ninja -DCMAKE_BUILD_TYPE=Release \
#         -DHL7CORE_C_BUILD=build/a-glue -Dnanobind_DIR=$(python -m nanobind --cmake_dir)
# Produces build/glue/libhl7core_c.so (one shared C ABI library, whole-archive of the PIC static libs),
# build/glue/_core_nb*.so (nanobind module, links the .so) and build/glue/c_ref (pure-C reference loop).
cmake_minimum_required(VERSION 3.20)
project(hl7core_glue LANGUAGES C CXX)
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

get_filename_component(REPO ${CMAKE_CURRENT_SOURCE_DIR}/../.. ABSOLUTE)
set(HL7CORE_C_BUILD "${REPO}/build/a-glue" CACHE PATH "build tree holding core/libhl7core_c.a and core/libhl7core.a")
get_filename_component(HL7CORE_C_BUILD ${HL7CORE_C_BUILD} ABSOLUTE BASE_DIR ${REPO})
set(HL7_INC ${REPO}/core/include/hl7core ${REPO}/schema/generated)

# One self-contained shared library exporting only the HL7C_API symbols (the static objects are built hidden).
add_library(hl7core_c_shared SHARED ${CMAKE_CURRENT_SOURCE_DIR}/empty.c)
set_target_properties(hl7core_c_shared PROPERTIES OUTPUT_NAME hl7core_c LINKER_LANGUAGE CXX)
target_link_libraries(hl7core_c_shared PRIVATE
    -Wl,--whole-archive ${HL7CORE_C_BUILD}/core/libhl7core_c.a -Wl,--no-whole-archive
    ${HL7CORE_C_BUILD}/core/libhl7core.a)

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
