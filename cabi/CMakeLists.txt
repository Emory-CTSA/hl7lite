# hl7core C ABI (CON-010): the static hl7core_c and the shared libhl7core-c, both from src/c_api.cpp, with the public header
# hl7core/cabi/hl7core_c.h. Added by core/CMakeLists.txt after the hl7core target (HL7CORE_GENERATED_DIR is set there). Step-10 S4.
# frugal: ISS-384  hl7core_c.h includes "hl7core/hl7core_schema.h" (the installed layout, resolved with only -I<prefix>/include); the
# generated header is flat in the source tree, so the build tree gets a copy at that relative path (refreshed when it changes)
set(HL7C_BUILD_INCLUDE ${CMAKE_CURRENT_BINARY_DIR}/include)
configure_file(${HL7CORE_GENERATED_DIR}/hl7core_schema.h ${HL7C_BUILD_INCLUDE}/hl7core/hl7core_schema.h COPYONLY)
add_library(hl7core_c src/c_api.cpp)
target_link_libraries(hl7core_c PRIVATE hl7core)
target_include_directories(hl7core_c PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<BUILD_INTERFACE:${HL7C_BUILD_INCLUDE}>
    $<BUILD_INTERFACE:${HL7CORE_GENERATED_DIR}>
    $<INSTALL_INTERFACE:include/hl7core>
    $<INSTALL_INTERFACE:include>)
set_target_properties(hl7core_c PROPERTIES CXX_VISIBILITY_PRESET hidden VISIBILITY_INLINES_HIDDEN ON)

# Shared C ABI library libhl7core-c (ISS-312), beside the static one: SOVERSION is HL7C_ABI_VERSION read from the header. It exports
# only hl7c_* on every platform: hidden visibility for c_api.cpp; the symbols of the static hl7core linked into it are hidden by a
# version script (ELF) or an exported-symbols list (Mach-O); on Windows HL7C_API is dllexport while building it and dllimport for
# its consumers (HL7C_BUILDING_SHARED / HL7C_SHARED), so the DLL exports the HL7C_API functions only. macOS/Windows: untested.
# frugal: ISS-312
set(HL7C_HEADER ${CMAKE_CURRENT_SOURCE_DIR}/include/hl7core/cabi/hl7core_c.h)
file(STRINGS ${HL7C_HEADER} _hl7c_abi_line REGEX "^#define HL7C_ABI_VERSION [0-9]+")
string(REGEX MATCH "HL7C_ABI_VERSION ([0-9]+)" _hl7c_abi_m "${_hl7c_abi_line}")
if(NOT CMAKE_MATCH_1)
    message(FATAL_ERROR "HL7C_ABI_VERSION not found in ${HL7C_HEADER}")
endif()
set(HL7C_ABI_SOVERSION ${CMAKE_MATCH_1})
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS ${HL7C_HEADER})
add_library(hl7core_c_shared SHARED src/c_api.cpp)
target_link_libraries(hl7core_c_shared PRIVATE hl7core)
target_include_directories(hl7core_c_shared PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<BUILD_INTERFACE:${HL7C_BUILD_INCLUDE}>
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

# Install: the targets and the public header (include/hl7core/cabi/) are installed from core/CMakeLists.txt (one export set).
