# Coding table compiler and profile pin loader (ISS-207, R8): authoring-time code, outside libhl7core. No yaml-cpp, so the
# coding tests build with HL7CORE_BUILD_TESTS alone.
# The run-time reader (coding.hpp, CodingTable) lives here too (step-10 S7, owner Q3): libhl7core has no coding reader.
add_library(hl7core_coding_compile STATIC coding.cpp coding_compile.cpp)
target_include_directories(hl7core_coding_compile PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(hl7core_coding_compile PUBLIC hl7core hl7core_io)

if(HL7CORE_BUILD_PROFILE_TOOL)
    find_package(PkgConfig REQUIRED)
    pkg_check_modules(YAMLCPP REQUIRED IMPORTED_TARGET yaml-cpp>=0.7)

    # The tool's logic, shared by the command line and its Catch2 tests (eval/tests/core). yaml-cpp stays out of hl7core itself.
    add_library(hl7core_profile_yaml STATIC profile_yaml.cpp cli.cpp)
    target_include_directories(hl7core_profile_yaml PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
    target_link_libraries(hl7core_profile_yaml PUBLIC hl7core hl7core_coding_compile PRIVATE PkgConfig::YAMLCPP)

    add_executable(hl7core-profile main.cpp)
    target_link_libraries(hl7core-profile PRIVATE hl7core_profile_yaml)
endif()
