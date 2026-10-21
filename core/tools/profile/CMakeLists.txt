find_package(PkgConfig REQUIRED)
pkg_check_modules(YAMLCPP REQUIRED IMPORTED_TARGET yaml-cpp>=0.7)

# The tool's logic, shared by the command line and its Catch2 tests (core/tests). yaml-cpp stays out of hl7core itself.
add_library(hl7core_profile_yaml STATIC profile_yaml.cpp cli.cpp)
target_include_directories(hl7core_profile_yaml PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(hl7core_profile_yaml PUBLIC hl7core PRIVATE PkgConfig::YAMLCPP)

add_executable(hl7core-profile main.cpp)
target_link_libraries(hl7core-profile PRIVATE hl7core_profile_yaml)
