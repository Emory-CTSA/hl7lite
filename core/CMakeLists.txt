# hl7core: C++20 library with no third-party dependencies, plus its plain-C ABI.
set(HL7CORE_GENERATED_DIR ${PROJECT_SOURCE_DIR}/schema/generated)

add_library(hl7core src/batch.cpp src/canonical.cpp src/fixtures.cpp src/message.cpp src/corpus.cpp
            src/json.cpp src/profile.cpp src/recipe.cpp src/coding.cpp src/time.cpp)
target_include_directories(hl7core PUBLIC include ${HL7CORE_GENERATED_DIR})
target_compile_features(hl7core PUBLIC cxx_std_20)
option(HL7CORE_FORCE_SCALAR "Disable the SIMD delimiter scan (scalar loop only); the scalar reference stays testable" OFF)
if(HL7CORE_FORCE_SCALAR)
    target_compile_definitions(hl7core PUBLIC HL7CORE_FORCE_SCALAR=1)
endif()

add_library(hl7core_c src/c_api.cpp)
target_link_libraries(hl7core_c PRIVATE hl7core)
target_include_directories(hl7core_c PUBLIC include ${HL7CORE_GENERATED_DIR})
set_target_properties(hl7core_c PROPERTIES CXX_VISIBILITY_PRESET hidden VISIBILITY_INLINES_HIDDEN ON)

if(HL7CORE_BUILD_SCHEMAGEN)
    add_subdirectory(tools/schemagen)
endif()
if(HL7CORE_BUILD_PROFILE_TOOL)
    add_subdirectory(tools/profile)
endif()
if(HL7CORE_BUILD_TESTS)
    add_subdirectory(tests)
endif()
