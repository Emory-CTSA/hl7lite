find_package(PkgConfig REQUIRED)
pkg_check_modules(YAMLCPP REQUIRED IMPORTED_TARGET yaml-cpp>=0.7)

add_executable(schemagen schemagen.cpp)
target_link_libraries(schemagen PRIVATE PkgConfig::YAMLCPP)

# Regenerate the committed outputs: cmake --build build --target schemagen_regen
add_custom_target(schemagen_regen
    COMMAND schemagen --schema-dir ${PROJECT_SOURCE_DIR}/schema --out ${PROJECT_SOURCE_DIR}/schema/generated
    COMMENT "Regenerating schema/generated"
    VERBATIM)
