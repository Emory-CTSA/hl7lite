cmake_minimum_required(VERSION 3.25)
project(hl7core_consumer C CXX)  # CXX: hl7core is a static C++ archive, linked with the C++ driver
find_package(hl7core 0.1 CONFIG REQUIRED)
add_executable(consumer consumer.c)
target_link_libraries(consumer PRIVATE hl7core::hl7core_c)
