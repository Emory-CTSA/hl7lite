#include <iostream>

#include "profile_yaml.hpp"

int main(int argc, char** argv) {
  return hl7core::profile_tool::cli_main(argc, argv, std::cout, std::cerr);
}
