// Absolute source root and the test path macros derived from it (ccache: only source_root.cpp
// compiles the absolute path, so test files hit the cache from any tree location).
#pragma once

#include <string>

namespace hl7core_testing {
const std::string& source_root();
}

#define HL7CORE_SRC_PATH_(rel) (::hl7core_testing::source_root() + (rel))
#define HL7CORE_FIXTURES_DIR HL7CORE_SRC_PATH_("/eval/tests/fixtures")
#define HL7CORE_PROFILES_DIR HL7CORE_SRC_PATH_("/profiles")
#define HL7CORE_GOLDEN_DIR HL7CORE_SRC_PATH_("/eval/tests/fixtures/profile")
#define HL7CORE_BENCH_PROFILES_DIR HL7CORE_SRC_PATH_("/eval/benches/profiles")
#define HL7CORE_CORE_DIR HL7CORE_SRC_PATH_("/core")
#define HL7CORE_SYNTH_DIR HL7CORE_SRC_PATH_("/eval/benches/data/synth")
#define HL7CORE_BENCH_DIR HL7CORE_SRC_PATH_("/eval/benches")
#define HL7CORE_BENCH_CORPUS_DIR HL7CORE_SRC_PATH_("/eval/benches/corpus")
#define HL7CORE_DIGESTS_FILE HL7CORE_SRC_PATH_("/eval/tests/core/digests.txt")
#define HL7CORE_PERF_HASHES_FILE HL7CORE_SRC_PATH_("/eval/tests/core/perf_hashes.txt")
#define HL7CORE_PERF_FIXTURES_DIR HL7CORE_SRC_PATH_("/eval/tests/core/fixtures/perf")
#define HL7CORE_PROFILE_FIXTURES_DIR HL7CORE_SRC_PATH_("/eval/tests/core/fixtures/profile")
#define HL7CORE_EXTRACT_ORACLE_FILE HL7CORE_SRC_PATH_("/eval/tests/core/extract_oracle.txt")
#define HL7C_ABI_HEADER HL7CORE_SRC_PATH_("/cabi/include/hl7core/cabi/hl7core_c.h")
#define HL7C_ABI_SCHEMA_HEADER HL7CORE_SRC_PATH_("/core/generated/records/include/hl7core/generated/records/hl7core_schema.h")
#define HL7C_ABI_SNAPSHOT HL7CORE_SRC_PATH_("/eval/tests/core/abi_surface.txt")
