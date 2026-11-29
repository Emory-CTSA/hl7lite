#!/bin/sh
# Builds and tests hl7core for every preset of the SIMD/sanitizer matrix; one result line per preset.
# usage: [HL7_TEST_JOBS=N] [HL7_MATRIX_SLOW=0] eval/perf/test_matrix.sh [stage | preset ...]
#   (default presets: scalar sse2 x86-64-v2 test-avx2 asan asan-avx2 tsan)
# `stage` = the per-stage sanitizer run: asan-avx2 only (ISS-330); the seven-preset matrix runs at phase close-out. The matrix
# presets (scalar sse2 x86-64-v2 asan asan-avx2 tsan) inherit the hidden `matrix` preset: no microbenches, no Python module.
# HL7_MATRIX_SLOW=0 also leaves out the ctest label `slow` (the corpus tests, minutes each under TSan): agent runs use it, the
# stage-end and close-out runs keep the default, which runs them (owner 2026-11-29, docs/AGENT_PROMPT.md).
# Sanitizer presets run under `setarch -R` (no ASLR) when it is available: on kernels with a high vm.mmap_rnd_bits (WSL2
# 6.x) ASan/TSan abort with "unexpected memory mapping"; the wrapper covers the build too (ctest discovery runs the binary).
cd "$(dirname "$0")/../.." || exit 2
# ctest parallelism: HL7_TEST_JOBS if set, else the online CPU count (ISS-255; never a literal tuned for one machine).
jobs=${HL7_TEST_JOBS:-$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 1)}
exclude=packaging
[ "${HL7_MATRIX_SLOW:-1}" = 0 ] && exclude='packaging|slow'
presets=${*:-scalar sse2 x86-64-v2 test-avx2 asan asan-avx2 tsan}
[ "$presets" = stage ] && presets=asan-avx2
status=0
for p in $presets; do
  case $p in
    test-avx2) dir=build/avx2 ;;
    *) dir=build/$p ;;
  esac
  wrap=""
  case $p in
    asan*|tsan*) command -v setarch >/dev/null 2>&1 && wrap="setarch $(uname -m) -R" ;;
  esac
  log=$(mktemp)
  if ! { cmake --preset "$p" && $wrap cmake --build "$dir"; } >"$log" 2>&1; then
    echo "$p: FAIL build (log $log)"
    status=1
    continue
  fi
  summary=$($wrap ctest --test-dir "$dir" -j "$jobs" -LE "$exclude" 2>&1 | grep 'tests passed')
  case $summary in
    100%*) echo "$p: PASS ${summary#*out of }" ;;
    *) echo "$p: FAIL ${summary:-ctest did not finish}"; status=1 ;;
  esac
  rm -f "$log"
done
exit $status
