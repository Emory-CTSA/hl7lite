#!/usr/bin/env bash
# End-to-end before/after of the number and parse work (S6, ISS-033): the hl7core runner on the same corpus, one thread, pinned,
# for the library as of REF (default 0e77a78: before the SIMD work, double engine) and for the working tree: f64 (--f64, double callback),
# f32 (the default: decode_numbers(float*) bulk) and the escape flag off (plan D10).
# usage: eval/perf/e2e_bench.sh [corpus arguments] [--cpu N] [--repeat N] [--before REF] [--out DIR] [--stats-only] [--profile XML]...
#   corpus arguments are those of eval/benches/run_bench.py (one expansion code, eval/perf/e2e_lists.py):
#     --corpus PATH ...            files and/or directories; eval/benches/corpus files are one class each, everything else is ONE class `corpus`
#     --group LABEL PATH ...       a class named LABEL (repeatable), e.g. --group adt DIR1 --group mixed DIR2
#     --glob PATTERN               names taken from directories (default *.hl7, case-sensitive; files named explicitly are not filtered)
#     --recursive | --no-recursive directories are searched recursively by default; dot files and directories are skipped
#   no corpus argument: the synthetic set eval/benches/corpus/{adt,vitals,alarm,lab,waveform,mixed}.hl7 (python eval/benches/gen_corpus.py makes it)
#   --profile XML : HL7 conformance profile (repeatable, site profile first): its field data types label the digit statistics (tools/codegen/hl7_field_types.py); without it the generated HL7 structure tables
#   --stats-only : only the digit statistics (how many integer digits and significant figures the numbers need): no before tree, no timing
# Prints markdown tables of numbers only (rates, counts, checksums, class labels); reports and lists stay in DIR (default: a temp directory).
set -e
cd "$(dirname "$0")/../.."
py="$PWD/.venv/bin/python"
cpu=2; repeat=3; ref=0e77a78; out=; stats_only=0
profiles=()
lister=()   # corpus arguments, passed through to eval/perf/e2e_lists.py
while [ $# -gt 0 ]; do
  case $1 in
    --cpu) cpu=$2; shift ;;
    --repeat) repeat=$2; shift ;;
    --before) ref=$2; shift ;;
    --out) out=$2; shift ;;
    --stats-only) stats_only=1 ;;
    --profile) profiles+=("$2"); shift ;;
    *) lister+=("$1") ;;
  esac
  shift
done
[ -n "$out" ] || out=$(mktemp -d)
mkdir -p "$out/lists" "$out/reports"
runner=eval/benches/runners/hl7core/hl7core_runner

build() {  # build DIR SRC [extra cmake flags...]: configure once, build the runner
  dir=$1; src=$2; shift 2
  log=$out/build_$(basename "$dir").log
  [ -f "$dir/build.ninja" ] || cmake -S "$src" -B "$dir" -G Ninja -DCMAKE_BUILD_TYPE=Release -DHL7CORE_BUILD_BENCH=ON -DHL7CORE_BUILD_TESTS=OFF "$@" >"$log" 2>&1
  cmake --build "$dir" --target hl7core_runner >>"$log" 2>&1 || { grep -E "error|FAILED" "$log" | head -n 10 >&2; echo "build of $dir failed (log: $log)" >&2; exit 1; }
}
digest_tool() {  # digest_tool DIR SRC [flags]: compile number_digest against DIR's library (the target needs the test tree, which these trees skip)
  dir=$1; src=$2; shift 2
  incs=$(find "$src/core" -type d -name include -prune -printf '-I%p ')   # every module include root (a ref tree of an older layout has fewer)
  c++ -std=c++20 -O2 "$@" $incs -I"$src/schema/generated" eval/tests/core/number_digest.cpp "$dir/core/libhl7core.a" -o "$dir/number_digest" || { echo "number_digest build of $dir failed" >&2; exit 1; }
}
if [ "$stats_only" = 1 ]; then
  build build/e2e_after . -DCMAKE_CXX_FLAGS=
else
# before: the library of REF exported to build/e2e_before_src with today's runner source on top (guarded for the older library)
  if [ ! -d build/e2e_before_src ]; then
    mkdir -p build/e2e_before_src
    git archive "$ref" | tar -x -C build/e2e_before_src
  fi
  cp eval/benches/runners/hl7core/hl7core_runner.cpp build/e2e_before_src/eval/benches/runners/hl7core/hl7core_runner.cpp
  cp eval/benches/runners/hl7core/records.hpp build/e2e_before_src/eval/benches/runners/hl7core/records.hpp   # frugal: ISS-176  included by the runner, absent in REF
  cp eval/benches/runners/cpp/harness.hpp build/e2e_before_src/eval/benches/runners/cpp/harness.hpp
  build build/e2e_before build/e2e_before_src -DCMAKE_CXX_FLAGS=-DHL7CORE_RUNNER_LEGACY_LIB=1
  build build/e2e_after . -DCMAKE_CXX_FLAGS=
  build build/e2e_stats . -DHL7CORE_RUNNER_NUMBER_STATS=ON
  digest_tool build/e2e_before build/e2e_before_src -DNUMBER_DIGEST_LEGACY_LIB=1
fi
digest_tool build/e2e_after .
cmake --build build/e2e_after --target digit_stats >"$out/build_digit_stats.log" 2>&1 || { echo "build of digit_stats failed (log: $out/build_digit_stats.log)" >&2; exit 1; }
types=()
if [ ${#profiles[@]} -gt 0 ]; then
  "$py" tools/codegen/hl7_field_types.py "${profiles[@]}" > "$out/field_types.tsv" || exit 1
  types=(--field-types "$out/field_types.tsv")
fi
classes=$("$py" eval/perf/e2e_lists.py --out "$out/lists" "${lister[@]}") || exit 1

pin="taskset -c $cpu setarch $(uname -m) -R"
for c in $classes; do
  l=$out/lists/$c.list
  build/e2e_after/eval/stats/digit_stats "${types[@]}" --corpus-list "$l" > "$out/reports/${c}_digits.txt"
  [ "$stats_only" = 1 ] && continue
  # checksums of every decoded number (tool eval/tests/core/number_digest.cpp, ISS-197): before (legacy tree, double bits) = f64 (double bits); f32 (float bits) = f64 cast to float
  $pin build/e2e_before/number_digest --corpus-list "$l" > "$out/reports/${c}_checksum_before.txt"
  $pin build/e2e_after/number_digest --f64 --corpus-list "$l" > "$out/reports/${c}_checksum_f64.txt"
  $pin build/e2e_after/number_digest --f64 --cast-f32 --corpus-list "$l" > "$out/reports/${c}_checksum_f64cast.txt"
  $pin build/e2e_after/number_digest --corpus-list "$l" > "$out/reports/${c}_checksum_f32.txt"
  $pin build/e2e_stats/$runner --task extract --corpus-list "$l" --f64 --out "$out/reports/${c}_stats.json" --threads 1 --number-stats > "$out/reports/${c}_stats.txt"
  for t in tokenize extract; do
    r=1
    while [ $r -le "$repeat" ]; do
      # before: legacy tree (double, callback); f64: this tree's double callback (--f64); f32: this tree's default (float bulk)
      $pin build/e2e_before/$runner --task $t --corpus-list "$l" --out "$out/reports/${c}_${t}_before_$r.json" --threads 1
      $pin build/e2e_after/$runner --task $t --corpus-list "$l" --f64 --out "$out/reports/${c}_${t}_f64_$r.json" --threads 1
      $pin build/e2e_after/$runner --task $t --corpus-list "$l" --out "$out/reports/${c}_${t}_f32_$r.json" --threads 1
      [ $t = tokenize ] && $pin build/e2e_after/$runner --task tokenize --corpus-list "$l" --no-escape-flag --out "$out/reports/${c}_${t}_noesc_$r.json" --threads 1
      r=$((r + 1))
    done
  done
done
if [ "$stats_only" = 1 ]; then "$py" eval/perf/e2e_report.py "$out" --stats-only; else "$py" eval/perf/e2e_report.py "$out"; fi
