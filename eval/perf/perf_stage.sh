#!/usr/bin/env bash
# frugal: ISS-150  Instructions per input byte of the C++ hl7core runner's `full` task on one corpus file, pinned to one core.
# Usage: eval/perf/perf_stage.sh CORPUS_FILE [CORE]   (CORE defaults to the last core; RUNNER=path overrides the runner)
# Hardware-independent comparison between changes: instruction counts, not time. The run is a warm-up pass plus the
# measured passes (the runner's own rule: >= 3 passes and >= 2 s), with --no-check (frugal: ISS-160) so the untimed
# prefix pass and per-record lexical checks are not counted; the divisor is (passes + 1) * bytes.
set -u
file=${1:-}; [ -f "$file" ] || { echo "usage: $0 CORPUS_FILE [CORE]" >&2; exit 2; }
core=${2:-$(( $(nproc) - 1 ))}
root=$(cd "$(dirname "$0")/../.." && pwd)
runner=${RUNNER:-$root/build/release/eval/benches/runners/hl7core/hl7core_runner}
[ -x "$runner" ] || { echo "perf_stage: runner not built: $runner (cmake --build build/release)" >&2; exit 2; }
command -v taskset >/dev/null || { echo "perf_stage: taskset not found" >&2; exit 2; }
command -v perf >/dev/null || { echo "perf_stage: perf not found; install linux-tools and allow perf_event_paranoid<=1" >&2; exit 2; }
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
perf stat -x, -e instructions -o "$tmp/perf.csv" taskset -c "$core" "$runner" --task full --corpus "$file" \
  --out "$tmp/r.json" --threads 1 --budget 1e9 --no-check >/dev/null 2>"$tmp/err" || { echo "perf_stage: run failed:" >&2; head -3 "$tmp/err" >&2; exit 1; }
ins=$(grep -E ',instructions' "$tmp/perf.csv" | head -1 | cut -d, -f1)
case $ins in ''|*[!0-9]*) echo "perf_stage: perf could not count instructions ('$ins'); no hardware counters here (VM/WSL or perf_event_paranoid)" >&2; exit 1;; esac
"$root/.venv/bin/python" - "$ins" "$tmp/r.json" "$file" "$core" <<'PY'
import json, sys
ins, rep, f, core = int(sys.argv[1]), json.load(open(sys.argv[2]))[0], sys.argv[3], sys.argv[4]
b = rep["bytes"]
print(f"{f} core={core} passes={rep['passes']} errors={rep['errors']} instr={ins:.4g} bytes/pass={b} instr/byte={ins / ((rep['passes'] + 1) * b):.2f}")
PY
