#!/bin/sh
# tools/build.sh BUILD_DIR [cmake --build args ...]: a build under the SHARED timing lock (ISS-376), so it never runs while a
# speed gate times (gates hold build/meas/timing.lock exclusive). Agents and scripts build through it.
# frugal: ISS-376
root="$(cd "$(dirname "$0")/.." && pwd)"
mkdir -p "$root/build/meas"
exec flock -s "$root/build/meas/timing.lock" cmake --build "$@"
