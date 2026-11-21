#!/bin/sh
# tools/build.sh BUILD_DIR [cmake --build args ...]: a build under the SHARED timing lock (ISS-376), so it never runs while a
# speed gate times (gates hold build/meas/timing.lock EXCLUSIVE). Agents and scripts build through it.
# The lock lives in the MAIN checkout (git common dir), also when this runs in a linked worktree: one lock for all trees.
# frugal: ISS-376
root="$(cd "$(dirname "$0")/.." && pwd)"
main="$(cd "$root" && cd "$(git rev-parse --git-common-dir 2>/dev/null)/.." 2>/dev/null && pwd)" || main=""
[ -n "$main" ] || main="$root"
mkdir -p "$main/build/meas"
exec flock -s "$main/build/meas/timing.lock" cmake --build "$@"
