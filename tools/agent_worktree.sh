#!/usr/bin/env bash
# tools/agent_worktree.sh NAME BASE: an agent worktree at .claude/worktrees/NAME (branch NAME from BASE; an existing worktree is
# reused) whose build/ compiles mostly from the main checkout's ccache: same options as the main build/ (its CMakeCache.txt,
# calibration included) and HL7CORE_CCACHE_DIR = <main>/.ccache. ccache keys ignore the source and build paths (CMakeLists.txt
# ISS-331), so unchanged files hit. The worktree always builds its own sources into its own build/.
# No arguments: the linked worktree the cwd is in (name = its directory under .claude/worktrees); refused elsewhere.
# -j = nproc / (agent worktrees with a running ninja, this one included), at least 1.
set -eu

# dev_options CACHE MAIN WT: the -D options of a configured tree, one per line: HL7CORE_* (not HL7CORE_CCACHE_DIR), CMAKE_BUILD_TYPE,
# options given on its command line (type UNINITIALIZED) and its calibration (_HL7CORE_CAL_*: a fresh measurement can differ
# and HL7CORE_LINEAR_MAX is a PUBLIC define, so a different value misses the cache for every dependent object). A value under
# MAIN/ moves to WT/ (e.g. .venv/bin/python: an include path outside the worktree is not relative to ccache's base dir and misses).
dev_options() {
    awk -F= -v main="$2/" -v wt="$3/" '
        /^(#|\/\/)/ || !/=/ { next }
        {
            split($1, kt, ":"); key = kt[1]; type = kt[2]; val = substr($0, length($1) + 2)
            if (key == "HL7CORE_CCACHE_DIR" || key == "CMAKE_MAKE_PROGRAM") next
            if (index(val, main) == 1) val = wt substr(val, length(main) + 1)
            if (key ~ /^HL7CORE_/ || key == "CMAKE_BUILD_TYPE" || type == "UNINITIALIZED" || key ~ /^_HL7CORE_CAL_/)
                print "-D" key ":" type "=" val
        }' "$1"
}

# build_jobs NPROC RUNNING: NPROC shared by RUNNING other building worktrees plus this one.
build_jobs() {
    local j=$(( $1 / ($2 + 1) ))
    echo $(( j < 1 ? 1 : j ))
}

# running_builds WORKTREES_DIR: agent worktrees under it with a ninja running (its cwd inside the worktree).
running_builds() {
    local pid cwd
    for pid in /proc/[0-9]*; do
        [ "$(cat "$pid/comm" 2>/dev/null)" = ninja ] || continue
        cwd=$(readlink "$pid/cwd" 2>/dev/null) || continue
        case $cwd in "$1"/*) cwd=${cwd#"$1"/}; echo "${cwd%%/*}" ;; esac
    done | sort -u | wc -l
}

# worktree_name MAIN TOPLEVEL: the directory name under MAIN/.claude/worktrees/ that TOPLEVEL is; fails if TOPLEVEL is not one.
worktree_name() {
    local rest=${2#"$1/.claude/worktrees/"}
    [ "$rest" != "$2" ] && [ -n "$rest" ] && [ "${rest#*/}" = "$rest" ] || return 1
    echo "$rest"
}

main() {
    [ $# -eq 0 ] || [ $# -eq 2 ] || { echo "usage: $0 [NAME BASE]  (no arguments: the linked worktree under <main>/.claude/worktrees/ you are in)" >&2; exit 2; }
    local name base main wt link jobs
    main=$(cd "$(git rev-parse --git-common-dir)/.." && pwd)
    if [ $# -eq 0 ]; then
        name=$(worktree_name "$main" "$(git rev-parse --show-toplevel)") ||
            { echo "agent_worktree: no arguments needs a worktree under $main/.claude/worktrees/ as the current directory" >&2; exit 2; }
        base=
    else
        name=$1 base=$2
    fi
    wt=$main/.claude/worktrees/$name
    [ -f "$main/build/CMakeCache.txt" ] || { echo "no $main/build/CMakeCache.txt: configure the main build first" >&2; exit 1; }
    [ -d "$wt" ] || git -C "$main" worktree add -q -b "$name" "$wt" "$base"
    for link in .venv eval/benches/data eval/benches/corpus; do
        [ -e "$main/$link" ] && [ ! -e "$wt/$link" ] && ln -s "$main/$link" "$wt/$link"
    done
    mapfile -t opts < <(dev_options "$main/build/CMakeCache.txt" "$main" "$wt")
    cmake -S "$wt" -B "$wt/build" -G Ninja "${opts[@]}" "-DHL7CORE_CCACHE_DIR=$main/.ccache" >/dev/null
    jobs=$(build_jobs "$(nproc)" "$(running_builds "$main/.claude/worktrees")")
    echo "agent_worktree: $wt, build -j$jobs"
    "$main/tools/build.sh" "$wt/build" -j "$jobs"  # the main checkout's timing lock (ISS-376), the worktree's tree
    # frugal's index (about 2 s here; a worktree has none, so `frugal test --changed` would select the full suite)
    (cd "$wt" && .venv/bin/frugal index 2>&1 | tail -2)
}

if [ "${BASH_SOURCE[0]}" = "$0" ]; then main "$@"; fi
