#!/usr/bin/env bash
# Set up a copied hl7lite checkout on a new machine (owner 2026-11-26). Run from anywhere: tools/migrate_setup.sh [--bench]
# Needs: git, python3 (3.12), cmake, ninja, a C++ compiler, pkg-config + yaml-cpp, Catch2 v3; frugal's source at $FRUGAL_SRC (default ~/src/frugal).
# Ubuntu: apt install git build-essential cmake ninja-build pkg-config libyaml-cpp-dev catch2 python3-venv python3-dev
# Idempotent: each step skips what already exists. Never overwrites ~/AGENTS.md or existing Claude memory files.
#   --bench  also build the release runner and every benchmark runner (needs eval/benches/third_party; Rust needs cargo)
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
BENCH=0; [ "${1:-}" = "--bench" ] && BENCH=1
J="$(nproc)"
say() { printf '\n== %s\n' "$*"; }

say "1/9 tools"
missing=0
for t in git python3 cmake ninja c++ pkg-config; do command -v "$t" >/dev/null || { echo "missing: $t"; missing=1; }; done
pkg-config --exists yaml-cpp || { echo "missing: yaml-cpp (pkg-config; apt: libyaml-cpp-dev)"; missing=1; }
ls /usr/lib/cmake/Catch2/Catch2Config.cmake /usr/lib/*/cmake/Catch2/Catch2Config.cmake /usr/local/lib/cmake/Catch2/Catch2Config.cmake \
   "$HOME"/.local/lib/cmake/Catch2/Catch2Config.cmake >/dev/null 2>&1 || { echo "missing: Catch2 v3 (apt: catch2)"; missing=1; }
[ "$missing" = 0 ] || { echo "install the missing tools, then rerun"; exit 1; }

say "2/9 git worktrees (drop entries for trees that were not copied)"
git worktree prune -v

say "3/9 Python venv"
if [ ! -x .venv/bin/python ]; then python3 -m venv .venv; fi
.venv/bin/pip install -q -r requirements.txt
FRUGAL_SRC="${FRUGAL_SRC:-$HOME/src/frugal}"
if [ -d "$FRUGAL_SRC" ]; then .venv/bin/pip install -q -e "$FRUGAL_SRC"; else echo "WARNING: frugal source not at $FRUGAL_SRC; set FRUGAL_SRC and rerun"; exit 1; fi
.venv/bin/frugal --version

say "4/9 frugal project install (skills, agents, hooks, permissions, per-machine mode/sandbox) and git hooks"
.venv/bin/frugal install --items instructions,agents,skills,hook,permissions,state
.venv/bin/frugal git-setup --apply

say "5/9 Claude memory and global instructions"
CFG="${CLAUDE_CONFIG_DIR:-$HOME/.claude}"
KEY="$(printf '%s' "$ROOT" | tr '/' '-')"
MEM="$CFG/projects/$KEY/memory"
SRC=.frugal/sessions/migrate
if [ -d "$SRC/memory" ]; then
  mkdir -p "$MEM"
  for f in "$SRC"/memory/*.md; do [ -e "$MEM/$(basename "$f")" ] || cp "$f" "$MEM/"; done
  echo "memory: $MEM ($(ls "$MEM" | wc -l) files)"
else echo "no $SRC/memory (skipped)"; fi
if [ ! -e "$HOME/AGENTS.md" ] && [ -f "$SRC/home/AGENTS.md" ]; then cp "$SRC/home/AGENTS.md" "$HOME/AGENTS.md"; echo "installed ~/AGENTS.md"
else echo "~/AGENTS.md exists (left as is; compare with $SRC/home/AGENTS.md)"; fi
if [ ! -e "$CFG/CLAUDE.md" ]; then mkdir -p "$CFG"; printf '# Global instructions\n\nSee `~/AGENTS.md` for the working rules and token-saving policies that apply to all projects.\n' > "$CFG/CLAUDE.md"; echo "wrote $CFG/CLAUDE.md"; fi

say "6/9 frugal index"
.venv/bin/frugal index --verify | tail -1

say "7/9 dev build"
cmake --preset dev >/dev/null
cmake --build build -j "$J" | tail -1

say "8/9 precheck and dev tests"
.venv/bin/frugal test --cmd-file eval/perf/precheck.cmd | tail -2
.venv/bin/frugal test | tail -3

say "9/9 benchmark runners"
if [ "$BENCH" = 1 ]; then
  cmake --preset release >/dev/null
  cmake --build build/release -j "$J" --target hl7core_runner | tail -1
  .venv/bin/python - <<'EOF'
import json, subprocess
seen = set()
for r in json.load(open("eval/benches/runners/manifest.json"))["runners"]:
    b = r.get("build")
    if not b or b in seen or "build/release" in b:
        continue
    seen.add(b)
    p = subprocess.run(b, shell=True, capture_output=True, text=True)
    print("ok  " if p.returncode == 0 else "FAIL", r["name"], "" if p.returncode == 0 else p.stderr[-200:])
EOF
else echo "skipped (rerun with --bench before benchmark or gate work)"; fi

say "done"
echo "Handoff for the next Claude session: $(ls -t .frugal/sessions/*.md | grep -v '\.plan\.md$' | head -1)"
echo "Start Claude Code in $ROOT and ask it to read that file, TODO.md and .frugal/plans/api-review-stages.md (frugal plan status)."
