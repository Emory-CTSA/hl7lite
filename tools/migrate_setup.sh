#!/usr/bin/env bash
# Set up a copied hl7lite checkout on a new machine (Ubuntu 24.04/26.04, also an LXC container; owner 2026-11-26).
#   tools/migrate_setup.sh [--bench] [--perf] [--store] [--no-apt]
#   --bench   also install the benchmark toolchains (Go, JDK, Rust via rustup, Node 22 via nvm) and build every runner
#   --perf    also install perf (linux-tools) and check that hardware counters work (containers: the host must allow them)
#   --store   also install the ADT store libraries (ISS-496): libsqlite3-dev (apt) and the DuckDB C library (pinned release zip
#             into ~/.local: no Ubuntu package); needed for HL7CORE_BUILD_STORE
#   --no-apt  skip apt (no sudo); the tool check then reports what is missing
# Needs: frugal's source at $FRUGAL_SRC (default ~/src/frugal). Idempotent: every step skips what already exists; never overwrites
# ~/AGENTS.md or existing Claude memory files; never uses snap (snapd cannot run in an unprivileged LXC container).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
BENCH=0; PERF=0; STORE=0; APT=1
for a in "$@"; do
  case "$a" in --bench) BENCH=1 ;; --perf) PERF=1 ;; --store) STORE=1 ;; --no-apt) APT=0 ;; *) echo "unknown option: $a"; exit 2 ;; esac
done
J="$(nproc)"
SUDO=""; [ "$(id -u)" = 0 ] || SUDO="sudo"
FACTS=.frugal/sessions/migrate/new-machine-facts.txt
say() { printf '\n== %s\n' "$*"; }

say "1/13 system packages (apt)"
CORE="git build-essential cmake ninja-build pkg-config libyaml-cpp-dev catch2 python3 python3-venv python3-dev ccache xz-utils curl ca-certificates rsync"
EXTRA=""; [ "$BENCH" = 1 ] && EXTRA="$EXTRA golang-go default-jdk"; [ "$PERF" = 1 ] && EXTRA="$EXTRA linux-tools-common linux-tools-generic"; [ "$STORE" = 1 ] && EXTRA="$EXTRA libsqlite3-dev unzip"
if [ "$APT" = 1 ]; then
  $SUDO apt-get update -q
  # Ubuntu 26.04: the catch2 package holds only docs; the headers and CMake config are in libcatch2-dev
  if apt-cache show libcatch2-dev >/dev/null 2>&1; then CORE="${CORE/catch2/libcatch2-dev}"; fi
  # shellcheck disable=SC2086
  $SUDO apt-get install -y -q $CORE $EXTRA
  if [ "$PERF" = 1 ]; then $SUDO apt-get install -y -q "linux-tools-$(uname -r)" 2>/dev/null || echo "no linux-tools-$(uname -r) (host kernel): using the generic perf"; fi
else echo "skipped (--no-apt)"; fi

say "2/13 tool check"
missing=0
for t in git python3 cmake ninja c++ pkg-config curl; do command -v "$t" >/dev/null || { echo "missing: $t"; missing=1; }; done
pkg-config --exists yaml-cpp || { echo "missing: yaml-cpp (apt: libyaml-cpp-dev)"; missing=1; }
catch2_cfg="$(find /usr /usr/local "$HOME/.local" \( -name Catch2Config.cmake -o -name catch2-config.cmake \) 2>/dev/null | head -1)"
[ -n "$catch2_cfg" ] || { echo "missing: Catch2 v3 (apt: catch2)"; missing=1; }
[ "$missing" = 0 ] || { echo "install the missing tools (or rerun without --no-apt), then rerun"; exit 1; }
git config user.name >/dev/null && git config user.email >/dev/null || echo "NOTE: set git user.name / user.email before committing"

say "3/13 git worktrees and index (drop entries for trees that were not copied; refresh the index the copy invalidated)"
git worktree prune -v
# rsync changes inode/ctime/owner, so git re-reads every tracked file once; doing it here keeps frugal's 60 s git guard
# (step 9's tree-state check) from timing out
git update-index --refresh -q >/dev/null || true
echo "tracked files differing from HEAD after the copy: $(git status --porcelain --untracked-files=no | wc -l)"

say "4/13 Python 3.12 venv (uv)"
UV="$(command -v uv || echo "$HOME/.local/bin/uv")"
if [ ! -x .venv/bin/python ]; then
  [ -x "$UV" ] || { curl -LsSf https://astral.sh/uv/install.sh | sh; UV="$HOME/.local/bin/uv"; }
  "$UV" python install 3.12
  "$UV" venv --python 3.12 --seed .venv
fi
pyv="$(.venv/bin/python -c 'import sys; print("%d.%d" % sys.version_info[:2])')"
[ "$pyv" = 3.12 ] || echo "WARNING: .venv is Python $pyv; requirements.txt is pinned for 3.12 (remove .venv and rerun to recreate it)"
# uv's --seed adds only pip on 3.12; frugal (setuptools backend) and any sdist requirement need setuptools/wheel to build
.venv/bin/pip install -q --upgrade setuptools wheel
.venv/bin/pip install -q -r requirements.txt
FRUGAL_SRC="${FRUGAL_SRC:-$HOME/src/frugal}"
[ -d "$FRUGAL_SRC" ] || { echo "frugal source not at $FRUGAL_SRC; copy it there or set FRUGAL_SRC, then rerun"; exit 1; }
.venv/bin/pip install -q -e "$FRUGAL_SRC"
.venv/bin/frugal --version

say "5/13 frugal project install (skills, agents, hooks, permissions, per-machine mode/sandbox) and git hooks"
.venv/bin/frugal install --items instructions,agents,skills,hook,permissions,state
.venv/bin/frugal git-setup --apply

say "6/13 Claude memory and global instructions"
CFG="${CLAUDE_CONFIG_DIR:-$HOME/.claude}"
SRC=.frugal/sessions/migrate
# every Claude config dir on this machine gets the memory: a session may run with CLAUDE_CONFIG_DIR set to another dir
# (2026-11-27: the copy went to ~/.claude while the session read ~/.claude-bmi, so the rules were missing)
if [ -d "$SRC/memory" ]; then
  for cfg in "$CFG" "$HOME"/.claude-*; do
    [ -d "$cfg" ] || continue
    MEM="$cfg/projects/$(printf '%s' "$ROOT" | tr '/' '-')/memory"
    mkdir -p "$MEM"
    for f in "$SRC"/memory/*.md; do
      b="$(basename "$f")"
      if [ "$b" = MEMORY.md ] && [ -e "$MEM/MEMORY.md" ]; then
        # keep this machine's index lines and add the migrated ones it lacks
        while IFS= read -r line; do grep -qxF -- "$line" "$MEM/MEMORY.md" || printf '%s\n' "$line" >> "$MEM/MEMORY.md"; done < "$f"
      else [ -e "$MEM/$b" ] || cp "$f" "$MEM/"; fi
    done
    echo "memory: $MEM ($(ls "$MEM" | wc -l) files)"
  done
else echo "no $SRC/memory (skipped)"; fi
if [ ! -e "$HOME/AGENTS.md" ] && [ -f "$SRC/home/AGENTS.md" ]; then cp "$SRC/home/AGENTS.md" "$HOME/AGENTS.md"; echo "installed ~/AGENTS.md"
else echo "~/AGENTS.md exists (left as is; compare with $SRC/home/AGENTS.md)"; fi
if [ ! -e "$CFG/CLAUDE.md" ]; then mkdir -p "$CFG"; printf '# Global instructions\n\nSee `~/AGENTS.md` for the working rules and token-saving policies that apply to all projects.\n' > "$CFG/CLAUDE.md"; echo "wrote $CFG/CLAUDE.md"; fi

say "7/13 frugal index"
.venv/bin/frugal index --verify | tail -1

say "8/13 dev build (configure calibrates kJump/kLinearMax on this host)"
cmake --preset dev | grep -E "calibrat" || true
cmake --build build -j "$J" | tail -1

say "9/13 precheck and dev tests"
.venv/bin/frugal test --cmd-file eval/perf/precheck.cmd | tail -2
.venv/bin/frugal test | tail -3

say "10/13 benchmark toolchains and runners"
if [ "$BENCH" = 1 ]; then
  if ! command -v cargo >/dev/null; then
    [ -x "$HOME/.cargo/bin/cargo" ] || curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
    # shellcheck disable=SC1091
    . "$HOME/.cargo/env"
  fi
  export NVM_DIR="$HOME/.nvm"
  [ -s "$NVM_DIR/nvm.sh" ] || curl -so- https://raw.githubusercontent.com/nvm-sh/nvm/v0.40.1/install.sh | bash
  # shellcheck disable=SC1091
  . "$NVM_DIR/nvm.sh"
  nvm install 22 >/dev/null && nvm use 22 >/dev/null
  echo "go $(go version | awk '{print $3}'); $(javac -version 2>&1); cargo $(cargo --version | awk '{print $2}'); node $(node --version)"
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

say "11/13 ADT store libraries (--store: SQLite dev package, DuckDB C library)"
DUCKDB_VERSION=v1.4.1   # pinned; bump deliberately (the store adapter is tested against this version)
if [ "$STORE" = 1 ]; then
  pkg-config --exists sqlite3 && echo "sqlite3 $(pkg-config --modversion sqlite3)" || echo "missing: sqlite3 (apt: libsqlite3-dev)"
  if [ -f "$HOME/.local/include/duckdb.h" ] && [ -f "$HOME/.local/lib/libduckdb.so" ]; then
    echo "duckdb: present in ~/.local ($(cat "$HOME/.local/lib/duckdb.version" 2>/dev/null || echo unknown version))"
  else
    case "$(uname -m)" in x86_64) arch=amd64 ;; aarch64) arch=arm64 ;; *) echo "duckdb: no release zip for $(uname -m)"; arch="" ;; esac
    if [ -n "$arch" ]; then
      tmp="$(mktemp -d)"
      curl -fsSL -o "$tmp/libduckdb.zip" "https://github.com/duckdb/duckdb/releases/download/$DUCKDB_VERSION/libduckdb-linux-$arch.zip"
      unzip -q -o "$tmp/libduckdb.zip" -d "$tmp/x"
      mkdir -p "$HOME/.local/include" "$HOME/.local/lib"
      cp "$tmp/x/duckdb.h" "$HOME/.local/include/"; [ -f "$tmp/x/duckdb.hpp" ] && cp "$tmp/x/duckdb.hpp" "$HOME/.local/include/"
      cp "$tmp/x/libduckdb.so" "$HOME/.local/lib/"
      echo "$DUCKDB_VERSION" > "$HOME/.local/lib/duckdb.version"
      rm -rf "$tmp"
      echo "duckdb $DUCKDB_VERSION installed into ~/.local/{include,lib}"
    fi
  fi
else echo "skipped (rerun with --store before building the ADT store adapters, HL7CORE_BUILD_STORE)"; fi

say "12/13 perf"
if [ "$PERF" = 1 ]; then
  if ! perf --version >/dev/null 2>&1; then
    p="$(ls /usr/lib/linux-tools/*/perf 2>/dev/null | sort -V | tail -1 || true)"
    [ -n "$p" ] && $SUDO ln -sf "$p" /usr/local/bin/perf && echo "linked $p"
  fi
  perf --version || echo "perf not available"
  echo "perf_event_paranoid: $(cat /proc/sys/kernel/perf_event_paranoid) (user-space counters need <= 2; host-controlled in a container)"
  perf stat -e instructions:u,cycles:u true 2>&1 | grep -E "instructions|cycles|not supported|not counted|Permission" || true
else echo "skipped (rerun with --perf before timing work)"; fi

say "13/13 machine facts for the next session (machines/<cpu-os>/profile.md)"
{
  echo "# new machine facts, $(date -u +%FT%TZ)"
  lscpu | grep -E '^Model name|^CPU\(s\)|^Thread|^Core'
  echo "nproc: $(nproc)"
  echo "cgroup cpu.max: $(cat /sys/fs/cgroup/cpu.max 2>/dev/null || echo n/a)"
  echo "container: $(systemd-detect-virt -c 2>/dev/null || echo unknown)"
  echo "kernel: $(uname -r)"; grep -m1 PRETTY_NAME /etc/os-release
  echo "memory: $(grep -m1 MemTotal /proc/meminfo)"
  grep -hE "_HL7CORE_CAL_(KJUMP|LINEAR_MAX)" build/CMakeCache.txt 2>/dev/null || true
  gcc --version | head -1; cmake --version | head -1; echo "python: $(.venv/bin/python --version)"
  echo "perf: $(perf --version 2>/dev/null || echo none); perf_event_paranoid: $(cat /proc/sys/kernel/perf_event_paranoid)"
} > "$FACTS"
cat "$FACTS"
# draft profile.md (same layout as machines/i7-11850H-wsl2/profile.md); never overwrites an existing one
MODEL="$(lscpu | sed -n 's/^Model name:[[:space:]]*//p' | head -1)"
VIRT="$(systemd-detect-virt -c 2>/dev/null || true)"; [ -n "$VIRT" ] && [ "$VIRT" != none ] || VIRT="$(systemd-detect-virt 2>/dev/null || echo bare)"
[ "$VIRT" = none ] && VIRT=bare
SLUG="$(printf '%s' "$MODEL" | sed -E 's/\((R|TM|tm|r)\)//g; s/ CPU//; s/ @.*//; s/^(11th|12th|13th|14th) Gen //; s/Intel Core //I; s/Intel //I; s/AMD //I; s/Processor//I' \
        | tr -s ' ' '-' | sed 's/^-//; s/-$//')-$VIRT"
PDIR="eval/benches/results/machines/$SLUG"
if [ -e "$PDIR/profile.md" ]; then echo "$PDIR/profile.md exists (left as is)"
else
  mkdir -p "$PDIR"
  cal() { grep -hE "_HL7CORE_CAL_$1:" build/CMakeCache.txt 2>/dev/null | sed 's/.*=//'; }
  cat > "$PDIR/profile.md" <<EOF
# Machine: $MODEL ($VIRT), from $(date -u +%F)

DRAFT written by tools/migrate_setup.sh; review, fill the TODO lines, then commit. Measurements from another machine are not
comparable to this one's except as ratios measured on that machine (see machines/i7-11850H-wsl2/profile.md).

| | |
|---|---|
| CPU | $MODEL, $(nproc) CPUs visible (cgroup cpu.max: $(cat /sys/fs/cgroup/cpu.max 2>/dev/null || echo n/a)) |
| Memory | $(awk '/MemTotal/ {printf "%.0f GiB", $2/1048576}' /proc/meminfo) visible |
| OS | $(grep -m1 PRETTY_NAME /etc/os-release | cut -d'"' -f2), kernel $(uname -r) ($VIRT) |
| Compiler / build | $(gcc --version | head -1), $(cmake --version | head -1), ninja |
| Python | $(.venv/bin/python --version 2>&1 | awk '{print $2}') (.venv) |
| perf | $(perf --version 2>/dev/null || echo "not installed"); perf_event_paranoid $(cat /proc/sys/kernel/perf_event_paranoid) |
| Kernel crossovers (ISS-410, \`HL7CORE_CALIBRATE=ON\` in \`build/\`) | \`kJump=$(cal KJUMP)\`, \`kLinearMax=$(cal LINEAR_MAX)\` |
| Timing trees | Release, calibration OFF (the documented defaults) |

## Timing rules used here
- TODO: does the 10 s /proc/stat idle check see only this machine's load (container: host lxcfs?), and is CPU pinning honoured?
- TODO: do instructions:u / cycles:u count here (\`perf stat -e instructions:u,cycles:u true\`)? If not, screens and gates cannot run.
- Speed changes need a cycles check (docs/TESTING.md, ISS-545/546); drivers detect host suspend (BOOTTIME vs MONOTONIC).

## Records from this machine
- \`eval/benches/results/ledger.jsonl\` rows carry this machine's \`machine.cpu_model\`; \`eval/benches/results/gates.jsonl\` lines too.
- TODO: list result files as they are produced; archive build/meas and tmp text here before leaving the machine.
EOF
  echo "drafted $PDIR/profile.md (untracked: review and commit)"
fi

say "done"
echo "Handoff for the next Claude session: $(ls -t .frugal/sessions/*.md | grep -v '\.plan\.md$' | head -1)"
echo "Start Claude Code in $ROOT and ask it to read that file, $FACTS and the drafted $PDIR/profile.md (fill its TODOs, commit)."
