#!/usr/bin/env bash
# SessionStart hook: use only the repo's own .venv for Claude Code Bash calls (no conda).
# Appends to $CLAUDE_ENV_FILE (persisted across Bash calls): prepends $CLAUDE_PROJECT_DIR/.venv/bin to PATH
# (no-op if that dir is missing), removes miniconda/anaconda entries from PATH and unsets the CONDA_* variables.
[ -n "${CLAUDE_ENV_FILE:-}" ] || exit 0
root="${CLAUDE_PROJECT_DIR:-$(cd "$(dirname "$0")/.." && pwd)}"
bin="$root/.venv/bin"
[ -d "$bin" ] || exit 0
clean=""
IFS=: read -ra parts <<< "$PATH"
for d in "${parts[@]}"; do
  case "$d" in *miniconda*|*anaconda*) continue;; esac
  clean="${clean:+$clean:}$d"
done
printf 'export PATH="%s:%s"\nunset CONDA_PREFIX CONDA_DEFAULT_ENV CONDA_SHLVL CONDA_EXE CONDA_PYTHON_EXE\n' \
  "$bin" "$clean" >> "$CLAUDE_ENV_FILE"
