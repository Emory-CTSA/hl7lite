#!/usr/bin/env bash
# SessionStart hook: put the conda env `aecg` first on PATH for Claude Code Bash calls.
# Appends to $CLAUDE_ENV_FILE (persisted across Bash calls). No-op if conda or the env is missing.
env_name="${HL7LITE_CONDA_ENV:-aecg}"
[ -n "${CLAUDE_ENV_FILE:-}" ] || exit 0
# last line only: some conda installs print plugin warnings on stdout before the path
base="$(conda info --base 2>/dev/null | tail -n 1)"
[ -n "$base" ] || exit 0
bin="$base/envs/$env_name/bin"
[ -d "$bin" ] || exit 0
# keep the frugal that resolved before we change PATH, so a stale shim inside the env can't shadow it
fr="$(command -v frugal 2>/dev/null)"
printf 'export PATH="%s:$PATH"\nexport CONDA_DEFAULT_ENV="%s"\nexport CONDA_PREFIX="%s"\n' \
  "$bin" "$env_name" "$base/envs/$env_name" >> "$CLAUDE_ENV_FILE"
if [ -n "$fr" ] && [ "$fr" != "$bin/frugal" ] && [ -e "$bin/frugal" ]; then
  printf 'frugal() { "%s" "$@"; }\nexport -f frugal\n' "$fr" >> "$CLAUDE_ENV_FILE"
fi
