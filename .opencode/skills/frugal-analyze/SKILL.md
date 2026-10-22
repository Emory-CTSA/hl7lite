---
name: frugal-analyze
description: Run frugal's static analyzers and report ranked findings. Use when asked to check code for bugs, security issues, dead code or style in a repo with a .frugal/ directory, instead of reading files for issues.
---

Run `frugal analyze` (add `--severity error` to narrow, or `--tool <name>` to run just
one analyzer) and report its findings verbatim -- don't re-derive them by reading the
flagged files yourself unless the user asks for detail on a specific one.

If a tool comes back skipped (not installed, or eslint/mypy with no project config),
say so plainly rather than silently omitting it -- a skipped analyzer is not the same
as "no findings".

`frugal analyze --check` compares mypy/ruff counts per package with `.frugal/analyze-baseline.json` (exit 1 = a package rose; `frugal analyze baseline` records it).

Secret scanning (`secrets`, plus `gitleaks` if installed) runs by default and prints only masked excerpts; never
print or ask for the full secret. Dependency vulnerabilities need `frugal analyze --deps` (pip-audit/npm audit):
opt-in because it contacts an external service -- only add it when the user asks.
