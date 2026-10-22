---
name: frugal-map
description: Orient in a repo with a .frugal/ directory: `frugal find` by topic words, or the directory/keyword map; reindexes first if stale.
---

Run, in order, from the host project root:

1. `frugal status` -- if `frugal` isn't installed or `.frugal/` doesn't exist, say so and
   stop; don't fall back to reading files as part of this skill.
2. If anything is stale or missing, run `frugal index`.
3. A name, identifier or path is known: `frugal symbol NAME`, `refs NAME` or `outline PATH`, not this skill.
   Only concept words: `frugal find WORDS` (returns directories; follow with `outline`, then a ranged Read).
   Else `frugal map` (`map PATH` expands a directory, `--all` is the flat file list). Print verbatim;
   it's token-budgeted, don't re-read the files it lists.
