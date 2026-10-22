---
name: frugal-backfill
description: Backfill requirement/design/issue items, and a goal > capability > requirement hierarchy, from a repo's existing docs, code, tests, git history and sessions. Use when a project with a .frugal/ directory has few or no items, or the user asks to backfill or import past requirements and decisions.
---

Turn existing project history into evidence-backed items, in batches, with the user in
control of cost and of what becomes an accepted requirement. frugal extracts, validates and
writes; you (through the `frugal-backfill-synthesizer` subagent) only judge. Run from the host
project root; if `frugal` or `.frugal/` is missing, say so and stop.

1. **Extract evidence** (writes only the gitignored `.frugal/backfill/`): `frugal index`, then
   `frugal backfill extract`. Prior sessions are opt-in: add `--sessions claude,opencode` ONLY if
   the user asked; say that session text is redacted, stays local, and is never committed.
2. **Plan the batches**: `frugal backfill plan` writes topic packets to `.frugal/backfill/packets/`
   and prints the packet count and estimated tokens. **State that estimate and wait for
   confirmation before spawning any subagent** (each packet costs about its `estimated_tokens` in,
   plus the proposal out). Offer to start with one or two packets, or narrow with `--since DATE`.
3. **Synthesize per packet**: spawn `frugal-backfill-synthesizer` with the packet file path; it
   returns ONLY a proposal JSON, or `NO ITEMS: <reason>` (skip that packet). It is read-only: write
   each result to `.frugal/backfill/proposals/<packet id>.json` yourself. Packets are independent:
   run them in small parallel groups.
4. **Dry run**: `frugal backfill apply .frugal/backfill/proposals --by <your agent id>` prints what
   would be created, merged or dropped, and every rejected proposal with its reason (a quote that
   is not verbatim, an unknown evidence id, ...). Fix or discard rejected content; do not weaken
   the quote rule. Show the summary and **ask before writing**.
5. **Write**: on confirmation add `--apply` (and `--run-id NAME` to name the batch). Items start
   `proposed`, tagged `backfill:<run-id>`, with sources, confidence, a retrospective date and the
   verified quotes. Code markers only if the user wants them: `--markers` (diff first, then `--apply`).
6. **Hand over for review**: `frugal backfill review [--run ID] [--min-confidence medium]` lists each
   item with its quotes and the commands to approve a reviewed batch
   (`frugal req approve --tag backfill:ID --yes`) or reject one (`set-status ID retired`).
   **Never approve items yourself**; accepting is the user's decision.
7. **Measure the gap**: `frugal backfill status` shows evidence still unmapped; repeat from step 2
   for the next area, or stop when the user is satisfied. Re-running is safe: evidence is
   content-hashed, duplicates are dropped or merged, and changed sources show as stale evidence.

## Top-down mode: goals, capabilities and system requirements

Gives the project its top: what it is for (`goal`, OBJ-), what it can do (`capability`, CAP-) and
system-level requirements, with every existing item attached beneath. Only after the detailed
items exist (`frugal tree --roots` lists items still without a parent); the user confirms each step.

A. **Draft the top.** `frugal backfill extract --sources overview` (README, project instructions,
   design intro, plan contexts, benchmark tables; redacted, local, opt-in), then
   `frugal backfill plan --top-down`. State the estimate and wait for confirmation, then spawn the
   synthesizer per `topdown/` packet and write each proposal to `.frugal/backfill/proposals-topdown/<id>.json`.
   Dry run `frugal backfill apply .frugal/backfill/proposals-topdown --by <agent id>`, show it, and
   **let the user edit** (they reword or reject; nothing is accepted by you); on confirmation add
   `--apply`. The new items start `proposed`; the user approves them with `frugal goal|capability|req approve`.
B. **Attach what exists.** `frugal backfill plan --organize` (add `--with-proposals
   .frugal/backfill/proposals-topdown` to plan before applying step A) writes `organize/` packets: the
   parentless items and the goals/capabilities to put them under. Spawn the synthesizer per packet and
   write the results to `.frugal/backfill/proposals-organize/`. Dry run `frugal backfill apply
   .frugal/backfill/proposals-organize --by <agent id>`: every link is listed, cycles and bad type
   pairings are rejected, and links on items a person already **accepted** are refused until the user
   has reviewed the list and you rerun with `--allow-link-edits-on-accepted` (the user's decision, not
   yours). Only `part_of` links change; no item text is touched.
C. **Check**: `frugal tree --roots`, `frugal status` (hierarchy health), `frugal uncovered`.
