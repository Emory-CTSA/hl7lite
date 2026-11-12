---
name: frugal-capture
description: Turn an approved plan, a bug report or a feature request into frugal items: one validated proposal, confirmed by the user first. Use in a repo with a .frugal/ directory.
---

Capture what was decided as items, not as prose that disappears with the session. Run from
the host project root; if `frugal` or `.frugal/` is missing, say so and stop.

0. **Plans** (plan mode, before implementing): a plan has a trace map -- the existing
   goals/capabilities/requirements it serves, and the proposed items, each with ONE `part_of`
   parent (designs and issues too, not only `implements`). Save it as `.frugal/plans/<topic>.md`
   and the proposal as `.frugal/plans/<topic>-items.json`; run steps 1-4 on that file before
   writing code. Review first: every req testable and atomic, every design `implements` a req,
   open questions are `task` issues, nothing restates an existing item.
1. **Look before you write.** `frugal req list`, `frugal design list`, `frugal issue list`
   (filter with `--tag bug|feature|task`, `--status`). If something already covers the
   point, link to it (`trace-req ID` shows its links) instead of creating a duplicate.
2. **Draft one proposal** (a JSON list, written to a scratch file or stdin), no more than
   the conversation actually decided:
   - `req`: one verifiable statement + acceptance criteria in `body`; `needs: ["impl", "test"]`.
   - `design`: the decision and why, in `body`; link `implements` the requirement it serves.
   - `issue`: tag it `bug`, `feature` or `task`. Tasks `depends_on` each other and are
     `part_of` their parent; bugs/features link to the requirement they concern.
   - Use placeholders (`"ref": "$1"`) for items that link to each other; frugal allocates
     the IDs. Link types: `implements`, `verifies`, `part_of`, `depends_on`. Existing IDs
     (`REQ-004`) are valid link targets. `external` holds a tracker reference
     (`github:owner/repo#123`) -- reference only, nothing is synced.
3. **Dry run**: `frugal items apply proposal.json --by <your agent id>` prints what would be
   created plus warnings (probable duplicates, missing kind tags). Nothing is written.
4. **Show the summary to the user and ask before writing.** Never create items silently.
   On confirmation: `frugal items apply proposal.json --apply --by <agent id> [--with "<user name>"]`.
   Items start `proposed`; approval is the user's yes in the permission prompt that
   `frugal req|design|issue approve ID` raises. Run that command yourself (no `--by`) so the prompt
   appears, rather than asking the user to type it; never approve your own items without the prompt.
5. **Close the loop when implementing**: put `frugal: <ID>` marker comments on the code and
   tests that realize each item (`frugal annotate plan` / the frugal-annotator agent for
   existing code), then `frugal status` and `frugal trace-req <ID>`.
6. **Audit a plan** (a saved plan, or all of them): `frugal items audit PLAN` (`--all`, `--json`; read-only) lists the ids
   the plan cites, whether it has a `## Trace map`, and each open point, follow-up, deferred or decided statement with its
   best-matching item or `no item`. For every `no item`: done, obsolete or out of scope (say so in the plan), or file it
   (steps 2-4; one proposal per capability for a batch). Then add or refresh the plan's `## Trace map` with the ids.
   Run it on the plan when closing the loop in step 5.

Example proposal:

```json
[
  {"ref": "$1", "type": "req", "title": "Export traces as needs.json",
   "body": "Items export in Sphinx-Needs format.\n\nAcceptance: needimport loads the file.",
   "needs": ["impl", "test"]},
  {"ref": "$2", "type": "design", "title": "needs.json mirrors item fields",
   "links": {"implements": ["$1"]}},
  {"ref": "$3", "type": "issue", "title": "Write the exporter", "tags": ["task"],
   "links": {"implements": ["$1"], "depends_on": ["$4"]}},
  {"ref": "$4", "type": "issue", "title": "Define link inverse names", "tags": ["task"],
   "links": {"part_of": ["$1"]}}
]
```

A bug report is one `issue` tagged `bug` (plus a `verifies` link from its regression test
once written). Keep bodies short: the item is an index entry, not the design document.
