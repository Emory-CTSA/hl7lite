# Wall-cap analysis, operations_class_t1 (ISS-365)

Source: existing data only. 881 rows = 809 (`operations_class_t1.part1.log`, 73 min) + 72 (.NET, `t1b.log`, 8.2 min) = 81.2 min.
Wall = log `[elapsed]` per row (startup, warm-up, prefix check, untimed per-pass prep, timed passes). Timed = passes x median pass
(approximation). 282 rows are skipped (1.3 min total). Cap = max(budget,2) x 4 = 12 s. Per-row table: not reproduced here (881 rows); the
script reads the log and JSON by (contestant, task, class, threads).

## 1. Where the 81 min goes

| bucket | rows | wall min |
|---|---|---|
| timed passes | all | 17.4 (21%) |
| untimed (startup, warm-up, prefix check, per-pass parse) | all | 63.7 (79%) |
| ended at cap (timed < 1.9 s, wall 11-14.5 s) | 161 | 33.7 |
| ended by >= 2 s timed (budget-bound) | 388 | 41.9 (14.8 timed) |
| min-passes / short | 44 | 3.8 |
| over the cap by > 2.5 s (runner overshoot, see below) | 39 | 17.5 (9.7 beyond 12 s) |

Cap-bound rows hold only 1.5 min of timed work in 33.7 min: ops tasks (get, tree, render, validate) parse untimed each pass, so the timed op is
tiny and the loop runs to the cap. Cap rows by task: tree 66 (14.1 min), get 59 (12.3), render 25 (5.2), validate 11 (2.6), extract 5, parse 1.
By class they are even (23-31 rows each, 4.8-6.6 min). By contestant: dotnet-hl7-v2 26 rows (5.6 min), rust-er7 18 (3.6), rust-hl7-2 13 (2.6),
go-bugs5382 12, rust-hl7-parser 12, rust-hl7-parser-0.3 12, java-hapi 11, nhapi 11, dotnet-hl7-dotnetcore 10, rusthl7 11, node-hl7 7,
hl7core 6 (1.2), hl7core-py 5 (1.0), node-hl7-parser 6, go-esequiel378 6. hl7lite and its 0.1.5/0.2.0 variants: 0 cap rows (all 4-12 s).

Wall by contestant (min): hl7apy 11.1, dotnet-hl7-v2 6.8, nhapi 6.3, java-hapi 5.8, rust-hl7v2-parser 4.3, rust-er7 4.1, hl7core 2.2, hl7lite 1.5 each x3.
By operation: tree 26.3, get 16.2, render 12.9, extract 10.5, parse 10.1, validate 5.2. By class: waveform 16.7, large 14.4, vitals 14.4, mixed 13.0, adt 11.6, small 11.1.

Anomaly (surface): 39 rows exceed 14.5 s (max 46 s) although the cap is 12 s: hl7apy 18 (pre-ISS-352 data; 1 pass each, 5.4 min beyond 12 s, now
covered by the Python row deadline), rust-hl7v2-parser 6 (2.7 min beyond, 229-279 passes, 35-46 s), rust-hl7v2 7 (0.9), java-hapi 4 (0.5),
nhapi 4 (0.3). The rust-hl7v2 and rust-hl7v2-parser tree/render rows run 200+ passes past 12 s, so their runners do not enforce the cap
(or enforce it only from a later start). Plan: audit those two Rust runners against SPEC "Wall cap"; saves up to 3.6 min at any factor.

## 2. Lowering the cap (model)

Model: row with wall W > cap is cut to max(cap, 3 passes), passes scale by cap/W (min 3); rows stopped at timed >= 2.9 s scale by B/3 under
budget 2. Startup is not separated, so savings are upper bounds. "keep" = median share of passes retained.

| setting (cap) | est. total | saved | rows hit | hl7core/hl7lite rows: passes median before -> after, keep | competitor rows: median before -> after, rows < 10 passes after |
|---|---|---|---|---|---|
| factor 4, budget 3 (12 s) now | 81.2 | - | - | - | - |
| factor 3, budget 3 (9 s) | 65.9 | 15.2 | 206 | 219 -> 159, 75%, min 83 | 78 -> 54, 10 rows |
| factor 2, budget 3 (6 s) | 55.0 | 26.1 | 231 | 954 -> 647, 50%, min 33 | 72 -> 35, 26 rows |
| factor 4, budget 2 (8 s) | 57.8 | 23.4 | 274 | 954 -> 863, 67%, min 74 | 55 -> 36, 70 rows |
| factor 3, budget 2 (6 s) | 50.3 | 30.8 | 291 | 954 -> 647, 50%, min 33 | 53 -> 27, 86 rows |
| factor 2, budget 2 (4 s) | 41.8 | 39.3 | 356 | 38 -> 29, 77%, min 11 | 49 -> 18, 108 rows |

(Factor 4 / budget 3 row 'now' differs from the first line only by the over-cap rows; modelled saving of enforcing 12 s on them: 5.5 min.)
Cost in samples: hl7core rows hit by the cap are get-type rows with 2400-5700 passes; halving still leaves >= 33 samples (>= 600 typical), so
the published hl7core numbers are not affected. hl7lite rows are never cap-bound but lose passes at cap <= 6 s only where they exceed it
(parse waveform 11.5 s, 106 passes). Competitor rows carry the loss: slow tools (hl7apy, HAPI, NHAPI, python-hl7 on large/waveform) already run 1-10
passes; at 4-6 s caps 26-108 of them fall under 10 passes, and those that reach the 3-pass floor keep a wall above the cap (min-passes rule).
Timed time per row (about 2 s) is unchanged by factor changes; only the budget change lowers it, and only on 60 rows with timed >= 2.9 s.

## 3. Untimed-dominated rows (harness-footprint candidates)

Untimed share >= 80% over >= 1.5 min of wall: rust-hl7v2-parser tree 95% (3.9 min, 6 rows), dotnet-hl7-v2 tree 97% (2.3 min) and get 93% (2.4 min),
rust-hl7v2 tree 90% (2.0 min), hl7apy tree/extract/validate/render/get/parse 80-83% (1.7-2.1 min each; startup plus 1 pass). Also hl7core `get`
(vitals/waveform/large/mixed: timed 0.04-0.3 s of 12 s) and hl7core-py extract (timed 0.6-2.0 s of 12 s): the per-pass untimed parse, an op-task
design (parse outside the timer so only the op is timed), not tool footprint. Candidates for the owner rule: reuse one parsed message set across passes
(op does not mutate) instead of reparsing each pass, which would cut cap-bound rows to the 2 s timed target (about 12 s -> about 3 s). Not
checked here whether each tool's op is mutation-free; needs a per-tool check.

## 4. Recommendation

Derive the cap from the timed target, not a literal: cap = timed target x k, where the row needs at least min-passes passes; set k = 2 (cap
= 2 x max(budget,2) = 6 s at budget 3). This reaches 55 min (-26) with hl7core/hl7lite keeping >= 33 passes and no hl7core/hl7lite row under 10
passes; the cost is on slow competitors (26 rows under 10 passes, median 35), which the 3-pass floor still bounds. Reaching ~40 min needs
factor 2 and budget 2 (41.8 min, 108 competitor rows under 10 passes, timed target 2 s), a larger loss for slow tools. Cheaper first steps, no
sample loss on rows that matter: (a) enforce the cap in the two Rust runners and ISS-352 for Python (est. -5.5 to -9.7 min); (b) reuse the parsed set
across passes where the op is read-only (cap-bound 33.7 min -> about 1/3). Combined (a) + (b) + factor 3 likely lands near 40 min with competitor
samples intact. Trade-off: shorter cap = fewer samples on slow competitors (wider spread) and, since the cap stops at the first pass boundary
after expiry, rows with long single passes overshoot regardless.
