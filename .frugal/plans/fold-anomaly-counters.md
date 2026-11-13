# ISS-269 implementation: count and debug-log DST fold anomalies

Trace: OBJ-001 > CAP-002 > REQ-020 > DES-049 > ISS-269 (after ISS-268, 5b7de44). ISS-269 needs: impl, test (both uncovered).
Acceptance: each anomaly kind is counted in a test; normal in-order data counts zero. Counters always on; a debug line
names the message and the field, never a value. Planner draft 2026-11-13; owner answers at the end.

## 0. Today (5b7de44)

- Hooks in `core/src/time.cpp`: `begin_impl` returns `Anchor::out_of_order` (sticky, S < P - K, :733; rule 3 b/d, :746),
  `Anchor::ambiguous` (:749), `Anchor::first_seen` (MSH-7 rule 6, :725-729); a delay >= fold length is not learned (:701);
  scan rule 5c's step outcome (:546-551); ends that miss go to rule 6 (:558-562); `resolve_cell` returns `Rule` (:402-421).
- An MSH-7 that took rule 6 (first_seen, ambiguous) re-resolves as `Rule::anchor` (rule4 MSH-7 branch, :385-388), so a
  count by cell cannot see it.
- Time counters: `TimeCounter` (`report.hpp:29`; gap_shifted, fold_second), names in `time_counter_name`
  (`bed_rows.cpp:468`). fold_second is counted for each stored value in `PlanExtractor::dt_token` (`extract.cpp:886`) and
  `BedRowBuilder::time` (`bed_rows.cpp:499`). Session sums the extractors' counters (`merge_time`, `session.cpp:560`) into
  `time.*` (sparse, `for_each_counter`, `bed_rows.hpp:150`). C: `hl7c_session_counter` `time.<name>`; Python
  `Session.report()["time"]` (`bindings.cpp:243`).
- Finding: `for_each_counter(BatchReport)` (`message.hpp:390`) leaves out `BatchReport::time`, so `hl7c_extractor_counter`
  (`hl7core_c.h:170`) and the Python Extractor never report any `time.*` counter (TimeErr, gap_shifted, fold_second).
- Rollback: Session::add (`session.cpp:1059`), BedRowBuilder::add (`bed_rows.cpp:1158`, reject mark :1171), FoldGuard
  (`extract.cpp:1912`, done :2094). Rejects come before begin_message. A store call that throws keeps its fold_second
  counts (`extract_test.cpp:3859`).
- No debug log in core or the binding (`time.hpp:4`: no getenv). Python has only `Hl7CoreWarning` counts (`session.py:62`).

## 1. Counters (TimeCounter, appended after fold_second; one term each)

| name | unit | where | when |
|---|---|---|---|
| fold_out_of_order | message (per window) | resolver | rule 3 b, d, sticky S < P - K; rule 5c out_of_order |
| fold_ambiguous | message (per window) | resolver | rule 3 ambiguous; rule 5c ambiguous |
| fold_delay_not_learned | message | resolver | outside the windows, a step back d >= L (:701) |
| fold_end_before_start | start/end pair | resolver | final end < final start, at least one of them a fold value |
| fold_unresolved | value | engines + resolver | content: `resolve_cell` == `Rule::unresolved`; MSH-7: first_seen in a window, ambiguous |

The cause counters (out_of_order, ambiguous, delay_not_learned, end_before_start) and the outcome counter (fold_unresolved)
add up independently: an ambiguous MSH-7 counts fold_ambiguous 1 and fold_unresolved 1.

## 2. Counting semantics: commit at the owner's successful end of the message

- The resolver keeps what each part of the message decided: the begin outcome (`begun_out_` already) plus a
  `delay_not_learned` flag; the scan's per-window step outcome (recomputed the same on a rescan); `fold_seen_` (a
  `resolve_cell` saw fold_seconds > 0). It does not count while deciding.
- New `TimeResolver::take_counts(std::uint64_t* time, std::size_t message_index)`: adds the parts of the current message
  not yet counted (per-epoch flags `counted_begin_`, `counted_scan_`, `counted_ends_`), then runs the end check (section
  3) when `fold_seen_` or a scan ran and `msg_ptr_` is still valid, then sends the debug lines.
- Callers: Session::add after `add_impl` returns; BedRowBuilder::add likewise; PlanExtractor only for its own stream,
  after `fguard.done` (`extract.cpp:2094`) and at the end of `decode_time`. A shared stream (Session) is counted only by
  its owner, so Session, BedRowBuilder and PlanExtractor give the same counts.
- An idempotent re-begin or resend (same epoch) and a rescan: the flags are already set, so nothing is counted twice. A
  resend with a new MSH-10 is a new message and is counted. A reject never begins, so nothing is counted. A throw is rolled
  back before `take_counts` runs, so nothing is counted. Rollback and undo_scan never touch counters; begin_impl clears the
  flags; the rollback epoch+1 path restores them from a copy taken in begin_impl (2 bytes).
- Content fold_unresolved keeps fold_second's rule (counted by the engine per stored value).

## 3. End check

- Factor the role-cell collection out of `scan()` (:438-495) into `collect_roles()`; no behaviour change.
- `check_ends()` (at commit, once per message): each end paired with its start; the final value is the fixed value (exact
  / rule 4), else the memo pick (scanned), else the rule 6 default. Count when end < start (strict) and either value is a
  fold time. Only messages that resolved a fold cell pay for it (a rare path).

## 4. Debug line

- Switch: `TimeResolver::set_debug_log(void (*fn)(void* user, const char* line), void* user)`; nullptr (the default) is
  off, and nothing is formatted or recorded. With a sink set, `resolve_cell` records rule-6 token offsets (deduplicated
  at commit; an escaped token is named by its field only if found, else "content").
- Format, one line per event, sent at commit (so no line for an undone message):
  `hl7core: <counter> message <index> <SEG>[<n>]-<field> (rule <3b|3d|3s|5c|6>)`, e.g.
  `hl7core: fold_out_of_order message 41 MSH[1]-7 (rule 3d)`. `<index>` is the owner's first_too_wide index; `[n]` is the
  1-based occurrence of the segment name. No time text, no MSH-10, no sender name.
- Exposure: Session, BedRowBuilder and PlanExtractor `set_debug_log` (passes through to the resolver); C
  `hl7c_session_set_debug_log`, `hl7c_extractor_set_debug_log` (ABI 6, additive); Python installs a sink calling
  `logging.getLogger("hl7core").debug(line)` (the GIL is held during add/store), so debug mode = that logger at DEBUG.

## 5. Edit scope

- `core/include/hl7core/report.hpp`, `core/src/bed_rows.cpp` (names, time() fold_unresolved, add commit),
  `core/include/hl7core/bed_rows.hpp`
- `core/include/hl7core/time.hpp`, `core/src/time.cpp`
- `core/src/extract.cpp` (dt_token, store_rows_impl, decode_time), `core/include/hl7core/extract.hpp`
- `core/src/session.cpp`, `core/include/hl7core/session.hpp` (if set_debug_log is public there)
- `core/include/hl7core/message.hpp` (Q4: `for_each_counter(BatchReport)`)
- `core/include/hl7core/hl7core_c.h`, `core/src/c_api.cpp`, `bindings/python/src/bindings.cpp`,
  `bindings/python/hl7core/session.py` (and the Extractor wrapper if separate)
- `core/tests/time_test.cpp`, `core/tests/extract_test.cpp`, `core/tests/bed_rows_test.cpp`,
  `core/tests/session_diff_test.cpp`, `tests/hl7core_py/test_session.py`
- `docs/DESIGN.md`, `docs/PROFILES.md`, `docs/ABI_CHANGES.md`, `docs/HL7CORE_PY.md`

## 6. Tests (synthetic; New_York 2020-11-01 and Lord_Howe L = 30; `frugal: verifies ISS-269`)

- `time_test.cpp`, one case per kind through `take_counts`: rule 3b, 3d, sticky S < P - K; ambiguous (also
  fold_unresolved 1); first_seen in a window (Q2); delay >= L not learned; rule 5c out_of_order and ambiguous; end before
  start in an anchored (rule 4) message and in a rule-5 message; content rule 6.
- Zero: an in-order stream through the fall-back starting outside the window, every counter 0.
- Not counted twice: re-begin, resend with the same MSH-10, rescan after re-begin; resend with a new MSH-10 counts again.
- Rollback: mark, begin, scan, rollback, take_counts == 0; a second store call that throws after a successful one adds
  nothing; a reject adds nothing.
- Debug: a sink captures the lines; format exact; no line contains the MSH-7 or OBX time text (no values); no sink, no
  lines.
- `extract_test.cpp` (own stream, append and run modes, FoldGuard throw), `bed_rows_test.cpp` (`terr(rb, "fold_...")`),
  `session_diff_test.cpp`: add the five keys to the compared list (:392) and an anomaly stream edge.
- `tests/hl7core_py/test_session.py`: `report()["time"]` keys; `caplog` at DEBUG gets the lines.

## 7. Steps

1. TimeCounter names appended, `time_counter_name`; no behaviour change (sparse enumerations skip zeros).
2. `collect_roles()` out of scan; no behaviour change.
3. Resolver: part outcomes, flags, `take_counts`, `check_ends`, debug sink; time_test.
4. Engines and owners: fold_unresolved in dt_token and BedRowBuilder::time, the commit points; extract, bed_rows,
   session_diff tests (canon fixtures: no diff expected, owner review).
5. C ABI, Python logging, docs, ABI_CHANGES, markers (`frugal: ISS-269` on take_counts, check_ends, set_debug_log, the
   engine count lines and the commit points), `frugal index`, `frugal annotate check`.

## 8. Open questions (owner)

Q1 Merge rule 3 and rule 5c into one fold_out_of_order and one fold_ambiguous, the debug line naming the rule? Recommend yes.
Q2 A cold start in a window (first_seen) counts fold_unresolved? Recommend yes (DES-049 rule 6 "counted").
Q3 End before start: strict end < start, only pairs with a fold value? Recommend yes.
Q4 `hl7c_extractor_counter` gains `time.<name>` for every TimeCounter (ABI 6 additive), fixing the existing gap? Recommend yes.
Q5 Debug switch = a per-owner sink; Python on `logging.getLogger("hl7core")` at DEBUG? Recommend yes (no getenv rule).
Q6 Message named by its ordinal only, not MSH-10 or source_offset? Recommend ordinal only (MSH-10 may embed identifiers).

Risks: a PlanExtractor binding with no fold cell never runs the end check (documented: counted for messages that resolved
a fold cell); `take_counts` must run while the Message is alive (all callers run it inside add/store); fold_unresolved
content counts stay per stored value (as fold_second), so a throwing store call keeps them, unlike the resolver counters.

Owner answers 2026-11-13: all recommendations accepted (Q1-Q6).
