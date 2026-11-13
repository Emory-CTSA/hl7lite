# ISS-268 implementation: fold times from message content without a usable anchor (DES-049 rule 5)

Trace: OBJ-001 > CAP-002 > REQ-020 > DES-049 > ISS-268 (after ISS-267, b5b183d). ISS-269: hooks only. Rule text:
`.frugal/plans/fold-order-independent.md` rule 5; ISS-267 design: `.frugal/plans/fold-anchor-impl.md` sections 2 and 7.
Planner draft 2026-11-12; owner answers at the end.

## 0. Today (b5b183d)

- `TimeResolver::resolve_inplace` (`core/src/time.cpp:372`) is const and per cell; rule 4 only when the message has a near
  anchor; every other fold cell falls to the rule-6 line (~389, the ISS-268 hook).
- `begin_impl` (`time.cpp:439`) returns `Anchor::missing` before touching a sender: a message with a missing or bad MSH-7
  never creates a sender entry.
- The engines call the resolver in two places: `PlanExtractor::dt_token` (`extract.cpp:876`; every dt cell, incl.
  Session's `hx_->decode_time`) and `BedRowBuilder::time` (`bed_rows.cpp:484`). Tokens are views into `Message::body()`
  except an escaped slice.
- Every stream owner already calls `begin_message(const Message&)`.
- The field plan has no roles (`PlanEntry` is 4 bytes). H7FE2 has two unchecked reserved header fields: u16@14, u32@44
  (`router.cpp:129-134`). `PlanExtractor::rt_` is always `RoutingTable::builtin()`.

## 1. Start and end roles

- Generator input: `tools/data/engine_policy.yaml` gains `time_roles: [{seg: OBR, field: 7, role: start}, {seg: OBR,
  field: 8, role: end}, {seg: OBX, field: 14, role: start}]`, the same for every version. `check_policy` rejects: a role other
  than start/end; a field outside 1..96; a duplicate; a field with no dt plan entry in a version that has the segment; an
  end whose segment has no start.
- Generator output: a role block of 8-byte records `{u32 tag, u8 field, u8 role (1 start, 2 end), u16 0}` after the blocks,
  before the SHA trailer; header u16@14 = count, u32@44 = offset. Magic stays `H7FE2`; an older file reads as no roles
  (rule 5 never applies; rule 6 as today). Plan names, count, `ts_c1`/`dt_whole` unchanged.
- Router: `RoutingTable::load` reads and bounds-checks the block; `std::span<const TimeRole> time_roles() const`;
  `RoutingSpec::roles`, written by `build_routing`, read by `spec()` (byte round trip holds).
- Engines do not read roles: only the resolver's message scan (section 2) does, from `RoutingTable::builtin()`. No hot-path
  cost; the same evidence in every engine and binding; profile `value_rules` cannot change roles.

## 2. Rule 5 by a message scan (recommended; replaces "patched at message end")

- A fold cell with no rule-4 candidate triggers one scan of the message (the `Message*` saved by `begin_message`): every role
  field (component 1 of the first repetition, as MSH-7 is read), in segment order, parsed with `TimeParser::parse`, no
  counters. It decides every role cell (2a) and keeps a memo `{u32 body offset, u8 pick: first|second|unresolved}`,
  ascending by offset. Each cell then looks itself up by `tok.data() - body().data()` (binary search). Cells are written
  once with the final value; nothing is patched.
- API: `Rule::content` (before `unresolved`); non-const `Rule resolve_cell(TimeValue&, std::string_view tok)`: fast exit
  (`fold_seconds <= 0`), rule 4, rule 5 (memo, scanning when needed), rule 6. `resolve_inplace` stays const with rules 1,
  4, 6. `begin_message(const Message&)` saves `msg_ptr_` on every call (also the idempotent no-op path), drops the memo's
  decisions and keeps the pre-message snapshot; the string overload clears `msg_ptr_`.
- State and rollback: the scan snapshots the sender's content fields once per epoch (`pre_`), decides from `pre_` and the
  message, and commits `sender.content = f(pre_, message)` last (idempotent; a throw inside the scan commits nothing). If
  `begin_impl` recorded no sender undo (missing MSH-7), the scan does (`try_emplace`, undo fields). `rollback`/`reset` clear
  the memo and `msg_ptr_`. FoldGuard, OpenRowsGuard (no cell is rewritten), Session::add and BedRowBuilder::add work
  unchanged. In Session the first rule-5 cell from any extractor (or `hx_`) triggers the scan; the others hit the memo.
- Literal alternative (patching), not recommended: per-extractor lists of deferred cells across put_fit, the put_general Slot
  write, run_repeat/repeat_item ranges, decode_time callers and BedRowBuilder's OBR start/end copies; a new per-message
  `end_message()` API; Session looping over extractors; evidence that depends on the binding (breaks session_diff equality
  for differing bindings). About 8 touch points plus a public API.

### 2a. Decision for one rule-5 message

K and D_eff from `fold_keys(L)`; G = max(learned gap, K); the step predicate is rule 3 a-d, factored into one helper.
1. OBR-7 and OBX-14 are starts; OBR-8 is an end paired with the start of its segment; an end with no start counts as a
   start.
2. Rule 4 first per scanned cell: a rule-4 or exact cell is fixed and only moves P (last start) and the state; an exact time
   at/after the transition inside the window sets the state to second.
3. Per fold window (P resets when the window changes), first match wins:
   a. the sender's content flag is set in this window: every fold start takes S;
   b. message-local evidence: walk the starts in segment order from first; a fold start with K < d = P - F and S - P <= G
      takes S and the state becomes second; an end whose F is more than K before its resolved start takes S if S is not
      more than K before the start; if any evidence is found, the walk's picks stand;
   c. content flag: no evidence: the step helper on the first fold start against P_c with the learned delay (cold: D_eff):
      fold step: all fold starts take S and the flag is set; in order / out of order: F; ambiguous: rule 6;
   d. no P_c in this window: rule 6.
4. Ends take the earliest candidate at or after their start - K; else rule 6.
5. Fold cells with no role (EVN-2, PV1-44, OBX-5 TS) go to rule 6.
6. Commit: P_c = the latest resolved start; `content_s` = its window; `content_second` = the final state.

## 3. Per-sender content flag

- In `Sender`: `content_ns` (P_c), `content_s` (fold window; 0 none), `content_second`, and `anchored` (has MSH-7 history).
  Fix: an entry created by the scan has `last_ns = 0`; without `anchored` a later valid MSH-7 would learn a huge gap
  (`time.cpp:470-478`). `begin_impl` treats `inserted || !anchored` as no history.
- "About one fold length" = S - P <= G with the rule 3 learned gap and delay (same helper; no new keys or statistics).
  Limit: a sparse series (spot vitals 15 min apart) whose sender has no MSH-7 gap history misses and goes to F or rule 6,
  counted (ISS-269).
- Lifetime: P_c advances only on scanned (rule-5) messages; a P_c from another window is ignored (`content_s`); `reset()`
  clears; mark/rollback restore the entry; take/flush leave it (ISS-205).

## 4. Edit scope

- `tools/data/engine_policy.yaml`, `tools/gen_field_engines.py`
- `core/include/hl7core/router.hpp`, `core/src/router.cpp`
- `core/include/hl7core/generated/routing_tables.hpp`, `profiles/field_engines/field_engines.v2.h7fe` (regenerated with
  `--spec ~/src/hl7spec/yaml`; lock unchanged, policy sha changes)
- `core/include/hl7core/time.hpp`, `core/src/time.cpp`
- `core/src/extract.cpp` (`dt_token` -> `resolve_cell`), `core/src/bed_rows.cpp` (`time()` -> `resolve_cell`)
- `core/tests/time_test.cpp`, `core/tests/extract_test.cpp`, `core/tests/bed_rows_test.cpp`,
  `core/tests/session_diff_test.cpp`, `core/tests/router_test.cpp`, `tests/unit/test_engine_policy.py`
- `docs/DESIGN.md`, `docs/PROFILES.md`, `docs/ABI_CHANGES.md`
- `tests/fixtures/conformance/expected/extract.canon`, `tests/fixtures/conformance/expected/session.canon`: owner approval
  only (no diff expected)

## 5. Tests (synthetic; New_York 2020-11-01 and Lord_Howe L = 30; `frugal: verifies ISS-268`)

- Acceptance 1, a delayed message spanning the rollback: MSH-7 03:30 EST (beyond D_eff) and an empty MSH-7; OBX-14 01:58,
  01:59, 01:00, 01:01 -> F, F, S, S; OBR-7 01:50 with OBR-8 01:10 -> S end. `time_test.cpp`, `extract_test.cpp` (append and
  run modes), `bed_rows_test.cpp`.
- Acceptance 2, single-sided: sender X without a usable anchor sends 01:58, then 01:00:30 (S, flag set), then 01:05 (S);
  another sender without history -> rule 6; a flag from another window is ignored. `time_test.cpp`, session_diff edge.
- Acceptance 3, order independence: all permutations of resolve_cell calls over a rule-5 message; two extractors on one
  stream in either order, decode_time before and after the store. `time_test.cpp`, `extract_test.cpp`.
- Acceptance 4, rollback: mark, begin, a scan-triggering cell, rollback -> as if never seen, scan-created entry erased;
  a throwing store call; Session and BedRowBuilder add() throwing after the scan.
- Regressions: scan-created entry then a valid MSH-7 learns no gap; repeat begin / resend rescans to the same picks; an
  escaped token -> rule 6.
- Roles: `router_test.cpp` (load, byte round trip, role-less file = empty span, out-of-bounds block = bad_layout);
  `test_engine_policy.py` (validation errors, the three roles in the generated file).
- session_diff edges: anchorless message spanning the rollback; OBR end before start; single-sided sequence; two senders
  with far MSH-7 interleaved; permuted OBX-14.

## 6. Steps

1. Roles data (policy, generator, router, regeneration, tests); no behaviour change; packaging test if the .h7fe is
   installed.
2. Resolver refactor (step helper, `anchored` flag); no behaviour change.
3. Rule 5 in TimeResolver (`resolve_cell`, scan, memo, content flag, rollback/reset) and time_test coverage.
4. Engines switch to `resolve_cell`; extract, bed_rows, session_diff tests; canon review copies to the owner (expected
   empty); session_diff zero.
5. Docs, ABI_CHANGES, markers, `frugal index`, `frugal annotate check`, owner canon review.

## 7. Open questions (owner)

Q1 scan instead of patching (amend DES-049 rule 5 text); Q2 "about one fold length" = S - P <= max(gap, K) for local
evidence and the content flag; Q3 content flag checked before local evidence; Q4 fold cells with no role -> rule 6; Q5 roles
OBR-7 start, OBR-8 end, OBX-14 start only; Q6 P_c advances only on scanned messages; Q7 extend H7FE2 through the reserved
header fields, keeping the magic.

Risks: a token not at its body offset (escaped, later repetition) misses the memo -> rule 6; `msg_ptr_` valid only during
the message (cleared on reset/rollback; documented); a rule-5 message parses its role fields twice (rare path).

Owner answers 2026-11-12: all recommendations accepted (Q1 scan, DES-049 rule 5 text amended; Q2 S - P <= max(gap, K);
Q3 content flag first; Q4 rule 6; Q5 OBR-7/OBR-8/OBX-14 only; Q6 scanned messages only; Q7 reserved H7FE2 fields).
Owner 2026-11-13 (after step 3): P_c counts rule-6 values but moves forward only: P_c = max(old P_c in this window, the
message's latest final start); a late (out-of-order or ambiguous) message cannot pull it back.
