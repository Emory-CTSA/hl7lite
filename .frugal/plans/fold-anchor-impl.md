# ISS-267 implementation: fold times from the MSH-7 anchor per sender (DES-049 rules 1-4, 6)

Trace: OBJ-001 > CAP-002 > REQ-020 > DES-049 > ISS-267. Rule and owner decisions: .frugal/plans/fold-order-independent.md.
Builds on ISS-119/160/259 (TimeResolver), ISS-234 (shared fold stream), ISS-205 (state survives take), ISS-270 (cut back on
throw). Hooks only for ISS-268 (rule 5) and ISS-269 (counters, debug logs). Planner draft 2026-11-12; owner answers below.

## 1. Today

- TimeParser (`core/src/time.cpp`) is stateless: first occurrence of a fold time, `fold_seconds > 0`; holds tz settings and
  the fold table (`fold_span`).
- TimeResolver (`core/include/hl7core/time.hpp:134`, `time.cpp:348`): per-stream `last_ns_`, `window_s_`, `have_`,
  `sticky_`, ISS-160 span memo. A first occurrence more than `tz.ambiguous_walkback_minutes` behind the last instant takes
  the second and makes the stream sticky; a non-fold value clears it.
- Fed in visit order: PlanExtractor `dt_token` -> `tres_->resolve_inplace` (`extract.cpp:876`), own stream or
  `set_time_stream`; Session: one `tres_` shared by `hx_` and every binding's extractor (MSH-7, EVN-2, per OBR: OBR-7,
  OBR-8, OBX-14); BedRowBuilder `time()` -> `tres_.resolve` (`bed_rows.cpp:484-502`).
- Rollback: BedRowBuilder copies the resolver per message and restores it on reject (`bed_rows.cpp:1159/1163`); Session's
  rejects all come before `header()`. A throwing store call or `add()` does not restore fold state (defect; step 3).
- take() never touches the resolver (ISS-205, `bed_rows_test.cpp:990`).

## 2. Design

TimeResolver keeps its name and becomes the anchor resolver (all three engines share it).

State:
- per message: `have_anchor_`, `anchor_ns_`, `anchor_near_` (rule 2);
- per sender: `unordered_map<string, Sender{window_s, last_ns, sticky}>`, key = length-prefixed raw MSH-3 + MSH-4 in a
  reused member string; looked up only when MSH-7 is in a fold window; a far anchor never clears entries (a stale entry is
  recognised by `window_s` and overwritten); only `reset()` clears the map;
- undo record: the one sender entry the last `begin_message` changed + `epoch_`;
- the ISS-160 span memo stays (a pure cache, never rolled back).

API:
- `begin_message(const Message&)`: always reads MSH-7 (component 1 of the first repetition) and MSH-3/MSH-4; one
  `TimeParser::parse`, no counters; rules 1-3; returns an outcome enum (ISS-269 hook).
- `resolve_inplace(TimeValue&)`: same signature; rule 4, then 6; returns the deciding rule; the unresolved branch is the
  ISS-268 hook.
- `mark()` / `rollback(Mark)`: O(1), no allocation; undoes the one sender entry; replaces BedRowBuilder's per-message copy.
- `reset()`: clears the map and the message state.

Rules:
- 1, explicit offset: MSH-7 exact (inside a fold window at/after the transition sets the sender sticky); a content cell with
  `fold_seconds == 0` returns at once.
- 2, skip: once per message, one `fold_span(anchor_s)` (memo); near = inside a fold window or within W of one.
- 3, MSH-7 per sender: F first occurrence, S = F + L (L = tzdata `fold_seconds`), P = sender's last.
  - no entry / other window -> rule 6; entry = {window, result, not sticky};
  - sticky -> S (S < P - K: out_of_order outcome, hook only);
  - d = P - F: d <= K in order (F); K < d and S - P <= W: fold step (S, sticky); else out_of_order (F, not sticky, P kept).
- 4, content by anchor: the candidate in (A - D_eff, A + K_eff], K_eff = min(K, L), D_eff = min(D, L - K_eff) (D absent:
  L - K_eff). No cell state: order-independent; a message across the rollback resolves per time.
- 6, unresolved: `ambiguous_default` (first by default); `fold_second` counted as today; `fold_unresolved` is ISS-269.

Who begins the message: the stream owner. PlanExtractor with its own stream: once per store call in `store_rows_impl`
(after validation and prepare). Session and BedRowBuilder: once per message after the last reject, before the "nothing to
emit" return.

Rollback: rejects precede `begin_message`; BedRowBuilder keeps mark/rollback on reject as a safety net. A store call that
throws: mark at write start, rollback in a guard beside `OpenRowsGuard` (both store entry points). Session::add and
BedRowBuilder::add: mark before `begin_message`, rollback and rethrow on any exception.

Profile keys (`tz.*`, in `TzSpec`, copied into TimeParser, read by TimeResolver):

| Key | Range | Default | Use |
|---|---|---|---|
| `ambiguous_walkback_minutes` | 0..60 | 5 | K, skew |
| `max_message_delay_minutes` | 0..60 | derived per fold: L - K | D, clamped so D + K <= L |
| `fold_anchor_window_minutes` | 0..1440 | derived per fold: max(D_eff, K_eff), L = that window's fold length | W, rules 2 and 3 |
| `ambiguous_default` | first / second | first | rule 6 |

Start/end roles: the field plan has none (`PlanEntry`, `router.hpp:26`); rules 1-4 and 6 do not need them, so ISS-267
builds nothing; ISS-268 adds a per-field role in the field-engines generator input.

## 3. Edit scope

- `core/include/hl7core/profile.hpp`, `core/src/profile.cpp`, `core/tools/profile/profile_yaml.cpp`: tz keys.
- `core/include/hl7core/time.hpp`, `core/src/time.cpp`: TimeParser accessors and `fold_keys(L)` (K_eff, D_eff, W derived per fold, called per window by the resolver); TimeResolver model.
- `core/include/hl7core/extract.hpp`, `core/src/extract.cpp`: own-stream `begin_message`; mark and throw guard.
- `core/src/session.cpp`, `core/src/bed_rows.cpp`, `core/include/hl7core/bed_rows.hpp`: `begin_message` placement,
  mark/rollback.
- `core/tests/time_test.cpp`, `core/tests/time_ref.hpp`, `core/tests/extract_test.cpp`, `core/tests/bed_rows_test.cpp`,
  `core/tests/session_diff_test.cpp`, `core/tests/profile_tool_test.cpp`.
- `docs/PROFILES.md`, `docs/DESIGN.md`.
- `tests/fixtures/conformance/expected/extract.canon`, `tests/fixtures/conformance/expected/session.canon`: only on owner
  approval (no diff expected: the extract canon profile is UTC, session fixtures are off any fold).

## 4. Tests (synthetic; America/New_York 2020-11-01 plus Australia/Lord_Howe; `frugal: verifies ISS-267`)

- Permutations of OBR-7/OBR-8/OBX-14 around the rollback give identical cells (`extract_test.cpp`, `time_test.cpp`).
- A message across the rollback resolves per time; Lord_Howe with L = 30 (`time_test.cpp`, `extract_test.cpp`).
- Window edges A + K, A + K + 1 s, A - D_eff + 1 s, A - D_eff; `ambiguous_default: second` (`time_test.cpp`).
- Interleaved senders, one 20 min late (`time_test.cpp`; both engines via `edge_time_messages()`).
- Flag survives take/flush (`bed_rows_test.cpp`, `extract_test.cpp`).
- Reject and a throwing store call roll back; mark/rollback undoes insert and update (`extract_test.cpp`,
  `bed_rows_test.cpp`, `time_test.cpp`).
- session_diff edges: two senders, delayed sender, across the rollback, permuted OBX, far MSH-7, bad MSH-7.
- Profile keys: ranges, types, enum text, derived defaults (`time_test.cpp`, `profile_tool_test.cpp`).
- Rewrite old-semantics tests: `time_test.cpp` 620, 653, 688, 729, 769, 837, 963, 995; `time_ref.hpp` (retarget to the rule
  2 check or retire); `extract_test.cpp` 370, 2456, 2502, 2544, 2880; `bed_rows_test.cpp` 952, 990, 1283.

## 5. Steps

1. Profile keys and derived defaults; no behaviour change.
2. Anchor resolver and all callers in one change, old-semantics tests rewritten, new tests; canon review copies
   (`HL7CORE_CONFORMANCE_OUT`) to the owner, expected empty; session_diff zero.
3. Throw rollback (store guard, both `add()` paths) and its tests.
4. Docs, comments, frugal markers, `frugal index`, `frugal annotate check`; owner canon review.

## 6. Open questions (owner)

Q1 rule 3 "about one fold length"; Q2 what W is measured from; Q3 D + K <= L clamp; Q4 MSH-7 advances the sender for every
accepted message; Q5 who begins the message on a shared stream; Q6 `ambiguous_default` for MSH-7 with no evidence; Q7 sender
key; Q8 start/end roles (ISS-268); Q9 ISS-267 cites ISS-136 for take/flush, should be ISS-205; Q10 public C++ TimeResolver
API change; Q11 legacy Python hl7lite TimeStream out of scope. Risk: Session parses MSH-7 twice per message.

## 7. Rule 3 refinement (owner, 2026-11-12, after step 2)

Step 2 found that with the derived W, rule 3's out-of-order branch is unreachable: any step back > K is a fold step, so a
message 10 min late in the fold hour flips its sender. Replaced by learned per-sender statistics (DES-049 rule 3):
- Sender entry gains `delay` and `gap`, each a decaying maximum (halved per `tz.sender_stats_half_life_hours`, default
  24, of the sender's MSH-7 time). Learned only from MSH-7 outside fold windows: a step back d > K updates `delay`
  (unless d >= the zone's fold length at that time, or the modern fold length if none: not learned; counted for ISS-269);
  an in-order step updates `gap`.
- Inside a fold window, step back d, P last, S = F + L, G = max(gap, K): d <= K in order (F); d <= delay and d < L - G
  out of order (F, not sticky); S - P <= G fold step (S, sticky); else out of order (F, not sticky). Out-of-order outcomes
  are ISS-269 hooks.
- Cold start: delay = `tz.max_message_delay_minutes` (its per-fold derived value), gap absent (G = K).
- mark/rollback restores the whole sender entry, statistics included; reset() clears them.
- New key `tz.sender_stats_half_life_hours` (1..8760, default 24): step 1 table, loader, YAML tool, PROFILES.md.
- W keeps its rule 2 role only.
- Also (owner Q-own-stream): an extractor that owns its stream also begins the message in `PlanExtractor::begin(m)`, so
  put()/decode_time() outside a store call use this message's anchor.

Step 3 (owner, 2026-11-12): begin_message is idempotent per message. Identity = MSH-7 text + sender (MSH-3 + MSH-4) +
MSH-10 (message control ID; a resend repeats it). A different MSH-10 is a different message. MSH-10 is used for identity
only, never for ordering. Empty MSH-10: the three-text check.

Owner answers 2026-11-12: all recommendations accepted.
- Q1: K < d and S - P <= W.
- Q2: W from the fold window edges, derived max(D_eff, K_eff).
- Q3: clamp per zone, documented.
- Q4: every accepted message advances its sender.
- Q5: the stream owner calls begin_message.
- Q6: yes.
- Q7: raw MSH-3 + MSH-4.
- Q8: role in the generator input, in ISS-268.
- Q9: fixed in ISS-267.
- Q10: accepted, recorded in docs/ABI_CHANGES.md.
- Q11: out of scope.
- MSH-7 is parsed once per message. begin_message keeps the parsed TimeValue (and its parse status); the MSH-7 cell decode
  (Session's hx_ and PlanExtractor's dt item for MSH-7) reuses it instead of parsing again, and still counts as before.
  Edit scope adds `docs/ABI_CHANGES.md`.
