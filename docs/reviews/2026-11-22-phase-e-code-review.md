# Phase E code review (Fable, 2026-11-21 night; HEAD 21969b4 + working tree at read time)

Read-only; nothing built or run. C = code path read and confirmed; S = suspected (effect inferred). No open item covered these
findings at review time. Checked sound: matcher parser/compiler/lazy DFA/dead-bit pruning logic; message.cpp SIMD block and tail
bounds and the find_segment head filter; validate.cpp bounds; C ABI message/validate argument checks and failed-parse state;
hl7c_batch.names (deque, stable pointers); nanobind Message buffer lifetime and failed __init__.

## Security
| id | sev | where | finding | scenario | fix | st |
|---|---|---|---|---|---|---|
| E-S1 | high (C++ API only) | `parsers/message.cpp:255-264,289,325`; `message.hpp:95-100` | scan capacity `scap` comes from `seg_begin_` alone; `first_`, `seg_end_`, `seg_term_` are reserved separately; a Message copy gives `first_` nseg+1, the others nseg, so one reserve grows `seg_begin_` and leaves `first_` behind | parse 100 segments, copy the Message, parse a 2016..2047-byte / ~130-segment message into the copy: `fi[k]` written to k=131, heap overflow of ~30 uint32 (message-derived); the in-loop grow has the same hole when k + kSegSlack equals first_'s capacity. No copy in core/cabi/bindings: C and Python callers not affected | reserve all four arrays to one capacity and return the minimum as scap; or delete Message copy | C path |
| E-S2 | med | `sites/matcher.cpp:944-951`; `extract_site.cpp:305`; `matcher.hpp:107-110` | replace_all drops dead-state pruning entirely when (len+1)*dw*8 exceeds the budget (= max_message_bytes) | rewrite `a.*b\|a` on a 512 KiB field of `a` with a 1 MiB limit (over the 128 KiB pruning bound): ~1e11 thread steps; without a limit the bound is ~8 MiB (64 MiB policy) | keep pruning past the budget with a sliding window of rows, or fail the rewrite as a counted recipe error | C path, S time |
| E-S3 | med | `site_types.hpp:83`; `c_api.cpp:649-667`; `bindings.cpp:617-635`; `sites/site.cpp:142` | SessionOptions::max_message_bytes (ISS-397, the S6 fix) is not settable from C, Python or the site `options` | a C/Python Session has no message size limit; an outlier costs ~10x its bytes in index arrays; rewrite budget stays at 64 MiB | `options.max_message_bytes` in the site loader (no ABI change) or an additive ABI 8 option + Python keyword | C |
| E-S4 | med | `sites/recipe.cpp:313-323`; `extract_site.cpp:581` | the ISS-395 first-index cache covers only the memo key; on a memo miss kind_for scans every segment per rule field whose tag is not the OBR's | many OBRs with distinct OBR-4 and a rule on a tag absent from the message (e.g. PV1): O(OBRs x rules x segments) | pass the resolved first indexes (disp_first_) to kind_for, or cache first index per tag per Message::generation() | C path, S time |
| E-S5 | low | `parsers/message.cpp:159` | `sb[hc-1] + 4 > n` is uint32 arithmetic; wraps at 2^32-4 | body >= 2^32-3 bytes with the last segment in the final 3 bytes: memcpy reads up to 3 bytes past the buffer | `std::size_t{sb[hc-1]} + 4 > n` | C |

## Implementation
| id | sev | where | finding | scenario | fix | st |
|---|---|---|---|---|---|---|
| E-I1 | med | `extract_site.cpp:1205-1210,1273-1286` | A17 pairs are (first PID, first PV1) and (second PID, second PV1) by ordinal, not position | `MSH EVN PID PID PV1` (first PV1 missing): patient 1 gets patient 2's bed, uncounted; pair 1 gets no bed + missing_segment | a PV1 belongs to a pair only between that pair's PID and the next PID; else null bed + missing_segment | C |
| E-I2 | low | `eval/perf/rowmap.py:29` | `eval/tests/core/` matches no rule, so it classifies as "all" | a change to extract_test.cpp alone times every gate row | add `eval/tests/core/` (or `eval/tests/`) to the not-timed rule | C path, S intent |
| E-I3 | low | `eval/perf/pstat.py:290-319` | `<not counted>`/`<not supported>` lines are skipped; stat then raises KeyError | a host without PMU access: traceback mid-gate | exit with one line naming the missing event; check once before sizing | C |
| E-I4 | low | `bindings/python/src/bindings.cpp:792-794` | Validator.validate allocates and zero-fills max_issues entries per call and recounts code names per call | max_issues=1<<20 in a loop: 12 MiB per message | size to min(max_issues, body bytes/2+1); count names once | C |

## Proposed regression tests
E-S1 message_test under ASan (copy + 130-segment parse sweep); E-S2 matcher_test (steps linear in text length past the budget);
E-S3 test_session.py (limit set, longer message -> errors.too_large + one message_error row); E-S4 instruction-count test linear
in OBRs; E-I1 A17 without the first PV1; E-I2 classify(extract_test.cpp) -> no class; E-I3 stat with `<not supported>`.

## Design notes
- Message is copyable only through IndexBuf's deep copy and nothing copies it: deleting the copy removes E-S1's trigger.
- Session::State::note_length: a tiny first message makes the next dozen normal messages count as outliers (harmless; a warm-up
  of a few messages would avoid it).
- hl7c_session_add copies the Outcome per message (ISS-415, not re-reported).
- One term per concept: Python error text still says "not a bed kind of the profile" (bindings.cpp:627).
- gate.py: --max below MIN_FAIL_PAIRS (5) can never FAIL, only inconclusive; say so in --help.
- tools/agent_worktree.sh: running_builds counts ninja only under .claude/worktrees (a main-checkout build is not counted); an
  existing branch NAME without its worktree fails with git's message only.
- cmake/CcacheSize.cmake:27-28: zero configure presets makes `foreach(i RANGE -1)` an error (not reachable today).

## Not reviewed
In flux, glanced only: extract.cpp, extract_put/prepare/decode.cpp, extract.hpp, records/batch*, c_api.cpp bind/store/counters,
bindings.cpp bind/store_rows. Not read: time.cpp, number/time engines, sites/json.cpp, site.cpp loader beyond options,
plan_routing, text_memo.hpp, batch_report.hpp, time_zone.hpp, the hl7core Python package, gate_base.py, gate_ab.py, symhash.sh,
tools/ other than agent_worktree.sh, the tests; hl7core_runner.cpp only CStore.
