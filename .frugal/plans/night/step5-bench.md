# Step 5.0 baseline (ISS-228): Session vs extract-bed

Measurement rule (owner 2026-11-07): extract-bed always both store_unbound=1 and =0 (runner `--store-unbound=1|0`, default 1; bench/step5_baseline.py prints both).

Baseline commit: 99c01f2 (step 4 landed) plus the ISS-228 bench-only edits (runner rows/msg print, OBR-7/OBR-8 in the extract-bed binding,
bench/step5_baseline.py). Release build. Agent run on a shared WSL2 host (i7-11850H, `taskset -c 2`): indicative only; the owner reruns on an idle core.
Regression rule (plan section 4): a Session median below baseline median minus the baseline min-max spread is a regression.

## Rerun
    cmake --build build/release -j
    .venv/bin/python bench/step5_baseline.py --core 2 --repeats 5 --reps 11      # all tables below (mixed, vitals, waveform)
Single rows (one pass, `--budget 0`; stderr carries the rows/msg lines):
    taskset -c 2 build/release/bench/runners/hl7core/hl7core_runner --task full --corpus bench/data/synth/mixed.hl7 --budget 0 --out r.json
    ... --task full-take --group 1|100 ...                      # Session, take every N messages
    ... --task extract --extract-bed --group 1|100 ...          # PlanExtractor with Session-like bindings
    taskset -c 2 build/release/core/hl7core_dispatch_bench --reps=11 bench/data/synth/{mixed,vitals,waveform}.hl7
Python-free summary: msgs_per_s and p50_us in r.json; `full-take` and `--extract-bed` p50 at g100 is per take (100 messages), at g1 per message.

## Runner, msgs/s median (min-max) of 5; p50 us; rows/msg
| corpus | row | msgs/s | p50 us | rows/msg |
|---|---|---|---|---|
| mixed | full | 93097 (85813-101540) | 8.8 | 2.397 |
| mixed | full-take g1 | 28802 (27147-29407) | 30.9 | 2.397 |
| mixed | full-take g100 | 97787 (94318-105940) | 936.1 | 2.397 |
| mixed | extract-bed g1 | 33382 (29207-33973) | 25.9 | 2.994 |
| mixed | extract-bed g100 | 48708 (47805-49615) | 1958.5 | 2.994 |
| vitals | full | 166712 (157671-183614) | 5.1 | 2.486 |
| vitals | full-take g1 | 37192 (36253-38024) | 24.2 | 2.486 |
| vitals | full-take g100 | 174562 (147368-181854) | 546.8 | 2.486 |
| vitals | extract-bed g1 | 49055 (47367-51865) | 20.3 | 2.486 |
| vitals | extract-bed g100 | 94331 (89045-96098) | 1011.7 | 2.486 |
| waveform | full | 80870 (77773-82702) | 10.6 | 2.500 |
| waveform | full-take g1 | 28380 (26843-29886) | 32.2 | 2.500 |
| waveform | full-take g100 | 80512 (79724-82326) | 1174.2 | 2.500 |
| waveform | extract-bed g1 | 26295 (24414-28000) | 35.4 | 3.500 |
| waveform | extract-bed g100 | 37220 (35162-38664) | 2533.9 | 3.500 |

Extract-bed / Session full-take: mixed 1.16x (g1), 0.50x (g100); vitals 1.32x (g1), 0.54x (g100); waveform 0.93x (g1), 0.46x (g100).
Step 5c gate (>= 0.95x Session full-take at g1 and g100): g100 is the open gap (extras growth and per-message batch cost; plan 5a-5b).

## Equal work (rows/msg, all passes incl. warm-up; mixed)
Session: 2.397 = adt 0.050, alarm 0.098, vitals 0.758, waveform 1.491. Extract-bed: 2.994 (float batch 90653 rows, list batch 209090 rows),
extras 36.2/msg (vitals 30.9, waveform 41.0), typed 13.9/msg.
- vitals: equal (2.486 both). waveform: extract-bed +1 row/msg (3.500 vs 2.500): the period OBX is a row in the extractor, a backward-applied
  value in Session (`no_period`/`skipped_obx` logic). mixed: +0.6 rows/msg from the same period OBX, plus rows for messages Session routes elsewhere or drops (adt 1 row/msg
  both; alarm/unrouted not separately measured here).

## What the extract-bed binding cannot mirror yet
- String columns (src, service, service_code, obx_id, obx_subid, obx_instance_id, channel, channel_type, value_type, unit, ref_range, abnormal_flag, status,
  value_text, samples_text): extractor has no string target, text goes to extras (~31-41 pushes/msg). Dictionaries cover OBX-3/OBX-6/MSH-3/MSH-4 only. -> 5a.
- Message-level / OBR-group scope: OBR-7/OBR-8 are bound (time, first OBR), but OBR-4, OBR-21 and per-OBR grouping are not, and message fields are re-stored per row. -> 5b.
- Row selection: every OBX is a row (no routed-OBR filter, waveform period OBX is a row not a backward fill); OBR-8 empty -> OBR-7 default; obx_seg, channel/channel_type recipe outputs. -> 5b / site layer.
- OBX-5: one column shape per batch, chosen by a first-OBX-2 == NA scan inside the timed region; a waveform message's NM period OBX goes to extras;
  no OBX-2 sibling typing, no value_text/samples_text raw sibling, bad tokens dropped rather than NaN placeholder. -> 5c / 5d.
- Rejects (utf8/parse/multiple_msh/missing_pid), message_unrouted, patient_to_bed, ADT row, Session counters/report.

## dispatch_bench --reps=11, ns/msg median (min-max) of 5
Variants a_direct, b_fixed, b_routed, b_cached, b_extobx5 and c_store (store_rows, vitals group = (c) ratio vs (a)).
| corpus | group | a_direct | b_fixed | b_routed | b_cached | b_extobx5 | c_store |
|---|---|---|---|---|---|---|---|
| mixed | vitals | 464 (435-470) | 437 (412-456) | 511 (460-533) | 489 (454-507) | 456 (418-469) | 6596 (6482-8932) |
| mixed | wave | 4458 (4375-5020) | 3977 (3783-4629) | 4063 (3885-4180) | 4023 (3855-4091) | 4004 (3975-4448) | 21834 (20962-24006) |
| vitals | vitals | 234 (228-304) | 195 (191-210) | 251 (250-267) | 238 (232-252) | 211 (206-222) | 7199 (7006-7879) |
| waveform | wave | 4565 (4457-4823) | 3948 (3891-4040) | 3992 (3969-4011) | 3995 (3981-4091) | 4003 (3972-4055) | 19391 (19047-19891) |
(c) vitals / (a): 14x (mixed), 31x (vitals); wave 4.9x (mixed), 4.2x (waveform). Noise: mixed a_direct and vitals a_direct spreads are 5-30%.

## 5a (ISS-229): text items; same host and protocol (taskset -c 2, 5 repeats, median (min-max)), uncommitted tree on 57a92a4
Change: `StoreBinding::Item` kind `text` (first_rep, comp), `store_text` in extract.cpp, `set_trusted_text`; C ABI `hl7c_extractor_bind` on a nullable
string column = text item (behaviour only). Extract-bed binds 11 string columns as text items (MSH-10, PV1-3, PID-3, PID-5, OBR-4, OBR-21, OBX-2/-4/-7/-8/-21),
validates each message once (valid_utf8) and runs trusted. Rows/msg unchanged (2.994 mixed).
- extras/msg, mixed: 36.2 -> 25.5 (typed 13.9 -> 24.6). EXIT CRITERION (<= 5) NOT MET: the remaining ~25 are fields Session does not read and the
  extractor keeps by contract (nothing dropped): OBX-1 2.9, OBX-9/-12/-15 1.5 each, MSH-2/5/6/12, PID-1/2/7/8, PV1-1/2, OBR-1/3/11/23 ~1 each.
  Binding them as text would only be a sink; <= 5 needs a "drop unbound" option (core feature, not in 5a) or those fields bound too.
- Runner, mixed msgs/s: extract-bed g1 29319 (29159-29452) vs 33382 (29207-33973); g100 47265 (47242-47669) vs 48708 (47805-49615). Not up: the binding
  now materializes 11 more string columns per row (message-level ones repeated per row) and validates the whole message; extras were never the only cost.
  Session rows moved with the host (full 111864 vs 93097, full-take g1 32567 vs 28802, g100 109159 vs 97787): extract-bed / full-take g1 0.90x, g100 0.43x.
  vitals extract-bed g1 42219 vs 49055; others in the script output.
- dispatch_bench (ns/msg, mixed vitals / mixed wave / vitals / waveform): a_direct 497 (490-506) vs 464; 4388 vs 4458; 227 vs 234; 4394 vs 4565.
  b_fixed 482 vs 437 (+10%); b_routed 548 vs 511; b_cached 532 vs 489; b_extobx5 500 vs 456 (mixed vitals only, +7-10% on every variant, including
  put() paths this change does not touch: host drift; all other rows within 5%, mostly faster). c_store mixed vitals 6292 vs 6596.
  Rerun mixed vitals on an idle core to confirm.
- Conformance: ctest 417/417; extract.canon, session.canon, digests untouched.

### 5a update: `StoreBinding::store_unbound` (owner decision, A); both variants, mixed.hl7 (rerun, same protocol; Session rows drifted again)
Session: full 100760, full-take g1 31082 (29542-31749), g100 102902 (97756-107064).
| extract-bed | extras/msg | g1 msgs/s | g1 / full-take | g100 msgs/s | g100 / full-take |
|---|---|---|---|---|---|
| 5.0 baseline | 36.2 | 33382 (29207-33973) | 1.16x (of 28802) | 48708 (47805-49615) | 0.50x (of 97787) |
| store_unbound=1 | 25.5 | 26826 (25890-28844) | 0.86x | 45477 (38470-47021) | 0.44x |
| store_unbound=0 | 0.6 | 31140 (25965-31627) | 1.00x | 51006 (46765-51508) | 0.50x |
Exit criterion (applies to store_unbound=0): extras/msg 0.6 <= 5 MET. The 0.6 left are undecoded parts of bound fields (they stay in extras by contract).
Other corpora (g1 / g100 msgs/s): vitals unbound1 42021 / 83956, unbound0 47063 / 96871 (baseline 49055 / 94331); waveform unbound1 20521 / 37311, unbound0 26023 / 39547
(baseline 26295 / 37220). g100 stays about 0.5x of Session full-take: per-row re-store of message-level segments (5b), not extras.
dispatch_bench: a_direct mixed vitals 495 (478-516), wave 4412, vitals 240, waveform 4468 (one outlier spread 4264-8809, shared host); b_fixed 482 / 3830 / 208;
c_store mixed vitals 6251: unchanged vs the first 5a run, +7% on mixed vitals vs 5.0 across all variants (host drift).

## 5b (ISS-230): scopes, row-list overload, fill items, scratch members; same host and protocol (taskset -c 2, 5 repeats, median (min-max)), uncommitted tree on eb264f0
Change: `StoreBinding::Item::scope` (row | message | parent), kind `fill` + `ScopeFill`, `store_rows(span<RowRef>)` overload (legacy `row_tag` overload builds the
list), `RecordBatch::append_last_repeat`, `PlanExtractor::decodes()` (diagnostic counter, one add per decoded field). store_rows now writes column-wise and
closes the rows once (`end_rows`): message cells are decoded once and repeated, parent cells once per OBR group, row cells per row; the extras of all non-row
segments land in row 0 (as before) with no per-row re-walk and no scratch report. `done_`, row list, role/scope/group vectors are members.
Extract-bed (runner) now passes a row list (every OBX + the OBR it follows) and binds MSH/PID/PV1 items message scope, OBR items parent scope.
Rows/msg unchanged (2.994 mixed, 2.486 vitals, 3.500 waveform); extras/msg unchanged (mixed 25.5 / 0.6).
Session (same run): mixed full 104366 (91214-113010), full-take g1 32393 (30452-33022), g100 110874 (109997-112203). Session moved +3-8% vs the 5a run (host drift).
| extract-bed, mixed | extras/msg | g1 msgs/s | g1 / full-take | g100 msgs/s | g100 / full-take |
|---|---|---|---|---|---|
| 5.0 baseline | 36.2 | 33382 (29207-33973) | 1.16x | 48708 (47805-49615) | 0.50x |
| 5a store_unbound=1 | 25.5 | 26826 (25890-28844) | 0.86x | 45477 (38470-47021) | 0.44x |
| 5a store_unbound=0 | 0.6 | 31140 (25965-31627) | 1.00x | 51006 (46765-51508) | 0.50x |
| 5b store_unbound=1 | 25.5 | 33826 (33605-33950) | 1.04x | 54647 (54418-54981) | 0.49x |
| 5b store_unbound=0 | 0.6 | 38810 (38116-38958) | 1.20x | 64072 (63744-64310) | 0.58x |
Other corpora, msgs/s median (min-max), ratio to this run's full-take (g1 / g100):
| corpus | full-take g1 | full-take g100 | bed g1 unb1 | bed g100 unb1 | bed g1 unb0 | bed g100 unb0 | extras/msg unb1 / unb0 |
|---|---|---|---|---|---|---|---|
| vitals | 41161 (40355-41250) | 186025 (183059-189271) | 48103 (47975-48593) 1.17x | 102960 (102027-103226) 0.55x | 57947 (57797-58128) 1.41x | 132461 (129737-133380) 0.71x | 21.0 / 0.0 |
| waveform | 32245 (32053-32584) | 90567 (87860-91273) | 28493 (28351-28606) 0.88x | 44129 (43683-44296) 0.49x | 32305 (32251-32380) 1.00x | 48992 (48734-50342) 0.54x | 29.0 / 1.0 |
vs 5a (store_unbound=0): mixed g1 +25%, g100 +26% (Session drift +3-8%); vs the 5.0 baseline g1 +16%, g100 +32%. The g100 gap to Session full-take (0.54-0.71x) stays:
per-row cost is now typed OBX decode, text items, RunCol-less appends and the per-take batch cost; 5c (siblings) and the Session-shaped site layer are not in this step.
dispatch_bench --reps=11, ns/msg (5a rerun in brackets): a_direct mixed vitals 492 (489-496) [495], wave 4362 [4412], vitals 222 [240], waveform 4308 [4468];
b_fixed 477 [482] / 3788 [3830] / 196 [208] / 3728; b_routed 530 / 3905 / 242 / 3828; b_cached 519 / 3873 / 224 / 3807; b_extobx5 477 / 3803 / 199 / 3752.
All a/b variants within 5% of the 5a run (faster, host drift). c_store: mixed vitals 6418 (6365-6449) [6251, +2.7%], mixed wave 19242 (19052-19323) [21834 in 5.0],
vitals 7107 (6982-7159) [7199 in 5.0], waveform 17678 (17586-17808) [19391 in 5.0]. (c) vitals / (a): 13.0x (mixed), 32x (vitals) vs 14x / 31x: the c_store binding is
MSH-7 plus two OBX items with store_unbound=1 (not re-measured with 0), so its cost is most likely the per-row unbound-field extras (OBX-1/2/3/6/..), not the
message re-decode; the runner rows above show the gain with store_unbound=0. Wave c_store -12% vs 5.0 (message extras no longer re-walked per row).
Unit test (extract_test.cpp, "store_rows scopes: ..."): 20-OBX message vs 1-OBX: `decodes()` 42 vs 4 (MSH-7 and OBR-7 once, OBX-5/OBX-14 per row), counters equal.
Conformance: ctest 427/427; extract.canon, session.canon, digests untouched. C ABI header untouched.

## 5c (ISS-231): sibling groups, numeric widening, raw-text sibling, store-path cost fixes; uncommitted tree on 552fa6b
Change: `StoreBinding::Item::when` (text item `inexact` = raw sibling); several plan items on one (tag, field, scope) form a sibling group, the OBX-2 plan
target picks the fitting one (exact group, else a numeric scalar into a nullable f32/f64 column, inexact conversion counts `rounded`), the others null;
the raw sibling holds the field whole when the value is null/bad/rounded/too wide/partly undecoded (then no OBX-5 extras). Widening applies inside sibling
groups only: a single plan item keeps its pre-5c behaviour, so extract.canon (02_vitals_types SI -> f32 `value` null) is unchanged.
Runner extract-bed: OBX-5 = value f32 + samples list<f32> (waveform batch) + value_text / samples_text; take() reserves the next batch like the old one.
dispatch_bench: waveform binding f32 + list siblings, known_gap exemption removed, new variant c_store0 (store_unbound=false).

### g100 cost breakdown (perf record -F 20000, cycles:u, mixed, taskset -c 2, whole process; lexical_counts is untimed in both)
| | 5b extract-bed unb0 | Session full-take | 5c extract-bed unb0 |
|---|---|---|---|
| total samples (lexical_counts) | 8970 (962) at -F default, x1.5 Session | 31483 (4390) | 32314 (4608) |
| RecordBatch::list_push_f32 (per-sample push via scratch vector) | 16.8% | 0 (grow_f32 + decode in place, ISS-152) | 0 |
| store_segment field loop (every field x every item) + plan() per field | 17.1% + 1.7% | n/a (oru 7.3%, walk 1.8%) | 7.3% + 3.8% |
| malloc / free / memmove (batch rebuilt from empty every take) | ~5% | ~6% (take() reserve_like) | ~3% |
| per-call setup (esc_, index, scope loops over all items) | 2.8% | - | 2.4% (cached per binding) |
Root causes fixed in core (generic store path, no bench rule): list<f32> decodes straight into the open list (list_grow_f32 / list_trim_f32, Session's
ISS-152 path); a per-binding field index (bound-field bitmask per tag, items sorted by field, forward cursor) so store_rows visits only bound fields with
store_unbound=0 and never runs plan() for an unbound field; scope item lists and the index cached per binding (key: tag/field/kind/scope per item, mode, row
tag); trusted text skips the per-segment name UTF-8 check. Bench: take() reserves like Session's. Timed-region cycles (total minus lexical_counts):
extract-bed 27706 vs Session 27093 = 0.98x by cycles.

### Runner, msgs/s (host load average ~12 on 8 cores during the run: absolute numbers ~4-5x below the 5b run; ratios only)
step5_baseline.py, 5 repeats, median (min-max):
| corpus | full-take g1 | full-take g100 | bed g1 unb1 | bed g100 unb1 | bed g1 unb0 | bed g100 unb0 | extras/msg unb1 / unb0 |
|---|---|---|---|---|---|---|---|
| mixed | 5608 (5438-6468) | 17982 (15056-18343) | 5062 (4830-6628) 0.90x | 16313 (15512-18337) 0.91x | 7864 (7121-8397) 1.40x | 24204 (21558-25638) 1.35x | 24.8 / 0.0 |
| vitals | 8655 (8115-9360) | 41065 (35726-43019) | 12529 (11278-13516) 1.45x | 26175 (22023-30913) 0.64x | 9843 (9410-11986) 1.14x | 26923 (20216-32341) 0.66x | 21.0 / 0.0 |
| waveform | 5236 (5081-5492) | 14621 (12858-15157) | 6911 (6187-7141) 1.32x | 11694 (9687-12951) 0.80x | 7883 (7166-8624) 1.51x | 15703 (13219-16656) 1.07x | 28.0 / 0.0 |
The spreads above overlap by 20-40% (load), so the unb0 gate was rerun as 7 interleaved pairs (Session, extract-bed alternating), ratio per pair:
| corpus/group | full-take | extract-bed unb0 | pair ratio median (min-max) |
|---|---|---|---|
| mixed g1 | 9051 (7818-12490) | 12879 (9849-14645) | 1.22x (1.03-1.66) |
| mixed g100 | 26266 (23842-39503) | 26399 (25901-36920) | 1.01x (0.93-1.29) |
| vitals g1 | 10431 (9440-14550) | 19370 (13786-21316) | 1.80x (1.20-2.07) |
| vitals g100 | 44050 (31777-50124) | 50963 (43676-56667) | 1.21x (0.96-1.60) |
| waveform g1 | 5484 (4340-7480) | 8229 (7014-11489) | 1.58x (1.44-2.02) |
| waveform g100 | 16261 (13098-22925) | 15244 (14494-24069) | 1.02x (0.89-1.16) |
5c gate (>= 0.95x at g1 and g100, store_unbound=0): met at the median on every corpus (mixed g100 1.01x, cycles 0.98x); g100 margin is thin and the
min pairs dip below 0.95 under load: owner rerun on an idle core is the deciding run. Waveform does 3.5 rows/msg vs Session's 2.5 (period OBX is a row).
store_unbound=1 stays below the gate at g100 (unbound fields to extras; not gated).

### dispatch_bench --reps=11, ns/msg median (min-max) of 5 (same loaded host)
c_store mixed vitals 23808 (17549-29856), c_store0 8073 (6099-10666); mixed wave c_store 58298, c_store0 39630; vitals c_store 12787, c_store0 4048;
waveform c_store 32622, c_store0 16637. a_direct mixed vitals 1691, vitals 494, waveform 8674 (host ~3-4x slower than 5b). c_store0 / c_store: 0.32-0.51x
(the unbound-field extras were most of c_store's cost, as 5b suspected). PARITY same on every group, wave included, with no known_gap exemption.
Tests: extract_test.cpp 3 new cases (siblings: NM/NA pick; raw text when bad/rounded/multi-token/ST/NA-bad/"", extras vs raw; SI widening, f64 -> f32
rounded counted, single item unchanged). ctest 430/430; extract.canon, session.canon, digests untouched; C ABI header untouched.
