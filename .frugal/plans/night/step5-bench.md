# Step 5.0 baseline (ISS-228): Session vs extract-bed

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
