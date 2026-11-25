# Phase E quiet-machine timing block (ISS-489), 2026-11-25

Plan: `.frugal/plans/adt-state-redesign.md` section 2, row "once, at the end", and U11. HEAD-before = c2a28c4 (stage 0). Final = 46a9997
(phase-e HEAD). Both are Release builds with calibration OFF, in the agent worktree (`build/release` and `build/cmp/c2a28c4/build`).
Host: i7-11850H, 8 CPUs, WSL2 6.18.33.2. The block ran alone, 09:18-10:24.
Driver: `block.py` (the mstat.py round-4 logic: interleaved runs with the order rotated, pstat.stat `perf stat instructions:u,cycles:u` per
message per pass, pinned core, pstat.Quiet wait before each repeat). Each row was run 9 times. Instructions are best (median) of 9.
Cycles are the median of 9 with the min-max spread. Idle rule: at least 95% idle over 10 s, sampled before and after each step. Every
step passed it, so nothing was repeated or flagged (lowest sample: 95.7%, after G1).
Pass rule used (plan: "cycles within spread of E2 or better"): the final cycles median is at most the E2 median plus the E2 spread.
E2 = prototype-report.md round 5 (2026-11-24, prototype runner on the round-4 corpora; that runner no longer exists).

## Corpus choice (ambiguous in the spec, so both variants were run)
- **A (current corpora):** synth_churn, synth_stays and synth_visits, with vitals20 = `pstat.continuous_feed` (ISS-518, ISS-519). These
  are the corpora the gates use now. The E2 reference was measured on other corpora (synth, and an unshifted vitals20), so comparing
  A with E2 mixes two corpora; the HEAD-before vs final columns are a fair comparison.
- **B (the round-4 corpora, the literal "same 12 rows"):** synth, synth_stays and synth_visits, with vitals20 = 20 raw copies, exactly as
  in mstat.py. These are the same bytes as E2. On the frozen synth set, the final build drops about 99.6% of displacements as stale
  (ISS-518), so the synth rows of B no longer measure the constant-displacement worst case.

## Results

### A

| set | row | HEAD-before instr best (med) | final instr best (med) | final/HB instr | HEAD-before cycles med (spread) | final cycles med (spread) | final/HB cycles | E2 instr / cycles (spread) | final vs E2 cycles | pass | busy | idle before/after |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| synth_churn | vitals20 new g100 | 41,584 (41,592) | 40,434 (40,439) | 0.9723 | 16,481 (330) | 16,545 (317) | 1.0039 | 39,338 / 16,092 (516) | +453 | PASS | 3% run 0% | 98.5%/98.9% |
| synth_churn | vitals20 new g1 | 71,231 (71,238) | 70,332 (70,336) | 0.9874 | 27,276 (569) | 27,195 (437) | 0.9970 | 69,127 / 26,805 (309) | +390 | FAIL | 2% run 0% | 98.5%/98.9% |
| synth_churn | mixed new g100 | 61,487 (61,500) | 60,362 (60,370) | 0.9817 | 25,195 (590) | 25,256 (785) | 1.0024 | 59,628 / 25,372 (717) | -116 | PASS | 2% run 0% | 98.5%/98.9% |
| synth_churn | mixed new g1 | 90,576 (90,580) | 89,687 (89,694) | 0.9902 | 35,459 (401) | 35,364 (772) | 0.9973 | 88,842 / 35,543 (700) | -179 | PASS | 3% run 0% | 98.5%/98.9% |
| synth_stays | vitals20 new g100 | 27,354 (27,367) | 27,252 (27,260) | 0.9963 | 10,568 (179) | 10,783 (190) | 1.0203 | 27,436 / 10,741 (456) | +42 | PASS | 2% run 0% | 97.1%/99.0% |
| synth_stays | vitals20 new g1 | 56,403 (56,408) | 56,511 (56,520) | 1.0019 | 21,254 (265) | 21,177 (167) | 0.9964 | 56,586 / 21,124 (427) | +53 | PASS | 3% run 0% | 97.1%/99.0% |
| synth_stays | mixed new g100 | 47,514 (47,523) | 47,426 (47,443) | 0.9981 | 18,733 (224) | 19,077 (302) | 1.0184 | 47,459 / 19,023 (376) | +54 | PASS | 3% run 0% | 97.1%/99.0% |
| synth_stays | mixed new g1 | 76,003 (76,010) | 76,119 (76,130) | 1.0015 | 29,159 (783) | 29,100 (1,095) | 0.9980 | 76,045 / 28,886 (742) | +214 | PASS | 2% run 0% | 97.1%/99.0% |
| synth_visits | vitals20 new g100 | 28,023 (28,031) | 27,922 (27,937) | 0.9964 | 10,989 (361) | 11,138 (197) | 1.0136 | 28,094 / 11,176 (206) | -38 | PASS | 2% run 0% | 97.0%/99.0% |
| synth_visits | vitals20 new g1 | 57,077 (57,086) | 57,185 (57,194) | 1.0019 | 21,621 (248) | 21,681 (215) | 1.0028 | 57,250 / 21,498 (513) | +183 | PASS | 5% run 0% | 97.0%/99.0% |
| synth_visits | mixed new g100 | 48,148 (48,158) | 47,970 (47,974) | 0.9963 | 19,228 (167) | 19,505 (257) | 1.0144 | 48,002 / 19,454 (566) | +51 | PASS | 4% run 0% | 97.0%/99.0% |
| synth_visits | mixed new g1 | 76,653 (76,666) | 76,685 (76,690) | 1.0004 | 29,659 (256) | 29,674 (463) | 1.0005 | 76,606 / 29,389 (800) | +285 | PASS | 3% run 0% | 97.0%/99.0% |

### B

| set | row | HEAD-before instr best (med) | final instr best (med) | final/HB instr | HEAD-before cycles med (spread) | final cycles med (spread) | final/HB cycles | E2 instr / cycles (spread) | final vs E2 cycles | pass | busy | idle before/after |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| synth | vitals20 new g100 | 41,774 (41,779) | 28,698 (28,704) | 0.6870 | 16,404 (220) | 11,592 (97) | 0.7066 | 39,338 / 16,092 (516) | -4,500 | PASS | 3% run 0% | 96.9%/99.2% |
| synth | vitals20 new g1 | 71,427 (71,431) | 57,964 (57,970) | 0.8115 | 27,323 (376) | 22,094 (231) | 0.8086 | 69,127 / 26,805 (309) | -4,711 | PASS | 2% run 0% | 96.9%/99.2% |
| synth | mixed new g100 | 61,587 (61,593) | 50,590 (50,595) | 0.8214 | 24,950 (717) | 20,949 (327) | 0.8396 | 59,628 / 25,372 (717) | -4,423 | PASS | 3% run 0% | 96.9%/99.2% |
| synth | mixed new g1 | 90,669 (90,679) | 79,389 (79,391) | 0.8756 | 35,474 (493) | 31,311 (254) | 0.8826 | 88,842 / 35,543 (700) | -4,232 | PASS | 2% run 0% | 96.9%/99.2% |
| synth_stays | vitals20 new g100 | 27,503 (27,508) | 27,627 (27,635) | 1.0045 | 10,624 (222) | 10,920 (121) | 1.0278 | 27,436 / 10,741 (456) | +179 | PASS | 2% run 0% | 96.7%/97.7% |
| synth_stays | vitals20 new g1 | 56,552 (56,559) | 56,886 (56,891) | 1.0059 | 21,275 (281) | 21,338 (328) | 1.0030 | 56,586 / 21,124 (427) | +214 | PASS | 2% run 0% | 96.7%/97.7% |
| synth_stays | mixed new g100 | 47,511 (47,521) | 47,424 (47,437) | 0.9982 | 18,748 (444) | 19,089 (246) | 1.0182 | 47,459 / 19,023 (376) | +66 | PASS | 2% run 0% | 96.7%/97.7% |
| synth_stays | mixed new g1 | 76,001 (76,010) | 76,124 (76,133) | 1.0016 | 29,147 (460) | 29,250 (474) | 1.0035 | 76,045 / 28,886 (742) | +364 | PASS | 6% run 0% | 96.7%/97.7% |
| synth_visits | vitals20 new g100 | 28,166 (28,176) | 28,366 (28,375) | 1.0071 | 11,054 (235) | 11,256 (80) | 1.0183 | 28,094 / 11,176 (206) | +80 | PASS | 5% run 0% | 96.6%/99.4% |
| synth_visits | vitals20 new g1 | 57,234 (57,240) | 57,639 (57,643) | 1.0071 | 21,655 (222) | 21,712 (357) | 1.0027 | 57,250 / 21,498 (513) | +214 | PASS | 3% run 0% | 96.6%/99.4% |
| synth_visits | mixed new g100 | 48,150 (48,160) | 47,966 (47,976) | 0.9962 | 19,263 (204) | 19,450 (221) | 1.0097 | 48,002 / 19,454 (566) | -4 | PASS | 2% run 0% | 96.6%/99.4% |
| synth_visits | mixed new g1 | 76,654 (76,659) | 76,677 (76,688) | 1.0003 | 29,695 (333) | 29,945 (693) | 1.0084 | 76,606 / 29,389 (800) | +556 | PASS | 2% run 0% | 96.6%/99.4% |

### Verdict on the 12 rows
- **A:** 11 of 12 PASS. **FAIL: synth_churn vitals20 new g1**, with final 27,195 cycles against an E2 limit of 26,805 + 309 = 27,114
  (+81 over). The same row is below HEAD-before in this session (0.997 in cycles, 0.987 in instructions). HEAD-before also reads +220
  above its round-4 value on this row (27,276 vs 27,056), so the miss is most likely session drift plus the change of corpus, not a
  regression. Owner's call.
- **B:** 12 of 12 PASS. On synth, the final build is 12-31% below HEAD-before in instructions and cycles, but that is the stale rule
  skipping the displacements (see above), not a speed-up on the worst case.
- Final vs HEAD-before on the stays and visits rows: instructions are within -0.4..+0.7%, cycles within -0.4..+2.8%. The largest cycle
  ratios are on the g100 rows (B stays vitals20 g100 1.028, stays mixed g100 1.018), and each of those is still within E2's spread.

## Other timing items in the block
- **G1: gate rows on synth_churn (ISS-518, the new gate baseline):** `gate.py reg --base-sha c2a28c4 FINAL --max 9`, exit 2 INCONCLUSIVE.
  vitals and waveform new g100/g1 are clearly faster (instructions 0.777 / 0.903 / 0.915 / 0.955; cycles 0.80-0.96). All bed rows PASS.
  mixed new g100 / g1 have instructions 0.982 / 0.990 but cycles were unclear at 9 pairs (median 1.005 / 1.000). The mixed parse and
  hl7-2-large get rows (instructions equal) were unclear and outside the layout band. The other operation rows are layout or PASS. No row
  failed. Log: `G1-gate-churn-c2a28c4.log`.
- **G2: the stays cumulative row (ISS-493; it was void in round 2):** `HL7CORE_SYNTH_DIR=synth_stays gate.py reg --base-sha 3cd6768 FINAL
  --max 9`, exit 1 FAIL on the instruction screen. The plan for this step expected a FAIL ("informational, not a revert trigger").
  new g1 rows are +3.0..3.1% (mixed, vitals, waveform). new g100 rows are -7.7 / -12.1 / -5.6%. vitals bed g100 is +0.5%. mixed get is
  +4.6%. hl7-2-large parse is +3.6%. hl7-2-large get is 0.33x (ISS-436). Log: `G2-gate-stays-3cd6768.log`.
- **G3: nanobind gate vs pybind11 (ISS-494 rerun):** `gate_ab.py --python --base-sha f1e5bcf FINAL_TREE --repeats 9`, exit 0. Corpora are
  synth_churn (the current default). In head/base msgs/s, head is slower on every row: full-take g1 0.905 / 0.936 / 0.937, full-take g100
  0.926 / 0.931 / 0.936, full-rows 0.844 / 0.843 / 0.867 (mixed / vitals / waveform). This misses the gate_ab criteria (g1 faster, g100
  not slower). The span f1e5bcf..final also holds ABI 8, Message/Validator and the whole ADT state redesign (end rows on every
  displacement on synth_churn), so the miss cannot be attributed to nanobind alone. The round-2 own-harness run on the old synth showed
  the same direction (0.83-0.99). Report only, no revert (phase-e-timing.md step 9). Log: `G3-nanobind-f1e5bcf.log`.

## Files
`block.py` (driver), `summarize.py` (tables), `block.log`, `A-*.json` / `B-*.json` (every sample), `G*.json` (idle samples, exit codes),
`G*.log` (gate output).

## Owner decisions (2026-11-25)
- synth_churn vitals20 new g1 (81 cycles over the E2 limit, not slower than HEAD-before in the same session): accepted.
- The four readings (both corpus sets; pass = final median <= E2 median + E2 spread; the synth_churn gate log is the new
  gate baseline; the nanobind gate on synth_churn): confirmed.
- Python full-take/full-rows 0.84-0.94x of f1e5bcf: find the cause now (ISS-540), before the phase closes.
