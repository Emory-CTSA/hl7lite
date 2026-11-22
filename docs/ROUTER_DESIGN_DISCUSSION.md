# Engine router and field-plan tables: design discussion

Status: record of the design conversation (2026-10-24), for review. It states what was decided, what was rejected and why, the
numbers behind each point, and what is still open. Numbers marked *estimate* are not measured. The implementation plan is
`.frugal/plans/velvety-petting-dream.md`; this file is the reasoning behind its router sections (D11-D14).

## 1. Purpose and constraints

hl7lite parses HL7 v2 messages to an index and leaves value parsing to callers, except timestamps. The router is an **opt-in extraction
layer** that answers one question: for (message, segment, field), which value engine parses it, and which parts of the field?

Constraints that shaped everything below:
- `parse()`, the tokenizer and the index never call the router, and tokenize speed must not change.
- Extraction rows (vitals, lab, adt, alarm) must stay at >= 0.98 of today's speed with the router on.
- Design for diverse hardware: no tuned literals; defaults derived at run time.
- PHI never enters the repo. Statistics print numbers only; site codes appear as hashes.
- Value widths are the owner's decision; int64 and double are used only by reviewed rule, never by default.

## 2. What the real data showed (digit statistics, `mixed` class)

- 15.98M OBX segments; OBX.5 types NM/NA 9.64M, ST 5.42M, CWE 0.93M. `adt` has no OBX.
- NA waveform fields hold 99.3% of 1.21G numeric tokens; 91.4% decimals; 63% of NA fields mix integers and decimals.
- Values needing more than float32/int32: 53,717 NA decimals (8 digits, mantissa above 2^24) in 819 fields, and 15 NM integers beyond
  int32 (none fit uint32) in 193 fields.
- Those exceptions are concentrated: all rounded decimals come from **one OBX.3 code** (3.9% of that code's 20,926 fields), all in
  ORU^R01 from one sender; all 15 big integers come from **two OBX.3 codes** (11 of 162 and 4 of 31 fields). ORU^R40 (5.9M fields)
  and about 620 other OBX.3 codes need nothing beyond float32. A double holds the 10-digit integers exactly, so int64 is not needed for them.
- Outside OBX.5: PV1 money fields (`dddddd.dd`, 570,343 values beyond float32), 14-digit timestamps (TS 35.3M, and 3.3M in DT fields),
  8-digit TS values (33,005), identifiers that look numeric.

Consequence: float32 is the default for OBX.5 NM/NA; the exceptions are selected by reviewed `value_rules` on MSH-9 / MSH-3 / MSH-4 / OBX.3.

## 3. Router layers

Resolution order for (message, segment, field):
0. **`value_rules`** from the site profile (new section next to `vendors` and `dispatch`): `{id, engine, fields (default OBX.5),
   tests: [{field, when}, ...]}`, all tests must hold, first rule wins. A test on a field of the same segment as the decoded field reads
   that segment (OBX.2, OBX.3); any other reads the first segment with that tag (MSH.9). An unknown engine, `none`, or an uninstantiated
   one (`i64`) is a load error. A rule selecting `f64` or `i64` is the reviewed approval of that use. No rules means no evaluation.
1. **OBX.5** is typed by the OBX.2 of its own segment, never by content, never by the field table (HAPI types it `Varies`). The OBX.2
   text is used as a data-type name and looked up in the same type-to-plan table as every other field. Empty, unknown or text types
   (ST, TX, FT, CWE ...) give no plan, counted `undecoded_obx`.
2. **Generated tables** by HL7 version (MSH-12; unknown or empty reads as the site's default_version, else the latest generated version; ISS-410 L5), segment tag and field number.

Implemented so far: `core/parse/dispatch/include/hl7core/parse/dispatch/router.hpp` (the first-generation `router_version_index`, `obx_engine` and `field_engine` are removed; use `routing_version_index`, `engine_plan`, `obx5_plan`), `value_rules` in the profile
loader and YAML tool, `Resolver::engine_for`, `core/tests/router_test.cpp`. These use the first-generation tables described in 5.1.

## 4. The HAPI source data

> **Superseded as the generator input (2026-10-26).** The generator now reads the hl7spec YAML (`~/src/hl7spec/yaml`, extracted from the HL7
> PDFs; read directly by the generators, `profiles/hl7/hl7_spec.lock` pins the commit and file hashes): 14 versions (2.2 to 2.9.1; 2.5, 2.7.1 and 2.8.2 included; 2.1 dropped;
> a message declaring 2.5 uses the v25 table). It carries lengths, optionality, repetitions, table numbers and codes, so HAPI's
> missing lengths are no longer a gap. The HAPI extractor and `profiles/hl7/hl7_structures/` stay in the repo; a test pins the fields where the
> two sources give different engines. The numbers below are the HAPI measurements, kept as the record of how the design was reached.

`tools/codegen/gen_hl7_structures.py` parses the `this.add(TYPE.class, required, reps, length, ..., "name")` lines of a hapi-hl7v2 checkout
(`v2.6.0-2`) into `profiles/hl7/hl7_structures/vNN.yaml`: v2.1, 2.2, 2.3, 2.3.1, 2.4, 2.5, 2.5.1, 2.6, 2.7, 2.8, 2.8.1. HAPI has no source for
2.7.1 or 2.8.2 (the module is empty in git; 2.8.2 does not exist there). Composite component types come from `getTyped(i, T.class)`.

Measured on the YAML:
- Largest segment: **72 fields** (IN2, v2.3). Largest composite: **26 components** (PPN, v2.7). Largest field number that would be parsed: 56.
- Distinct data type names: **128** across all versions (including `CM_*` names of 2.1-2.4); 67-75 in any one version.
- Distinct segment tags: **185** across versions; 149 in v2.5.1, 175 in v2.8.1.
- v2.5.1: 2,078 fields; 852 primitive-typed, 1,226 composite-typed with 8,902 (field, component) triples, of which 1,454 are themselves
  composite (HD 338, TS 326, CWE 243, CE 162, DR 136, FN 100, EI 38, SAD 36, MO 22, CQ 10, RI 10, OSD 10, NR 10).
- Parsed fields per version (current map): v2.5.1 has 479 parsed fields in 120 segments; all versions together 4,683 field entries in 1,170
  segment entries.

### Type changes between versions
1,129 of 2,726 (segment, field) pairs have a different type name in some version. Under the current type-to-engine map:

| class | pairs |
|---|---:|
| engine unchanged: text to text (CE/CWE/CNE, `CM_*`, ID/IS, TN to XTN, CK to CX) | 883 |
| engine unchanged: parsed in every version (TS to DTM, `CQ_QUANTITY` to CQ, `TSComponentOne` to TS) | 175 |
| numeric (NM, NA, CQ) to or from text (OM1-OM6, IN2, UB1, MSH.12 NM/ID/VID, OBX.4, PV1.19, DG1.15, OBR.9) | 47 |
| time to or from text, including withdrawn `NULLDT` (OBR.6, OBR.14, UB1.14-19, AL1.6, OM1.21, FT1.4) | 11 |
| money (NM to CP: DG1.13, FT1.11/12/15/22, IN1.37/38/40/41, RF1.18) | 10 |
| SI to or from text (AL1.1, RQ1.1) | 2 |
| numeric to time (OM1.23) | 1 |

Only 71 pairs change the engine; the rest are renames covered by a synonym map. Two names need explicit entries: `TSComponentOne` is a
time, `NULLDT` is none (HAPI's marker for a withdrawn type).

Structure of the composites we parse is stable: CQ.1 is NM in every version (only CQ.2 changes ST, CE, CWE, all text); MO, NR, SN, NA are
unchanged; MA goes from 6 to 4 components in 2.6 but all are numeric and the whole field streams; TS.1 is a time in every version.
In 2.7+, CWE/CNE gain DTM components (value-set version dates): they are **not** parsed. XTN components 5-8 and XON 3-4 are typed NM but
are identifiers (HL7 retypes XTN 5-8 as `SNM`, a string, in 2.7, and XON 3-4 become ST in 2.8): not parsed.

## 5. The table design

### 5.1 First generation (built)
`kFieldEngines` (898 rows `{tag, field, engine, component, version mask}`) and `kFieldTypes` (4,127 rows `{tag, field, type, mask}`) with binary
search per field. Fields: `tag` is the segment name packed little-endian (`segment_tag("PID")`), `type` indexes `kFieldTypeNames[]`, `versions` is a
bit per `kFieldEngineVersions[]`. This is correct and used by the statistics tool, but a binary search per field (about 12 steps,
*estimate* 20-40 ns) is too slow to call for every field of a 100-field ADT message (tokenize is 2.4 us per message).

### 5.2 Merge and indirection (discussed)
Merging the two tables into one row was considered. Engine is a function of type (with OBX.5 and `value_rules` as the only
overrides), so storing both per row repeats information. The cache argument also matters: the engine-only table is about 11 KB and fits
in L1; the full 4,127-row table (about 50 KB at 12 bytes a row) does not.

### 5.3 Three levels shared by all versions (proposed, then superseded)
tag hash -> range in a tag-field list -> range in a tag-field-component list carrying type, engine and a version mask. It handles
mixed composites but has to be searched for the version bit, stores rows that exist only to carry masks, and needs a component key.
Questions raised against it: how a field number maps into a sparse list, whether component numbers are keys, what the masks are for.
Answer: the masks only exist because versions share rows.

### 5.4 Per-version tables with bitmaps (recommended)
Replicate by version. Total duplication is small (1,170 segment entries, 4,683 field entries over 11 versions); identical blocks are
deduplicated by pointer (v2.5 and v2.5.1 match). One version's working set is about 3.5 KB (v2.5.1: 120 segment entries of 20 bytes,
479 one-byte field entries, the hash), which fits L1; all versions together are about 35 KB before deduplication.

```cpp
struct SegEnt  { uint32_t tag; uint16_t fs; uint64_t lo; uint32_t hi; uint8_t hi_base; };   // 20 B padded; fs = first field entry; bits of the 96-bit mask: field n is parsed
// hi_base = number of set bits in lo, so rank(n) = popcount(lo & below(n)) or hi_base + popcount(hi & below(n-64)): one popcount, one add
// the perfect-hash probe compares the stored tag, since an unlisted tag can hash to a used slot
struct VersionTable { SegEnt segs[...]; uint16_t hash[...]; };      // (version) -> tag hash -> SegEnt, perfect hash, only tags with a parsed field
// field entry: one plan id (uint8_t); position = fs + rank(fmask, n)   (rank = popcount of the bits below n)
```
Flow:
```
once per message : vt = tables[routing_version_index(MSH-12)]
per segment      : s = vt.find(tag); absent -> every field of the segment is text, skip
per field n      : n >= 96 or !bit(s.fmask, n) -> none      (no further memory read)
                   plan = plans[ ids[s.fs + rank(s, n)] ]
```
Settled widths: segment tag `uint32_t` (the existing packing); segment index `uint16_t` (room for site Z-segments); field mask **96 bits**
(max parsed field 56, max field 72); data type id `uint8_t`; row/entry indexes `uint16_t`; component number `uint8_t`. The 32-bit
component mask chosen earlier applied to the per-component row variant; with plans per type (below) it is not needed. The generator
asserts every limit. A message field number beyond 96 is `none`; the bounds check uses `size_t` before any narrowing.

Cost against the dense-array-per-version design: same per-segment probe; a text field costs a bit test on the segment entry (no read);
a parsed field adds one popcount, one add and one byte read. The built-in tables are emitted as bytes by the generator; one runtime
builder (also used for site tables) must reproduce them in a test.
Whether to keep a segment-level "any parsed field in this version" mask was left open; dropping it saves a mask and costs a
miss-probe only for segments with no parsed field (they are absent from the hash anyway).

### 5.5 Plans per type, not per field (recommended)
Which composites have parsed parts is policy, not derivable from each version's component lists (CWE/CNE gain DTM components in 2.7;
XTN/XON have identifier-like NM). So the generator reads a small hand-written policy file (for example `tools/codegen/data/engine_policy.yaml`) and
builds a **type-to-plan table** of about 25 entries per version:

```cpp
struct PlanEntry { uint8_t comp;   // 0 = stream every token of the field; c = component c
                   uint8_t sub;    // 0 = the component text; s = subcomponent s of it
                   uint8_t engine; };
struct Plan { uint8_t n; PlanEntry e[kMax]; };    // kMax set by the generator (the longest plan)
```
Examples: NM `{0,0,f32}`; CQ `{1,0,f32}`; TS `{1,0,dt}`; SN `{1,0,cmp}`,`{2,0,f32}`,`{4,0,f32}`; CP `{1,1,f64}`,`{3,0,f32}`,`{4,0,f32}`
(component 1 is an MO, whose amount is subcomponent 1 and is money: **double**, not float32 and not `dec`, decision 3 of 2026-10-27); XCN (nested dates) `{17,1,dt}`,`{17,2,dt}`,`{19,1,dt}`,`{20,1,dt}`.
The entry also carries the stored target (D20), so the generated struct is `{comp, sub, engine, target}` (4 bytes). Plans whose engine is not built (`dec`, `i64`, `tod`, `code`, `cmp`, `date32`, `b64`) are
accepted by the generator and flagged unbuilt; the router returns none for them. The policy is `tools/codegen/data/engine_policy.yaml`, the tables are listed in `docs/FIELD_PLANS.md`.
Policy is written in terms of types (`XCN: {17: DR, 19: TS, 20: TS}`, `DR: {1: TS, 2: TS}`, `TS: {1: DTM}`); the generator flattens it and asserts
depth <= component + subcomponent. Each entry has its own engine; there is **no** rule that subcomponents of a component share an engine
(that was a simplification for a packed bitmask and is withdrawn).

A field entry therefore holds only a plan id. For a field X of type CP, the generator takes X's type in each version, finds the plan
for CP in that version (identical across 2.3-2.8.1 for the parsed parts; CE to CWE is text), and stores that plan id in the version's
field entry. Plans are deduplicated across versions. A policy change (excluding XTN, adding another composite's dates) is one table
row, with no regeneration of per-field rows. Cost: one extra read from a table of about 25 entries (always cached).

Type is not always enough: the 570,343 PV1 values beyond float32 sit in NM-typed fields (PV1.46-49) and old IN1/FT1 versions use NM for
money, while some NM fields are identifiers (MSH.12 in 2.1/2.2, OBX.4, PV1.19). The policy file therefore also holds a **field override
list**, `(segment, field[, versions]) -> plan | none` with a reason each; the field entry is still one plan id. Money fields (PV1.26/32/33/46-49,
2.2 FT1/IN1/DG1, NM of length 20) go to the **double** plan `nm_f64`; small-integer NM fields go to `nm_i16`/`nm_i32` only through an override entry with an `approved`
note. Plans apply to each repetition (`~`) of the field.

### 5.6 Nesting
Text has at most two levels under the field (component `^`, subcomponent `&`). HAPI type definitions can nest three deep (XCN -> DR ->
TS -> DTM), but the leaf is a (component, subcomponent) pair and TS contributes only its first part. 504 of the v2.5.1 nested
triples are TS (326), DR (136), MO (22), CQ (10) or NR (10). Decision: **nested dates in XCN, XPN and XAD are parsed by default**, in the
plan table.

### 5.7 OBX.5
No special engine path. OBX.2 supplies a type name, the same type-to-plan table supplies the plan. This also corrects today's
the removed `obx_engine`, which sent CQ to f32 over the whole field (the units text counts as a bad token); the plan takes CQ component 1 only.

### 5.8 NA, MA and other variable-length arrays
Nominal component counts (NA 4, MA 4 or 6) do not describe real waveforms: the data has NA fields with 256+ values, `^` separating samples
and `~` the time steps of multiplexed channels. So a plan has two kinds of entry. **Stream** (`comp = 0`): every token at `~ ^ &` goes to one
engine; NM fields, NA, MA, NR use it, and the existing waveform fast paths are untouched. **Sliced**: an explicit (component, subcomponent)
list, used where non-numeric tokens sit between the numbers (SN: comparator, number, separator, number; CQ; MO; TS; CP; XCN dates).

## 6. Slicing a sliced plan

For a sliced plan the code must find components, which means finding delimiters. This is more work than a stream decode, but it runs only
for the composite fields a caller asks about, and the scan stops after the last needed component. The output is a stream of `(rep, entry, slice)` records
(`string_view` slices aligned with the plan entries) to a sink or a caller-sized buffer that reports overflow, so repeated fields such as
PV1.7 work; no nested array.

- **Method A (recommended): one forward pass with delimiter masks.** Per 32 or 64 bytes: compare for `^`, `&`, `~`, OR, one `movemask`;
  walk the set bits with `tzcnt` and `m & (m - 1)`; a small state tracks component, subcomponent, plan entry and repetition (`~` resets
  to the first entry). *Estimate* about 4 cycles per delimiter visited plus a few cycles per block: XCN.19 about 70-100 cycles (25-35 ns).
- **Method B: component-1 fast path.** CQ.1, MO.1, TS.1: no walk. First delimiter in the first 16/32 bytes of each repetition; the slice
  is the prefix. Cheaper than today's whole-field tokenize.
- **Method C: per-segment delimiter bitmap.** One bit per byte of the segment (about 8 words for PV1), built lazily when several
  composite fields of a segment are requested; select within each field's range. Only if a benchmark shows several plan fields per segment.
- Rejected: indexing component separators during `parse()` (slows every message, violates the "parser leaves values to callers" rule).
- BMI2 `pdep` can select the k-th set bit directly on AVX2 builds; the scalar fallback is the same state machine, which is also the
  test oracle (compared against a split-everything reference).

*Estimate* for an ADT message with about 5 XCN-sized parsed fields: 0.1-0.3 us on top of 2.4 us tokenize, and only when the caller
extracts them. Gate: a benchmark of `engine_plan` per field class (text, SI, TS, XCN with nested dates), router on >= 0.98.

## 7. Engines

Present (with adapters in `core/parse/dispatch/engines/include/hl7core/parse/dispatch/engines/*_engine.hpp`): `i16`, `i32` (signed; `decode_ints` also has unsigned 16/32 forms), `f32`,
`f64`, `dt` (int64 UTC epoch ns; DT and short DTM precisions accepted). `i64` is declared, not instantiated, until the owner approves.
`u16`/`u32` are variants of the integer engine. The owner has asked that completeness and function parity of i16, i32, u16, u32, float,
double and dt (kernel coverage, counters, sinks, optimizations) come first.

Candidates added to the plan:

| engine | for | notes |
|---|---|---|
| `dec` | (deferred) | exact scaled integer (mantissa + scale); **not approved** (decision 3, 2026-10-27): MO/CP amounts and PV1 charges use the double plan; `dec` stays reserved id 7, unbuilt |
| `tod` | TM | nanoseconds since midnight; no epoch meaning (open question 5) |
| `code` | ID, IS, CE/CWE coded values | text to `uint32_t` dictionary index through the pinned coding tables (REQ-038); the one non-numeric engine |
| `cmp` | SN | comparator enum (`<`, `>`, `=`, `<=` ...) plus the numbers |
| `date32` | DT | days since epoch, selectable only: `dt` stays the DT default because 3.3M DT fields in the data carry 14 digits, which `date32` would count bad |
| `b64` | ED/RP | base64 decode of encapsulated data; no evidence of it in the data seen |

Not proposed: a hash engine for identifiers (PHI, needs a keyed design), a boolean (`code` covers Y/N).
Engine ids are append-only and come from one generated file; `dec` keeps the id 7 the generator reserved, so U16/U32 take the following ids.
Adding any engine: one type implementing the concept, one `EngineList` entry, one row in the type-to-plan policy, the generic
conformance test, benchmark rows `engine/<name>/<regime>`.

## 8. Decisions recorded

- float32 default for OBX.5 NM/NA; int64 and double only by reviewed `value_rules`; int64 not built until approved.
- OBX.5 typed by OBX.2 through the common plan table.
- Per-version tables with bitmaps and rank; plans per type; entries `{comp, sub, engine}`; widths as in 5.4.
- Nested dates in XCN/XPN/XAD parsed by default. XTN and XON identifier NM components not parsed. CWE/CNE DTM components not parsed.
- Field 96-bit mask; the table generator asserts every width.
- Field/engine lookup stays out of `parse()`; extract wiring waits for S5 (`engine_for` is used only by the statistics tool until then).

## 9. Open questions

1. Segment-level "any parsed field" mask: keep or drop (5.4).
2. Whether XTN/XON should get a dedicated integer-component engine later.
3. TM: `tod` as a new engine or leave TM undecoded.
4. Widths of the value types: to be derived from the field lengths HAPI records (task 3 of the next planning round); the owner decides the bit widths.
5. Exponent forms in OBX.5; where `Err::value_too_wide` surfaces in `parse_batch` (earlier open questions 1 and 3).
6. HAPI source for 2.7.1 and 2.8.2.
7. Which engines among `dec`, `tod`, `code`, `cmp`, `date32`, `b64` are built in which order.
8. Rules and plans: **decided** that a `value_rules` entry references a whole plan (not an engine), so a CQ or SN field routed to `f64` keeps its slices.
9. Money in NM-typed fields is handled by the field override list (5.5); the exact list is policy to be reviewed with the widths report.

## 10. Risks and critical areas

- Slicing cost for late components (estimate only): measure before relying on it.
- Inline/ICF sensitivity of the hot paths: every step is checked against `tiny/*` and `number/*` rows.
- Popcount cost in scalar presets (no hardware POPCNT): check the scalar and sse2 builds.
- Generated-table drift between HAPI releases: drift test, documented refresh.
- Extending `TimeParser` to short forms must not slow the 14-digit fast path (verified unchanged in tests, timing gate pending).
