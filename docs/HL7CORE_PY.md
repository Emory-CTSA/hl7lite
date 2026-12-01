# hl7core Python binding (independent of hl7lite)

Status: H1 design draft (ISS-130), for owner review before any code. Trace: REQ-068 > ISS-130 (this doc), ISS-131 (H2,
C++), ISS-132 (H3, ABI 5 + Python), ISS-133 (H4, differential + `docs/HL7LITE_HL7CORE_DIVERGENCES.md`), ISS-135 (H6,
retire `hl7_core_path` / ABI 4 `Rows`), ISS-136 (leap second). Related: REQ-018 (no site literal in core), REQ-020 /
ISS-119 (time), REQ-021 (Emory profile parity), REQ-069 (ABI check). Plan: `.frugal/plans/rustling-forging-torvalds.md`
Part 3. Legacy columns and divergences D1-D8: `.frugal/plans/iss107-design.md`. Baseline interface: tag `hl7lite-v0.2.0`.

## 1. Goals and non-goals

Goals
- G1 Same shape of interface as hl7lite (message in -> typed records -> `to_row_dicts`; a file-level `read_hl7_file`
  for tests) but columnar first: numpy views over hl7core `RecordBatch`, row dicts only on request.
- G2 No hl7lite limitations: message kinds come from the site (`dispatch` + `kinds`), so any ORU service type
  (not only OBR-4 `182777000`/`196616`/`69121`) and ADT are handled with no code change; no site literal in the binding.
- G3 Two association outputs, never merged inside the binding, with no notion of run or stay: (1) `visit_to_bed`
  (time-stamped patient/bed observations); (2) `bed_to_observation` (bed-centric rows: vitals/numeric, alarm, waveform and
  site-defined kinds; bed identity, no patient columns). ADT yields
  `adt_event` rows and `visit_to_bed` observations. Stays are derived later by joining (1) with (2) on time.
- G4 Times: site zone and DST rules (docs/PROFILES.md: gap forward, fold first occurrence then stateful walk-back,
  `tz` required for sites); int64 UTC epoch ns in memory and output; strings only on explicit formatting.
- G5 Threading per docs/DESIGN.md: `Site` shared and immutable; `Session` (message, resolver, time stream, builders,
  batches) per thread. The binding holds the GIL (open question Q27); on a free-threaded CPython (3.14t) it runs without one
  (ISS-547; section 2, Threads).
Non-goals
- Parquet writers, HL7 file reading, `convert_msg_to_json`, legacy parquet layouts: only in `hl7core_testing`. Seeded synthetic batches (`hl7core_testing.fixture_batch`, extension `hl7core._testing`, built with the tests, not installed; ISS-182) are test support too; `hl7core.fixture_batch` and C `hl7c_fixture_batch` are gone from the library and the ABI.
- Bit-for-bit hl7lite output. Every difference is listed (section 7 decisions, then the divergence register) for the owner.
- Patient-centric kinds (lab/orders/diagnoses) beyond the reserved slot; consolidating observations into stays/runs; persistence (caller's job).
- Replacing ABI 4 `Rows` before the new interface is accepted (H6 deprecates it, not removes it).
- History: `hl7core.Rows` (ABI 4) was deprecated in H6 (ISS-135) and removed at ABI 6 (R3, ISS-208) with `hl7c_rows_*` and
  `LegacyRowBuilder` (docs/ABI_CHANGES.md); use `hl7core.Session`.

## 2. Python API

```python
import hl7core as hc

prof = hc.load_site(path_or_json)          # str path, PathLike, JSON text or dict -> Site (immutable, shareable)
prof.name; prof.zone; prof.kinds()             # [KindInfo(name, output, family)], family in bed|adt|patient
# prof.recipe: no such call exists (planned, never built); recipe results are columns (bed_id, patient_id, ...)

s = hc.Session(prof, *, kinds=None, visit_to_bed=True, adt=True)   # per thread; kinds=None -> all bed kinds
s = hc.Session(prof, max_message_bytes=N)      # ISS-450: a longer message -> errors.too_large + one message_error row, before any
                                               # parse; N a positive int; None (default): the site's options.max_message_bytes (absent: no limit)
s.add(message: str | bytes | buffer) -> Outcome         # Outcome(kind: str, error: str | None, rows: int, control_id: str)
s.add_many(messages: Iterable[str | bytes]) -> Report
s.add_list(messages, source_offsets=None, *, base=0) -> Outcomes   # one C++ loop; whole-file text: hl7core_testing.add_buffer(s, buf, split=...) (ISS-409: Session.add_buffer removed at ABI 8)
s.reset_stream()                               # new DST fold stream (a new file); a Session starts with none; the fold state outlives take() (only reset_stream() ends it)
out = s.take()                                 # Outputs; the Session starts new batches (the DST fold stream continues)
s.report() -> Report; s.reset_report()

out.bed: dict[str, Batch]                      # by site kind name: "vitals", "alarm", "waveform", site kinds
out.adt_events: Batch                          # adt_event (.kind "adt_event"; each row's site kind in its `kind` column, ISS-445)
out.visit_to_bed: Batch                      # patient/bed observations, one row each, nothing merged (section 3.7)
out.bed_to_observation: dict[str, Batch]       # = out.bed viewed as association rows (section 3.8); same objects, no copy
out.message_unrouted: Batch                    # unknown dispatch, one row per message, whole text (section 3.10, DV-22)
out.message_error: Batch                       # rejected message (utf8, parse, multiple_msh, missing_pid), whole text

# no join in the binding API: patients meet beds in the user's query (section 4); a reference join lives in hl7core_testing
hc.format_time(ns: np.ndarray | int, prof, style="iso" | "hl7", zone="site" | "utc") -> np.ndarray[str]
# ISS-556: format_time formats in core (hl7c_format_time, the site zone's own rules; null -> None); Python no longer uses zoneinfo

# one-message convenience mirroring hl7_data_factory(...).to_row_dicts(); built on a throwaway Session
rec = hc.parse_message(prof, text, stream: hc.Session | None = None)   # MessageRecords(kind, error, batches)
rec.to_row_dicts(time="ns" | "datetime64" | "iso") -> list[dict]; rec.visit_to_bed() -> list[dict]

# parse-only pass, no Session and no rows (ISS-157): one C++ loop, counts aggregated over the call.
# ISS-184: benchmark / diagnostic hooks, NOT in the main module: `import hl7core_bench as hb` (the hl7core._bench extension,
# built with the tests, the bench runner or the Python option; not installed: ImportError without it)
hb.scan(messages: Sequence[str | bytes], mode="tokenize" | "extract" | "tokenize-pure") -> ScanCounts
hb.scan_buffer(buf: bytes | str, mode="tokenize", *, split="auto") -> ScanCounts   # split as hl7core_testing.split_buffer (auto | blank | mllp | msh)
hb.scan_one(message: str | bytes, mode="tokenize") -> tuple   # ISS-166: one message, the per-message entry point
# scan_one returns the ScanCounts fields as a plain tuple (messages, errors, segments, obx, values, numbers, sink): same C
# call as scan([m], mode) without the sequence/vector setup and the NamedTuple (hb.ScanCounts._make(t) if wanted).
# No call ever requires grouping: scan_one, scan(list of 1) and Session.add are all valid per-message calls.
# ScanCounts(messages, errors, segments, obx, values, numbers, sink): errors = messages that do not parse (counted in
# nothing else); values = 1 + the '~'/'^' bytes of each non-empty OBX-5; extract also decodes the OBX-5 numbers of OBX-2
# NM/NA (float32; numbers = their count, sink = their sum plus the sizes of other OBX-5 repetitions and PID/PV1/OBR fields)
# ISS-180: `tokenize-pure` (HL7C_SCAN_TOKENIZE_PURE = 2 of eval/benches/c/include/hl7core/eval/benches/c/scan_c.h) parses and counts messages, errors and
# segments only; obx = values = numbers = sink = 0 (no value work). Feature-detect: `"tokenize-pure" in hb.SCAN_MODES` (absent on an older build).
```

**Per-call overhead and the streaming flush policy (ISS-166).** Every call crosses the binding once; the C++ work per
message is the same at any group size, so a call costs `work x messages + overhead`. Smoke numbers (hl7core-py `tokenize`
of `eval/benches/corpus/adt.hl7`, one core, shared dev machine, not ledger rows; `run_bench.py --group-size 1 8 64 512 --no-ledger
--out REPORT` then `python eval/benches/group_report.py REPORT` gives the table and the fit `ns/msg = work + overhead / group`):
tight loop `hb.scan([m])` ~2.0 us/msg, `hb.scan_one(m)` ~1.2 us/msg; through the bench loop (timer pair, result
unpacking) group 1 (`scan_one`) 2.2 us/msg (p50 1.75 us per message), group 8 1.23, group 64 0.96, group 512 0.88 us/msg:
fitted per-call overhead ~1.2 us in Python, work ~0.9 us/msg. The C++ runner has no binding: its per-call cost is the
clock pair (tens of ns), so its group 1 and group 512 differ by under about 10 % on adt. The two shapes:

| call shape | when | per-call cost | latency a message waits |
|---|---|---|---|
| per message (`scan_one`, `Session.add`) | interactive / low-rate feeds, tail latency matters | ~1.2 us overhead per message | none beyond its own parse |
| group of N (`scan`, `Session.add_list`) | bulk files, backfill | overhead / N | up to the time to collect N messages |

Throughput is within ~10 % of its N = 512 value by N = 64; beyond that only memory and waiting time grow. Recommended policy for a
streaming consumer (MLLP socket, queue): **flush by count OR age**, whichever comes first:
- `max_count` = 64 messages (never above 512, the `Session.take()` interval the benchmarks use for bounded memory);
- `max_age` = a latency budget chosen by the caller, for example 50 ms: when the oldest pending message is that old, flush
  whatever is pending (even one message, via `scan_one`/`add`); a quiet feed therefore never waits for a full group;
- flush on shutdown and on a connection idle timeout; keep the policy in the caller: the binding takes lists and single
  messages and never buffers on its own;
- a rejected message is a per-message outcome (`errors`, `Outcome.error`): a group never fails as a whole.
Group size affects only throughput and latency, never the counts or rows (eval/benches/tests/test_bench_group.py).

**Cost of `add` + `take()` by batch size (ISS-183, task `full-take`).** The numbers above cover tokenize/extract only. The
`full-take` sweep (`run_bench.py --group-size 1 8 64 512 --task full-take --contestants hl7core-py hl7core --no-ledger
--out REPORT`, then `python eval/benches/group_report.py REPORT`) times `Session.add` per message and one `take()` (every column
buffer touched) per N messages, over the synthetic classes of `eval/benches/corpus`. Smoke run, shared noisy dev machine, one
thread, budget 1 s, NOT ledger rows; the idle pinned-core numbers come with the owner's Q6 run. Fit `ns/msg = work + take/N`:

| class | py us/msg at N=1 / 8 / 64 / 512 | py fitted per-take overhead | C++ us/msg at N=1 / 8 / 64 / 512 | C++ per-take overhead |
|---|---|---|---|---|
| vitals | 521 / 111 / 57 / 73 | ~460 us | 75 / 49 / 51 / 48 | ~27 us |
| alarm | 450 / 104 / 23 / 17 | ~430 us | 34 / 18 / 16 / 16 | ~18 us |
| lab | 450 / 94 / 36 / 20 | ~420 us | 36 / 20 / 19 / 17 | ~18 us |
| adt | 447 / 61 / 11 / 7.7 | ~440 us | 25 / 5.1 / 3.3 / 3.1 | ~22 us |
| waveform | 608 / 179 / 139 / 145 | ~470 us | 127 / 102 / 120 / 139 | ~3 us (noise) |

Reading it: a `take()` has a fixed cost of roughly 0.4-0.5 ms from Python (building and touching every column buffer: a
few hundred numpy views; the bench's touch loop is part of it, a sink that reads fewer columns pays less) and about
20 us in C++. At N = 1 that fixed cost is the whole price of a message (0.45 ms, ~2 k msg/s from Python); it is under 10 %
of a message's cost from N = 64 for the small classes (adt, alarm, lab) and is amortized below noise at 512. Vitals and
waveform messages carry thousands of values, so their per-message work (tens to 130 us) already dominates at N = 8 and the
batch size matters little beyond N = 8; at N = 512 their throughput does not improve (memory growth: the per-take work
scales with the rows built, p99 per take is 40 ms for waveform) and can fall.

Recommended flush policy (the ISS-166 rule, with the numbers behind it): flush when **64 messages are pending or the oldest
is `max_age` old**, whichever comes first.
- Count 64 (never above 512): from Python the per-take cost is then ~7 us per message; going to 512 gains little and the
  batch waits 8x longer. With waveform-heavy or vitals-heavy feeds 8-64 is enough.
- Age is the real knob for latency: choose `max_age` from the consumer, for example 50-100 ms for dashboards and
  databases. A quiet feed flushes a few messages per take and pays about 0.45 ms (Python) per take, which is nothing at
  that rate. Do not set `max_age` below ~1 ms in Python: the per-take cost alone would then use half the core.
- A per-message path (`add`, `take()` immediately: N = 1) is for latency-bound consumers, such as alarm routing, where a
  message must be acted on as soon as it is parsed. It costs ~0.45 ms per message from Python (~2 k msg/s per core, p99
  ~0.5-1.2 ms per message) and 20-75 us in C++ (13-40 k msg/s). If the feed is faster than that, route alarms through a
  per-message path and everything else through the 64/age policy, or call the C++ API directly.

What the numbers do and do not show: relative cost of take() by batch size and class, and the order of magnitude of
the fixed per-take cost, on one noisy shared machine (single run, smoke budget; the fit rests on four sizes, and the
C++ waveform overhead is within noise). They do not show absolute throughput (the Q6 pinned-core run does), the cost
of a real sink (the bench only sums column sizes and a last byte), allocations per take (not measured), multi-thread
behavior, or the cost split between `take()` and the Python touch loop. Group size changes cost only: the counts and
checks of every N are identical (eval/benches/tests/test_bench_group.py).

Batch (extends the current `_core.Batch`): `.kind`, `.rows`, `.columns` (names), `.schema` (name, type, nullable),
`column(name) -> np.ndarray` (zero-copy view tied to the batch's lifetime; timestamps int64 ns, nulls masked by
`validity(name) -> np.ndarray[bool]`), `strings(name) -> np.ndarray[object]`, `list_column(name) -> (offsets, values)`,
`to_row_dicts(time="ns")` (None for null), `to_pandas()` / `to_arrow()` when pandas / pyarrow are importable.
Text decodes (`strings(..., text=True)`, `ParsePlanExtractor.dictionary_text`) replace invalid UTF-8 bytes with U+FFFD instead of raising
(ISS-467); the exact bytes stay available with `text=False`.
`Session` calls made from inside `add` / `add_list` (e.g. a logging handler on the `hl7core` logger) raise `RuntimeError` (ISS-463).

Bulk field selection over extras: no product API (ISS-241 removed `Batch.extras_table` and `HAS_EXTRAS_TABLE`). With a generic
`ParsePlanExtractor` that stores everything in an extras column (`set_extras(0)`, `store_rows`/`store_message`), read the entries back with
`strings`/`data` of the extras children; the benchmark's pivot is `hl7core_bench.segment_field_table` below.
- Benchmark-side wrappers (ISS-193; not product API, in the extension `hl7core_bench`, built with the tests/bench runner and never installed; flags
  `hl7core_bench.HAS_EXTRAS_NUMBERS` / `HAS_EXTRAS_EPOCH`): thin wrappers over core, with no rule or parser of their own.
  `hl7core_bench.segment_field_table(batch, col, segment, fields=None, row=-1) -> (set_ids int32[R], fields int32[F], columns list[F] of
  list[R] of str)` (ISS-241, formerly `Batch.extras_table`; flag `HAS_SEGMENT_FIELD_TABLE`): the entries of `segment` pivoted to one row
  per segment instance (`set_id` ascending) and one column per requested field number, `""` where the instance has no non-empty entry
  (extras hold only non-empty fields). `fields=None` takes every field present; with `fields`, only instances that have one of them get
  a row. `row` limits it to one batch row (one message). Example: `ids, _, (obx3, obx5) = hb.segment_field_table(b, 0, "OBX", (3, 5))`.
  `hl7core_bench.extras_numbers(batch, col, segment, field, comp="^", rep="~", row=-1) -> (values float64[P], tokens int)` runs core's
  `decode_numbers_f64` (the f64 engine) over every entry of the field as an OBX-5 text; `values` are the parsed numbers in order, `tokens`
  counts every token including empty ones. Exponent and out-of-range handling is the engine's (off its hot path), not a benchmark rule.
  `hl7core_bench.extras_epoch_ns(batch, col, segment, field, row=-1) -> (set_ids int32[N], epoch_ns int64[N], status uint8[N])` runs core's
  `TimeParser` (no tz block: offset-less text is UTC) over each entry; `status` 1 parsed, 0 error (value 0; includes instants beyond int64
  ns). For a site-aware (DST, site time zone) decode use `Session`.
Use: waveform/vitals OBX-5 sample streams into numpy without a Python object per token; picking MSH/PID/PV1 fields of a message.

Columnar access (ISS-156): the numpy views (`column`, `validity`, `list_column`) are the primary interface. `to_arrow()`
is zero-copy over the same buffers (`large_string` / `large_binary` / `large_list`; only bool columns are
built by a copy) and the arrays keep the batch alive, so they stay valid after the next `take()`; `to_arrow(copy=True)` is
the same values cast to string/binary (lists stay large_list), with its own copy of every buffer (owner Q3). `Outputs.to_arrow()` and `Session.take_arrow()` return `{kind: pa.Table}`
(bed kinds, `adt_events`, `visit_to_bed`, `message_unrouted`, `message_error`).

View lifetime (ISS-390, fixes ISS-393): every `data()` / `validity()` / `offsets()` array (and a `to_arrow()` table built on them) keeps
its Batch alive and counts as a live view (`Batch.exports`). `ParsePlanExtractor.store_message` / `store_rows` / `store_outputs` into a
batch with live views raise `BufferError` (the `bytearray` rule): drop the views, or store into a new batch. Copies (`strings()`,
`.copy()`, `to_arrow(copy=True)` once built) do not count.

Message input (ISS-390): wherever a message or buffer is taken (`Session.add` / `add_list`, `store_*`, `hl7core_bench`, `hl7core_testing`):
`str` (its UTF-8), `bytes`, or any C-contiguous buffer (`memoryview`, `bytearray`, `mmap`), all without a copy; a buffer stays exported
for the call only.

Message (ISS-433, REQ-077): `hc.Message(data, *, escape_scan=True)` parses one message (input as above; BOM / one MLLP frame stripped) and
holds `data` (a buffer stays exported, so a `bytearray` cannot be resized) until `parse(data, *, escape_scan=True)` re-parses on the same
handle or it is freed. `len(m)` segments; `segment_name(i)` (IndexError when out of range), `segment_names()`; `find_segment(name, start=0)`
(-1: none); `field_count(i)` (0 out of range); `get(segment, field, repetition=0, component=0, subcomponent=0)` the raw text as `bytes`
(a copy, no unescaping), `None` when absent, `b""` when present and empty; `span(...)` the same position as `(start, end)` byte offsets
into `data` (its UTF-8 bytes for a `str`). Positions are HL7's, 1-based, 0 = the whole at that level (field 0 = the segment); a segment
out of range is absent; a negative position is `ValueError`. `repetition=0` is not split, so a component then crosses repetitions:
on field `a^b~c^d`, `get(seg, N, 0, 2)` = `b~c` and `get(seg, N, 1, 2)` = `b`, while a profile or binding source `SEG-N.2`
(`docs/PROFILES.md`, Kinds) means component 2 of the first repetition = `b`. An unparsable message raises `hc.MessageError`: `.name` one of
`empty`, `not_msh`, `msh_too_short`, `bad_separators`, `too_large`, `.code` its int (`hl7c_message_error`, ISS-472). A failed `parse` leaves
the Message empty, holding neither the old nor the new `data` (as `hl7c_message_parse`, ISS-473). `escape_scan=False` skips the escape and repetition scans.

Validator (REQ-076, DES-058): `hc.Validator().validate(message, max_issues=0) -> hc.ValidationReport` checks a parsed `Message` against
the built-in field rules. `report.errors`, `report.warnings` (issue counts by severity), `report.counts` (`{code name: n}`, nonzero
only; `unknown_version` .. `bad_cq`), `report.issues` (the first `max_issues` as `(segment, field, code_name, offset)`, message order,
`offset` into the `Message` data) and `report.truncated` (more issues than `max_issues`). `max_issues` is capped at 2^20 (the issue list is allocated up front, a fixed memory budget of
about 16-24 MiB): a larger value is clamped and warns once (`hc.Hl7CoreWarning`, naming the requested and the capped value); counts stay
exact. One `Validator` is immutable.

`ParsePlanExtractor.set_extras(None)` (ISS-405): no extras column; every batch column must then be covered by an item (else
`ValueError`), and undecoded parts are counted, not stored. Never calling `set_extras` is an error at the first store.

Build (ISS-390): the modules are nanobind (`NB_STATIC`, `NOMINSIZE`); on CPython >= 3.12 one abi3 wheel (`cp312-abi3`,
`hl7core/_core.abi3.so`); older Pythons get version-specific builds. `-DHL7CORE_PY_STABLE_ABI=OFF` builds version-specific modules on
any Python. Release (ISS-486): per-version wheels for CPython 3.12, 3.13 and 3.14 (`cpXY-cpXY`; abi3 is 4-7% slower on takes) plus
one `cp312-abi3` wheel as the fallback for newer Pythons; pip prefers the exact-version wheel. The per-version run is
`cibuildwheel` with `[tool.cibuildwheel]` of `bindings/python/pyproject.toml` (`wheel.py-api=""`, `HL7CORE_PY_STABLE_ABI=OFF`); the abi3
wheel is the pyproject default, built once on CPython 3.12 (`pip wheel bindings/python`). The packaging test builds both tags on the
running Python (only 3.12 was verified here). The GIL is never released. Free-threaded CPython (ISS-547): every module is built
`FREE_THREADED`, so importing hl7core (and `hl7core.store`) on `python3.14t` keeps the GIL disabled (`sys._is_gil_enabled()` False).
abi3 does not exist for free-threaded builds before 3.15 (`abi3t`, PEP 803), so a configure on a free-threaded interpreter builds
version-specific modules (`_core.cpython-314t-*.so`) whatever `HL7CORE_PY_STABLE_ABI` says, and scikit-build-core ignores
`wheel.py-api` there. Release: one `cp314-cp314t` wheel next to the per-version wheels (`[tool.cibuildwheel]` builds `cp314t-*`);
`pip wheel bindings/python` on 3.14t makes it locally. `cp315t` / `abi3t` wait for CPython 3.15.

Threads (ISS-547; REQ-033). The same rules hold with and without the GIL; on a free-threaded CPython separate objects run truly in
parallel.
- One `Session`, `ParsePlanExtractor` or `Message` per thread (or stream). Sharing one across threads is not supported unless the
  caller serializes the calls with its own lock. Without a lock nothing is corrupted: a `Session` or `ParsePlanExtractor` call that
  meets another thread's call on the same object raises `RuntimeError` ("... is busy ..."; the call did nothing), as a re-entry
  from a logging handler always did (ISS-463); `Message` calls on one object are serialized (a `parse` never frees the input
  under another thread's `get`/`span`). The order of calls from several threads is then arbitrary, so the rows are too.
- Shared-safe: a `Site` after `load_site` (immutable; any number of sessions and extractors on any threads); a `Validator`
  (immutable; `validate` locks the `Message` it reads); the batches of `take()` and the `Records`/`Outputs` around them (read-only:
  rows, `to_row_dicts`, views, `to_arrow` from any threads at once; drop them on any thread); a store object
  (`hl7core.store.DuckDBStore`/`SQLiteStore`): one store serves the sessions of several threads (one feed each; the C store locks
  each call, a checkpoint in progress is kept per thread), and `close()` is refused while any session on any thread has it
  attached.
- A `Batch` you store into (`ParsePlanExtractor.store_*`): one thread stores at a time; a store meeting a live view or read of the
  batch, or another store into it, raises `BufferError` (the bytearray rule, now atomic), and a view or read meeting a store raises
  `BufferError` too.
- Module-level state is built once at import and only read after (name tables from the ABI, the type enum); the one mutable cache,
  `session._ADD_TEXT` (warning text per counts tuple), is a dict whose racing inserts write the same value.
- The benchmark and test extensions (`hl7core._bench`, `hl7core._testing`) are single-thread tools; `EqExtract.run` is serialized
  per object.

Report (dict-like, cumulative until `reset_report`): `messages`, `rows[kind]`, `errors[code]` (`parse`, `utf8`,
`multiple_msh`, `missing_pid` (an ADT message without PID: rejected), `missing_segment`, `unknown_kind`, `delayed_kind`, `recipe`, `shape`, `no_period`, `period_unit`, `skipped_obx` (waveform OBR, section 3.5), `duplicate_segment` (a repeated MSH, PID, PV1 or EVN whose values are not
extracted, per segment; an ADT^A17 swap gives an adt_event and a visit_to_bed row per PID/PV1 pair, ISS-439), `mrg_ignored`
(an MRG of an ADT message: A34/A40 merges are not applied, per segment), `adt_chain_limit` (a reject: an ID or bed text whose
ADT-state hash chain passes the probe bound, i.e. crafted collisions; the message is rolled back, one message_error row; ISS-523), ...), `time[err]` (`bad_time`, `bad_offset`,
`too_short`, `gap_shifted`, `fold_second`, `fold_out_of_order`, `fold_ambiguous`, `fold_delay_not_learned`, `fold_end_before_start`, `fold_unresolved`; ISS-269, docs/DESIGN.md: nonzero keys only; counted once per message at its successful end, a rejected or rolled-back message counts nothing, the end check runs only for a message that resolved a fold cell, and scans first if an open fold cell would trigger the scan, so a message stored in several calls is checked once with its final values; on an extractor's own stream `decode_time` counts a message only after a store call has counted it, a message decoded but never stored adds only `fold_second` and `fold_unresolved`), `numbers` (`rounded`, `too_wide`, `bad`, `empty`, `first_too_wide_index`, `first_too_wide_pos`: the first too_wide value's message ordinal since `reset_report` and its field's byte offset in that message, -1 when none; ISS-223), `visit_to_bed` (`obs`,
`null_time`: kept and counted; `dropped_no_pid`: an observation whose own source gives no patient id, not stored (DV-12,
ISS-145); `pid_conflict`: PID-3 and the OBX mrn both present and different, both kept (DV-11); `null_pid`: always 0).
Per-message problems are values (Outcome/Report), never exceptions. `add()` (that message), and `add_many()`, `add_list()` (once per call)
issue at most one `hc.Hl7CoreWarning(UserWarning)` with the nonzero counts of that call: `dropped_no_pid`, `pid_conflict`,
`no_period`, `unknown` (`unknown_kind`), `errors` (rejected messages), `ed_value` / `rp_value` (OBX values whose OBX-2 is ED or
RP: base64 / reference data is not decoded, the value is stored as text as before; report `errors.ed_value` / `errors.rp_value`,
ISS-570), e.g. `hl7core add_list: dropped_no_pid=2, unknown=1`;
`take()` does not warn (ISS-242; per-message counts are `Outcome.warnings` / `Outcomes.warnings`).
Errors: `hc.Error(ValueError)`; `hc.SiteError(Error)` with `.code` / `.path` (load and validation, incl. a
profile without `kinds` for a dispatched kind); `hc.MessageError(Error)` from `parse_message(..., strict=True)` and from `Message`, with `.name` (the error name), `.code` (its HL7C int: the session error
code, resp. the parse error code) and `.control_id`;
ABI mismatch is `ImportError` at import (REQ-069).

Fold debug (ISS-269): `logging.getLogger("hl7core")` at `DEBUG` gets one line per counted fold anomaly
(`hl7core: fold_ambiguous message 7 MSH[1]-7 (rule 3)`): the message ordinal and the field, never a time value, MSH-10 or sender
(docs/DESIGN.md). The binding installs a sink on `hl7c_session_set_debug_log` / `hl7c_parse_plan_extractor_set_debug_log`, no environment
variable; the sink is installed on every `Session` and `ParsePlanExtractor`, so setting the logger to `DEBUG` at any time turns the lines on
(the lines are formatted only for an anomaly, which is rare). The extractor's counters are `report()["time"]` too (nonzero keys
only), now that `hl7c_parse_plan_extractor_counter` reports `time.*`.

Site: `dispatch` keeps its rule form; three additions replace hl7lite's hard-coded factory and `Signal` names.

```yaml
dispatch:                                    # per OBR for OBR.* rules (Q19), per message for MSH.* rules
  - {id: adt,      field: MSH.9, when: {c1: ADT},         kind: adt}
  - {id: vitals,   field: OBR.4, when: {c1: "182777000"}, kind: vitals,   requires: {field: MSH.9, when: {c1: ORU}}}
  - {id: alarm,    field: OBR.4, when: {c1: "196616"},    kind: alarm,    requires: {field: MSH.9, when: {c1: ORU}}}
  - {id: waveform, field: OBR.4, when: {c1: "69121"},     kind: waveform, requires: {field: MSH.9, when: {c1: ORU}}}
  - {id: unknown,  field: MSH.9, kind: unknown}
kinds:                                       # new top-level key: message kind name -> record and its options
  adt:      {record: adt_event, map: header}
  vitals:   {record: numeric_sample, rows: per_obx, map: [header, obx_codes],
             channel_type: {table: channel_to_type, default: other}}
  alarm:    {record: alarm, rows: per_obx, map: header, channel_type: {table: channel_to_type, default: other}}
  waveform: {record: waveform_segment, rows: per_sample_obx, map: header, sample_value_type: NA,
             sample_period: {name_contains: TIME_PD_SAMP, unit: ms}, channel_type: {table: channel_to_type, default: other_waveform}}
  lab:      {record: lab_result, family: patient}     # reserved: counted delayed_kind, no rows
```
- `requires` (optional): a second predicate on another field (restores hl7lite's MSH-9 ORU guard, Q20).
- `kinds.<k>.record` (`output` until ABI 6, R22) names a record; `rows`, `map` (`header`: PID/PV1 at MSH-7; `obx_codes`: vendor OBX patient
  codes at OBR-7), `channel_type` (a site table), `sample_*` replace `LegacyOptions` and `hl7_waveform.channel_to_type`.
  A site adds a service type with one `dispatch` rule (+ a `kinds` entry if it needs new options); no code change.
- Where the codes move: the three OBR-4 codes are IHE PCD-01 / IEEE 11073 / SNOMED standard codes, not Emory literals:
  rules + `kinds` go to a new layer `profiles/vendors/ihe_pcd.yaml` that `profiles/sites/emory.yaml` extends (its own
  `dispatch` block is removed); `channel_to_type` becomes a table in `profiles/sites/emory_tables.yaml`, generated by
  `tools/convert_emory.py` from `hl7lite-v0.2.0:hl7lite/hl7_waveform.py`; the sample-period marker stays in `kinds`.
  `emory.profile.json` is recompiled; recipe goldens unchanged (REQ-021).

## 3. Columns

Types: `ts` = timestamp_ns int64 UTC (nullable via validity), `str` = string, `?` = nullable.

Record naming (ABI 6, R18/R22; docs/GLOSSARY.md): the records are `adt_event` 0, `alarm` 1, `numeric_sample` 2,
`waveform_segment` 3, `visit_to_bed` 4 (`patient_to_bed` until ABI 8), `message_error` 5, `message_unrouted` 6 (ids by column group, then name). Renamed:
`patient_adt_event` -> `adt_event`, `bed_alarm` -> `alarm`, `bed_numeric_sample` -> `numeric_sample`, `bed_waveform_segment` ->
`waveform_segment`; the five legacy records of those names (ids 0..4 until ABI 5, with `lab_result`) are gone. A profile kind
names its record with `kinds.<k>.record` (was `output`), so the profile name and the record name are now the same string.
"Kind" is the site's message kind; the Python batch class is `Records`.

Schema after ISS-144 (record_version 2 of every bed kind, except adt_event (4: ISS-445 kind column, ISS-475 MRG columns; 5: ISS-507 the visit ID rule), visit_to_bed (3, ISS-476 change columns; 4, ISS-506 `start_time_ns`, `prior_visit_id`) and numeric_sample (3, ISS-442 notes column); docs/HL7CORE_REVIEW.md section (c)). `W` = the whole field (all
repetitions, escapes untouched, one string); no bed kind has positional `extras`; "" and HL7 `""` are null in every nullable
string column (O-8). The site name is batch metadata (`Outputs.site`), not a column.
3.1 `bed_common` (replaces `common` for bed kinds and adt_event): `msg_time_ns ts?` MSH-7; `msg_tz_offset_min int16?`;
`control_id str` MSH-10; `seq int32` row ordinal in message; `hl7_type str` MSH-9 W (dispatch reads c1/c2); `sending_app str?`
MSH-3 W; `sending_facility str?` MSH-4 W; `processing_id str?` MSH-11 c1; `msg_profile str?` MSH-21 W (DV-13); `hospital str?`,
`bed_unit str?`, `bed_id str?` PV1-3 via `pv1_3` (Q12); `bed_raw str?` PV1-3 W; `source_offset int64`, `source_length int32`.
3.2 `patient_common` (visit_to_bed and future patient kinds): `patient_id str?` PID-3 recipe `pid_3`; `patient_id_raw str?` PID-3 W;
`visit_id str?` the visit ID rule (ISS-507): the first of the site's `options.visit_id_sources` the message sends, default PV1-19,
then PID-18 recipe (docs/PROFILES.md; the same rule as adt_event's); candidates `visit_id_pid18 str?`, `visit_id_pv119 str?`; `patient_name str?`
PID-5 W; `given_name str?`, `family_name str?`, `middle_initial str?` PID-5 recipe (Q29); `patient_class str?` PV1-2.
3.3 `numeric_sample` (vitals; one row per OBX, Q15): bed_common + `src str?` OBR-21; `service str?` OBR-4 W; `service_code str?`
OBR-4 c1 (dispatch key); `obr_start_ns ts?` OBR-7; `obr_end_ns ts?` OBR-8 (empty = OBR-7); `obx_time_ns ts?` OBX-14; `obx_id str?`
OBX-3 W, `obx_subid str?` OBX-4 W, `obx_instance_id str?` OBX-21 W (DV-16); `channel str?` OBX-3 recipe `obx_3`; `channel_type str?`
profile table; `value_type str?` OBX-2; `unit str?` OBX-6 W; `ref_range str?` OBX-7 W; `abnormal_flag str?` OBX-8 W; `status str?`
OBX-11 W; `obx_seg int32` 0-based segment index of the OBX in the message; `value float32?` OBX-5 first number (empty OBX-5 ->
null); `value_text str?` OBX-5 W when the value is null, inexact or OBX-5 has more than one token (Q17, DV-19); `notes str?` the
NTE-3 W of the NTE segments right after the OBX that have text, joined by a newline, null when none (record_version 3, ISS-442).
3.4 `alarm`: numeric_sample columns minus `value` and `notes`; `value_text str?` = OBX-5 W (the alarm text) whenever non-empty.
3.5 `waveform_segment` (one row per sample OBX, Q16): numeric_sample columns minus `value`/`value_text`/`notes`, plus
`sample_period_ms float32?` (OBX-5 of a period OBX in ms by its OBX-6 unit ms/s/us/Hz; it applies to the sample OBX since the previous
period OBX; samples after the last one: null, `errors.no_period`; unknown unit: null, `errors.period_unit`; other OBX skipped, `errors.skipped_obx`;
ISS-143); `samples list<float32>` (non-numeric -> NaN); `samples_text str?` OBX-5 W when a token is non-numeric or inexact.
3.6 `adt_event` (a faithful log of the ADT messages, REQ-078; one row per PID/PV1 pair, one per EVN without a pair, ISS-474):
bed_common + `event_code str` (MSH-9 c2, else the row's EVN-1; Q22, DV-24); `event_time_ns ts?` the row's EVN-2;
`event_tz_offset_min int16?`; `patient_id str?`, `visit_id str?` + `visit_id_pid18`, `visit_id_pv119` (event keys, as sent;
`visit_id` by the visit ID rule of 3.2, record_version 5, ISS-507); `prior_hospital`, `prior_bed_unit`,
`prior_bed_id str?` PV1-6 via `pv1_3` (Q23); `prior_bed_raw str?` PV1-6 W; `kind str` the site message kind of the row (record_version
3, ISS-445: a site with several adt-family kinds labels each row with its own; `Outputs.adt_events.kind` is the record name
`adt_event`, and `MessageRecords.to_row_dicts` takes `kind` from this column). Record_version 4 (ISS-475) appends the pair's MRG:
`mrg_patient_id str?` MRG-1 via `pid_3` (the key a merge uses), `mrg_patient_id_raw` MRG-1 W, `mrg_alt_patient_id` MRG-2 W,
`mrg_account` MRG-3 W, `mrg_ext_patient_id` MRG-4 W, `mrg_visit` MRG-5 W, `mrg_alt_visit` MRG-6 W, `mrg_name` MRG-7 W (all `str?`);
`alt_visit_id str?` PV1-50 W; `evn_seq int32` the ordinal of the row's EVN in the message (0 with one EVN or none); `seq` is the
row's ordinal in the message. Pairing (REQ-081, REQ-082): a PID opens a pair; an MRG and a PV1 join the open pair (before any PID:
the first pair); a second PV1 opens a new pair with the same PID; each pair reads only its own segments (an A17 is two pairs). A
repeated MSH (where the site keeps the message) and a pair's second MRG count `errors.duplicate_segment`; a pair without PV1
`errors.missing_segment` when its event's structure has a PV1 (not A30, A34-A36, A43, A44, A46-A49).
3.7 `visit_to_bed` (association 1; one row per change of the visit-to-bed mapping; record_version 4, ABI 9: renamed from
`patient_to_bed`, ISS-476, ISS-506, REQ-079): patient_common + `hospital`,
`bed_unit`, `bed_id str?` (the bed keys); `bed_raw str?` PV1-3 W; `time_ns ts?` (MSH-7, or OBR-7 for OBX codes;
null kept, validity mask, Q34); `source uint8` (0 ADT message, 1 PID in a bed-centric message, 2 OBX vendor patient code);
`control_id str`, `seq int32` (message id, row ordinal); `source_offset int64` (the message key, joins to the other kinds); `event_code str?`
(ADT rows: as 3.6; null on bed messages, F11); `patient_id_pid str?`, `patient_id_obx str?` (both candidates of the
message on every row, like `visit_id_pid18`/`visit_id_pv119`/`patient_id_raw`/`patient_name`; `patient_id` = this row's source
value, after merges the surviving id, Q9); `visit_id` the stay's visit (the visit ID rule, section 3.2; after merges the surviving
ID; null for a stay with no visit ID, a placeholder); `change uint8` (0 start, 1 move, 2 end, 3 merge, 4 end inferred);
`prior_patient_id str?` (merge rows: the identifier the mapping came from; a stay of the survivor whose surviving ID a merge
changed: the ID its earlier rows carried, ISS-526); `prior_bed_raw str?` (move and end rows: the bed left);
`start_time_ns ts?` (closing rows, change 2 and 4: the `time_ns` of the start or move row that opened the stay, ISS-508; null on
other rows); `prior_visit_id str?` (merge rows that rename a visit: the `visit_id` the stay's earlier rows carried, null for a
placeholder; visit-merge rows name the merged visit, ISS-510; null on other rows).
The Session keeps an ADT state across messages (one Session per ordered stream; `take()`, `reset_stream()` and `reset_report()`
keep it, `reset_adt_state()` clears it): the open placements, one visit in one bed (ISS-502). An observation whose bed equals the
current one adds no row (`visit_to_bed.unchanged`; also an observation without a bed: unknown is not a change); another bed is a
`start` or `move` row; A03/A11 end the stay (`end`, the bed of PV1-3, else the stored one; with a visit ID, that visit's stay
whatever PID-3 says, ISS-525); an A03/A11 whose visit has no placement ends the patient's placement in its PV1-3 bed
(`visit_to_bed.end_by_bed`, ISS-512); planned events (A05, A14-A16 and their cancels) change nothing. An end no message states is
change 4 (ISS-508): another visit in an occupied bed ends the occupant's stay (with the stored bed and no PID text of the message,
`visit_to_bed.displaced`; a unit-only bed also counts `visit_to_bed.unit_displaced`), and so does a visit seen under another
patient, and an A17 that leaves a bed's earlier occupant out of the swap (one pair, or a pair naming another bed; `displaced`,
ISS-529). A bed message with a PID-3 id makes one placement under that id: its OBX-code patient id is then ignored for the
placement (it is not made a name of the patient: no ids are merged without an MRG), both ids stay on the row and differing ids
count `pid_conflict` (ISS-513, ISS-530); a message with only the OBX-code id is an observation of that id. An observation older
than the stored one from the same source changes nothing, and so does a displacing observation older than the occupant's
placement, or one naming the occupant's visit under another patient, from the same source (`visit_to_bed.stale`, ISS-511,
ISS-527). A placement's time counts for this test only once it is confirmed: another message of the same source (not the
placement's own; a rolled-back message does not count) has reached it (ISS-521; no host clock). A message dated in the future therefore
never blocks its bed, and a late message that arrives right after the occupant, with no other message of that source in between,
still displaces it. Merges (ISS-477, REQ-080): A34/A40/A47 (and A36) map MRG-1 to PID-3, A35/A41 (and A36) MRG-3
to PID-18, A42/A50 MRG-5 to PV1-19, A44 moves the account's stay from patient MRG-1 to PID-3; a stay of the prior id becomes the
survivor's (`merge` row), and later rows carry the surviving ids. A survivor with a stay of its own keeps its bed: the prior's
stay ends first (a change 4 row with the IDs its start row carried, its own bed), then the merge row (`prior_bed_raw` null),
`visit_to_bed.merge_conflict` (ISS-509). A stay whose visit ID changes writes a merge row naming the old one in `prior_visit_id`:
a placeholder named by its first real visit ID, a PID-18 visit following an account merge (D15), a visit merge (ISS-510). So
every stay that ends gets exactly one closing row with its start row's `visit_id`, read through the merge rows (ISS-514). A39,
A51 and the MRG of other events are logged in adt_event only (`errors.mrg_ignored`). Cancels (ISS-517, owner 2026-11-24): the
binding treats a cancel as an observation; an A13 (cancel discharge) writes a start row and leaves the earlier closing row, so
one real stay shows as two with a false end at the A03 time; A12 (cancel transfer) likewise for the first bed. The consumer
rule, on `event_code`: a start row with event A13 for a visit whose latest row is a closing row reopens that stay (drop the
closing row's end); a move row with event A12 restores the bed of the earlier row. Revisit with real A13 counts. With an ADT
store attached (below), an A13 within the closed window also reopens the stay in the state, so the stay's next closing row carries
its original start; the A13's own row is unchanged, so the consumer rule still applies. Join key:
`visit_id` follows `options.visit_id_sources` (null for a stay with no visit ID); after a merge, join a row's earlier IDs
through `prior_visit_id` (a merge row names the `visit_id` the stay's earlier rows carried). Single assigning authority (owner 2026-11-28, ISS-496): the ADT state identifies a patient, account or visit by its ID text only (the CX.1 component of PID-3, PID-18 or PV1-19); the assigning authority (CX.4) and the assigning facility (CX.6) are not part of the identity. A deployment assumes one ID space: every feed it reads shares one MRN, account and visit numbering. Two issuers that reuse an ID text for different people would share one identity, so feeds from separate ID spaces need separate deployments (separate state and store). The rule is frozen once identities are persisted. ADT state persistence (ISS-496, REQ-084, DES-059; in progress, plan `.frugal/plans/concurrent-humming-giraffe.md`): a session checkpoints its ADT state to a store and a restarted session loads it, then the caller re-feeds the messages after the checkpoint's position. Two store adapters ship (owner 2026-11-28); pick by how the feeds run: feeds in one process (one session per feed thread) use the DuckDB store, because DuckDB lets one process read and write a database file and its threads share it, but blocks other processes from it while that process writes; feeds in separate processes or containers use the SQLite store (WAL mode: one writer at a time and concurrent readers across processes), so each feed process saves its checkpoint and the merge-group writer and the readers share one file. Other databases (PostgreSQL, a TSDB) plug in through the same C store interface. `visit_to_bed.obs` counts the
observations, `visit_to_bed.rows` the rows stored (as `Outcome.visit_to_bed`); `adt_state.placements` (the open placements;
ISS-531, was `adt_state.patients`), `adt_state.aliases` (the alias names: names that are not their patient's, visit's or account's
surviving name, one per merge of two entities; ISS-531) and `adt_state.beds` (the beds the state knows: the sweep drops the ones no
placement holds; ISS-524) are gauges of the state after the last message, as are `adt_state.evictions` and `adt_state.reloads`
(merge groups evicted under `adt_max_groups`, and groups the store gave on a miss, since the state was made, reset or loaded;
ISS-552). A `ParsePlanExtractor` opened on a site keeps its own ADT
state: `reset_adt_state()` clears it, `reset_stream()` keeps it (ISS-532).

ADT state persistence, Python API (REQ-084, DES-059). `hl7core.store` (from `pip install hl7core[store]`, the `hl7core-store`
distribution; install notes below) has the two adapters: `DuckDBStore(path)` and
`SQLiteStore(path, busy_timeout_ms=10000)` (the file is created on first open and closed by `close()` or when the last reference
goes; `HAS_DUCKDB` / `HAS_SQLITE` say which engines the build has). `store.close()` closes the database now; it is idempotent and
raises `hl7core.Error` while any Session still has the store attached (detach with `attach_adt_store(None)` or drop the Session
first); a closed store (`store.closed`) raises `hl7core.Error` on attach. A store is a context manager: `with DuckDBStore(p) as st:`
closes it at the end of the block (the same error if a Session still holds it then). On a Session:
- `attach_adt_store(store, feed, writer=False, checkpoint_every=None)`: one checkpoint per `feed` name; `writer=True` for the one
  session per store that sends merge groups (after each commit that merged), else a reader (an ID it does not know is looked up in
  the store first); `checkpoint_every=N` saves after every N committed messages. `store=None` detaches. The session holds a
  reference to the store while it is attached, so the store cannot close under it.
- Closed stays (owner 2026-11-29): they live in the store only, never in the session's memory (a closed stay's IDs are swept like
  any other). Every attached session, writer or reader, sends each stay it closes to the store after the message commits. Rows are
  versioned by the feed's commit sequence (`AdtPosition.seq`, committed messages counted, carried by checkpoints): one row per
  feed, visit ID (or a placeholder stay's patient ID) and seq; the key's current stay is its highest-seq row. An A13 whose visit
  has no open placement asks the store once: a stay that closed within the closed window, for the same surviving patient, in the
  same bed, is reopened with its original start (its next closing row carries that start; the A13's own row is the start row it
  was, ISS-517) and a tombstone row is written after the commit (the key's stay is none). A rolled-back message sends nothing.
  With no store attached an A13 starts a new stay. Each checkpoint drops the feed's closed-stay rows older than the window (a
  tombstone with its stay). `adt_load()` rolls the feed's closed-stay rows back to the checkpoint's seq, so re-fed messages see
  the store as the uninterrupted run did (exact restarts, A13s in the re-fed tail included). The permanent record of stays is the
  visit_to_bed rows; the store is working state.
- `Session(site, adt_closed_window_ns=N)`: the closed window in ns of message time (None: 24 h); an A13 reopens a stay whose end is
  at least the newest message time minus N, and a checkpoint keeps those. A negative value (or a non-int) is a `ValueError`.
- `Session(site, adt_max_groups=N)` (ISS-552): the cap on merge groups held in memory (None or 0: no limit, the default). With a
  store attached, in either role, the least recently used groups the store holds are evicted between messages down to N, and a
  message naming one of their IDs reloads the group from the store (a capped writer looks up IDs it does not hold, as a reader
  does), so the rows are the same as without a cap. Never evicted: a group an open placement holds, a group whose merge failed to
  reach the store, a reader's own merges (only the writer writes groups), groups loaded from a checkpoint. With no store attached
  nothing is evicted. `report()["adt_state"]` counts `evictions` and `reloads` (groups the store gave on a miss). A negative value
  (or a non-int) is a `ValueError`. Restart: the store versions the writer's merge-group changes by its feed and commit seq, and a
  writer's `adt_load` rolls back those made after the checkpoint, so a capped writer restored on the store as the stopped run left
  it (merges after the checkpoint included) stores the uninterrupted rows (`docs/ADT_IDENTIFIERS.md`, Memory).
- `adt_checkpoint()`: save now; `adt_load() -> bool`: replace the ADT state with the feed's checkpoint (False: none, state
  unchanged; either way the feed's closed-stay rows above the session's seq go: a fresh session finding no checkpoint drops them
  all; a writer also undoes the merge-group changes it sent above that seq, ISS-552; a reader never touches the groups);
  `adt_position` -> `AdtPosition(committed, source_offset, control_id, msh_time_ns, seq)`, the last committed message
  (after a load: the checkpoint's; `source_offset` is the one given to `add`/`add_list`; `seq` the commit sequence). After a
  restart, load, then re-feed the messages after `adt_position`.
- The checkpoint also carries the session's fold stream (ISS-551; the DST fold resolution of offset-less times, DES-049): per
  sender (MSH-3 + MSH-4) its last MSH-7 anchor, whether it walked back into a fold's second occurrence, its learned delay and gap,
  and its rule 5 content flag, plus the last message begun (so a resend of it right after the restart is the no-op it would have
  been). A session loaded at any message, inside a fall-back fold too, resolves fold times as the uninterrupted one. No call of
  its own: `adt_checkpoint`/`adt_load` save and load it with the ADT state (`reset_stream()` still clears it). Stores of
  schema 3 are refused (schema 4 adds the table `adt_time_sender` and the `tl_*` columns of `adt_meta`); schema 5 (ISS-552) adds
  `adt_group_undo`, the merge-group history a writer's load rolls back (a checkpoint drops the feed's history at or below its
  seq), so stores of schema 4 are refused too.
- Errors raise `hl7core.StoreError` (an `Error`): `.detail` is the store's message (e.g. `put_merge: database is locked`); `.code`
  the store call's code (8 a database error), -1 for a checkpoint the library rejects (another format version, hash rule or
  `visit_id_sources`, a fold-stream sender given twice); for `add`/`add_list`, `.committed` is False when a reader's lookup or an A13's closed-stay lookup failed
  (the message was rolled back: add it again) and True when the merge send, a closed-stay send, or a
  `checkpoint_every` save failed after the commit (the rows are stored; a due
  checkpoint is retried at the next commit); `add_list` also gives `.index` (earlier messages stay added) and `.outcomes`, an
  `Outcomes` of messages `0..index-1` (what `add_list` would have returned for them; `add_many` too). Nothing is lost when the
  caller goes on with message `index` (`.committed` False) or `index+1` (`.committed` True; that message's rows are stored, its
  `Outcome` is not in `.outcomes`).

```python
import hl7core as hc
from hl7core.store import SQLiteStore

with SQLiteStore("/var/lib/feeds/adt.sqlite") as st:
    s = hc.Session(site)
    s.attach_adt_store(st, "feed-a", writer=True, checkpoint_every=1000)
    last = s.adt_position.source_offset if s.adt_load() else None   # a restart: continue after the checkpoint
    for off, msg in messages_after(last):              # your source: the messages after offset `last` (None: from the start)
        s.add(msg, source_offset=off)
    s.adt_checkpoint()                                 # e.g. at shutdown
    s.attach_adt_store(None)                           # so the block's end can close the store
```
Install (ISS-561): the adapters are a distribution of their own, `hl7core-store` (module `hl7core_store`, `bindings/python-store`),
so the hl7core wheel carries no store code and stays small. `pip install hl7core[store]` installs both: the `store` extra requires
`hl7core-store==<the same version>`, and `hl7core-store` requires `hl7core==<that version>` (one version source: `version` in
`bindings/python/pyproject.toml`, which hl7core-store's pyproject reads). Import path: `hl7core.store`, which re-exports
`hl7core_store`; without it, `import hl7core.store` raises `ImportError` naming `pip install hl7core[store]`. The extension
`hl7core_store._store` links the hl7store adapters (`tools/store`), `libduckdb` and `libsqlite3`, and from hl7core only its headers:
no libhl7core, so it holds no Session state, and a Session reaches a store only through the C ABI table `hl7c_adt_store` (the store's
`_hl7c_adt_store` capsule). At import `hl7core_store` compares the `HL7C_ABI_VERSION` it was compiled with (`hl7core_store.ABI_VERSION`)
with the running `hl7core._core.abi_version()` and raises `ImportError` with both numbers when they differ.
Build: `tools/build_store_wheel.sh [-j N] [--core] [OUT_DIR]` (default `dist/store`) builds the `hl7core-store` wheel (both engines
required) and runs `auditwheel repair`, which copies `libduckdb` and `libsqlite3` into `hl7core_store.libs/` and points `_store` at
them, so the wheel needs neither library on the target (needs `pip install auditwheel patchelf`, scikit-build-core >= 0.11; env
`DUCKDB_PREFIX`, default `~/.local`); it also writes the `hl7core-store` sdist (`tools/stage_sdist.py store`: `tools/store`,
`store.cpp` and the few hl7core headers it uses, under `hl7src/`). `--core` adds the plain hl7core wheel and sdist, so
`pip install --no-index --find-links <OUT_DIR> hl7core[store]` works offline. The store wheel is about 22 MB (libduckdb is 69 MB
uncompressed; `_store` itself is under 0.4 MB); the plain hl7core wheel is unchanged. Tags follow ISS-486: the script builds the
`cp312-abi3` fallback; the release's per-version wheels (cp312, cp313, cp314, and cp314t, free-threaded, which has no abi3) use
`[tool.cibuildwheel]` of `bindings/python-store/pyproject.toml`, the same as hl7core's. The manylinux tag follows the build host's
glibc (`manylinux_2_39` on the dev machine: development only; release containers are ISS-559). Dev tree: with the CMake option
`HL7CORE_BUILD_STORE` (on in the `dev` preset; each engine only where its library is found: `libsqlite3-dev`, and the DuckDB C
library that `tools/migrate_setup.sh --store` puts in `~/.local`) the build stages `<build>/python/hl7core_store` next to `hl7core`
for pytest; it is never installed into the hl7core wheel. The packaging test (`eval/perf/packaging_test.sh`) builds both wheels,
installs `hl7core[store]` offline from them in a fresh venv with no `LD_LIBRARY_PATH`, runs a DuckDB and a SQLite round trip on the
bundled libraries (`eval/tests/python/packaging/store_round_trip.py`) and a faked ABI mismatch, checks that the plain wheel alone
gives the `ImportError`, and builds both sdists to wheels. C callers use the same adapters through `hl7store/hl7store_c.h`
(`hl7store_open_duckdb` / `hl7store_open_sqlite` fill an `hl7c_adt_store` table).
No-pid policy (ISS-145, DV-12/DV-36, O-5): each observation needs a non-empty
patient id from its OWN source (PID-3 via `pid_3` for sources 0/1; the OBX `mrn` code for source 2); one without (no PID
segment, empty or `""` PID-3, unresolved recipe, OBX codes without an mrn) is not stored and is counted
`visit_to_bed.dropped_no_pid`; the bed rows and the adt_event row stay, the message is never skipped. So `patient_id` is
never null here. A PID-3 id and an OBX mrn that are both present and differ count `visit_to_bed.pid_conflict` (both rows
kept, DV-11). A null time is kept and counted `visit_to_bed.null_time`.
3.10 `message_unrouted`, `message_error` (ISS-146, DV-22/DV-37; kind ids 10 message_error, 11 message_unrouted, appended
after visit_to_bed): one row per message; `control_id str?` MSH-10, `msg_time_ns ts?` MSH-7 (parsed without the fold
stream), `hl7_type str?` MSH-9 W (null when the message did not parse); `code str` (`unknown_kind`, or the reject code `utf8`,
`parse`, `multiple_msh`, `missing_pid`); `source_offset int64`, `source_length int32` (the whole message); `text str` the
message, cut on a UTF-8 boundary to the site option `options.error_text_max_bytes` (default 1048576; invalid UTF-8 bytes
become U+FFFD); `truncated bool`. message_unrouted: a message whose MSH-9 or any OBR-4 dispatches to no kind; its routed
OBRs still give their rows. message_error: the rejected messages (nothing else stored for them).
3.8 `bed_to_observation` (association 2): the bed-centric rows themselves (numeric_sample, alarm, waveform_segment, site
kinds), no patient columns. Key = bed identity (`hospital`, `bed_unit`, `bed_id`) + time (`obr_start_ns` for ORU kinds; the
join column is selectable) + stable observation id (`control_id`, `seq`). Exposed as a view of `out.bed`, not a new table.
3.9 (removed, ISS-243) `patient_to_segment` was an always-empty slot; patient-centric segments will get their own output when a patient-centric kind lands.

hl7lite v0.2.0 column -> hl7core (rows of `to_row_dicts` / `read_hl7_file`; pat_infos last)

| hl7lite | hl7core | reason |
|---|---|---|
| msh_time | msg_time_ns (+ msg_tz_offset_min) | epoch ns; offset kept separately |
| profile (MSH-21 first char) | msg_profile (MSH-21 W); the site name is `Outputs.site` | Q11, DV-13 |
| hl7_type (shaped str/list) | hl7_type raw text | Q30 |
| control_id, deployment | control_id, processing_id (MSH-11 c1) | DV-13 |
| hospital, bed_unit, bed_id | same (bed_common) + sending_facility (MSH-4 W), sending_app (MSH-3 W) | bed identity stays; Q12 |
| pid, visit_id | moved: visit_to_bed patient_id (+ patient_id_pid/_obx), visit_id (+ visit_id_pid18/_pv119) | bed rows carry no patient columns (G3) |
| first_name, last_name (pat_fn, pat_ln in read_hl7_file) | moved: visit_to_bed given_name, family_name | G3 |
| middle_initial (always '') | moved: visit_to_bed middle_initial (PID-5 read) | G3, Q29 |
| src | src | |
| msg_type (OBR-4 c2) | service (OBR-4 W) + service_code (c1); compat rebuilds msg_type = service c2 | DV-02; kind is the site's |
| start_t, end_t | obr_start_ns, obr_end_ns | |
| channel, channel_id, channel_type | channel, channel_type in every ORU kind; obx_id/obx_subid/obx_instance_id (OBX-3/4/21 W); compat rebuilds channel_id = obx_subid `:` obx_instance_id | DV-16; channel_type from a site table |
| obx_start_t | obx_time_ns | |
| values (list of raw tokens) | numeric: value (+ value_text); alarm: value_text; waveform: samples (+ samples_text) | typed (D7, Q17, DV-19) |
| values_nested | dropped | legacy re-shaping flag |
| value_type, ref_range | same (ref_range OBX-7 W) | |
| UoM | unit (OBX-6 W); compat rebuilds UoM by the obx_6 rule | O-3 |
| pd_samp_ms | waveform sample_period_ms float32; dropped elsewhere (always NaN) | |
| nsamp | dropped (= len(samples)); compat rebuilds it | ISS-144 |
| seg_id, dir, file | dropped; source_offset/source_length; compat adds them | file layout is test-only |
| pat_infos (get_pid_loc_mapping) | visit_to_bed rows; update_patient_info -> compat only | binding has no stays |
| pat_infos start_t / end_t | time_ns; start/end only in compat | INT64_MIN open end in compat |

## 4. The patient-to-bed join is the user's query (owner ruling 2026-10-29: not precomputed, for now)

The binding returns `visit_to_bed` and `bed_to_observation` as separate tables and never joins them: no `consolidate`,
no runs/stays, no patient_bed_map, no `assign_patients` in the public API. The join below is the contract a query
(pandas `merge_asof`, SQL ASOF/window join, DuckDB) should implement; `hl7core_testing.assign_patients(bed_batch,
visit_to_bed, *, at="obr_start_ns")` is a reference implementation used only by tests and the compat layer (vectorized,
returns a new batch = `bed_batch` + patient_common columns, null where unmatched; inputs unchanged). Precomputing it in the
binding can be reconsidered later.
- Join rule: for each bed observation, the patient of the latest `visit_to_bed` row on the same bed
  (`hospital`, `bed_unit`, `bed_id`, all non-null) with `time_ns <= t`, where `t` = column `at`; null if there is none.
  Ties on equal `time_ns`: the later row (input order, then `seq`) wins. Null `t`, null bed key or null `time_ns` rows
  never match. Since ISS-476 the rows are changes: a matched closing row (`change` 2 or 4) means no patient. A matched
  row is also dropped when a later row of its stay (same `visit_id`, joined through `prior_visit_id` after merges) at or before
  `t` moves the stay to another bed or ends it (ISS-516). `visit_to_bed` has no null-`patient_id` rows (ISS-145): a message without a usable pid adds no row for
  that source (an ADT message without PID is rejected, `missing_pid`; a bed message keeps its bed rows), so the earlier
  mapping stands. No expiry: the match persists indefinitely (open question Q36).
- Implementation: sort `visit_to_bed` by (key, time_ns, order), factorize keys of both sides, `np.searchsorted` on time
  within each key block (O((n+m) log m)).
- Source preference is not applied: all sources are equal observations; a caller wanting one source filters first.
- hl7lite stay logic (`update_patient_info`, history/current, A,B,A first-stay, `own` header-first fill) is not in the
  binding; it lives in `eval/tests/python/hl7core_py/compat.py` (section 5) for parity tests only.

## 4b. C++ batch API: `parse_batch` and `Quarantine` (public, C++ only; ISS-204, owner decision D4)

`hl7core/parse/parse_batch.hpp` (`Quarantine`, `kNoOffset` and `BatchReport`: `hl7core/parse/batch_report.hpp`; ISS-402). `BatchReport parse_batch(std::string_view base, std::span<const std::string_view> records, Message& m, OnOk&&, OnError&&, ParseOptions = {})`
parses each record into the caller's reused `Message m`: `on_ok(index, const Message&)` per good record (optionally a third `BatchReport&`
parameter to feed `add_values`, REQ-066; since step 4 `BatchReport` holds `NumberCounts values` (`parsed`, `bad`, `too_wide`, `rounded`, `empty`) and `FirstTooWide first_too_wide` {`index`, `pos`}, `hl7core/report.hpp`, ISS-222), `on_error(const Quarantine&)` per bad one; a bad record never stops the batch. `m` is valid only
inside `on_ok` (the next record overwrites it); the callbacks run on the calling thread, in record order. `Quarantine` is `{index, offset,
length, Status}`, plain integers plus a `Status` (trivially copyable, no input text held): `offset` is the record start relative to `base`
(`kNoOffset` when the record is not inside `base`; `base` may be empty), `index` the batch position. It is not part of the C ABI (`hl7core_c.h`),
so the ABI snapshot (ISS-185) and compat test (ISS-186) do not apply; the C++ API has no stability promise beyond this contract, and
`eval/tests/core/message_test.cpp` (`parse_batch ... out-of-tree style`) pins it using only the public header. No Python binding.

C++ API changes outside ABI coverage (the snapshot and compat tests see only the C headers; ISS-208 will state the policy):
- ISS-199: `TimeValue` (`hl7core/parse/parsers/time.hpp`) gained `gap_seconds` (nonzero when a gap local time was shifted forward), inserted before `utc_ns`; this changes the C++ layout for out-of-tree C++ callers. Session counts `gap_shifted` from it instead of parsing twice.

## 5. Compat layer for B6 (`eval/tests/python/hl7core_py/compat.py`; `hl7core.testing.compat` until ABI 6, R19)

Users moving from hl7lite: `docs/MIGRATION.md` (call table, column renames). The compat layer below is test-only (legacy
parity); the wheel ships no `hl7lite` package (ISS-010).

Test files using hl7lite API: eval/tests/python/differential/{test_baseline_dv,test_app_parity}.py (the earlier names test_core_rows, test_engine_parity_app, test_time_engines never existed),
eval/tests/python/hl7lite/{test_golden,test_hl7_parsing,test_legacy_app,test_parquet_roundtrip,test_smoke,test_time_dst}.py.

| hl7lite function (module) | built on |
|---|---|
| tokenize_hl7_message, HierarchicalMessage (hl7_tokenizer, hl7_ds) | opaque holders of the raw text (no token lists); tests that inspect tokens stay hl7lite-only |
| hl7_data_factory(omsg, stream=None) (hl7_ds) | parse_message(prof, text, stream); ValueError on unknown_kind / error as hl7lite |
| TimeStream (hl7_time) | a Session used only for its time stream |
| .to_row_dicts(time_as_epoch) / .to_row_json | compat header-first patient fill from the message's own visit_to_bed rows + legacy names; `values` = float32->str round-trip repr only (exact input text stays in the `value_text` / `samples_text` columns, debugging only); datetime64 or ns |
| .get_pid_loc_mapping() | visit_to_bed rows of that message renamed (pid, first_name, start_t, end_t=INT64_MIN) |
| read_hl7_file(file, history_fn, current_fn, verify_message=False) (hl7_io) | hl7core_testing.add_buffer, compat stay logic (prior=parquet), compat own-header fill, seg_id/dir/file, pat_fn/pat_ln; returns (data, pat_infos); `verify_message=True` -> NotImplementedError (Q31) |
| read_hl7_file_for_segment(file, fields, verify_message) (hl7_io) | new testing helper `message_fields(text, [(seg, field)])` over C++ `Message` field access |
| update_patient_info(history, current, patient_ids) (hl7_io) | compat-only reimplementation of hl7lite's stay logic (history/current, A,B,A first-stay) over visit_to_bed rows -> (history, bed_to_pat dict, next); test-only parity |
| extract_bed_channel_data(msg, dirname, filename, seg_id) (hl7_io) | to_row_dicts(time="ns") + file columns |
| convert_msg_to_json(msg) (hl7_io) | json.dumps(parse_message(...).to_row_dicts(time="ns")) |
| get_file_list(dir, ext) (emory.fs_utils) | copied, pure path code |
| write_hl7data_parquet, hl7_to_parquet_bed, hl7_to_parquet_direct, finalize_parquet, load_direct_parquets, load_bed_parquets, load_bed_parquet, load_bed_parquets2 (io_utils.parquet_io) | `hl7core_testing.parquet`, same layouts (fastparquet/pyarrow), no HL7 logic |
| extract_bed_id (hl7_extractor_common) | not in compat; bed columns (`hospital`, `bed_unit`, `bed_id`) come from recipe `pv1_3` |
| missing_values (hl7_datatypes) | constants dict (str '', int INT64_MIN, float NaN) |
| parse_time / c_parse_time / parse_time_ns (hl7_datatypes, parse_time_tz) | not in compat; no such call exists (planned `parse_time` was never built): times are `*_ns` columns, `hc.format_time` formats them |
| hl7lite.hl7_core_path (CoreRows, extract_obx_numbers, ...) | not in compat: Group C, retired by H6 |

## 6. Work breakdown and sequence

H2 (C++, ISS-131), each step lands with its tests:
1. Schema review (owner): `common.yaml` -> `bed_common.yaml` + `patient_common.yaml`; numeric_sample (+src,
   service_code/name), alarm (`code` = OBX-3, + channel_type, value_type), waveform_segment (+value_type, unit,
   ref_range), adt_event (+offset, keys, prior location, event_code_msh/_evn), candidate columns (hospital_pv1/_msh4,
   visit_id_pid18/_pv119, patient_id_pid/_obx, channel_id_obx4_21/_obx3), new visit_to_bed (no patient_bed_map);
   record_version bumps, regenerated `core/generated/records/`, digests, DDL.
2. Site: `kinds` and `requires` in the loader/validator (`site.cpp`) and the `hl7core-profile` compiler;
   `profiles/vendors/ihe_pcd.yaml`, Emory `channel_to_type` table, recompiled `emory.profile.json`; PROFILES.md update.
3. `BedRowBuilder` (new `bed_rows.{hpp,cpp}`, beside legacy_rows): header + adt_event + visit_to_bed. Reuses from
   legacy_rows.cpp: MSH/PV1/PID header extraction through recipes, the time path (TimeParser + per-builder TimeResolver,
   rejected message leaves the stream unchanged), vendor OBX patient codes (`ObxPat`, R-21), error-code style.
   New: honours MSH-2 separators, first repetition instead of `shape` errors (Q18), writes generated schema columns.
4. ORU kinds: per-OBR dispatch, OBR/OBX loop (reused from legacy_rows minus R-22 dedup), `decode_floats` for value.
5. Waveform: sample-OBX selection and period (reused selection logic), samples via `decode_numbers(float*)`.
6. Catch2 tests for visit_to_bed emission incl. each source, null pid, null time (no consolidation in C++).
H3 (ISS-132): C ABI 5 (`hl7c_profile_load/free` shared handle, `hl7c_session_create/add/add_buffer/take/report/reset`,
kinds by name; ABI 4 symbols kept); pybind `Site`, `Session`, `Batch` name access + numpy views,
`to_row_dicts`, `parse_message`, `format_time`, `parse_time`; `hl7core_testing.assign_patients` (reference join in numpy, rule in section 4; not in the public API); `hl7core_testing`
(parquet, file reading/splitting, convert_msg_to_json, compat incl. hl7lite stay logic). Tests in `eval/tests/python/hl7core_py/`.
Order: H2.1 -> H2.2 -> H2.3 -> H3 ABI/Session skeleton (adt + visit_to_bed usable) -> H2.4 -> H2.5 -> H2.6 -> H3 assign/testing/compat
-> H4 differential (ISS-133) -> H5 bench (ISS-134) -> H6 retire ABI 4 (ISS-135).


## 7. Owner decisions (2026-10-29)

All recommendations accepted except the overrides marked OVERRIDE. Items 2, 11, 12, 14, 17, 22, 36 and R1, R4 are superseded by
the ISS-144 schema (section 3: whole fields, obx_id/subid/instance_id, value_text/samples_text, no extras; register DV-02/13/16/19/24).

1. Empty/absent OBX-5: accepted (row emitted); OVERRIDE detail (Q17): `value` null, nothing in extras, counted `numbers.empty`.
2. OBR-4 c2 not a `Signal` name: accepted (dispatch on c1, c2 kept as service_name).
3. Empty/unknown OBX-3: accepted (keep rows, null channel counted, same defaults).
4. Bad time: accepted (null column, counted, message kept); a bad MSH-7 visit_to_bed observation is kept with null time (Q34).
5. Off-grid/short offsets, long fractions: accepted (TimeParser rules).
6. Leap second 23:59:60: accepted (land ISS-136).
7. A,B,A bounce: resolved by structure: no stays in the binding; hl7lite first-stay behavior lives in compat only.
8. New visit_id: resolved by structure: no stays in the binding; each observation carries its visit_id.
9. Two patient sources disagree: accepted (both observations with `source`) + OVERRIDE: `patient_id_pid` / `patient_id_obx` columns; superseded by DV-11 (ISS-145): also counted `visit_to_bed.pid_conflict` and warned.
10. Empty pid observation: superseded by DV-12 (ISS-145): not stored, counted `visit_to_bed.dropped_no_pid` and warned; bed rows kept.
11. `profile`: accepted (profile name; `msg_profile` = MSH-21 c1).
12. `hospital`: accepted (PV1-3 primary) + OVERRIDE: `hospital_pv1`, `hospital_msh4` columns.
13. `visit_id`: accepted (PID-18 then PV1-19 primary) + OVERRIDE: `visit_id_pid18`, `visit_id_pv119` columns.
14. `channel_id`: accepted (per-kind outputs; waveform `channel_id`, alarm `code`, not renamed) + OVERRIDE: `channel_id_obx4_21`, `channel_id_obx3` in every ORU kind.
15. Row granularity: accepted (one row per OBX, compat dedups).
16. Waveform rows: accepted (one per sample OBX, period from same OBR).
17. Values typing: OVERRIDE: float32 `value`/`samples` only; exact text of inexact/non-numeric tokens in extras, no text columns, no `keep_text`.
18. Shapes/separators: accepted (honour MSH-2, first repetition, count `shape`, `multiple_msh` error).
19. Dispatch scope: accepted (per OBR).
20. MSH-9 ORU guard: accepted (`requires` in the IHE layer).
21. Missing PID/PV1: accepted for PV1 (null bed, counted); OVERRIDE for no PID: rows kept and the visit_to_bed row kept with its bed, patient_id null; superseded by ISS-137/ISS-145 (ADT rejected `missing_pid`; a bed message keeps its rows, its PID observation is dropped and counted, an OBX-code observation with its own mrn stays).
22. ADT event code: accepted (primary MSH-9 c2 else EVN-1; EVN-2 else null) + OVERRIDE: `event_code_msh`, `event_code_evn` columns.
23. ADT map semantics: resolved by structure: no stays in the binding (an ADT message is one visit_to_bed row, source 0).
24. Map time base: resolved by structure: no stays in the binding (`time_ns` per observation; the join uses `time_ns <= t`).
25. Map persistence: resolved by structure: no stays in the binding; no `prior`, persistence is the caller's.
26. `bed_raw`, `patient_class`: accepted (bed_common / patient_common).
27. GIL: accepted (held in H3; release later with busy guard).
28. Patient-centric kinds: accepted (`delayed_kind` count, no rows).
29. `middle_initial`: accepted (PID-5 c3 via recipe).
30. `hl7_type`: accepted (raw MSH-9).
31. `verify_message=True`: accepted (NotImplementedError).
32. Time stream content: accepted (list in the register).
33. Stream scope: accepted (compat resets per file).
34. Null-time observation: OVERRIDE: kept with null time (validity mask), counted `visit_to_bed.null_time`.
35. `seg_id`: accepted (compat only).
36. Q-H2-9: component 1 in the column; full text in extras when more than one component or repetition (MSH-3, -4, -11, -21; see 3.1).

New rulings (binding, 2026-10-29)
R1. Alarm `code` = OBX-3 as written; the hl7lite composite OBX-4:OBX-21 stays in `channel_id_obx4_21` (inspection).
R2. Two association outputs, no run/stay: `visit_to_bed`, `bed_to_observation` (`patient_to_segment` removed, ISS-243).
    `consolidate`, 'runs' mode and `patient_bed_map` removed.
R3. No join in the binding: the patient-to-bed join is part of the user's query for now (rule in section 4; a reference `assign_patients` lives in hl7core_testing only); hl7lite stay logic is in
    `eval/tests/python/hl7core_py/compat.py`, test-only.
R4. Compat `values` strings = float32->str round-trip repr only; exact input text lives in extras, for debugging only.

Open questions
- Q36 (owner; missing-PID part decided 2026-10-29, ISS-137: ADT without PID = error `missing_pid`, message dropped; vitals/
  waveform/alarm without PID = bed rows kept, no `visit_to_bed` row): does the join in section 4 apply an expiry (a `visit_to_bed` observation stops matching after a
  maximum age or at a later null-patient/other-bed observation), or persist indefinitely as now?
- Q37 (closed, ISS-243): `patient_to_segment` removed; reopen when a patient-centric kind lands.
