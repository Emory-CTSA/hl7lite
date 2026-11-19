# hl7lite code review

Scope: hl7lite/, io_utils/, emory/, tests/, packaging. Verified = reproduced by running code; Inspected = by reading only.
Env note: lz4, fastparquet, wfdb not installed here, so parquet/wfdb paths are Inspected only.
Baseline: 107 pass, 3 fail (lz4 import x2, EVN), 3 collection errors (fastparquet, lz4, test_bed_id.py script).
PHI: possible PHI in hl7lite/hl7_extractor_common.py (sample PID comments, lines ~29-38: name-like and MRN-like values). Not copied. Recommend scrubbing/synthesizing.

## Findings

### R-01 high - load_bed_parquets is a generator, default path returns nothing
- io_utils/parquet_io.py:250-276 (Inspected, certain from Python semantics)
- `yield` in the batch branch makes the whole function a generator; `return load_bed_parquets2(...)` (batch_size<=0, the default) and `return None` just end iteration. Caller gets an empty iterator, not a dict.
- Fix: split into `load_bed_parquets` (returns dict) and `iter_bed_parquet_batches` (yields).
- Affected: io_utils/parquet_io.py and callers.
- Test: write 2 bed parquets in tmp_path; assert `load_bed_parquets(dir)` returns a dict with 2 keys; batch_size=1 yields 2 dicts.

### R-02 high - patient enrichment in read_hl7_file can never work (3 independent defects)
- hl7lite/hl7_io.py:112-133, hl7_ds.py:303-324, 290/553, hl7_io.py:351 (Inspected; numpy compare Verified)
- (a) `ddict['pat_fn']`/`ddict['pat_ln']` read but row dicts have `first_name`/`last_name` -> KeyError on first bed match.
- (b) `start_t` in ddict is np.datetime64 (to_row_dicts() default time_as_epoch=False) while pat_info start_t is int epoch ns; `int <= datetime64` raises UFuncTypeError (Verified).
- (c) single-patient rows have end_t = INT64_MIN (missing_values[int]); check only treats None/NaN/'' as open-ended, so `start_t < pend` is always False -> never matched. update_patient_info also writes '' into the int end_t column (mixed dtype; parquet write risk).
- Fix: use one time representation (epoch ns int64) for both; use `first_name`/`last_name` keys (or rename consistently with object_encoding 'pat_fn'/'pat_ln'); treat INT64_MIN as open; use a single end_t sentinel (INT64_MIN) in update_patient_info shift fill_value.
- Affected: hl7_io.py, hl7_ds.py, parquet_io.py (object_encoding keys).
- Test: tmp file with one ORU message with empty PID.3 and a prior history parquet row for the bed; assert pid/names filled and no exception.

### R-03 high - packaging: declared Python floor wrong; lz4 undeclared
- pyproject.toml:10 requires-python ">=3.8" + classifiers 3.8/3.9; code uses `match` (3.10), `tuple[str, set[str] | None]` annotations (string_utils.py:33, 48; fails at def time on <3.10), `list[str]` (parquet_io.py:302; 3.9), zoneinfo (3.9). `import lz4.frame` (string_utils.py:5) but lz4 absent from pyproject dependencies and requirements.txt (Verified: ModuleNotFoundError, 3 tests fail). matplotlib is declared but never imported (Verified by grep).
- Fix: requires-python ">=3.10", drop 3.8/3.9 classifiers; add `lz4` (or lazy-import inside the lz4 branch); remove matplotlib or move to extras; add fastparquet/wfdb already present.
- Affected: pyproject.toml, requirements.txt, string_utils.py.
- Test: CI matrix job installing wheel in clean venv and running eval/tests/python/hl7lite/test_smoke.py.

### R-04 high - empty OBX.5 crashes vitals messages with KeyError (not ValueError)
- hl7_datatypes.py:171-172 + hl7_extractor_obx.py:197 (Verified: `KeyError <class 'object'>`)
- DataType.ANY container is `object`, absent from missing_values; convert_field('' , ANY) and get_with_default beyond length both KeyError. Callers catch only ValueError, so the whole file read aborts.
- Fix: add `object: ''` to missing_values (or special-case ANY to return data unchanged).
- Affected: hl7_datatypes.py.
- Test: tokenize a vitals ORU with `OBX|1|ST|1^X^CAPSULE|1.1||`; assert HL7VitalsData constructs.

### R-05 high - extract_pid_from_obx AttributeError on name codes
- hl7_extractor_obx.py:204-207 (Verified with source `PhillipsIIC...`, OBX `1930^^CAPSULE` = `DOE^JOHN^Q`)
- OBX.5 `LAST^FIRST` is tokenized to a list; `data.split('^')` -> AttributeError. Also `tokens[1]` IndexError when no '^'; mrn/visit/first/last may be list instead of str.
- Fix: normalize `data` (list -> use as tokens; str -> split); guard len; coerce scalars to str.
- Affected: hl7_extractor_obx.py.
- Test: vitals message per above for each `_pid_codes` source prefix.

### R-06 high - one malformed message aborts whole file, after state was already written
- hl7_io.py:62-69, 101-105, 112; hl7_ds.py (many) 
- Only ValueError from hl7_data_factory is caught. HierarchicalMessage ctor (missing PID/PV1 -> ValueError, line 65) and tokenize_hl7_message sit outside the try; IndexError/KeyError/AttributeError/TypeError from extractors (Verified cases: R-04, R-05, R-10, R-11, R-12, ORU with no OBR -> IndexError, OBX before OBR) propagate. to_row_dicts (line 112) with a bad timestamp (e.g. 12-digit, Verified ValueError) is outside any try and runs after history/current parquet were already overwritten (lines 104-105): partial state, rerun double-applies.
- Fix: wrap per-message (tokenize+hierarchy+factory+to_row_dicts) in `except Exception` with log + count; compute rows before touching history/current; write history/current atomically (tmp + os.replace) after success.
- Affected: hl7_io.py (also read_hl7_file_for_segment, convert_msg_to_json).
- Test: file with 3 messages (good, missing PID, bad timestamp); assert 1 good message returned and error count 2.

### R-07 high - path traversal via untrusted bed/unit strings in output filenames
- io_utils/parquet_io.py:169-173, 190-200, io_utils/wfdb_io.py:266 (Inspected)
- bed_id comes raw from PV1.3 (e.g. `_extract_bed_id_sjjc` returns pv1_bed[2]); only ' ' and '-' are replaced. `bed_id='../../x'` gives `BED_H-U-../../x.parquet`; makedirs(dirname) creates a bogus `...-..` dir then `..` components escape `stitched/`. `hosp` not sanitized at all; `unit.replace` crashes on NaN (groupby dropna=False). wfdb `dir_name`/`file_prefix` likewise.
- Fix: whitelist `re.sub(r'[^A-Za-z0-9_.]','_', s)`, reject '..' segments, and assert `os.path.realpath(outfile).startswith(realpath(output_dir)+os.sep)`; str() NaN.
- Affected: parquet_io.py, wfdb_io.py.
- Test: bed_id `../../evil`; assert file lands under stitched/ or ValueError.

### R-08 high - tokenizer ignores MSH separators; short/odd MSH crashes
- hl7_tokenizer.py:126-131, 82-91 (Verified: `MSH#*~\&#...` -> AttributeError; `MSH|^~` -> IndexError)
- Separators are assigned to function locals (shadowing module globals) and never passed to `_segment_to_fields`/helpers, which use the defaults; `field == MSH_2` also compares to the default. Non-default encoding chars silently mis-parse or crash. `hl7_str[3..7]` IndexError for messages <8 chars (should be ValueError). BOM / MLLP framing (\x0b, \x1c) fails the `startswith('MSH')` check (Inspected).
- Fix: pass a separators tuple down (or compile per-message); validate len>=8 and raise ValueError; strip BOM/MLLP bytes.
- Affected: hl7_tokenizer.py, hl7_io.py (imports FIELD_SEPARATOR global, line 273).
- Test: message with `#*~\&` encoding chars; `MSH|^~` raises ValueError.

### R-09 med - fractional seconds > 9 digits produce a wildly wrong timestamp
- hl7lite/parse_time_tz.pyx:54-57 (Verified: `...58.1234567890-0500` -> 1864233187000000000, ~4 y off)
- Pads using untruncated `src_frac_str` (the truncated `src_frac_str2` is unused); negative slice `frac_str[0:9-len]` yields >9 digits.
- Fix: `frac = int((src_frac_str[:9]).ljust(9,'0'))`; validate isdigit.
- Test: parametrized c_parse_time for 1,3,6,9,10 fractional digits.

### R-10 med - process-global TZ side effect; per-call `timezone` ignored; DST/overflow unchecked
- parse_time_tz.pyx:16-22, 30, 75-79 (Verified DST/overflow behavior)
- Import does `setenv("TZ","America/New_York")` + tzset for the whole process (alters pandas/datetime.astimezone/logging for any host app; not thread-safe). `timezone` argument of `_c_parse_time_as_epoch_ns` is never used. mktime result -1 (failure) not checked; ambiguous fall-back hour picks one arbitrary; spring-forward gap silently shifted; year 3000 overflows int64 ns silently (Verified -4389790147419103232). Windows lacks setenv/timegm/tzset -> build fails (POSIX-only, undocumented).
- Fix: parse with timegm only and apply a zoneinfo offset table (or `zoneinfo` in Python for naive times); range-check year (1678-2261); drop setenv.
- Test: naive time in gap/ambiguous hour, year 3000 raise ValueError; TZ env unchanged after import.

### R-11 med - empty/short fields cause IndexError instead of ValueError
- hl7_ds.py:272 (MSH-21 present but empty -> `''[0]`, Verified), 143 (OBR.4 str/empty -> `[1]`), 574 (`msh[8][0]` on plain `ORU` gives 'O', Verified; msh shorter than 9 -> IndexError), 577 (ORU without OBR -> IndexError, Verified), 78 (OBX before OBR); hl7_datatypes.py:166 (`data[0]` on empty list, Verified); hl7_tokenizer.py:95 (short OBX -> parsed_fields[5] IndexError when converting).
- Fix: guard each with length/type checks and raise ValueError with context; helper `first_component(field)`.
- Test: one parametrized test per malformed input asserting ValueError (or graceful default).

### R-12 med - bed-id extraction crashes on unexpected shapes
- hl7_extractor_common.py:110 (`bed_id[3]` with bed_id like `CV1`, Verified), 353-366 (`tokens[2]` for <3 tokens e.g. `EUH`, Verified; `bed_unit[0]` on empty), 358+384 (`_bed_wildcard_to_unit.get()` None -> `bed_unit.split` AttributeError, Verified with `EUHM-9999-01`), 135/141 raise ValueError for ER/PA mismatch (fine). Unknown 2-part beds silently return ('','',bed) and merge into one blank unit (log only).
- Fix: length guards; `.get(..., missing)`; raise ValueError for unmappable (or return flagged tuple).
- Test: parametrized extract_bed_id with the above inputs.

### R-13 med - PID.3/PID.5 component-count whitelist drops valid messages
- hl7_extractor_common.py:44-51, 61-66 (Verified: name `DOE^JOHN^Q` -> ValueError, message dropped)
- Only 1/2/7 name comps and 1/5 CX comps accepted; middle name/suffix/prefix (3-6 comps), CX with 4 comps rejected. pid_middle_initial is never populated.
- Fix: take name[0], name[1], name[2] by index if present; mrn = comp[0] for any len>=1.
- Test: names with 3-6 components.

### R-14 med - waveform NA values with empty samples fail the whole OBX
- hl7_datatypes.py:230-235 (Verified `['1','','3']` -> ValueError), 207 (`1e-3` NM -> int() ValueError, Verified), 166
- `list(map(int,data))` fails on '' (missing sample); NUMERIC without '.' uses int() so exponent/`NaN` fails; `int()` accepts '1_0'. Comment at 296-299 documents the "no missing values" assumption.
- Fix: map '' -> missing sentinel (nan/INT64_MIN) or use `np.array(data, dtype=float)` with ''->nan; float() fallback on ValueError.
- Test: NA with empty element; NM '1E5'.

### R-15 med - HL7 file encoding/blank-line splitting assumptions
- hl7_io.py:38, 178 (Inspected)
- `open(path,'r')` uses locale encoding with strict errors; messages declare UTF-8 and contain U+FFFD/non-ASCII (string_utils has sanitizer but it is never called by the IO path). Non-UTF-8 locale or invalid bytes -> UnicodeDecodeError for entire file. Messages split only on blank lines; back-to-back messages without a blank line are merged (second MSH overwrites first).
- Fix: `open(..., encoding='utf-8', errors='replace', newline='')`; start a new message on each line beginning with `MSH`.
- Test: file with invalid byte and two adjacent messages.

### R-16 med - get_file_list: stale/unbound bed_id and fragile numeric sort
- emory/fs_utils.py:21-30, 40; same pattern hl7_io.py:33, parquet_io.py:236 (Inspected)
- Directory depth not in {5,7,9} leaves `bed_id` unbound (NameError on first such dir) or stale from a previous directory (files attributed to the wrong bed). Sort key `x.split('-')[-1].split('.')[0]` on the full path: any filename without `-<n>.` suffix, or a dir containing '-'/'.' (e.g. `2025-10-22--12/foo.hl7`, `v1.2-x/part.hl7`) -> ValueError or wrong number. segment_id in read_hl7_file has the same bug.
- Fix: `else: bed_id='unknown'`/skip; parse `re.search(r'-(\d+)\.[^.]+$', basename)`; fall back to name sort.
- Test: tmp tree with depth 2 dir and odd filenames.

### R-17 med - wfdb_io: 1-D list path broken; failures swallowed; NaN check wrong
- io_utils/wfdb_io.py:223-226 + 274 (Verified zip TypeError on numpy scalar): for 1-D list/1-D array `row_min/row_max` are scalars -> `zip(fmt_list,row_min,row_max)` TypeError (outside try). Documented input ("1D list") is unusable.
- :122 `pmin == np.nan` is always False -> all-NaN channel reaches `int(np.floor(nan))` ValueError. Use np.isnan.
- :308-319 any wrsamp exception is logged and swallowed; function still returns file_name (silent data loss). Debug log f-strings evaluate eagerly.
- :212 file name has 1 s resolution: segments with same prefix in the same second overwrite.
- :174 author notes the adc_gain equation is wrong in the baseline>MAX_I32 branch (acknowledged TODO).
- Fix: np.atleast_1d for mins/maxs; np.isnan; re-raise (or return None); include ms in name.
- Test: wrsamp round-trip for 1-D list, all-NaN channel, constant channel, negative-only channel (no tests exist for wfdb_io).

### R-18 med - update_patient_info fails on empty input; dtype mixing
- hl7_io.py:317-358 (Inspected)
- No messages parsed (all failed/ADT-less) -> `pd.DataFrame([])` has no columns -> groupby KeyError; `pd.concat([])` ValueError. `shift(-1, fill_value='')` injects str into an int64 column (object dtype; fastparquet write likely fails or stringifies). Rows with pid '' are treated as a distinct "patient" in nunique, inflating n_pids>1 and fabricating end_t. n_pids==1 keeps only the oldest row, while comment says oldest and newest. History/current parquet hold names/MRNs in clear (privacy note).
- Fix: early-return when pat_infos empty; use int sentinel; exclude pid=='' from nunique.
- Test: update_patient_info with [] and with {''-pid, real pid} rows.

### R-19 med - read_hl7_file_for_segment bugs
- hl7_io.py:156-162, 293-299
- `fields=None` default -> TypeError iterating None. In the generic-segment branch `output.append(msg_out)` appends the same dict object per segment instance, so multiple segments of one name emit duplicates of the last one. Keys are `_OBR.None` when whole segment requested. `count` is per output, not per message.
- Fix: create `msg_out = {}` per segment; default `fields=()`; document keys.
- Test: message with 2 DG1 segments; assert 2 distinct outputs.

### R-20 med - HierarchicalMessage never stores EVN/PV2/DG1 (existing test fails)
- hl7_ds.py:56-58, 60-78 (Verified: eval/tests/python/hl7lite/test_hl7_parsing.py::test_evn_stored_for_adt fails)
- `self.evn/pv2/dg1` initialized but never assigned (commit ea8a35f "generic segment storage" left them dead). Also OBX before any OBR -> IndexError; first-wins vs last-wins for duplicate MSH/PID/PV1 silently last-wins; `label` case-sensitive while seg_names is upper-cased.
- Fix: add `elif label=='EVN': self.evn=fields` (PV2, DG1 append); guard obrs empty.
- Test: existing test; add OBX-before-OBR.

### R-21 med - _pid_codes keys never/incorrectly match; likely swapped codes
- hl7_extractor_obx.py:134-161, 187 (Verified len('GECarescap')==10 vs lookup `source[:9]`; GE source silently uses defaultcodes)
- `GECarescap` (10 chars) can never equal `source[:9]`. `PhillipsI` (double l) vs sources listed in comments (`PhilipsL_`, `PhilipsDataExport`; one l) - possibly never matches (unverified). GEUnityIS first_name=2901/last_name=3185 is the reverse of the comment at lines 103-104 (unverified which is right). Fixing the key will expose R-05.
- Fix: match with `source.startswith(prefix)`; confirm code table against samples.
- Test: per-vendor source string -> expected codes used.

### R-22 med - Signal construction leaves object half-built; repr crashes; silent overwrite
- hl7_ds.py:157-159 (early `return` for unknown OBR type leaves no `attributes`/`start_t` -> AttributeError later, uncaught), 222 (`self.target` undefined -> every Signal.__repr__ raises), 199 (attributes keyed by obx_name: duplicate-named OBX silently overwritten, Verified), 460-479 (waveform keeps only the last NA OBX per OBR; none -> row with empty channel and shared `[]`).
- Fix: raise ValueError for unknown type; remove `target`; key by channel_id or keep list; emit one row per NA OBX.
- Test: OBR with two NA OBX -> 2 rows; repr smoke test.

### R-23 med - convert_field silently returns None; shared mutable missing value
- hl7_datatypes.py:176-196 (Verified: float/list-of-float, nested list input -> None), 46 (`missing_values[list]` is one shared list, Verified `is` identity; returned into rows hl7_ds.py:351/450 and mutable)
- With as_string=True, any non-str/non-list-of-str input (nested repetitions, already-converted numbers) falls through the `if/elif` and returns None, which `get_with_default` callers then misread (e.g. extract_pid raises a misleading "Unexpected PID.3 format"). Repetitions `a~b` vs components `a^b` both become flat lists (ambiguous, tokenizer.py:88-91).
- Fix: add `else: raise ValueError`; return `list(...)`/fresh `[]` from a factory; tokenize repetitions consistently (list of lists).
- Test: convert_field(1.5, FLOAT), convert_field([['a']], STR_OR_LIST); mutate returned missing list and re-fetch.

### R-24 med - HL7 escape sequences never decoded
- hl7_tokenizer.py (whole) (Inspected)
- `\F\ \S\ \T\ \R\ \E\ \.br\ \Xhh\` stay literal; `\T\` etc. in names/ids are not unescaped, and field values containing literal separators escaped by the sender are fine only by luck. Needs MSH-2 escape char (see R-08).
- Fix: decode at leaf level lazily only when `\\` present in field (cheap check).
- Test: `DOE\T\SMITH`, `\.br\`, `\X0D\`.

### R-25 low - eval/tests/python/hl7lite/test_bed_id.py is a script, breaks collection
- eval/tests/python/hl7lite/test_bed_id.py:10-14 (Verified: FileNotFoundError '-q' / sys.exit at import)
- Reads sys.argv at import time; under pytest consumes `-q` as filename. Violates repo rule 4 (persisted tests in the real suite).
- Fix: convert to parametrized pytest over a committed small BEDS fixture.

### R-26 low - parse_time(list) only accepts `list`; Series/ndarray raise
- hl7_datatypes.py:138-142, 337-341, parse_time_tz.pyx:89 (Verified: TypeError on pd.Series)
- convert_column(DATETIME) passes a Series straight to `c_parse_time_batch(list ...)`; None/NaN elements raise TypeError (typed `str ts`).
- Fix: `.tolist()` / accept any sequence; map NaN -> NaT.
- Test: convert_column on Series with an empty string.

### R-27 low - fix_time heuristic
- hl7_datatypes.py:101-114: only exact offsets -0359/-0401/-0459/-0501 rewritten; any other skew (+0001, -0529) passes through; a naive timestamp whose last two digits are neither 00 nor 30 is also routed through the elif chain (harmless today). Document or round offsets to nearest 15 min generally.

### R-28 low - misc
- hl7_extractor_common.py:390 f-string missing `f` (logs literal `{bed_id}`); :423 branch is dead (`out_bed_id == bed_id` always); `_canonicalize_location_id` logs error per unknown bed per message (log flood).
- hl7_ds.py:173 `obr3` fetched, unused (wasted convert); :535 HL7VitalsData rebuilds all Signals (already built by super().__init__) - double parse.
- hl7_aecg_test.py is production code (imported by hl7_io) with a test-like name; pytest-collectable by pattern `*_test.py` if testpaths widens.
- parquet_io.py:153 `df2 = df.copy().drop(...)` unused full copy in error path; unused imports (shutil, datetime, ParquetFile, write); wfdb_io unused `pickle`.
- setup.py:13 `include_dirs` passed to setup() not to Extension (distutils ignores unknown option); build works here only if numpy headers are found another way (unverified); pass `Extension(..., include_dirs=[numpy.get_include()])`.
- Top-level package names `emory` and `io_utils` are generic and may collide in site-packages; emory/__init__.py empty; update_beds.sh holds user-specific paths (not shipped).
- hl7_waveform.py: ~70 channel names are hardcoded; unknown channels get 'other'/'other_waveform' (fine).
- importlib.resources.open_text (hl7_extractor_common.py:13) is deprecated 3.11+; use `files("emory").joinpath(...).open(encoding="utf-8")`. Mapping loaded at import time with an open file for the JSON.

## Test gaps (summary)
- No tests: read_hl7_file, update_patient_info, read_hl7_file_for_segment, extract_pid_from_obx, get_file_list, wfdb_io, parse_time_tz fraction/tz/DST edges, sanitize_unicode, bed canonicalization for non-EUH formats.
- eval/tests/python/hl7lite/test_smoke imports fail without lz4; parquet tests silently depend on uninstalled fastparquet (declare in dev extras / skipif importorskip).
- Avoid a full-suite run for tokenizer-only fixes: `frugal select` narrow eval/tests/python/hl7lite/test_tokenizer.py + eval/tests/python/hl7lite/test_hl7_parsing.py; pyx changes need test_datatypes + integration.

## Optimizations (expected benefit; none verified by profiling)

| ID | Where | Change | Expected benefit |
|----|-------|--------|------------------|
| O-01 | hl7_datatypes.py:230-235 LIST_OF_NUMERIC | `np.array(data.split..., dtype=float)` / `np.fromstring(sep='^')` on the raw OBX.5 string before tokenizing; keep ndarray (or array.array) instead of Python list of int/float | Largest hot path: waveform OBX.5 has ~100s-1000s of samples per OBX; 5-20x faster than per-element int()/float and 5-10x less memory per sample; tokenizer need not split/alloc str per sample |
| O-02 | hl7_tokenizer.py:82-101 | For OBX with type NA/NM, skip field-level recursion for field 5 (split lazily) ; Cython `_segment_to_fields` (cdef str.split loops) | 2-4x on tokenize; avoids per-sample str objects |
| O-03 | hl7_tokenizer.py:134-139 | `segment.strip()!=''` + `.replace('\n','\r')` + upper() in set comprehension: use splitlines once; compute seg_names while iterating | ~10-15% tokenize, fewer temporaries |
| O-04 | hl7_ds.py:303-324,396-413 | parse start/end/obx times once per distinct string (functools.lru_cache on parse_time str) and batch with c_parse_time_batch; start_t/end_t repeat across OBX | Fewer C calls (3-4 per row today); cache hit rate high within a message |
| O-05 | hl7_ds.py:535 | Remove duplicate Signal construction in HL7VitalsData | ~2x construct cost for vitals messages |
| O-06 | hl7_extractor_common.py:431-465 | lru_cache extract_bed_id on tuple(pv1_bed)/str (bed strings repeat across thousands of messages) | Removes regex/lookup/log work per message (near O(1)) |
| O-07 | hl7_io.py:317-372 | Vectorize update_patient_info (sort + groupby.agg first/last, shift via groupby) instead of per-bed Python loop and itertuples | O(beds) Python overhead -> O(1) pandas calls |
| O-08 | hl7_io.py:116-130 | Per-row loop over bed_to_pat: build interval index/merge_asof on (bed_key,start_t) | Removes O(rows x patients) Python loop |
| O-09 | parquet_io.py:140-146 | `append=True` on file_scheme='simple' rewrites the file each time (O(n^2) per hour); write one parquet per input file or use file_scheme='hive'/'drop' + final merge; set row_group_offsets | Large (comment says "VERY SLOW, 20x") |
| O-10 | parquet_io.py:104-105 | astype on whole df with `values` object lists; store values as list<float32/int16> via pyarrow engine | Smaller files, faster IO; pyarrow handles nested lists natively |
| O-11 | string_utils.py/sanitize_unicode.pyx:20-30 | Use `str.translate` with a precomputed table (or Cython buffer write) instead of per-char list append | 3-10x for non-ASCII messages; ASCII fast path already exists |
| O-12 | hl7_io.py:49 | Two full-string `.replace` copies + split('\n\n') on whole file; use `re.split` once or iterate over lines starting at MSH | Less peak memory on large files (a file is read fully into memory) |
| O-13 | parse_time_tz.pyx | `cdef` the tm struct reuse, avoid `PyUnicode_AsUTF8String` slice allocs (use PyUnicode_AsUTF8AndSize), `@cython.boundscheck(False)`; typed `ts` indexing | ~2x per call; moot if replaced per R-10 with arithmetic parser |
| O-14 | hl7_datatypes.py:149-241 | Dispatch via dict of precomputed per-datatype callables instead of `match` on tuple equality each call; drop trailing-comma tuple wrapping in DataType (`datatype[0][1]`) | Micro: tuple compare per case is ~10 comparisons per call, called per field |
