# Profiles: compiled format and recipe language

A profile holds the vendor and site rules for one institution as data: how a field such as PV1.3 is split into
named values, which table maps a unit to a canonical name, which code table a vendor uses, and which message kind an
OBR.4 value means. Profiles are authored in YAML in layers (base, vendor, site, overlay), compiled offline into one
canonical JSON file, and loaded by the core with `load_site()` (`core/parse/sites/include/hl7core/parse/sites/site.hpp`). The core has
no YAML or JSON dependency; `core/parse/sites/json.cpp` is a strict RFC 8259 reader (duplicate keys, lone surrogates,
invalid UTF-8, trailing commas and nesting beyond 64 levels are errors).

This document specifies the compiled file (`profile_format: 1`) and the recipe language that its rules use, then the
YAML authoring form and layering that the `hl7core-profile` tool compiles into it, and the coding tables a profile can
pin. A worked example is `eval/tests/core/fixtures/profile/site_a.json` (compiled) and `site_a.yaml` (authored, layered on
`base.yaml` and `vendor/alpha.yaml`).

Contents: [Conventions](#conventions), [Top level](#top-level), [Tables](#tables), [Recipe sets](#recipe-sets),
[Rules](#rules), [Predicates](#predicates-when), [Templates](#templates), [Transforms](#transforms),
[then and post](#then-and-post), [Vendors](#vendors), [Dispatch](#dispatch),
[Examples](#examples), [Errors](#errors-and-validation), [Resolver](#running-a-profile),
[Authoring in YAML](#authoring-in-yaml), [Layers and merge](#layers-and-merge), [The hl7core-profile tool](#the-hl7core-profile-tool),
[Coding tables](#coding-tables), [The Emory profile](#the-emory-profile), [Verifying your own data](#verifying-your-own-data),
[Differences from the legacy code](#differences-from-the-legacy-code).

## Conventions

- Unknown keys are rejected everywhere, so a misspelt key never silently does nothing. Where a `note` key is allowed
  (rules and `then` steps) it is ignored.
- Lists keep their order and the order is meaning: rules are tried top to bottom, `take` assigns in key order, `then`
  steps run in sequence.
- Every value a rule produces is a string. A missing value is the empty string (the legacy `missing_values[str]`).
- Names you choose (tables, recipe sets, outputs, rule ids) are plain text. Output names must match
  `[A-Za-z_][A-Za-z0-9_]*` and must not be one of `components text all any not test of` or `c<number>`.
- Regular expressions are an RE2-compatible subset of ECMAScript (see [Regular expressions](#regular-expressions)), run by
  the library's own linear-time matcher. They search (unanchored): write `^` and `$` to anchor. `\d` is ASCII.

## Top level

```json
{
  "profile_format": 1,
  "name": "site_a",
  "layers": ["base", "vendor/alpha", "site/a"],
  "tz": {"zone": "America/New_York", "repair": [{"snap_offset_minutes": 1}]},
  "tables": {}, "recipes": {}, "vendors": [], "dispatch": [], "kinds": {}, "value_rules": [], "coding": []
}
```

| key | type | meaning |
|---|---|---|
| `profile_format` | integer, required | must be `1`; any other value is `bad_format` |
| `name` | string, required | the profile's name |
| `layers` | array of strings | informational: the layers merged into this file, in order (base first) |
| `tz` | object | time-zone policy, see below; consumed by `TimeParser` (`core/parse/parsers/include/hl7core/parse/parsers/time.hpp`) |
| `tables` | object | [tables](#tables) |
| `recipes` | object | [recipe sets](#recipe-sets) keyed by name; by convention `pv1_3`, `pid_3`, `pid_5`, `pid_18`, `obx_3`, `obx_6` |
| `vendors` | array | [vendor layers](#vendors) with per-vendor code tables |
| `dispatch` | array | [kind dispatch](#dispatch) rules |
| `kinds` | object | [records and options](#kinds) of the dispatched kind names (bed-centric row builder) |
| `options` | object | builder options (ISS-146): `error_text_max_bytes` (integer 0..2147483647, default 1048576, the policy constant `kDefaultErrorTextMaxBytes` (1 MiB) that bounds the memory of one error row) caps the `text` of `message_unrouted` / `message_error` rows (`truncated` set); `default_version` (string, e.g. `"2.5.1"`; ISS-410) names the HL7 version whose tables an empty or unknown MSH-12 uses, must be a generated version (else `bad_value` at `/options/default_version`), default the latest generated version; `memo_entries` (integer 2..2147483647; ISS-410) sets the entries of each memo (per recipe set, OBX-3, dispatch), default derived from the profile: the rows of its tables plus its vendor, dispatch and value rules, at least 2; a Session option `memo_entries` overrides it; the memo size changes speed only, never the rows; `period_units` (object, ISS-410) is the table that converts the value of a waveform period OBX to `sample_period_ms` by its OBX-6 unit (component 1, else 2; ASCII-case-insensitive): a name maps to a number n > 0 (ms per unit: `value * n`) or to `{"frequency": n}` (`n / value` ms, value > 0); an entry adds to or replaces the defaults, which come from UCUM: the second `s` with the prefixes `m`, `u` and the micro sign (`ms`, `us`, `µs`, `s`), the older spellings `msec` and `sec`, and `Hz` and `/s` (frequency 1000). Unit not in the table: `errors.period_unit`; layers merge it by key; `max_message_bytes` (integer 1..2^63-1; ISS-450) rejects a longer message before any parse as `errors.too_large` with one `message_error` row, and bounds the recipe rewrite work per call; absent: no limit; a Session's own `max_message_bytes` (C `hl7c_session_create_limited`, Python `Session(..., max_message_bytes=N)`) overrides it; `visit_id_sources` (array of distinct `"PV1-19"` / `"PID-18"`, at least one; ISS-502) orders the sources of the visit ID (the visit ID rule): the first one a message sends names its visit, a source not listed is not used; default `["PV1-19", "PID-18"]` (the visit number, then the account). The ADT state keys a stay on it, and an account merge (A35/A41/A36/A44) merges the PID-18 visit names too only when `"PID-18"` is listed (D15, ISS-525); every record's `visit_id` follows it (ISS-507): `adt_event` (as sent) and `visit_to_bed` (the surviving ID after merges); `visit_id_pid18` / `visit_id_pv119` keep both candidates as sent |
| `header` | object | (DES-056) header recipe slots `pv1_3`, `pid_3`, `pid_5`, `pid_18`, each `{field, recipe, outputs}`: `field` a field reference (`PID.3`), `recipe` an existing recipe set, `outputs` 1..3 output names of that set, in slot order. An omitted slot keeps its default (`PV1.3` -> `pv1_3` [hospital, unit, bed]; `PID.3` -> `pid_3` [mrn]; `PID.5` -> `pid_5` [last_name, first_name, middle_initial]; `PID.18` -> `pid_18` [visit]). The session's recipe input reads the slot's `field`, which must stay in its default segment (else `Session` throws `invalid_argument`); the raw columns (`bed_raw`, `patient_id_raw`, `patient_name`) keep PV1-3, PID-3, PID-5 |
| `rejects` | array | (DES-056) the reject codes that apply, from `utf8`, `parse`, `multiple_msh`, `missing_pid`; default all four. `utf8` and `parse` are mandatory (a list without one is `missing_key` at `/rejects`); only `multiple_msh` and `missing_pid` may be left out. Unknown or repeated code: `bad_value` |
| `examples` | array | [executable examples](#examples): read by the profile tool only; the runtime loader ignores the key (a compiled profile carries none) |
| `coding` | array | pinned [coding tables](#coding-tables) (REQ-038): `{id, version, sha256, file?}` (`sha256` is 64 lowercase hex). `load_site` only format-checks it; the pin loader `load_pinned_coding()` (`tools/codegen/profile/coding_compile.hpp`) opens and verifies the files |

`tz`: exactly one of `zone` (an IANA name, resolved at run time by the time parser) or `fixed_offset_minutes`
(integer, -1439..1439, for hosts without tzdata). Real UTC offsets are multiples of 15 minutes (`-0500`, `+0530`,
`+0545`), so an explicit offset in a timestamp is used as is when it is on that grid. `repair` is an array of
`{"snap_offset_minutes": 1..7}` rules (several rules: the widest wins): an off-grid offset within that many minutes of the
nearest 15-minute multiple is snapped to it (`-0359` becomes `-0400`, `+0544` becomes `+0545` with 1); any other off-grid
offset, or one that would snap to 24 h, is `bad_offset`. Without a `repair` block the tolerance is 0, so every off-grid
offset is `bad_offset`. The tolerance is limited to 7 so the nearest grid point is unique.
Fold keys (DST fold resolution below; ISS-267, DES-049). The defaults are derived per fold: L is the length in minutes of
the fold window at hand (60 for America/New_York, 30 for Australia/Lord_Howe), never per zone:

| Key | Range | Default | Meaning |
|---|---|---|---|
| `ambiguous_walkback_minutes` | integer 0..60 | 5 | K, the clock skew: how far content may run ahead of MSH-7, and the step back of a sender's MSH-7 that is still in order; `K_eff = min(K, L)` |
| `max_message_delay_minutes` | integer 0..60 | derived: `L - K_eff` | D: how far content may lie before MSH-7 (rule 4), and a sender's delay before it has learned one (rule 3, cold start); `D_eff = min(D, L - K_eff)`, so D + K never exceeds L |
| `fold_anchor_window_minutes` | integer 0..1440 | derived: `max(D_eff, K_eff)` | W: an MSH-7 more than W from every fold window is far and anchors nothing (rule 2) |
| `ambiguous_default` | `first` / `second` | `first` | occurrence taken when nothing decides (rule 6) |
| `sender_stats_half_life_hours` | integer 1..8760 | 24 | half-life, in the sender's MSH-7 time, of its learned delay and gap (rule 3) |

A site profile must have `tz` (ISS-119): the compiler rejects a root layer that `extends` other layers without its own
`tz` (`missing_key` at `/tz`; inheriting the base layer's UTC does not count), and `load_site` rejects a compiled
profile whose `layers` lists two or more layers and has no `tz`. Base and other extended layers may omit it.

DST (ISS-119, REQ-020). An offset-less local time is read in the profile zone with its DST rules; a timestamp with an
offset keeps it; stored values are int64 UTC nanoseconds. A local time in a spring-forward gap is shifted forward by the
gap (New York 2024-03-10 02:30 is 03:30 EDT). A local time in a fall-back fold occurs twice; `TimeParser::parse` returns
the first (DST) occurrence F and sets `fold_seconds` to the fold length L; the second is S = F + L. `TimeResolver`
(DES-049, ISS-267) picks the occurrence from the message's MSH-7, the anchor, so a cell's time does not depend on the
order the cells are read in, and a message across the rollback resolves each time on its own:
1. an explicit offset is exact (an MSH-7 with one inside a fold window, at or after the transition, makes its sender
   sticky in that window);
2. an MSH-7 more than W from every fold window anchors nothing;
3. MSH-7 per sender (raw MSH-3 + MSH-4), against P, the sender's last MSH-7. Outside the fold windows, where a step back
   is unambiguous, the sender learns a `delay` (how far a late MSH-7 falls behind P; not learned at L or more) and a `gap`
   (time between in-order MSH-7), each a decaying maximum. Inside a window, with d = P - F and G = max(gap, K): no history
   -> `ambiguous_default`; sticky in this window -> S; d <= K -> F (in order); d <= delay (D_eff before one is learned) ->
   a late message, F, unless d >= L - G: then nothing tells a late message from a fold step and `ambiguous_default`
   decides; S - P <= G -> S, the fold step, and the sender becomes sticky; else a late message, F. With the defaults a
   fold step therefore needs the two messages within about K of the rollback (01:59 EDT -> 01:00:30 EST), while 01:50 ->
   01:00 is a 50-minute late message;
4. a content time takes the occurrence in (A - D_eff, A + K_eff] of the anchor A (one candidate for the defaults); a
   time equal to MSH-7's wall time takes MSH-7's occurrence;
5. (no usable anchor; ISS-268) content evidence: the start/end roles of OBR-7, OBR-8 and OBX-14 and the sender's content flag
   (docs/DESIGN.md, DES-049). Roles are parse_plan data (`tools/codegen/data/engine_policy.yaml`), not profile keys; no new `tz` keys;
6. otherwise `ambiguous_default` (counted `fold_second` when it is the second, and `fold_unresolved`; ISS-269).
Session and a `ParsePlanExtractor` with its own stream begin each accepted message once (a reject or a
throwing call leaves the senders as they were); an extractor sharing a stream (`set_time_stream`) relies on the stream's
owner to begin it.
Fold anomaly counters (ISS-269, DES-049; `time.<name>` in every report, always on, no `tz` key): `fold_out_of_order` and
`fold_ambiguous` (messages, per fold window), `fold_delay_not_learned` (message), `fold_end_before_start` (OBR-7/OBR-8 or
OBX-14 start/end pair, end strictly before start, one of them a fold value), `fold_unresolved` (value). The cause counters and
`fold_unresolved` add up independently. Counted once per message at the owner's successful end of the message; a rejected or a
thrown (rolled-back) message counts nothing; content `fold_unresolved` is per stored value, so a throwing store call keeps it.
The end check runs only for a message that resolved a fold cell. Debug: a sink (`set_debug_log`, docs/DESIGN.md) gets one line
per event, `hl7core: fold_out_of_order message 41 MSH[1]-7 (rule 3d)`: the message ordinal and the field, never a time value,
MSH-10 or sender; off by default.

Leap second (ISS-136, REQ-020). The epoch has none, so `23:59:60` written on 06-30 or 12-31 (fractions allowed, with or
without an offset) is 23:59:59 plus one second: next-day 00:00:00 with the same fraction, which then goes through the
normal zone resolution (gap, fold, `TimeResolver`) like any other local time; the reported offset is that of the resulting
instant. Every other second 60 or 61 stays `bad_time`; short forms without seconds are unaffected.

`TimeParser(const TzSpec&)` (`Site::tz`) parses `YYYYMMDDHHMMSS[.f{1,9}][+/-HHMM]` (also DT `YYYYMMDD` and the short `YYYY`, `YYYYMM`, `YYYYMMDDHH`, `YYYYMMDDHHMM`, missing parts at the start of the period) to int64 UTC nanoseconds plus the applied offset
in minutes; errors are a `TimeErr` value (`too_short`, `bad_offset`, `out_of_range`, `no_zone`, ...), never an
exception. A timestamp with an offset uses it (after `repair`); an offset-less one is read in the profile's zone, UTC when
there is no `tz`. No process-global `TZ` is touched, so profiles with different zones coexist in one process, and one
`TimeParser` is safe to share across threads. The zone's transitions are copied out of the system tzdb once, in the
constructor (libstdc++'s lazy `get_info` cache races under TSan); a host without tzdata should use `fixed_offset_minutes`.

## Tables

```json
"tables": { "units": { "4TN": ["NORTH", "NORTH-4TN"], "ICU": ["AGH", "AGH-ICU"] } }
```

A table maps a key to an array of strings (a row). Rows may have different lengths. Tables are inline and small; large
coding tables belong in `coding`. A table can be the subject of a lookup transform (`table_lookup`) or a membership
test (`in_table`, which looks at the keys).

## Recipe sets

```json
"pv1_3": { "outputs": ["hospital", "unit", "bed"], "max_components": 11, "rules": [], "post": [] }
```

| key | meaning |
|---|---|
| `outputs` | required, non-empty: the output names, unique; the order is the order results report them |
| `max_components` | optional, 1..64 (default 64): the largest `$n` a template may use where a rule does not fix the count |
| `select` | optional `{"component": 1..64, "prefer": [codes]}` (ISS-142): for a repeating field the row builder feeds the first repetition whose component N equals the earliest `prefer` code (a code earlier in the list outranks repetition order), else the first repetition; no `errors.shape` is counted for it. Base profile: `pid_5` selects XPN.7 `L`; a site layer opts PID-3 in with `select: {component: 5, prefer: [MR]}` (CX.5). The resolver itself ignores it |
| `rules` | ordered rules, see [Rules](#rules) |
| `post` | `then` steps applied after the winning rule's own `then` steps (a common canonicalisation stage) |

The input of a recipe set is one field's text. It is split on the message's component separator (without decoding
escapes) into components numbered from 1. More than 64 components gives the result code `input_too_wide`.

## Rules

```json
{"id": "epic", "when": {"components": 11, "c11": "DEPID"},
 "take": {"hospital": "$4", "unit": "$9", "bed": "$3"},
 "then": [ ... ]}
```

| key | meaning |
|---|---|
| `id` | required, unique in the set; reported as the rule that fired |
| `when` | [predicate](#predicates-when); absent or `{}` always holds |
| `take` | object output name -> [template](#templates); assigned in key order, a template may read the outputs assigned before it |
| `then` | ordered [rewrite steps](#then-and-post) |
| `fail` | `true`: an explicit error rule; the result is `rule_failed` (use for the shapes the legacy code rejected). Excludes `take` and `then` |

A rule needs `take` or `fail`. The first rule whose `when` holds fires; later rules are not looked at. No rule
matching is the result code `no_match`. A rule whose `when` is identical to an earlier rule's can never fire and is
rejected as `shadowed_rule`.

## Predicates (`when`)

A `when` is an object; its keys all have to hold (all-of). Keys:

| key | holds when |
|---|---|
| `components` | the component count equals the integer, or one of the integers in the array (1..64) |
| `c<N>` (`c1` ... `c64`) | the string test holds for component N (a component beyond the count reads as the empty string) |
| `text` | the string test holds for the whole input text |
| `test` | an object `{ "of": <template>, <string test> }` (or an array of them): the test holds for the template's value, e.g. `{"of": "{unit} \| take_before(' ')", "in_table": "hospitals"}` |
| `<output name>` | the string test holds for the current value of that output; only inside `then` and `post`, where outputs exist |
| `all` | array of predicates, every one holds |
| `any` | array of predicates, at least one holds |
| `not` | the predicate does not hold |

A **string test** is a plain string (equality) or an object whose keys all have to hold:

| key | holds when the subject |
|---|---|
| `equals` | equals the string |
| `starts_with`, `ends_with`, `contains` | has that prefix, suffix or substring |
| `regex` | matches the regular expression somewhere (search) |
| `one_of` | equals one of the strings in the array |
| `in_table` | is a key of the named table |
| `icase` | boolean, default false: ASCII case-insensitive `equals`, `starts_with`, `ends_with`, `contains`, `one_of`, `regex` |

Regex captures: a successful positive `regex` test (not under `not`) saves its groups for `%n` in the rule's templates.
The last regex that matched provides them.

### Regular expressions

The matcher (ISS-392) runs in time linear in the text (program size x text length), with bounded memory, never recurses
and never throws. On every pattern it accepts, its results (match, groups, `regex_rewrite` output) equal libstdc++
`std::regex` with ECMAScript syntax in the "C" locale, which earlier versions used.

Grammar (bytes; the pattern is ASCII except literal bytes outside a class):

```
regex  := alt
alt    := concat ('|' concat)*            empty branches allowed: (|a), a|
concat := piece*
piece  := atom quant? | assert            an assertion takes no quantifier
quant  := ('*' | '+' | '?' | '{n}' | '{n,}' | '{n,m}') '?'?     a trailing '?' makes it lazy
atom   := '(' alt ')' | '(?:' alt ')' | '.' | class | escape | literal
assert := '^' | '$' | '\b' | '\B'
escape := '\' (d D w W s S | t n r f v | x HH with HH <= 7F | any ASCII punctuation)
class  := '[' '^'? item+ ']'              '-' is literal only first or last
item   := byte | byte '-' byte (lo <= hi) | '\' (d D w W s S)
byte   := an ASCII byte other than '\' and ']', or '\' (t n r f v | b = 0x08 | x HH | punctuation)
literal:= any byte other than ^ $ \ . * + ? ( ) [ ] { } |
```

Meaning: `^` matches only at the start of the text and `$` only at its end (no multiline). `.` is any byte but `\n` and
`\r`. `\d` is `[0-9]`, `\w` is `[A-Za-z0-9_]`, `\s` is `[ \t\n\v\f\r]`; bytes 0x80 and above belong to no class.
`icase` folds ASCII letters only. Alternatives and repeats are tried in ECMAScript order (leftmost, then the first
alternative, greedy or lazy as written).

Counts (language rule, RE2's limit): `n` and `m` are at most 1000, and so is the product of nested counts
(`(?:a{10}){100}` is accepted, `(?:a{100}){11}` is not).

Rejected with `bad_regex`:

| form | example |
|---|---|
| backreferences | `\1` ... `\9`, `\k<n>` |
| lookaround, named groups, inline flags: any `(?` other than `(?:` | `(?=a)`, `(?<n>a)`, `(?i)a` |
| unbalanced `(`, `)`, `[`; a bare `{`, `}` or `]`; a `\` at the end | `(a`, `a)`, `a{`, `}`, `a\` |
| escapes outside the list above | `\0`, `\cA`, `A`, `\p{L}`, `\q`, `\x80` |
| POSIX bracket forms, empty classes, non-ASCII in a class | `[[:alpha:]]`, `[]`, `[^]`, `[é]` |
| a class escape in a range, a reverse range, a `-` neither first, last nor a range | `[\d-z]`, `[z-a]`, `[a-b-c]` |
| nothing to repeat, a repeated quantifier, a quantified assertion | `*a`, `a**`, `a{2}{3}`, `^*`, `\b?` |
| counts over the limit | `a{1001}`, `(?:a{100}){11}` |
| `*`, `+` or `{n,}` on a body that can match empty | `(a*)*`, `(?:a\|)+`, `(?:x?)*` |

The last row is where libstdc++ results depend on its backtracking order (it lets such a body run twice at one position,
which changes the match and its groups); the matcher rejects the shape instead of copying that rule.

## Templates

A template is a string: a head, then optional transforms separated by `|`.

```
"MHPICUL1%1"                     head only
"$2 | take_before(' ') | table_lookup('units', '$2')"    head, then two transforms
```

Head forms:

| form | value |
|---|---|
| `$n` | component n of the input (1-based; all following digits belong to n); `$0` is the whole text; beyond the count it is empty |
| `{name}` | the current value of an output; in `take` only an output assigned earlier in the same `take`, in `then`/`post` any output |
| `%n` | capture group n (one digit) of the last matching regex predicate of the rule or step; `%0` is the whole match |
| other text | literal |

Escapes by doubling: `$$` is `$`, `{{` is `{`, `}}` is `}`, `%%` is `%`, `||` is `|`. Blanks just before the first
transform `|` are dropped. In a transform's argument list, quoted arguments use single quotes (`\'` and `\\` are
escapes inside them; other backslashes are kept as written, so regex escapes need no doubling) and the `|` inside
quotes is literal.

## Transforms

Applied left to right to the value built so far. The vocabulary is fixed at these four (R7: exactly what the shipped
profiles use); any other name, including the removed `trim`, `upper`, `lower`, `prefix`, `suffix`, `replace`,
`zero_pad`, `int_pad` and `take_after`, is `unknown_transform` from both `load_site` and `hl7core-profile`.

| transform | effect |
|---|---|
| `take_before('s')` | keep the text before the first `s` (non-empty); unchanged when absent |
| `regex_rewrite('re', 'repl')` | replace every match (case-sensitive; after an empty match the search goes on at the next byte, as `std::regex_replace`); in `repl`, `$&` and `$0` are the match, `$n` or `$nn` (two digits taken when present) a group (empty when absent or unmatched), `` $` `` and `$'` the text before and after the match, `$$` a `$`; any other `$` stays; `repl` ends at a NUL byte |
| `table_lookup('table', 'default', col)` | the value as a key: column `col` (default 0) of its row; otherwise the default (a quoted head, default empty) |
| `recipe('set', 'output', 'default')` | run another recipe set with the value as its input and take its output; with a default, a failure of that set gives the default; without one, the failure fails the calling rule (`rule_failed`) |

`recipe()` calls may nest but not recurse (`recipe_cycle`). What a removed transform did is written with the rest of
the language: affixes are literal head text (`X$2`, `%1-0%2`), padding or case variants are a `regex` predicate in a
`then` step that rewrites the output (`{"when": {"bed": {"regex": "^(410[78])-(\\d)$"}}, "set": {"bed": "%1-0%2"}}`),
and text after a separator is a `regex` capture (`{"c1": {"regex": "-(.*)$"}}` then `%1`).

The whole rule vocabulary is: rule keys `id`, `when`, `take`, `then`, `fail`, `note`; set keys `outputs`,
`max_components`, `rules`, `post`, `select`; predicate keys `components`, `c<N>`, `text`, `test` (`of`), output names,
`all`, `any`, `not`; string tests `equals` (or a plain string), `starts_with`, `ends_with`, `contains`, `regex`, `one_of`,
`in_table`, `icase`; template heads `$n`, `{name}`, `%n`, literal text; and the four transforms above.

## then and post

A `then` list rewrites outputs after `take`: each step is `{"when": predicate, "set": {output: template}}`, run in
order, and every step whose `when` holds applies (unlike rules, there is no first-match). A step sees the effect of
the earlier ones, and inside one `set` the assignments also run in key order. Output predicates work here:

```json
"then": [
  {"when": {"unit": "PACU", "hospital": "Alpha General Hospital"}, "set": {"bed": "AG{bed}"}},
  {"when": {"unit": "NLIC"}, "set": {"unit": "NLICU", "bed": "NL{bed}"}}
]
```

`post` on the recipe set has the same form and runs after the winning rule's `then`. It is where a canonicalisation
that every shape shares lives (the unit and hospital tables, the "likely ADT" test). `post` does not run when no rule
fired or the rule failed.

## Vendors

A vendor layer carries a per-vendor code table (the shape of the legacy `_pid_codes`) selected by message content:

```json
{"id": "vendor_a", "match": {"field": "OBR.21", "starts_with": "AlphaDev"},
 "codes": {"mrn": "SCH:101", "visit": "SCH:102"}}
{"id": "vendor_default", "default": true, "codes": {"mrn": "SCH:1"}}
```

`match` is `{"field": "SEG.n", <string test>}` over the whole text of the first segment SEG in the message (up to
four upper-case characters). `Resolver::vendor_for(message)` returns the first vendor whose `match` holds, else the
vendor marked `default`, else null; `Vendor::code(role)` returns the code for a role (empty if none). Roles are free
text (`mrn`, `visit`, `first_name`, ...).

## Dispatch

`dispatch` maps message content to a kind name: `{"id", "field": "OBR.4", "when": predicate, "kind": "waveform",
"requires"?: {"field": "MSH.9", "when": predicate}}`. The predicate sees the field's components (`components`, `cN`, `text`,
`test`; no outputs). `requires` is a second predicate on another field that must also hold (the IHE layer uses it for the
MSH.9 `ORU` guard of the OBR.4 kinds). `Resolver::kind_for(message)` returns the kind of the first rule that holds, each
rule (and its `requires`) reading the first segment with its tag, or an empty view. `Resolver::kind_for(message, seg)`
dispatches one segment (per OBR): rules on a field of that segment's tag read that segment, the others the first segment
with their tag; the bed-centric builder calls it once per OBR, so one message may yield several kinds.

## Kinds

`kinds` (REQ-068, docs/HL7CORE_PY.md section 2) maps a dispatch (message) kind name to the record it fills and its options,
read by Session (`core/parse/include/hl7core/parse/session.hpp`); `load_site` does not require it, Session does.

```json
"kinds": {
  "vitals":   {"record": "numeric_sample", "rows": "per_obx", "map": ["header", "obx_codes"],
               "channel_type": {"table": "channel_to_type", "default": "other"}},
  "waveform": {"record": "waveform_segment", "rows": "per_sample_obx", "map": "header", "sample_value_type": "NA",
               "sample_period": {"name_contains": "TIME_PD_SAMP", "unit": "ms"}},
  "adt":      {"record": "adt_event", "map": "header"},
  "lab":      {"record": "lab_result", "family": "patient"}
}
```

| key | meaning |
|---|---|
| `record` | (`output` until ABI 6, R22: an `output` key is now `unknown_key`) required: `numeric_sample`, `alarm`, `waveform_segment` (family `bed`), `adt_event` (family `adt`), `lab_result` (family `patient`: reserved, counted `delayed_kind`, no rows); anything else is `bad_value` |
| `family` | optional; must equal the output's family (`bed`, `adt`, `patient`), else `bad_value` |
| `rows` | optional; must equal the output's granularity: `per_obx` (numeric_sample, alarm, lab_result), `per_sample_obx` (waveform_segment), `per_message` (adt_event) |
| `map` | `header` (a visit_to_bed observation from PID/PV1 at MSH-7) and/or `obx_codes` (bed kinds only: one from the vendor OBX patient codes at OBR-7; ISS-444: the OBX under every OBR of every `obx_codes` kind in the message, the first value per role in segment order, at the OBR-7 of the OBR whose OBX gave the first code); a string or a list |
| `channel_type` | bed kinds: `{"table": T, "default": D}`: channel name (OBX-3 `obx_3` name) -> the first value of T's row, else D; an unknown T is `unknown_table` |
| `sample_value_type` | waveform_segment only: the OBX-2 of the sample OBX (empty: every OBX but the period one) |
| `sample_period` | waveform_segment only: `{"name_contains": S, "unit": "ms"}` marks the period OBX by OBX-3 name; `unit` (ISS-410; was: must be `ms`) names the unit of a period OBX whose OBX-6 is empty, one of the `options.period_units` names (case-insensitive; default `ms`), else `bad_value` at `.../unit` |

A dispatched kind with no `kinds` entry (such as `unknown`) is counted `unknown_kind` by the builder, which rejects a profile
that has no `kinds` key at all.

Record column sources (`profiles/records/common.yaml`, `source:`) differ from `Message.get`: `SEG-N` is the whole field (all
repetitions), `SEG-N[1]` the first repetition, and `SEG-N.C` component C of the FIRST repetition. `Message.get(seg, f,
repetition=0, component=C)` (and `hl7c_message_get`) does not split repetitions when `repetition` is 0, so components cross them.
Example, field `a^b~c^d`: source `SEG-N.2` = `b`; `get(seg, N, 0, 2)` = `b~c`; `get(seg, N, 1, 2)` = `b`.

## Value rules

`value_rules` choose the value engine (`f32`, `f64`, `i16`, `i32`, `dt`; ENGINES.md) for fields of a message, overriding the parse_plan_routing's
level-1 answer (OBX.2 for OBX.5, else the generated table by HL7 version): `{"id", "engine": "f64", "fields": ["OBX.5"],
"tests": [{"field": "MSH.9", "when": predicate}, {"field": "OBX.3", "when": predicate}]}`. `fields` defaults to OBX.5; every test
must hold; a test on a field of the same segment as the decoded field reads that segment (OBX.2, OBX.3), a test on the segment's
parent (OBR for an OBX, ISS-443) reads the nearest OBR before it (none: the test fails), any other reads the first segment with that
tag (MSH.9). `Resolver::plan_for(message, segment, field)` returns the parse_plan of the first rule that holds, else
the level-1 parse_plan; `plan_for(...).single_engine()` is its engine when the parse_plan is a single stream. `Resolver::rule_plan_for`
(same arguments) returns only the first holding rule's parse_plan, or none (ISS-570): a ParsePlanExtractor with value rules takes the
level-1 answer from its own caches (for OBX.5 the OBX.2 memo, which also counts ED / RP values, even when a rule overrides the plan)
and asks the rules only for an override, and only for a field some rule names. Besides the per-message and per-parent test caches,
each test whose condition reads only its field's text keeps its last text's answer (with the component separator), across messages:
OBX-2 types and OBR-4 codes repeat, so most tests are a compare (ISS-570, 2026-12-02; it replaced a memo of whole-rule answers keyed
by every tested field, which cost more than it saved where one OBR covers many OBX). An unknown engine, `none`, or one not built (`i64`) is `bad_value`. Each rule that selects `f64` or `i64` is the
reviewed approval of that use. No rules means no evaluation; `parse()` never calls the parse_plan_routing.

## Examples

`examples` are executable tests carried with the profile: `{"id"?, "set", "in", "code"?, "rule"?, "out"?}` where `in`
is the input text, `code` the expected result code (default `ok`), `rule` the expected rule id, and `out` expected
output values. The profile tool owns them (ISS-286): `parse_examples` validates them (the errors below, with
`/examples/i/...` paths) and `check_examples(profile, examples)` (`tools/codegen/profile/profile_yaml.hpp`) runs them and
lists the ones that differ. `compile` runs them and writes none into the compiled JSON; `check` and `examples` read them
from YAML or from a JSON profile's `examples` key. The runtime loader ignores the key and nothing at run time uses it.

## Errors and validation

`load_site` returns a `SiteError {code, path}` and never throws. The path is JSON-pointer-like
(`/recipes/[0]/rules/2/take/[1]`): fixed words are schema keys, numbers are array indexes and `[i]` is the member index
of an object member whose name you chose. Neither the code nor the path ever contains text from the profile. One code
per defect class:

| code | defect |
|---|---|
| `json_syntax` | not valid JSON (`offset` and `json_error` say where and why) |
| `wrong_type`, `missing_key`, `unknown_key`, `bad_value` | structural |
| `bad_format` | `profile_format` is not 1 |
| `reserved_name` | an output name that is a predicate keyword |
| `unknown_table`, `unknown_recipe`, `unknown_transform` | a reference to something that does not exist (`unknown_transform`: a step name outside the [fixed vocabulary](#transforms)) |
| `duplicate_id` | the same rule, vendor, dispatch or example id twice, or an output declared twice |
| `shadowed_rule` | a rule whose `when` equals an earlier rule's |
| `bad_regex` | outside the regex grammar or its limits ([Regular expressions](#regular-expressions)): e.g. backreferences, lookaround, named groups, inline flags, counts over 1000, a repeat of a body that can match empty |
| `undefined_output` | a reference to an output that is not declared, or not yet produced (`take` reading a later output, `when` of a rule reading any output) |
| `component_range` | `$n` beyond the component count the rule's `when` declares (or `max_components`) |
| `bad_capture` | `%n` with no regex group n in the rule's `when` |
| `bad_template`, `bad_predicate` | syntax errors in a template or predicate |
| `recipe_cycle` | `recipe()` calls that recurse |
| `coding_missing`, `coding_hash_mismatch`, `coding_version_mismatch` | a pinned coding table: profile tool codes (its `PinError`), reported by the pin loader `load_pinned_coding()` (`tools/codegen/profile/coding_compile.hpp`), not `load_site()`; not site error codes since ABI 8 (ISS-403; see [Coding tables](#coding-tables)) |

## Running a profile

```cpp
LoadResult lr = load_site(json);               // lr.site is shared_ptr<const Site>, immutable
Resolver r(lr.site);                           // one per thread; memo sized from the site (derived_memo_entries; options.memo_entries overrides)
const Result& res = r.resolve("pv1_3", field_text, msg.separators());
if (res.ok()) use(res.get("unit"));               // res.code, res.rule_id: codes and ids only
```

`resolve` memoizes by input text in a bounded per-set table (least-recently-used eviction): a hit allocates nothing and returns a
reference that stays valid until the next `resolve` on that Resolver. Memoized and unmemoized results are identical.
The `Site` is immutable and shared by all threads; each thread owns its `Resolver`.

## Authoring in YAML

A profile is authored in YAML with the same structure and key names as the compiled JSON above, plus `extends`. The
compile tool merges the layers, writes canonical JSON and runs `load_site` on it, so every validator class above is
enforced. Differences from the compiled form:

- `profile_format` defaults to 1 and `layers` is computed (an authored `layers` is ignored).
- `extends: [layer, ...]` names the layers this file builds on (see [Layers and merge](#layers-and-merge)).
- `name` and every section are optional in a layer; the merged result needs `name`.
- Duplicate keys and explicit tags other than `!!str` are errors.

**Quote what YAML would coerce.** YAML 1.1 and 1.2 readers turn some plain scalars into non-strings, and different
readers disagree. The tool therefore rejects (class `unquoted_coercible_scalar`) any plain scalar in a string position
that is: empty or `~`; `null`, `true`, `false`, `yes`, `no`, `on`, `off`, `y`, `n` in any case; an integer or float
in any form (`0123`, `10001`, `1e3`, `.5`, `1_000`, `1,000`, `0x1F`, `0o17`, `0b101`, `.inf`, `.nan`); a sexagesimal
(`1:30`); a date or timestamp (`2001-12-14`). String positions are every table key and value, test operand
(`equals`, `one_of`, ...), template, vendor code, example input and output, id and name. Quote it (`"NO"`, `"0123"`).
Plain scalars that are not coercible (`4G`, `T4??-01`, `EUH-4G`, `4107-01`) need no quotes. Numeric positions
(`profile_format`, `components`, `max_components`, `snap_offset_minutes`, `fixed_offset_minutes`) take a plain decimal
integer without leading zeros (`bad_scalar_type` otherwise; a quoted number there is a `wrong_type` from the loader);
boolean positions (`fail`, `default`, `icase`) take plain `true` or `false`.

```yaml
name: site_a
extends: [base, vendor/alpha]
tz: {zone: America/New_York}
tables:
  units:
    "4G": [NORTH, NORTH-4G]
    "NO": [x, y]            # quoted: a plain NO would be read as false
recipes:
  pid_3:
    rules:
      - {op: replace, id: plain, when: {components: [1, 5]}, take: {mrn: "$1"}}
```

## Layers and merge

`extends` names layer files, resolved as `NAME.yaml` (name segments of letters, digits, `_ - .` separated by `/`, no `..`)
first in the extending file's directory, then in `--profiles DIR` if given, else in the root file's directory and its
parent (`profiles/` for `profiles/sites/x.yaml`). A missing layer is `unknown_extends`, a cycle `extends_cycle` (path
`/extends` or `/extends/N`). Layers are applied depth first in `extends` order and the file itself last, so later wins; a
layer reached twice (a diamond) is applied once, at its first position. The compiled `layers` records the applied names:
each extended layer as written in `extends`, the root by its `name`.

Merge semantics, per section:

| section | rule |
|---|---|
| `name`, `profile_format`, `tz`, unknown keys | the later layer's value replaces (a `tz` replaces as a whole) |
| `tables` | merge by table name, then by key: a later key replaces the whole row, new keys are added |
| `recipes` | by set name; within a set `outputs`, `max_components` and `post` are replaced when given; `rules` merge by rule `id` through ops (below) |
| `kinds` | merge by kind name, then by key: a later key replaces that key, new kinds are added |
| `vendors`, `dispatch`, `examples` | merge by `id`: an entry whose id exists replaces it in place, a new id is appended; entries accept the same `op`s |
| `coding` | appended; a second entry with the same `id` is an overlay of the earlier table |

A rule list item in a later layer is either a plain rule or carries `op`:

| op | effect |
|---|---|
| (none) or `append` | rules: add at the end (an id that already exists is `duplicate_id` from the loader). vendors, dispatch, examples: replace the entry with that id, else add at the end |
| `replace` | the item (with the same `id`) replaces the existing entry in place |
| `disable` | the entry with that `id` is removed; only `id` and `note` are allowed in the item |
| `insert_before` | the item (with its own `id`) goes in front of the entry named by `before: ID` |

Ops run in list order, so an item can target one inserted earlier in the same list. `op` and `before` never reach the
compiled file. A target that no earlier layer defines is `missing_rule_target`; an unknown `op`, a missing `id` or
`before`, or a `before` on another op is `bad_merge_op`. Paths point at the item (`/recipes/[0]/rules/2`) and the
error names the layer file.

## The hl7core-profile tool

Built with `-DHL7CORE_BUILD_PROFILE_TOOL=ON` (needs yaml-cpp; ON in the `dev` preset, OFF by default; the core library never
links yaml-cpp). The logic is in the static library `hl7core_profile_yaml`, which the CLI and the tests share.

```
hl7core-profile check FILE.(yaml|json) [--profiles DIR]
hl7core-profile compile FILE.yaml -o OUT.json [--profiles DIR]
hl7core-profile examples FILE.(yaml|json) [--profiles DIR]
hl7core-profile resolve PROFILE.(yaml|json) --set RECIPE_SET LIST.txt [--out CSV] [--show] [--first N]
hl7core-profile table compile|overlay-compile SRC.csv -o OUT.h7ct [--version N] [--force]
hl7core-profile table verify FILE.h7ct [--expect-sha256 HEX] [--expect-version N]
```

Exit codes: 0 ok, 1 a defect was found, 2 usage or I/O error. Errors print `error: CLASS path=... file=...`, with
classes and index paths only.

- `check`: compile to memory (a JSON file is loaded as is), run the loader (every class in [Errors](#errors-and-validation)), verify the pinned coding
  tables, run the profile's examples. `compile` does the same and then writes canonical JSON (compact, object keys sorted
  bytewise except `take` and `set`, whose order is meaning; no timestamps; a failing compile writes nothing).
- YAML-layer classes: `yaml_syntax` (detail has line and column), `duplicate_key`, `unsupported_tag`,
  `unquoted_coercible_scalar`, `bad_scalar_type`, `wrong_type`, `unknown_extends`, `extends_cycle`, `missing_rule_target`,
  `bad_merge_op`, `unreadable_file`; then the loader's classes, `coding_*`, and `example_mismatch` (REQ-039).
- A removed transform (`trim`, `upper`, `lower`, `prefix`, `suffix`, `replace`, `zero_pad`, `int_pad`, `take_after`) is
  `unknown_transform` at its template's path, like any other unknown step name.
- `examples` runs every example through the Resolver and reports only the example id and what differed
  (`FAIL example ID: code|rule|output differs`), never input text; exit 1 on any difference.
- `resolve` is the user-run real-data parity tool: one input per line (a trailing CR is dropped). Default output is
  counts (`lines= resolved= no_match= error=`) and the first N line numbers (default 10) of the no-match and error lines.
  `--show` prints per line the number, code, rule, outputs and the input; `--out CSV` writes `line,code,rule,<outputs>` to a
  file for comparison with another implementation. Both put resolved values (and with `--show` inputs) where you asked for
  them; the console summary alone contains neither.

## Coding tables

Large code tables (LOINC scale) are not inline `tables`: they are coding tables (REQ-038), immutable, versioned lookup
files that a profile pins by id, version and SHA-256. The mechanism is complete; the shipped HL7 value-coding table
(`profiles/coding/hl7_value_coding.csv`, header `system*,code*,standard_code,name,type,unit`) has no data rows yet.

**Source.** A UTF-8 CSV with RFC 4180 quoting (quoted cells may hold commas, `""` and line breaks) and a header row.
Key columns carry a trailing `*` in the header, must come first, and together form the composite key. Cells are strings.
Rows must be strictly sorted by the key, column by column, comparing bytes; an unsorted row or a repeated key is an error
that names the record number (the header is record 1) and nothing else. Other errors: `bad_header`, `bad_quote`,
`bad_row_width`, `too_large`. Blank lines are skipped and a leading byte order mark is ignored.

**File (`.h7ct`, format 1, little-endian).** 128-byte header: `"H7CT"`, format_version u32, table version u32, column count
u32, key column count u32, reserved u32, row count u64, body size u64, SHA-256 of the body (32 bytes), zero padding.
Body: column-name offsets (u32 each, padded to 8), the row index (rows x columns u32 offsets, padded to 8), then the
arena of strings stored as u32 length plus bytes. Offsets are relative to the arena, so lookups need no allocation and
the file is mapped read-only; every offset is bounds checked. Compiling the same source and version always gives the
same bytes.

**Reading (`tools/codegen/profile/coding.hpp`, no dependencies; not part of libhl7core).** `CodingTable::open(path, expect)` maps the file, checks magic,
format and layout against the file size and, when given a pin (`CodingExpect`), the table version and the body hash
(recomputed once). `lookup({k1, k2})` is a binary search returning `optional<CodingRow>` of string views (no heap
allocation); a key of the wrong length is not found. `CodingSet` chains a base with overlay tables, newest first: an overlay
adds rows and overrides base rows by key (nothing deletes one); the columns must match the base. The base file is never
opened for writing.

**Pin workflow.** A table is never edited in place; a new release is a new file.

1. Edit the sorted CSV source (or write an overlay source with the same header).
2. `hl7core-profile table compile SRC.csv -o core/generated/hl7/NAME.vN.h7ct --version N` (refuses to overwrite an existing file unless
   `--force`; the output is made read-only). It prints the version and SHA-256. `table overlay-compile` is the same
   command for an overlay source.
3. Pin it in the profile (quote the version and the hash):
   `coding: [{id: hl7_value_coding, version: "1", sha256: "...", file: ../core/generated/hl7/hl7_value_coding.v1.h7ct}]`. A second entry
   with the same `id` is an overlay chained over the first.
4. `hl7core-profile check` (or `load_pinned_coding(profile, dirs, out)` in a tool) opens each pin that has a `file`, found in the first
   of `dirs` that holds it, and fails with `coding_missing` (no file, or not a table), `coding_version_mismatch` (the pin's
   decimal release number differs) or `coding_hash_mismatch` (hash differs, or the file is damaged), path `/coding/N`. A pin
   without a `file` is a placeholder: stored, not checked, not loaded.
5. `hl7core-profile table verify FILE [--expect-sha256 HEX]` recomputes the hash of any file.

A new release means a new file name (for example `.v2.h7ct`), a new pin, and the old file stays untouched for anyone
still pinned to it.

**Pins are checked at tool time only.** `hl7core-profile check` verifies each pin when you compile or check a profile.
The run time (`load_site`, `hl7c_site_load`, a `Session`) parses the `coding` section and stores the pins, but never opens
a `.h7ct` file: a Session runs without error when a pinned file is missing or differs, so run `hl7core-profile check`
before you ship a profile. The three `coding_*` errors are reported by the tool, never by `load_site`; their names stay in
the error list because the tool uses them and `hl7c_site_error.code` (ABI 7) carries the list's values (ISS-403).

## The Emory profile

`profiles/sites/emory.yaml` extends `base`, `vendors/default`, `vendors/ge_carescape`, `vendors/ge_unity`, `vendors/philips_iic`,
`vendors/ihe_pcd`, `emory_tables` and `emory_examples`, and is committed compiled as `profiles/sites/emory.profile.json` (a ctest recompiles the
YAML and requires the identical file, which holds no examples; regenerate with `hl7core-profile compile profiles/sites/emory.yaml -o
profiles/sites/emory.profile.json`). It reproduces the legacy Python on synthetic cases exactly (REQ-021) with rules only (no C++ code of its own),
except the owner's documented differences: golden cases tagged `diff` (`docs/HL7LITE_HL7CORE_DIVERGENCES.md`; for `pv1_3`
DV-46, ISS-023: a PACU bed of Johns Creek / St Joseph's in the hospital-suffix form gets unit `EJCH_PACU` / `ESJH_PACU`).

| file | content |
|---|---|
| `tools/convert_emory.py` | one-off converter, kept for provenance: `emory/bed_location_mappings.json` -> `profiles/sites/emory_tables.yaml` (tables `bed_wildcard_to_unit`, `unit_to_canonical`, `hospital_to_canonical` with the identity rows the legacy loader adds, and the derived `canonical_hospitals`; all keys and values quoted; the `comments` block is not carried over), plus `channel_to_type` from hl7lite v0.2.0 `hl7lite/hl7_waveform.py` (read with `git show hl7lite-v0.2.0:...` unless `--waveform-src` names a file) |
| `profiles/sites/emory.yaml` | recipe sets `pv1_3` (all shapes plus `post` = `_canonicalize_location_id`), `bed_wildcard` (`_bed_id_to_wildcard`), `unit_from_bed` (`_lookup_unit_from_bed`), `unit_from_bed_strict`, `bed_str` (the string form) |
| `profiles/vendors/ihe_pcd.yaml` | the IHE PCD-01 OBR.4 / MSH.9 `dispatch` (standard codes 182777000, 196616, 69121, each with the MSH.9 `ORU` `requires`), the `kinds` `adt`, `vitals`, `alarm`, `waveform`, and an empty `channel_to_type` table the site fills |
| `profiles/base.yaml` | the neutral field shapes `pid_3`, `pid_5`, `pid_18`, `obx_3`, `obx_6`; a missing value is the empty string |
| `profiles/vendors/*.yaml` | the per-vendor patient-info OBX code tables (`default`, `ge_carescape`, `ge_unity`, `philips_iic`), selected by `OBR.21` |
| `tools/codegen/gen_profile_goldens.py` | runs the real legacy functions over synthetic inputs and writes `eval/tests/fixtures/profile/{location,wildcard,pid,obx,vendor}.json` and `profiles/sites/emory_examples.yaml` |

`pv1_3` outputs are `hospital`, `unit`, `bed` (the legacy tuple) and `adt`, a scratch flag (the legacy `likely_adt`).
PV1.3 shapes by component count: 11 Epic (last component `DEPID`), 9 neuron (first component starting `100`, or holding
`CART` or `4TN`), 4 or 5 sjjc, 2 euh, 1 string; anything else is `rule_failed`. Where the legacy code raised
(`ValueError`, `IndexError`, `AttributeError`) the result is `rule_failed` (never `ok`).

Vendor layers: `Resolver::vendor_for(message)` returns the first vendor whose `OBR.21` `match` holds, else `default`;
`Vendor::code(role)` gives the code for a role (`mrn`, `account`, `visit`, `first_name`, `last_name`, `middle_initial`,
`name`; a role the legacy table left empty has no entry and reads as the empty string). `kind_for(message)` gives
`vitals` (OBR.4.1 `182777000`), `alarm` (`196616`), `waveform` (`69121`), `adt` (MSH.9 `ADT`), else `unknown`.
The HL7 value-coding table stays empty by decision; `channel_to_type` is not ported.

Deliberate deviations from the legacy vendor lookup (R-21: the legacy keys were looked up with `OBR.21[:9]` and two never
matched; these are fixes, not parity):

1. `GECarescap` (10 characters, never equal to a 9-character prefix): the profile matches `starts_with GECarescape`
   (real values: `GECarescapeC_5.4.0.33_...`), so CARESCAPE messages now get the CARESCAPE codes instead of the default ones.
2. `PhillipsI` (doubled l): the profile matches `starts_with PhilipsL_` (real IIC values: `PhilipsL_5.4.1.16_IntelliVue
   Information Center (IIC) ...`). Other Philips sources (`PhilipsDataExport_...`) keep the default codes, as before.
3. `GEUnityIS` matched in the legacy code and still does (`starts_with GEUnityIS`); its first_name/last_name codes are kept as
   in the table although they look swapped against the comment block of `hl7_extractor_obx.py`.

`vendor.json` records, per sample OBR.21, the legacy lookup, the intended table, and whether they differ on purpose
(`deliberate`); the replay requires the intended table everywhere and the legacy table wherever the legacy key matched.

## Verifying your own data

`eval/parity/profile_parity.py` compares the profile with the legacy Python on PV1.3 values from your own data. Run it where
`hl7lite` imports (the repo `.venv`) and with a built `hl7core-profile` (flag `--tool`, environment variable
`HL7CORE_PROFILE`, default `build/core/tools/profile/hl7core-profile`):

```
python eval/parity/profile_parity.py LIST.txt            # counts and line numbers only
python eval/parity/profile_parity.py LIST.txt --show     # also the text and both results of the first 20 disagreements
```

`LIST.txt` has one PV1.3 value per line, components separated by `^`. For each line the script runs the legacy
`extract_bed_id` and `hl7core-profile resolve profiles/sites/emory.profile.json --set pv1_3 LIST.txt --out CSV` and
compares `(hospital, unit, bed)` exactly. It prints `agree= differ= both_error= one_error= lines=` (`both_error`: both
sides reject the line; `one_error`: exactly one does) and the first 20 line numbers that disagree; line text and values
appear only with `--show`. Exit code 0 when everything agrees, 1 otherwise, 2 on a usage or tool failure. A synthetic list
(`eval/tests/fixtures/profile/parity_list.txt`) exercises the script in ctest (`profile_parity_script_*`; skipped when no
interpreter importing `hl7lite` is found: set `-DHL7CORE_PARITY_PYTHON=/path/to/python` at configure time).

## Differences from the legacy code

Everything below is outside the parity claim: either a deliberate fix or something the declarative form cannot reproduce.
The goldens avoid these inputs or record them as errors.

- **Regular expressions.** Profiles use an ECMAScript subset ([Regular expressions](#regular-expressions)): `$` matches only at the end of the text (Python's
  also matches before a trailing newline) and `\d`, `[A-Z]`, `isalpha`, `isdigit` and `lower()` are ASCII only (Python's are
  Unicode aware). Location strings do not contain newlines or non-ASCII letters; the goldens are ASCII.
- **CV and ICU beds shorter than 4 characters.** For a hospital-suffix location (`ICU^^CV1^Emory ... Hospital`, and the
  9-component form that starts `100`) the legacy `_canonicalize_bed_id_sj` reads `bed_id[3]`, which raises `IndexError` for a
  bed of 2 or 3 characters starting `CV` or equal to `ICU`. The profile reproduces this as `rule_failed` (rule
  `hospital_short_bed`), except for a `PACU` unit at the two known hospitals, whose bed gets its `JC` or `SJ` prefix first.
- **4107/4108 zero padding.** The legacy rewrite `^(410\d)-(\d\d)$` -> `int(..):02d` maps every match to itself, so it is
  not ported: `EUHM^4107-6` stays `4107-6` as in the legacy code (the stale comment suggests otherwise).
- **Missing value.** A missing value is the empty string, like `missing_values[str]`.
- **PID.3 and OBX.3 string versus list.** The recipe sees a component count only. A one-component PID.3 is read as the legacy
  string form (`""` and `I` are missing); the legacy one-element list form would keep `I`. A one-component OBX.3 is read
  as the legacy one-element list (code `NO_SCHEME:x`); the legacy plain-string form raised `ValueError`. PID.18 that is not 1
  or 5 components gives the empty string (the legacy code logs a warning and returns missing).
- **Not ported (P4 handler).** The PV1.19 visit fallback, the OBX loop of `extract_pid_from_obx` and `channel_to_type`.
- **Dispatch.** The legacy `hl7_data_factory` required `MSH.9` `ORU` for the OBR.4 kinds; the IHE layer's rules restore it
  with `requires`. The legacy code dispatched on the first OBR only; `kind_for(message, seg)` dispatches each OBR. An
  unlisted message is `unknown` (the legacy code raised `ValueError`).
- **Vendors.** The three R-21 items above.
- **Exceptions.** Any legacy exception (`ValueError`, `IndexError`, `AttributeError` on a `None` unit) is `rule_failed`; the
  profile never throws and has no error text.
