"""Operation tasks parse/get/tree/validate/render (DES-054): the lexical oracle of `--op-checksum`, every contestant's checksum against it,
the manifest `tasks` against the SPEC.md operation table, the `unsupported_op` skip row and the `tokenize` alias.

frugal: verifies ISS-332, verifies ISS-333, verifies DES-054, verifies ISS-372
"""
import argparse
import json
import re
import subprocess

import pytest

import bench_support as S

run_bench = S.run_bench
OPS_FIX = [f for f in S.FIXTURES]

# Checksum relations that differ from the oracle by a documented library behaviour (eval/benches/RESULTS_NOTES.md "Operation tasks"):
#   len_le: the library returns decoded text (found/leaves equal, length <= raw); len_ge: it re-escapes decoded text with its own escape
#   (hex and formatting escapes come back longer); le: found and length both <= (dropped trailing empty repetitions); exact_le: render drops trailing empty fields/components or re-escapes (round trips <=);
#   errors: {fixture: n} records the library cannot parse or build.
KNOWN = {
    ("rust-hl7-2", "get"): "len_le", ("rust-hl7-2", "tree"): "len_ge",
    ("rust-hl7v2", "tree"): "len_ge", ("rust-hl7v2-parser", "tree"): "len_ge", ("hl7apy", "tree"): "len_ge",
    ("rust-hl7v2", "render"): "exact_le", ("rust-hl7-parser-0.3", "render"): "exact_le", ("hl7apy", "render"): "exact_le",
    # HAPI / NHapi drop trailing empty repetitions (`~` reads as not found) and fields on encode; NHapi re-escapes `\X0D\` longer
    ("java-hapi-hl7v2", "get"): "le", ("dotnet-nhapi", "get"): "le",
    ("java-hapi-hl7v2", "render"): "exact_le", ("dotnet-nhapi", "render"): "exact_le",
}
KNOWN_ERRORS = {("hl7lite", "tree", "records_edge"): 3,  # HierarchicalMessage: an OBX before any OBR raises (as extract)
                # HAPI / NHapi reject the message without MSH-12 (as extract, records)
                **{(n, t, "records_edge"): 1 for n in ("java-hapi-hl7v2", "dotnet-nhapi") for t in ("parse", "get", "tree", "validate", "render")}}


# ---------------------------------------------------------------- the oracle on hand-checked input
MSG = ("MSH|^~\\&|LAB|ACME|EHR|CLINIC|20260814080000||ADT^A08|MSG00042|P|2.5\r"
       "PID|1||444333222^^^ACME&1.2.3.4&ISO^MR~X2||EVERYWOMAN^EVE^E\r"
       "PV1|1|O|OP^^^ACME\r"
       "OBX|1|NM|a||5^6\rOBX|2|NM|a||7~8\\T\\|")


def test_oracle_get_reads_the_six_paths():
    # MSH-10 MSG00042 (8), PID-3.1 444333222 (9), PID-5.1 EVERYWOMAN (10), PV1-3 OP^^^ACME (9), OBR-4.1 absent, last OBX-5 7~8\T\ (6)
    assert S.op_oracle([MSG], "get") == "5:42"


def test_oracle_tree_counts_non_empty_subcomponents_without_msh_1_2():
    segs = [s.split("|") for s in MSG.split("\r")]
    leaves = [x for f in segs for k, fld in enumerate(f[1:], 1) if not (f[0] == "MSH" and k == 1) for x in re.split(r"[~^&]", fld) if x]
    assert "^~\\&" not in leaves and "ACME" in leaves and "1.2.3.4" in leaves
    assert S.op_oracle([MSG], "tree") == f"{len(leaves)}:{sum(map(len, leaves))}"


def test_oracle_render_writes_cr_terminators():
    assert S.op_oracle([MSG.replace("\r", "\n")], "render") == f"1:{len(MSG)}"


def test_oracle_parse_is_the_tokenize_counts():
    assert S.op_oracle([MSG], "parse") == "5:2:4"


# ---------------------------------------------------------------- checksums against the oracle
def _relation(name, task, fix, got, want):
    errs = KNOWN_ERRORS.get((name, task, fix), 0)
    if task == "validate":
        return re.fullmatch(r"\d+:\d+", got[0]) is not None and got[1] == errs
    if got[1] != errs:
        return False
    if errs:
        return True  # counts of the accepted records only
    rel = KNOWN.get((name, task))
    (ga, gb), (wa, wb) = map(int, got[0].split(":")[:2]), map(int, want.split(":")[:2])
    if rel == "len_le":
        return ga == wa and gb <= wb
    if rel == "len_ge":
        return ga == wa and gb >= wb
    if rel == "le":
        return ga <= wa and gb <= wb
    if rel == "exact_le":
        return ga <= wa
    return got[0] == want


def _manifest_tasks(name):
    return [t for t in run_bench.load_manifest()[name].get("tasks", []) if t in run_bench.OP_TASKS]


EXTERNAL = sorted(n for n, s in run_bench.load_manifest().items() if set(s.get("tasks", [])) & set(run_bench.PREPARSED))


@pytest.mark.parametrize("name", EXTERNAL)
def test_native_op_checksums_match_the_oracle_on_fixtures(name):
    cmd = S._manifest_prefix(name)
    if cmd is None:
        pytest.skip(f"{name} runner not built")
    files = [S._fix(f) for f in OPS_FIX]
    for task in _manifest_tasks(name):
        got = S.op_checksums(name, cmd, task, files)
        if not got:
            pytest.skip(f"{name} runner predates --op-checksum (rebuild it)")
        for f, p in zip(OPS_FIX, files):
            want = S.op_want(p, task) if task != "validate" else ""
            assert _relation(name, task, f, got[p.name], want), (name, task, f, got[p.name], want)


_SLOW_HEADS = ("java-hapi-hl7v2", "dotnet-nhapi", "dotnet-hl7-dotnetcore", "dotnet-hl7-v2", "go-bugs5382-hl7")  # 77, 35, 7, 5, 5 s; the per-language modules keep a head check (ISS-350)


def _first_of_language(names):
    """ISS-380: the first contestant per language (name prefix) keeps the default-set head check, the others are slow-tagged."""
    seen, out = set(), []
    for n in names:
        lang = n.split("-")[0]
        out.append(pytest.param(n, marks=pytest.mark.slow) if n in _SLOW_HEADS or lang in seen else n)
        seen.add(lang)
    return out


@pytest.mark.parametrize("name", _first_of_language(EXTERNAL))
def test_native_op_checksums_match_the_oracle_on_corpus_heads(name):
    cmd = S._manifest_prefix(name)
    if cmd is None:
        pytest.skip(f"{name} runner not built")
    files = S.corpus_heads()
    for task in _manifest_tasks(name):
        got = S.op_checksums(name, cmd, task, files)
        for f in files:
            assert _relation(name, task, f.stem, got[f.name], S.op_want(f, task) if task != "validate" else ""), (name, task, f.name, got[f.name])


@pytest.mark.parametrize("name", ["python-hl7", "hl7apy", "hl7core-py"])
def test_python_op_checksums_match_the_oracle_on_fixtures(name):
    if name not in S._inproc():
        pytest.skip(f"{name} not installed")
    if name == "hl7core-py" and not hasattr(__import__("hl7core"), "Message"):
        pytest.skip("hl7core without Message (build bindings/python)")
    for task in run_bench.PY_TASKS[name]:
        if (name, task) == ("hl7core-py", "parse"):
            continue  # its timed call reports no counts (lexical, untimed): no op checksum of its own
        for f in OPS_FIX:
            recs = run_bench.load_records(str(S._fix(f)))
            got = run_bench.op_checksum(task, run_bench.MAKERS[name](task), recs)
            assert _relation(name, task, f, got, S.op_oracle(recs, task) if task != "validate" else ""), (name, task, f, got)


@pytest.mark.parametrize("version", ["0.1.0", "0.2.0"])
def test_pinned_hl7lite_op_checksums_match_the_oracle(version):
    ref = S._ref(version)
    if ref is None:
        pytest.skip(f"build/refs/hl7lite-{version} not built")
    code = ("import sys, json; sys.path.insert(0, 'eval/benches'); import run_bench as R; out = {}\n"
            "for t in R.PY_TASKS['hl7lite']:\n"
            "    for f in sys.argv[1:]:\n"
            "        out[t + ' ' + f] = R.op_checksum(t, R.MAKERS['hl7lite'](t), R.load_records(f))\n"
            "print(json.dumps(out))")
    files = [str(S._fix(f)) for f in OPS_FIX]
    env = dict(S.os.environ, PYTHONPATH=str(ref), HL7LITE_REF=str(ref))
    p = subprocess.run([S.sys.executable, "-c", code, *files], env=env, capture_output=True, text=True, timeout=600, cwd=S.ROOT)
    assert p.returncode == 0, p.stderr[-300:]
    got = json.loads(p.stdout)
    for t in run_bench.PY_TASKS["hl7lite"]:
        for f, path in zip(OPS_FIX, files):
            assert _relation("hl7lite", t, f, tuple(got[f"{t} {path}"]), S.op_want(path, t)), (t, f)


# ---------------------------------------------------------------- SPEC operation table vs what runs
def _spec_table():
    rows = {}
    cols = ("parse", "get", "tree", "validate", "render")
    for ln in (S.BENCH / "SPEC.md").read_text().splitlines():
        c = [x.strip() for x in ln.strip().strip("|").split("|")]
        if len(c) == 7 and c[0] not in ("contestant", "---"):
            rows[c[0]] = {k: v.split()[0] if v else "" for k, v in zip(cols, c[1:6])}
    return rows


SPEC_NAME = {"hl7core": "hl7core (C++)", "rust-hl7-parser": "rust-hl7-parser (0.2)", "rust-rusthl7": "rust-rusthl7 (rust-hl7 0.5)",
             "rust-hl7v2": "rust-hl7v2 (1.5, AGPL)", "rust-hl7v2-parser": "rust-hl7v2-parser (1.2, AGPL)",
             "dotnet-hl7-v2": "dotnet-hl7-v2 (Efferent)", "node-hl7": "node-hl7 (amida)", "java-hapi-hl7v2": "java-hapi-hl7v2 (hapi-base 2.3)",
             **{n: "hl7lite 0.1.0 / 0.1.5 / 0.2.0" for n in run_bench.HL7LITE_NAMES}}


def test_every_run_operation_is_a_supported_or_partial_cell():
    table = _spec_table()
    runs = {n: _manifest_tasks(n) for n in run_bench.load_manifest()}
    runs.update({n: list(t) for n, t in run_bench.PY_TASKS.items()})
    for name, tasks in runs.items():
        cells = table[SPEC_NAME.get(name, name)]
        for t in tasks:
            assert cells[t].startswith(("✓", "partial")), (name, t, cells[t])


def test_tokenize_alias_lists_parse():
    for name, spec in run_bench.load_manifest().items():
        tasks = spec.get("tasks", ["tokenize"])
        assert "tokenize" in tasks, name  # the alias stays accepted for one release
        if set(tasks) & set(run_bench.PREPARSED):
            assert "parse" in tasks, name


# ---------------------------------------------------------------- orchestrator rows
def test_unsupported_operation_is_a_skipped_row(tmp_path):
    f = S._fix("adt")
    lst = run_bench.write_list("g", [f], tmp_path)
    a = argparse.Namespace(budget=0, min_passes=1)
    row = run_bench.run_external(a, "x", {"cmd": "nothing --task {task}", "tasks": ["parse", "tokenize"]}, "validate", ("g", lst, [f]), 1,
                                 tmp_path)[0]
    assert row["skipped"] and row["skip_reason"] == "unsupported_op" and row["layer"] == "lib"


def test_parse_on_a_runner_without_parse_runs_tokenize_and_is_relabelled(tmp_path, monkeypatch):
    seen = {}

    class P:
        returncode = 0

    def launch(cmd, **kw):
        seen["cmd"] = cmd
        out = cmd[cmd.index("--out") + 1]
        S.Path(out).write_text(json.dumps([{"schema": "hl7bench/1", "contestant": "x", "task": "tokenize", "class": "g", "messages": 1}]))
        return P()

    monkeypatch.setattr(run_bench, "_launch", launch)
    f = S._fix("adt")
    lst = run_bench.write_list("g", [f], tmp_path)
    spec = {"cmd": "/bin/true --task {task} --out {out}", "tasks": ["tokenize", "extract"]}
    row = run_bench.run_external(argparse.Namespace(budget=0, min_passes=1), "x", spec, "parse", ("g", lst, [f]), 1, tmp_path)[0]
    assert seen["cmd"][seen["cmd"].index("--task") + 1] == "tokenize"
    assert (row["task"], row["semantics"], row["layer"]) == ("parse", "parse/2", "lib")


def test_python_operation_row_parses_outside_the_timer(tmp_path):
    if "python-hl7" not in S._inproc():
        pytest.skip("python-hl7 not installed")
    f = S._fix("extract_edge")
    lst = run_bench.write_list("g", [f], tmp_path)
    a = argparse.Namespace(budget=0, min_passes=1, threads=1)
    for task in ("get", "tree", "render", "validate"):
        rows = run_bench.run_one(argparse.Namespace(budget=0, min_passes=1, call_modes=None, group_size=None, cap_bytes=None),
                                 {}, "python-hl7", task, ("g", lst, [f]), 1, tmp_path)
        for r in rows:
            if task == "validate":
                assert r["skip_reason"] == "unsupported_op"
                continue
            assert not r.get("skipped"), r
            assert (r["semantics"], r["errors"]) == (run_bench.SEMANTICS[task], 0)
            lex = S._lex(f)
            assert r["checks"] == {"segments": lex["segments"], "obx": lex["obx"], "values": None}
    assert a


@pytest.mark.parametrize("task", ["get", "tree"])
def test_hl7apy_timed_operation_does_not_re_escape(task):
    """Owner rule 2026-11-17: the timed get/tree is the library's own access/visit; to_er7 (re-escaping each value or leaf) runs only in
    the untimed checksum step (`fn.check`), whose result the oracle tests above keep exact."""
    import sys
    if "hl7apy" not in S._inproc():
        pytest.skip("hl7apy not installed")
    fn = run_bench.MAKERS["hl7apy"](task)
    parsed = [x for f in OPS_FIX for m in run_bench.load_records(str(S._fix(f)))
              if (x := run_bench._prep_one(fn.prep, m)) is not run_bench._BAD]
    assert parsed and fn.check is not None
    hits = []

    def prof(frame, event, arg):
        if event == "call" and frame.f_code.co_name in ("to_er7", "_escape_value"):
            hits.append(frame.f_code.co_name)

    sys.setprofile(prof)
    try:
        for x in parsed:
            fn(x)
    finally:
        sys.setprofile(None)
    assert hits == []


@pytest.mark.parametrize("name", ["python-hl7", "hl7apy", "hl7lite"])
def test_tree_times_the_parse(name):
    """frugal: verifies ISS-437  tree/4 (owner 2026-11-21): every contestant's tree times parse + visit; its prep hands over the raw record
    (no untimed parse), while get keeps the untimed parse."""
    if name not in S._inproc():
        pytest.skip(f"{name} not installed")
    tree = S._fn(name, "tree")
    assert tree.prep is run_bench._raw and run_bench.SEMANTICS["tree"] == "tree/4"
    if "get" in run_bench.PY_TASKS[name]:
        assert run_bench.MAKERS[name]("get").prep is not run_bench._raw
    m = run_bench.load_records(str(S._fix("adt")))[0]
    assert tree.prep(m) is m
    with pytest.raises(Exception):  # the parse runs inside the timed call: a broken record raises there (one timed error)
        tree("not an HL7 message")


def test_tree_has_no_parse_reuse():
    """frugal: verifies ISS-437  nothing is parsed outside the tree timer: no contestant is eligible for `--reuse-parsed` on tree."""
    assert "tree" not in run_bench.REUSABLE and {"get", "validate", "render"} == set(run_bench.REUSABLE)
    assert not run_bench.reuse_parsed_for("python-hl7", {"reuse_parsed": True, "amp": 1.0}, "tree", 1, 1, avail=10**12)


def test_python_op_contestants_have_prep():
    if "python-hl7" not in S._inproc():
        pytest.skip("python-hl7 not installed")
    for task in run_bench.PREPARSED:
        fn = run_bench.MAKERS["python-hl7"](task)
        if task in run_bench.PY_TASKS["python-hl7"]:
            assert callable(fn.prep), task
        else:
            assert fn is None, task


# ---------------------------------------------------------------- summarize (ISS-334)
def _srow(contestant, task, mps, group=1, cls="adt", **kw):
    r = {"schema": "hl7bench/1", "contestant": contestant, "version": "1", "task": task, "class": cls, "threads": 1, "messages": 1000,
         "bytes": 177000, "seconds": 1000 / mps, "msgs_per_s": mps, "mb_per_s": 177000 / 1e6 * mps / 1000, "p50_us": 1.0, "p99_us": 2.0,
         "peak_rss_kb": 1, "errors": 0, "machine": {"cpu_model": "X", "cores": 2, "os": "L"}, "group": group,
         "semantics": run_bench.SEMANTICS[task], "layer": run_bench.LAYER[task]}
    r.update(kw)
    return r


def test_summarize_reads_a_tokenize_row_as_parse():
    import summarize
    r = summarize.as_parse(_srow("a", "tokenize", 10.0))
    assert (r["task"], r["semantics"]) == ("parse", "parse/2")
    old = _srow("a", "tokenize", 10.0, semantics="tokenize/3")
    assert summarize.as_parse(old) is old


# frugal: verifies ISS-165
def test_old_and_new_operation_tags_stay_apart(tmp_path):
    """bf3ec28 bump: a tree/1 row and a tree/2 row (same contestant/class) are not merged; tokenize/4 reads as parse/1, apart from
    parse/2; a stale tag reruns under --resume / the frozen tier."""
    import summarize
    prov = {"corpus_id": "c", "harness_version": 1}
    rows = [_srow("a", "tree", 100.0, semantics="tree/1", ts="2026-11-16T00:00:00+00:00", **prov),
            _srow("b", "tree", 50.0, semantics="tree/1", ts="2026-11-16T00:00:00+00:00", **prov),
            _srow("a", "tree", 200.0, ts="2026-11-18T00:00:00+00:00", **prov),
            _srow("c", "tokenize", 10.0, semantics="tokenize/4", ts="2026-11-16T00:00:00+00:00", **prov),
            _srow("d", "tokenize", 20.0, ts="2026-11-18T00:00:00+00:00", **prov)]
    led = tmp_path / "ledger.jsonl"
    led.write_text("".join(json.dumps(r) + "\n" for r in rows))
    kept, other = summarize.split_semantics(summarize.load_ledger_rows(led))
    assert sorted((r["contestant"], r["task"], r["semantics"], r["msgs_per_s"]) for r in kept) == [
        ("a", "tree", "tree/4", 200.0), ("d", "parse", "parse/2", 20.0)]
    assert sorted((r["contestant"], r["semantics"], why) for r, why in other) == [
        ("b", "tree/1", "superseded: tree/1, current is tree/4"), ("c", "parse/1", "superseded: parse/1, current is parse/2")]
    assert [run_bench.stale_tag(r) for r in rows] == [True, True, False, True, False]
    assert not run_bench.stale_tag({"task": "tree"}) and not run_bench.stale_tag({"task": "tree", "semantics": "tree/1", "skipped": True})


def test_summarize_flags_a_noisy_pair_over_20_percent():
    import summarize
    a, b, c = _srow("er7", "extract", 2314.0), _srow("er7", "extract", 3822.0, group=100), _srow("x", "extract", 1000.0)
    n = summarize.noisy([a, b, c, _srow("x", "extract", 1100.0, group=100)])
    assert set(n) == {id(a), id(b)} and "noisy: 39% from the group 100 row" == n[id(a)]


def test_summarize_one_table_per_operation_get_ns_per_read(tmp_path):
    rows = [_srow("lib", "get", 1000.0), _srow("lib", "parse", 500.0), _srow("v1", "validate", 10.0), _srow("v2", "validate", 20.0)]
    rep = tmp_path / "r.json"
    rep.write_text(json.dumps(rows))
    p = subprocess.run([S.sys.executable, str(S.BENCH / "summarize.py"), str(rep), "--synthetic", "--out", str(tmp_path / "r.md")],
                       capture_output=True, text=True)
    assert p.returncode == 0, p.stderr[-300:]
    md = (tmp_path / "r.md").read_text()
    get = md.split("## Task: get")[1].split("\n## ")[0]
    assert "| lib | 1 | 1 | 1 | 1,000 |" in get and "| 166,667 | 177 |" in get  # 1 ms per call / 6 reads; bytes/msg
    assert "parse" not in get.split("| contestant")[1]
    assert "### validate / adt / v1 (NON-COMPARABLE" in md and "### validate / adt / v2 (NON-COMPARABLE" in md


def test_summarize_marks_an_all_error_row_as_time_to_reject(tmp_path):
    """errors == messages (hl7lite tree on hl7-2-large): the rate is the time to reject, not throughput: marked, ranked last."""
    import summarize
    bad = _srow("lite", "tree", 5000.0, errors=1000)
    ok = _srow("lib", "tree", 1000.0)
    assert summarize.all_rejected(bad) and not summarize.all_rejected(ok)
    assert not summarize.all_rejected(_srow("lib", "tree", 1000.0, errors=999))
    rep = tmp_path / "r.json"
    rep.write_text(json.dumps([bad, ok]))
    p = subprocess.run([S.sys.executable, str(S.BENCH / "summarize.py"), str(rep), "--synthetic", "--out", str(tmp_path / "r.md")],
                       capture_output=True, text=True)
    assert p.returncode == 0, p.stderr[-300:]
    tree = (tmp_path / "r.md").read_text().split("## Task: tree")[1].split("\n## ")[0]
    rows = [ln for ln in tree.splitlines() if ln.startswith("| lib |") or ln.startswith("| lite |")]
    assert rows[0].startswith("| lib |") and "5,000" not in rows[1]
    assert "| rejected | rejected | rejected |" in rows[1] and summarize.REJECTED_NOTE in rows[1]


# ---------------------------------------------------------------- repro corpus (ISS-335)
def test_repro_corpus_sizes_and_counts(tmp_path):
    """frugal: verifies ISS-335  the library messages at their published sizes, each file >= the minimum, one class per file."""
    import gen_repro_corpus as G
    res = {c: (n, b) for c, n, b in G.write(tmp_path, min_bytes=4096)}
    assert res["repro-hl7-2-small"][1] == 177 and res["repro-hl7-2-large"][1] == 29104
    assert {k: v[1] for k, v in res.items() if k.startswith("repro-esequiel378")} == {
        "repro-esequiel378-simple": 63, "repro-esequiel378-multi": 248, "repro-esequiel378-repetitions": 104}
    for cls, (n, b) in res.items():
        if not n:
            continue
        f = tmp_path / f"{cls}.hl7"
        recs = run_bench.load_records(str(f))
        assert len(recs) == n and sum(map(len, recs)) >= 4096 and len(set(recs)) == 1, cls
        assert "\n" not in recs[0] and recs[0].startswith("MSH|^~\\&|"), cls
    large = run_bench.load_records(str(tmp_path / "repro-hl7-2-large.hl7"))[0].split("\r")
    assert [sum(1 for s in large if s.startswith(t)) for t in ("OBR|", "OBX|", "NTE|")] == [200, 200, 200]


def test_repro_files_are_one_class_each_and_synthetic(tmp_path):
    import gen_repro_corpus as G
    G.write(run_bench.REPRO_DIR)  # the real location (gitignored, default size: regenerating it changes nothing): build_groups keys on it
    files = sorted(run_bench.REPRO_DIR.glob("repro-hl7-2-*.hl7"))
    a = argparse.Namespace(corpus=[str(f) for f in files], group=None, glob="*.hl7", recursive=True)
    groups = run_bench.build_groups(a)
    assert [g[0] for g in groups] == [f.stem for f in files]
    assert run_bench.default_ledger(groups).name == "ledger.jsonl"


# ---------------------------------------------------------------- LF segment ends (the corpus uses CR; SPEC allows LF)
LF_MSG = ("MSH|^~\\&|A|B|C|D|20240101||ORU^R01|M1|P|2.3\nPID|1||X1^^^H&1.2&ISO~X2||DOE^J\nPV1|1|I|W^1^2\nOBR|1|2|3|4^L\n"
          "OBX|1|NM|a^b||5^6|u")
# (contestant, task) whose checksum differs from the oracle on LF segment ends (observed 2026-11-16): the library splits segments
# on CR only (one long segment: get/tree wrong), rejects the record, or renders with the input's LF (render exact 0)
LF_DIFFERS = {("dotnet-hl7-v2", "render"), ("dotnet-nhapi", "get"), ("dotnet-nhapi", "tree"), ("dotnet-nhapi", "render"),
              ("go-bugs5382-hl7", "render"), ("node-hl7", "tree"), ("node-hl7", "render"), ("node-hl7-parser", "tree"),
              ("rust-hl7v2", "tree"), ("rust-hl7v2", "render"), ("rust-hl7v2-parser", "tree"), ("rust-rusthl7", "get"),
              ("rust-rusthl7", "tree"), ("python-hl7", "get"), ("python-hl7", "tree"), ("python-hl7", "render"), ("hl7apy", "get"),
              ("hl7apy", "tree"), ("hl7apy", "render")}


def test_lf_segment_ends_differ_only_where_documented(tmp_path):
    """Regression (go-bugs5382 render joins with the input's newline): on LF segment ends every operation equals the oracle except the
    documented LF_DIFFERS pairs, which must still differ (a library change shows up here)."""
    f = tmp_path / "lf.hl7"
    f.write_bytes((LF_MSG + "\n\n").encode())
    got = {}
    for name in EXTERNAL:
        cmd = S._manifest_prefix(name)
        if cmd is None:
            continue
        for t in _manifest_tasks(name):
            if t in ("get", "tree", "render"):
                got[(name, t)] = S.op_checksums(name, cmd, t, [f]).get("lf.hl7")
    for name in ("python-hl7", "hl7apy"):
        if name in S._inproc():
            for t in run_bench.PY_TASKS[name]:
                if t in ("get", "tree", "render"):
                    got[(name, t)] = run_bench.op_checksum(t, run_bench.MAKERS[name](t), run_bench.load_records(str(f)))
    for k, v in got.items():
        same = v == (S.op_want(f, k[1]), 0)
        assert same != (k in LF_DIFFERS), (k, v, S.op_want(f, k[1]))


# ---------------------------------------------------------------- parse reuse (ISS-372, SPEC.md "Parse reuse")
REUSE_PY = [n for n in ("hl7lite", "python-hl7") if run_bench.PY_META[n].get("reuse_parsed")]


@pytest.mark.parametrize("name", REUSE_PY)
def test_python_reuse_second_run_checksum_is_the_oracle(name):
    """frugal: verifies ISS-372  --op-checksum --reuse: parse once, run twice, the second run's checksum equals the first and the oracle."""
    if name not in S._inproc():
        pytest.skip(f"{name} not installed")
    for task in run_bench.PY_TASKS[name]:
        if task == "parse":
            continue
        for f in OPS_FIX:
            recs = run_bench.load_records(str(S._fix(f)))
            fn = run_bench.MAKERS[name](task)
            once = run_bench.op_checksum(task, fn, recs)
            twice = run_bench.op_checksum(task, fn, recs, reuse=True)
            assert twice == once, (name, task, f)
            assert _relation(name, task, f, twice, S.op_oracle(recs, task) if task != "validate" else ""), (name, task, f, twice)


def test_file_job_parses_a_file_once_per_row_with_reuse():
    """frugal: verifies ISS-372  the second pass over a file runs the operation on the parsed set: no prep call."""
    f = S._fix("records_edge")
    n = len(run_bench.load_records(str(f)))
    calls = []

    def prep(m):
        calls.append(m)
        return m

    def fn(x):
        return (0, 0, None)
    fn.prep = prep
    old = run_bench._FN
    try:
        run_bench._FN = fn
        for reuse, want in ((False, 2 * n), (True, n)):
            calls.clear()
            run_bench._REUSE[0] = reuse
            run_bench._PARSED.clear()
            if reuse is False:  # no reuse: _work parses in the pass
                for _ in range(2):
                    run_bench._file_job((str(f), float("inf"), True, 0))
            else:
                for _ in range(2):
                    r = run_bench._file_job((str(f), float("inf"), True, 0))
                assert r[7] == n and r[9]
            assert len(calls) == want, (reuse, len(calls))
    finally:
        run_bench._FN = old
        run_bench._REUSE[0] = False
        run_bench._PARSED.clear()


def test_python_op_rate_excludes_the_untimed_prep():
    """frugal: verifies ISS-381  an op row's pass time = the timed calls only: 50 ms untimed prep + ~1 ms op -> 1e6 / (msgs/s) ~ p50."""
    import time
    f = str(S._fix("records_edge"))

    def prep(m):
        time.sleep(0.05)
        return m

    def fn(x):
        time.sleep(0.001)
        return (0, 0, None)
    fn.prep = prep
    old = run_bench._FN
    try:
        run_bench._FN = fn
        run_bench._REUSE[0] = False
        w, _, _, _, _, times, n, *_ = run_bench.stream_pass([f], None, float("inf"))
    finally:
        run_bench._FN = old
    p50 = sorted(times)[len(times) // 2] * 1e6
    per_msg = w / n * 1e6
    assert p50 / 2 <= per_msg <= p50 * 2, (per_msg, p50)


@pytest.mark.parametrize("threads", [1, 2])
def test_reuse_rows_equal_the_re_parse_rows_with_a_rejected_record(tmp_path, threads):
    """frugal: verifies ISS-372  with and without reuse: equal messages, errors, checks and error positions (a rejected record in the stream)."""
    if "python-hl7" not in S._inproc():
        pytest.skip("python-hl7 not installed")
    bad = tmp_path / "bad.hl7"
    bad.write_bytes(b"not an HL7 message\n\n")  # python-hl7 rejects it: one error
    files = [bad, S._fix("adt")]
    lst = run_bench.write_list("g", files, tmp_path)
    a = argparse.Namespace(budget=0, min_passes=2)
    for task in ("get",):  # frugal: ISS-437  tree has no reuse
        got = {}
        for reuse in (False, True):
            d, skip = run_bench.run_child(a, "python-hl7", task, ("g", lst, files), threads, tmp_path, None, reuse=reuse)
            assert skip is None, skip
            got[reuse] = d["row"]
        assert got[False]["errors"] > 0  # the rejected record is in the stream
        assert got[True].get("reuse_parsed") is True and "reuse_parsed" not in got[False]
        for k in ("messages", "bytes", "errors", "checks", "error_positions", "passes", "threads"):
            assert got[True].get(k) == got[False].get(k), (task, threads, k)


def test_orchestrator_reuse_eligibility_and_memory_rule():
    """frugal: verifies ISS-372  reuse_parsed_for: eligible + parsed task + measured amp + stream_bytes x copies x amp <= avail / 2."""
    f = run_bench.reuse_parsed_for
    meta = {"reuse_parsed": True, "amp": 4.0}
    assert f("hl7lite", meta, "get", 1, 1000, avail=8000)                  # 1000 x 1 x 4 = 4000 <= 4000
    assert not f("hl7lite", meta, "get", 1, 1001, avail=8000)              # just over half
    assert f("python-hl7", meta, "get", 1, 1000, avail=8000)
    assert not f("python-hl7", meta, "get", 2, 1000, avail=8000)           # Python: one copy per worker
    assert f("java-hapi-hl7v2", meta, "get", 8, 1000, avail=8000)          # JVM / Rust / .NET / C++ / Go: one copy
    assert not f("node-hl7", meta, "render", 2, 1000, avail=8000)          # Node: one copy per worker
    assert not f("hl7lite", meta, "parse", 1, 1, avail=10**12)             # parse has no untimed parse to reuse
    assert not f("hl7lite", {"reuse_parsed": True}, "get", 1, 1, avail=10**12)  # amp not measured: no guard, no reuse
    assert not f("hl7apy", {"amp": 1.0}, "get", 1, 1, avail=10**12)        # not eligible
    assert not f("hl7lite", meta, "get", 1, 1, avail=0)
    assert run_bench.PY_META["hl7apy"].get("reuse_parsed") is not True
    assert "reuse_parsed" not in run_bench.load_manifest()["go-bugs5382-hl7"]


def test_run_one_passes_reuse_by_the_memory_rule(tmp_path, monkeypatch):
    """frugal: verifies ISS-372  run_one hands --reuse-parsed to the child only when the rule holds; the row records reuse_parsed."""
    if "python-hl7" not in S._inproc():
        pytest.skip("python-hl7 not installed")
    f = S._fix("records_edge")
    lst = run_bench.write_list("g", [f], tmp_path)
    monkeypatch.setitem(run_bench.PY_META["python-hl7"], "amp", 3.0)
    seen = []
    real = run_bench.run_child

    def spy(*a, **kw):
        seen.append(kw.get("reuse"))
        return real(*a, **kw)
    monkeypatch.setattr(run_bench, "run_child", spy)
    a = argparse.Namespace(budget=0, min_passes=1, call_modes=None, group_size=None, cap_bytes=None)
    for avail, want in ((10**12, True), (0, False)):
        monkeypatch.setattr(run_bench, "_mem_available", lambda avail=avail: avail)
        rows = run_bench.run_one(a, {}, "python-hl7", "get", ("g", lst, [f]), 1, tmp_path)
        assert seen[-1] is want and all(r.get("reuse_parsed") is want for r in rows if not r.get("skipped")), (avail, rows)


REUSE_EXT = sorted(n for n, sp in run_bench.load_manifest().items() if sp.get("reuse_parsed") and set(sp.get("tasks", [])) & set(run_bench.PREPARSED))
_SAME_KEYS = ("messages", "bytes", "errors", "checks", "error_positions", "passes", "threads")


@pytest.mark.parametrize("name", REUSE_EXT)
def test_native_reuse_second_run_checksum_is_the_oracle(name):
    """frugal: verifies ISS-372  `--op-checksum TASK --reuse`: the operation runs twice on the parsed message; the second run equals the oracle's relation."""
    cmd = S._manifest_prefix(name)
    if cmd is None:
        pytest.skip(f"{name} runner not built")
    files = [S._fix(f) for f in OPS_FIX]
    for task in _manifest_tasks(name):
        if task == "parse":
            continue
        got = S.op_checksums(name, cmd, task, ["--reuse", *files])  # "--reuse" rides in the file list: it is placed after TASK
        if not got:
            pytest.skip(f"{name} runner predates --op-checksum (rebuild it)")
        once = S.op_checksums(name, cmd, task, files)
        for f, p in zip(OPS_FIX, files):
            assert got[p.name] == once[p.name], (name, task, f, got[p.name], once[p.name])
            want = S.op_want(p, task) if task != "validate" else ""
            assert _relation(name, task, f, got[p.name], want), (name, task, f, got[p.name], want)


# errors:warnings of hl7core's Validator::validate on the committed fixtures (REQ-076); a rule change moves them on purpose.
HL7CORE_VALIDATE = {"adt": "1:0", "alarm": "1:1", "lab": "1:1", "vitals": "1:1", "waveform": "4:1", "repeats": "6:0", "corpus_lf": "8:4",
                    "corpus_crlf": "8:4", "records_edge": "21:0", "extract_edge": "25:3", "extract4_edge": "22:2"}


def test_hl7core_validate_checksum_is_pinned():
    """frugal: verifies ISS-426  `--op-checksum validate` (and with --reuse) gives the pinned errors:warnings per fixture; no record is rejected."""
    cmd = S._manifest_prefix("hl7core")
    if cmd is None:
        pytest.skip("hl7core runner not built")
    files = [S._fix(f) for f in OPS_FIX]
    got = S.op_checksums("hl7core", cmd, "validate", files)
    if not got:
        pytest.skip("hl7core runner predates --op-checksum (rebuild it)")
    again = S.op_checksums("hl7core", cmd, "validate", ["--reuse", *files])
    for f, p in zip(OPS_FIX, files):
        assert got[p.name] == (HL7CORE_VALIDATE[f], 0), (f, got[p.name])
        assert again[p.name] == got[p.name], (f, again[p.name])


@pytest.mark.parametrize("task", ["get", "validate"])
def test_hl7core_py_op_checksums_equal_the_cpp_runner(task):
    """frugal: verifies ISS-434, verifies ISS-426  hl7core-py get / validate (Message.find_segment + get, Validator.validate) give the C++ runner's
    `--op-checksum` (checksum and errors) on the fixtures and the corpus heads; get also equals the oracle; a rejected record is one error."""
    if "hl7core-py" not in S._inproc() or not hasattr(__import__("hl7core"), "Message"):
        pytest.skip("hl7core with Message not installed (build bindings/python)")
    cmd = S._manifest_prefix("hl7core")
    if cmd is None:
        pytest.skip("hl7core runner not built")
    fn = run_bench.MAKERS["hl7core-py"](task)
    assert run_bench.op_checksum(task, fn, ["garbage"]) == ("0:0", 1)
    fixtures = [S._fix(f) for f in OPS_FIX]
    for files in (fixtures, S.corpus_heads()):
        want = S.op_checksums("hl7core", cmd, task, files)
        if not want:
            pytest.skip("hl7core runner predates --op-checksum (rebuild it)")
        for p in files:
            recs = run_bench.load_records(str(p))
            got = run_bench.op_checksum(task, fn, recs)
            assert got == want[p.name], (task, p.name, got, want[p.name])
            if task == "get":
                assert got[0] == S.op_oracle(recs, "get"), (p.name, got)
            elif files is fixtures:
                assert got == (HL7CORE_VALIDATE[p.stem], 0), (p.name, got)


@pytest.mark.parametrize("threads", [1, 2])
@pytest.mark.parametrize("name", REUSE_EXT)
def test_native_reuse_rows_equal_the_re_parse_rows_with_a_rejected_record(name, threads, tmp_path):
    """frugal: verifies ISS-372  with and without --reuse-parsed: equal messages, errors, checks, error positions at threads 1 and 2."""
    cmd = S._manifest_prefix(name)
    if cmd is None:
        pytest.skip(f"{name} runner not built")
    spec = run_bench.load_manifest()[name]
    task = next(t for t in run_bench.PREPARSED if t in spec["tasks"])
    files = [S._fix("records_edge"), S._fix("adt")]
    lst = run_bench.write_list("g", files, tmp_path)
    a = argparse.Namespace(budget=0, min_passes=2)
    got = {}
    for reuse in (False, True):
        rows = run_bench.run_external(a, name, spec, task, ("g", lst, files), threads, tmp_path, None, reuse=reuse)
        assert len(rows) == 1 and not rows[0].get("skipped"), (name, task, reuse, rows)
        got[reuse] = rows[0]
    for k in _SAME_KEYS:
        assert got[True].get(k) == got[False].get(k), (name, task, threads, k, got[True].get(k), got[False].get(k))


def test_every_reuse_eligible_contestant_has_a_measured_amp_and_the_two_exclusions_stay():
    """frugal: verifies ISS-372  the memory guard needs amp (eval/benches/measure_amp.py) for every contestant that reuses; hl7apy and go-bugs5382 parse every pass."""
    man = run_bench.load_manifest()
    elig = {n: m for n, m in {**run_bench.PY_META, **man}.items() if m.get("reuse_parsed")}
    assert elig and all(m.get("amp", 0) > 0 for m in elig.values()), [n for n, m in elig.items() if not m.get("amp")]
    assert "hl7apy" not in elig and "go-bugs5382-hl7" not in elig
