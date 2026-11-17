"""ISS-177 (row `layer`) and ISS-178 (adapter share in summarize.py); synthetic rows only, no ledger writes."""
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "bench"))
import ledger  # noqa: E402
import run_bench  # noqa: E402
import summarize  # noqa: E402

M = {"cpu_model": "CPU A", "cores": 8, "os": "Linux"}


def _row(contestant, task, seconds, messages=1000, **kw):
    r = {"schema": "hl7bench/1", "contestant": contestant, "version": "v", "task": task, "class": "adt",
         "messages": messages, "bytes": 1000, "passes": 3, "seconds": seconds, "msgs_per_s": messages / seconds,
         "mb_per_s": 1.0, "p50_us": 1.0, "p99_us": 2.0, "peak_rss_kb": 1, "threads": 1, "errors": 0,
         "machine": M, "stream_files": 1, "stream_bytes": 1000, "group": 1, "corpus_id": "c1",
         "semantics": run_bench.SEMANTICS[task], "layer": run_bench.LAYER.get(task)}
    r.update(kw)
    return r


# frugal: verifies ISS-177
def test_every_task_has_a_layer():
    tasks = set(run_bench.SEMANTICS)
    assert tasks <= set(run_bench.LAYER) and set(run_bench.LAYER) <= tasks
    assert set(summarize.TASKS) <= set(run_bench.LAYER)
    assert set(run_bench.LAYER.values()) == {"lib", "lib+accessors", "app"}
    assert "layer" in run_bench.ROW_KEYS and "layer" in ledger.ALLOWED
    assert run_bench.skipped_row("x", "extract", "adt", "failed")["layer"] == "lib+accessors"
    assert run_bench.stamp({"task": "full", "skipped": True}, "x")["layer"] == "app"
    assert run_bench.stamp({"task": "tokenize"}, "x")["layer"] == "lib"


def _render(tmp_path, rows):
    led = tmp_path / "l.jsonl"
    for i, r in enumerate(rows):
        ledger.append(led, {**r, "ts": f"2026-10-30T10:00:{i:02d}+00:00", "harness_version": 1, "source": "run"})
    out = tmp_path / "o.md"
    sys.argv = ["summarize.py", "--ledger", str(led), "--out", str(out)]
    summarize.main()
    return out.read_text()


# frugal: verifies ISS-177
def test_summarize_never_mixes_layers_and_renders_legacy(tmp_path):
    legacy = _row("oldlib", "tokenize", 1.0)
    del legacy["layer"]
    md = _render(tmp_path, [_row("newlib", "tokenize", 1.0), legacy, _row("newlib", "extract", 2.0),
                            _row("core", "full", 3.0)])
    for tab in re.split(r"\n### ", md)[1:]:
        body = tab.split("\n## ")[0]
        assert len({m for m in re.findall(r"\| (lib\+accessors|lib|app) \|", body)}) <= 1
    t = md.split("### parse / adt / layer lib\n")[1].split("\n###")[0]  # ISS-332: a tokenize/4 row is shown as parse
    assert "newlib" in t and "oldlib" not in t
    leg = md.split("### parse / adt / layer (none, legacy rows)")[1].split("\n###")[0]
    assert "oldlib" in leg


def _share(rows):
    return summarize.adapter_share(rows, rows)


# frugal: verifies ISS-178
def test_adapter_share_arithmetic():
    d, = _share([_row("a", "tokenize", 1.0), _row("a", "extract", 2.0)])
    assert d["task"] == "extract" and d["flag"] == ""
    assert round(d["task_us"]) == 2000 and round(d["tok_us"]) == 1000
    assert round(d["adapter_us"]) == 1000 and round(d["share_pct"], 1) == 50.0
    both = _share([_row("a", "tokenize", 1.0), _row("a", "extract", 2.0), _row("a", "records", 4.0)])
    assert [x["task"] for x in both] == ["extract", "records"] and round(both[1]["share_pct"]) == 75


# frugal: verifies ISS-178
def test_adapter_share_matching_rules():
    base = [_row("a", "tokenize", 1.0)]
    for kw in ({"threads": 2}, {"group": 8}, {"corpus_id": "c2"}, {"machine": {**M, "cores": 4}}):
        assert _share(base + [_row("a", "extract", 2.0, **kw)]) == []
    assert _share([_row("a", "extract", 2.0)]) == []  # no tokenize row
    assert _share([_row("a", "tokenize", 1.0), _row("b", "extract", 2.0)]) == []  # other contestant


# frugal: verifies ISS-178
def test_adapter_share_flags():
    ext = _row("a", "extract", 2.0)
    for tok in (_row("a", "tokenize", 1.0, semantics="tokenize/3"), _row("a", "tokenize", 1.0, layer="app"),
                _row("a", "tokenize", 1.0, layer=None)):
        d, = _share([tok, ext])
        assert d["adapter_us"] is None and d["share_pct"] is None and d["flag"]
    d, = _share([_row("a", "tokenize-scan", 1.0), ext])  # fallback label: non-comparable tokenize
    assert d["adapter_us"] is None and "tokenize-scan" in d["flag"]
    d, = _share([_row("a", "tokenize", 2.5), ext])  # negative
    assert d["adapter_us"] < 0 and "noise" in d["flag"]
    d, = _share([_row("a", "tokenize", 1.99), ext])  # below 2 %
    assert "noise" in d["flag"]


# frugal: verifies ISS-188
def test_adapter_share_requires_equal_coverage():
    ext = _row("a", "extract", 2.0)
    for tok in (_row("a", "tokenize", 0.5, messages=500), _row("a", "tokenize", 1.0, msgs_subset=True),
                _row("a", "tokenize", 1.0, capped_bytes=500)):
        d, = _share([tok, ext])  # prefix row against full-stream row
        assert d["flag"] == "different message counts"
        assert d["adapter_us"] is None and d["share_pct"] is None
    d, = _share([_row("a", "tokenize", 0.5, messages=500), _row("a", "extract", 1.0, messages=500)])
    assert d["flag"] == "" and round(d["adapter_us"]) == 1000 and round(d["share_pct"], 1) == 50.0
    d, = _share([_row("a", "tokenize", 1.0, messages=500, semantics="tokenize/3"), _row("a", "extract", 2.0)])
    assert "tokenize tag" in d["flag"]  # existing flags still win


# frugal: verifies ISS-178
def test_adapter_share_section_rendered(tmp_path):
    md = _render(tmp_path, [_row("a", "tokenize", 1.0), _row("a", "extract", 2.0)])
    sec = md.split("## Adapter share")[1].split("\n## ")[0]
    assert "| a | adt | 1 | 1 | extract | 2,000.00 | 1,000.00 | 1,000.00 | 50.0 |" in sec
