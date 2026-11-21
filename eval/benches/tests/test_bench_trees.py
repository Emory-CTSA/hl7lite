"""bench_trees: the rebuild commands of the configured bench build trees (fake trees, no real build). frugal: verifies ISS-434"""
from types import SimpleNamespace

import bench_trees as T


def _tree(root, *names):
    for n in names:
        (root / "build" / n).mkdir(parents=True)
        (root / "build" / n / "build.ninja").write_text("")


def test_unconfigured_trees_build_nothing(tmp_path):
    assert T.bench_tree_commands(tmp_path) == []
    assert T.rebuild_bench_trees(tmp_path, run=lambda *a, **k: 1 / 0) is None


def test_configured_trees_build_in_order(tmp_path):
    _tree(tmp_path, "release", "a-glue", "glue")
    cmds = T.bench_tree_commands(tmp_path)
    assert [c[2].rsplit("/", 1)[1] for c in cmds] == ["release", "a-glue", "glue"]
    assert cmds[1][4:6] == ["hl7core", "hl7core_split"] and cmds[1][-2] == "--parallel" and int(cmds[1][-1]) >= 1


def test_glue_without_core_tree_builds_glue_only(tmp_path):
    _tree(tmp_path, "glue")
    assert len(T.bench_tree_commands(tmp_path)) == 1


def test_failure_message_names_the_command_and_stops(tmp_path):
    _tree(tmp_path, "release", "glue")
    seen = []

    def run(cmd, **k):
        seen.append(cmd)
        return SimpleNamespace(returncode=1)

    msg = T.rebuild_bench_trees(tmp_path, run=run)
    assert msg.startswith("rebuild failed: cmake --build ") and "hl7core_runner" in msg and len(seen) == 1
