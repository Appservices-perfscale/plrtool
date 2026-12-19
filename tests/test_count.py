"""Unit tests for the count subcommand (cache and live-cluster modes)."""

from helpers import StubCluster, parse_cli, raw_plr

import plrtool
from plrtool import CacheStore, Target, cmd_count, parse_plr
from plrtool.count import (
    classify_outcome,
    count_outcome,
    run_count_cache,
    run_count_live,
)


def _records():
    """One record per outcome bucket."""
    return [
        parse_plr(raw_plr("ok-1")),
        parse_plr(raw_plr("ok-2")),
        parse_plr(raw_plr("bad-1", status="False", reason="Failed")),
        parse_plr(raw_plr("run-1", status="Unknown", reason="Running", completed=None)),
        parse_plr(
            raw_plr(
                "pend-1",
                status="Unknown",
                reason="PipelineRunPending",
                started=None,
                completed=None,
            )
        ),
    ]


def test_classify_outcome_buckets():
    recs = _records()
    assert [classify_outcome(rec) for rec in recs] == [
        "succeeded",
        "succeeded",
        "failed",
        "running",
        "pending",
    ]


def test_count_outcome_counts_each_bucket():
    recs = _records()
    assert count_outcome(recs, "all") == 5
    assert count_outcome(recs, "succeeded") == 2
    assert count_outcome(recs, "failed") == 1
    assert count_outcome(recs, "running") == 1
    assert count_outcome(recs, "pending") == 1


def test_count_outcome_empty():
    assert count_outcome([], "all") == 0
    assert count_outcome([], "succeeded") == 0


def test_run_count_cache_prints_integer(tmp_path, capsys):
    store = CacheStore(tmp_path)
    store.add_plr(raw_plr("ok-1"))
    store.add_plr(raw_plr("bad-1", status="False", reason="Failed"))
    store.add_plr(raw_plr("run-1", status="Unknown", reason="Running", completed=None))
    assert run_count_cache(store, "succeeded") == 0
    assert capsys.readouterr().out == "1\n"
    assert run_count_cache(store, "all") == 0
    assert capsys.readouterr().out == "3\n"


def test_run_count_cache_empty_store(tmp_path, capsys):
    assert run_count_cache(CacheStore(tmp_path).load(), "succeeded") == 0
    assert capsys.readouterr().out == "0\n"


def test_run_count_live_all_skips_fetches(capsys):
    class SpyCluster(StubCluster):
        """StubCluster that counts get_object calls."""

        def __init__(self):
            super().__init__()
            self.fetched = 0

        def get_object(self, kind, namespace, name):
            self.fetched += 1
            return None

    spy = SpyCluster()
    targets = [Target("ns-1", "a"), Target("ns-1", "b")]
    assert run_count_live(spy, targets, "all") == 0
    assert capsys.readouterr().out == "2\n"
    assert spy.fetched == 0  # 'all' needs no manifest fetches


def test_run_count_live_by_outcome(capsys):
    stub = StubCluster(
        objects={
            ("pipelinerun", "ns-1", "ok-1"): raw_plr("ok-1", ns="ns-1"),
            ("pipelinerun", "ns-1", "bad-1"): raw_plr(
                "bad-1", ns="ns-1", status="False", reason="Failed"
            ),
        }
    )
    targets = [Target("ns-1", "ok-1"), Target("ns-1", "bad-1"), Target("ns-1", "gone")]
    assert run_count_live(stub, targets, "succeeded") == 0
    assert capsys.readouterr().out == "1\n"
    assert run_count_live(stub, targets, "failed") == 0
    assert capsys.readouterr().out == "1\n"


def test_cmd_count_cache_mode(tmp_path, capsys):
    store = CacheStore(tmp_path)
    store.add_plr(raw_plr("ok-1"))
    store.add_plr(raw_plr("bad-1", status="False", reason="Failed"))
    args = parse_cli(["count", "--cache", str(tmp_path), "--outcome", "succeeded"])
    assert cmd_count(args) == 0
    assert capsys.readouterr().out == "1\n"


def test_cmd_count_live_mode_with_plr(tmp_path, monkeypatch, capsys):
    stub = StubCluster(
        objects={
            ("pipelinerun", "ns-1", "ok-1"): raw_plr("ok-1", ns="ns-1"),
            ("pipelinerun", "ns-1", "bad-1"): raw_plr(
                "bad-1", ns="ns-1", status="False", reason="Failed"
            ),
        }
    )
    monkeypatch.setattr(plrtool.targets, "Cluster", lambda **kwargs: stub)
    args = parse_cli(["count", "--namespace", "ns-1", "--plr", "bad-1", "--outcome", "failed"])
    assert cmd_count(args) == 0
    assert capsys.readouterr().out == "1\n"
    # 'all' resolves the same targets and counts them without fetching.
    args = parse_cli(["count", "--namespace", "ns-1", "--plr", "bad-1", "--outcome", "all"])
    assert cmd_count(args) == 0
    assert capsys.readouterr().out == "1\n"


def test_cmd_count_live_mode_with_expect_count(tmp_path, monkeypatch, capsys):
    class ListStub(StubCluster):
        def list_pipelinerun_names(self, namespace, since=None, until=None, label_selector=None):
            return ["ok-1", "bad-1"]

    stub = ListStub()
    monkeypatch.setattr(plrtool.targets, "Cluster", lambda **kwargs: stub)
    monkeypatch.setattr(plrtool.targets.time, "sleep", lambda s: None)
    args = parse_cli(
        [
            "count",
            "--namespace",
            "ns-1",
            "--selector",
            "app=foo",
            "--expect-count",
            "2",
            "--outcome",
            "all",
        ]
    )
    assert cmd_count(args) == 0
    assert capsys.readouterr().out == "2\n"


def test_cmd_count_default_outcome_is_all(tmp_path, capsys):
    store = CacheStore(tmp_path)
    store.add_plr(raw_plr("ok-1"))
    args = parse_cli(["count", "--cache", str(tmp_path)])
    assert args.outcome == "all"
    assert cmd_count(args) == 0
    assert capsys.readouterr().out == "1\n"
