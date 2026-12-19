"""Unit tests for plrtool target resolution (--namespace/--plr, --csv, time range, label selector)."""

import argparse
import datetime as dt
from pathlib import Path

import plrtool
from plrtool import NoTargetsFound, PlrtoolError, Target

from helpers import parse_cli


class FakeListCluster:
    """Cluster stand-in recording list_pipelinerun_names calls."""

    def __init__(self, names):
        self.names = names
        self.calls = []

    def list_pipelinerun_names(self, namespace, since=None, until=None, label_selector=None):
        self.calls.append((namespace, since, until, label_selector))
        return self.names


def test_targets_from_namespace_plr(tmp_path):
    args = parse_cli(
        ["download", "--namespace", "ns-1", "--plr", "plr-1", "--cache", str(tmp_path)]
    )
    assert plrtool.resolve_targets(args) == [Target("ns-1", "plr-1")]


def test_targets_namespace_plr_must_be_together(tmp_path):
    args = parse_cli(["download", "--plr", "plr-1", "--cache", str(tmp_path)])
    try:
        plrtool.resolve_targets(args)
        raise AssertionError("expected PlrtoolError")
    except PlrtoolError:
        pass


def test_targets_from_csv(tmp_path):
    csv = tmp_path / "targets.csv"
    csv.write_text(
        "test-rhtap-1-tenant,load-test-aaa\n"
        "test-rhtap-2-tenant,pipelinerun.tekton.dev/load-test-bbb\n"
        "test-rhtap-3-tenant pipelinerun.tekton.dev/load-test-ccc created\n"
        "# comment\n"
    )
    args = parse_cli(["download", "--csv", str(csv), "--cache", str(tmp_path)])
    assert plrtool.resolve_targets(args) == [
        Target("test-rhtap-1-tenant", "load-test-aaa"),
        Target("test-rhtap-2-tenant", "load-test-bbb"),
        Target("test-rhtap-3-tenant", "load-test-ccc"),
    ]


def test_targets_from_time_range(tmp_path):
    cluster = FakeListCluster(["plr-1", "plr-2"])
    args = parse_cli(
        [
            "download",
            "--namespace",
            "ns-1",
            "--plr-since",
            "2026-08-01",
            "--plr-until",
            "2026-08-13T00:00:00Z",
            "--cache",
            str(tmp_path),
        ]
    )
    assert plrtool.resolve_targets(args, cluster) == [
        Target("ns-1", "plr-1"),
        Target("ns-1", "plr-2"),
    ]
    namespace, since, until, label_selector = cluster.calls[0]
    assert namespace == "ns-1"
    # date-only bound -> midnight UTC
    assert since == dt.datetime(2026, 8, 1, tzinfo=dt.UTC)
    assert until == dt.datetime(2026, 8, 13, tzinfo=dt.UTC)
    assert label_selector is None


def test_time_range_open_ended(tmp_path):
    cluster = FakeListCluster(["plr-1"])
    args = parse_cli(
        ["download", "--namespace", "ns-1", "--plr-since", "2026-08-01", "--cache", str(tmp_path)]
    )
    assert plrtool.resolve_targets(args, cluster) == [Target("ns-1", "plr-1")]
    namespace, since, until, label_selector = cluster.calls[0]
    assert since == dt.datetime(2026, 8, 1, tzinfo=dt.UTC)
    assert until is None


def test_time_range_combines_with_plr(tmp_path):
    cluster = FakeListCluster(["plr-2"])
    args = parse_cli(
        [
            "download",
            "--namespace",
            "ns-1",
            "--plr",
            "plr-1",
            "--plr-since",
            "2026-08-01",
            "--cache",
            str(tmp_path),
        ]
    )
    assert plrtool.resolve_targets(args, cluster) == [
        Target("ns-1", "plr-1"),
        Target("ns-1", "plr-2"),
    ]


def test_time_range_requires_namespace(tmp_path):
    args = parse_cli(["download", "--plr-since", "2026-08-01", "--cache", str(tmp_path)])
    try:
        plrtool.resolve_targets(args, FakeListCluster([]))
        raise AssertionError("expected PlrtoolError")
    except PlrtoolError as exc:
        assert "--namespace" in str(exc)


def test_time_range_requires_cluster(tmp_path):
    args = parse_cli(
        ["download", "--namespace", "ns-1", "--plr-since", "2026-08-01", "--cache", str(tmp_path)]
    )
    try:
        plrtool.resolve_targets(args)
        raise AssertionError("expected PlrtoolError")
    except PlrtoolError as exc:
        assert "cluster" in str(exc)


def test_time_range_rejects_bad_date(tmp_path):
    args = parse_cli(
        ["download", "--namespace", "ns-1", "--plr-since", "not-a-date", "--cache", str(tmp_path)]
    )
    try:
        plrtool.resolve_targets(args, FakeListCluster([]))
        raise AssertionError("expected PlrtoolError")
    except PlrtoolError as exc:
        assert "not-a-date" in str(exc)


def test_time_range_rejects_reversed_bounds(tmp_path):
    args = parse_cli(
        [
            "download",
            "--namespace",
            "ns-1",
            "--plr-since",
            "2026-08-13",
            "--plr-until",
            "2026-08-01",
            "--cache",
            str(tmp_path),
        ]
    )
    try:
        plrtool.resolve_targets(args, FakeListCluster([]))
        raise AssertionError("expected PlrtoolError")
    except PlrtoolError as exc:
        assert "before" in str(exc)


def test_time_range_empty_result_is_error(tmp_path):
    args = parse_cli(
        [
            "download",
            "--namespace",
            "ns-1",
            "--plr-since",
            "2026-08-01",
            "--plr-until",
            "2026-08-02",
            "--cache",
            str(tmp_path),
        ]
    )
    try:
        plrtool.resolve_targets(args, FakeListCluster([]))
        raise AssertionError("expected PlrtoolError")
    except NoTargetsFound as exc:
        assert "no PipelineRuns found" in str(exc)


def test_targets_from_label_selector(tmp_path):
    cluster = FakeListCluster(["plr-1", "plr-2"])
    args = parse_cli(
        [
            "download",
            "--namespace",
            "ns-1",
            "--selector",
            "app=foo,tier!=db",
            "--cache",
            str(tmp_path),
        ]
    )
    assert plrtool.resolve_targets(args, cluster) == [
        Target("ns-1", "plr-1"),
        Target("ns-1", "plr-2"),
    ]
    assert cluster.calls[0] == ("ns-1", None, None, "app=foo,tier!=db")


def test_label_selector_requires_namespace(tmp_path):
    args = parse_cli(["download", "--selector", "app=foo", "--cache", str(tmp_path)])
    try:
        plrtool.resolve_targets(args, FakeListCluster([]))
        raise AssertionError("expected PlrtoolError")
    except PlrtoolError as exc:
        assert "--selector requires --namespace" in str(exc)


def test_label_selector_requires_cluster(tmp_path):
    args = parse_cli(
        ["download", "--namespace", "ns-1", "--selector", "app=foo", "--cache", str(tmp_path)]
    )
    try:
        plrtool.resolve_targets(args)
        raise AssertionError("expected PlrtoolError")
    except PlrtoolError as exc:
        assert "cluster" in str(exc)


def test_label_selector_empty_result_is_error(tmp_path):
    args = parse_cli(
        ["download", "--namespace", "ns-1", "--selector", "app=foo", "--cache", str(tmp_path)]
    )
    try:
        plrtool.resolve_targets(args, FakeListCluster([]))
        raise AssertionError("expected PlrtoolError")
    except NoTargetsFound as exc:
        assert "no PipelineRuns found" in str(exc)
        assert "app=foo" in str(exc)


def test_label_selector_combines_with_plr(tmp_path):
    cluster = FakeListCluster(["plr-2"])
    args = parse_cli(
        [
            "download",
            "--namespace",
            "ns-1",
            "--plr",
            "plr-1",
            "--selector",
            "app=foo",
            "--cache",
            str(tmp_path),
        ]
    )
    assert plrtool.resolve_targets(args, cluster) == [
        Target("ns-1", "plr-1"),
        Target("ns-1", "plr-2"),
    ]


def test_targets_deduplicated_and_required():
    # order preserved, duplicates merged
    csv = Path("/tmp") / "plrtool-test-dupes.csv"
    csv.write_text("ns-1,plr-a\nns-1,plr-a\nns-2,plr-b\n")
    try:
        args = parse_cli(["download", "--csv", str(csv)])
        assert plrtool.resolve_targets(args) == [Target("ns-1", "plr-a"), Target("ns-2", "plr-b")]
    finally:
        csv.unlink(missing_ok=True)
    # no targets -> error
    try:
        plrtool.resolve_targets(argparse.Namespace(namespace=None, plr=None, csv=None))
        raise AssertionError("expected PlrtoolError")
    except PlrtoolError:
        pass


class FakeListClusterScript:
    """Cluster stand-in returning a scripted sequence of list results."""

    def __init__(self, responses):
        self.responses = responses
        self.calls = 0

    def list_pipelinerun_names(self, namespace, since=None, until=None, label_selector=None):
        i = min(self.calls, len(self.responses) - 1)
        self.calls += 1
        return self.responses[i]


def test_discovery_retry_until_match(tmp_path, monkeypatch):
    # empty on first poll, match on second -> helper keeps retrying
    monkeypatch.setattr(plrtool.targets.time, "sleep", lambda s: None)
    cluster = FakeListClusterScript([[], ["plr-1"]])
    args = parse_cli(
        ["download", "--namespace", "ns-1", "--selector", "app=foo", "--cache", str(tmp_path)]
    )
    targets = plrtool.resolve_targets_with_retry(args, cluster, timeout=600.0)
    assert targets == [Target("ns-1", "plr-1")]
    assert cluster.calls == 2


def test_discovery_retry_times_out(tmp_path, monkeypatch):
    # never matches -> original 'no PLRs found' error re-raised after deadline
    monkeypatch.setattr(plrtool.targets.time, "sleep", lambda s: None)
    cluster = FakeListClusterScript([[]])
    args = parse_cli(
        ["download", "--namespace", "ns-1", "--selector", "app=foo", "--cache", str(tmp_path)]
    )
    try:
        plrtool.resolve_targets_with_retry(args, cluster, timeout=0.01)
        raise AssertionError("expected PlrtoolError")
    except NoTargetsFound:
        pass  # typed empty-match signal re-raised after deadline


def test_discovery_no_retry_on_usage_error(tmp_path, monkeypatch):
    # flag errors fail fast even with plenty of timeout left
    sleeps = []
    monkeypatch.setattr(plrtool.targets.time, "sleep", lambda s: sleeps.append(s))
    args = parse_cli(["download", "--plr", "plr-1", "--cache", str(tmp_path)])
    try:
        plrtool.resolve_targets_with_retry(args, FakeListClusterScript([[]]), timeout=600.0)
        raise AssertionError("expected PlrtoolError")
    except PlrtoolError as exc:
        assert "--plr requires --namespace" in str(exc)
    assert sleeps == []


def test_discovery_no_retry_for_plr_target(tmp_path, monkeypatch):
    # --plr path never lists -> single resolution, no sleeps
    sleeps = []
    monkeypatch.setattr(plrtool.targets.time, "sleep", lambda s: sleeps.append(s))
    args = parse_cli(
        ["download", "--namespace", "ns-1", "--plr", "plr-1", "--cache", str(tmp_path)]
    )
    targets = plrtool.resolve_targets_with_retry(args, FakeListClusterScript([[]]), timeout=600.0)
    assert targets == [Target("ns-1", "plr-1")]
    assert sleeps == []


def test_discovery_timeout_flag_defaults(tmp_path):
    # both subcommands expose the flag with the documented default
    args = parse_cli(["wait", "--namespace", "ns-1", "--plr", "plr-1", "--cache", str(tmp_path)])
    assert args.discovery_timeout == plrtool.DEFAULT_DISCOVERY_TIMEOUT
    args = parse_cli(
        ["download", "--namespace", "ns-1", "--plr", "plr-1", "--cache", str(tmp_path)]
    )
    assert args.discovery_timeout == plrtool.DEFAULT_DISCOVERY_TIMEOUT


def test_expect_count_waits_for_all(tmp_path, monkeypatch):
    # 1 match first, 2 on the next poll -> returns once the count is met
    monkeypatch.setattr(plrtool.targets.time, "sleep", lambda s: None)
    cluster = FakeListClusterScript([["plr-1"], ["plr-1", "plr-2"]])
    args = parse_cli(
        [
            "download",
            "--namespace",
            "ns-1",
            "--selector",
            "app=foo",
            "--expect-count",
            "2",
            "--cache",
            str(tmp_path),
        ]
    )
    targets = plrtool.resolve_targets_with_retry(args, cluster, timeout=600.0, expect_count=2)
    assert targets == [Target("ns-1", "plr-1"), Target("ns-1", "plr-2")]
    assert cluster.calls == 2


def test_expect_count_timeout_continues_with_found(tmp_path, monkeypatch):
    # 1 of 2 at deadline -> warns and continues with the one found
    monkeypatch.setattr(plrtool.targets.time, "sleep", lambda s: None)
    cluster = FakeListClusterScript([["plr-1"]])
    args = parse_cli(
        [
            "download",
            "--namespace",
            "ns-1",
            "--selector",
            "app=foo",
            "--expect-count",
            "2",
            "--cache",
            str(tmp_path),
        ]
    )
    targets = plrtool.resolve_targets_with_retry(args, cluster, timeout=0.01, expect_count=2)
    assert targets == [Target("ns-1", "plr-1")]


def test_expect_count_zero_matches_at_timeout_still_fails(tmp_path, monkeypatch):
    monkeypatch.setattr(plrtool.targets.time, "sleep", lambda s: None)
    cluster = FakeListClusterScript([[]])
    args = parse_cli(
        [
            "download",
            "--namespace",
            "ns-1",
            "--selector",
            "app=foo",
            "--expect-count",
            "2",
            "--cache",
            str(tmp_path),
        ]
    )
    try:
        plrtool.resolve_targets_with_retry(args, cluster, timeout=0.01, expect_count=2)
        raise AssertionError("expected PlrtoolError")
    except NoTargetsFound:
        pass


def test_expect_count_requires_listing_selector(tmp_path, monkeypatch):
    # --plr-only targets are static: nothing to poll for, fail fast
    sleeps = []
    monkeypatch.setattr(plrtool.targets.time, "sleep", lambda s: sleeps.append(s))
    args = parse_cli(
        [
            "download",
            "--namespace",
            "ns-1",
            "--plr",
            "plr-1",
            "--expect-count",
            "2",
            "--cache",
            str(tmp_path),
        ]
    )
    try:
        plrtool.resolve_targets_with_retry(
            args, FakeListClusterScript([[]]), timeout=600.0, expect_count=2
        )
        raise AssertionError("expected PlrtoolError")
    except PlrtoolError as exc:
        assert "--expect-count requires" in str(exc)
    assert sleeps == []


def test_expect_count_rejects_negative(tmp_path):
    args = parse_cli(
        [
            "download",
            "--namespace",
            "ns-1",
            "--selector",
            "app=foo",
            "--expect-count",
            "-1",
            "--cache",
            str(tmp_path),
        ]
    )
    try:
        plrtool.resolve_targets_with_retry(
            args, FakeListClusterScript([[]]), timeout=600.0, expect_count=-1
        )
        raise AssertionError("expected PlrtoolError")
    except PlrtoolError as exc:
        assert "--expect-count must not be negative" in str(exc)


def test_expect_count_omitted_keeps_first_match(tmp_path, monkeypatch):
    # default 0: first successful resolution returns immediately
    monkeypatch.setattr(plrtool.targets.time, "sleep", lambda s: None)
    cluster = FakeListClusterScript([["plr-1", "plr-2"]])
    args = parse_cli(
        ["download", "--namespace", "ns-1", "--selector", "app=foo", "--cache", str(tmp_path)]
    )
    targets = plrtool.resolve_targets_with_retry(args, cluster, timeout=600.0, expect_count=0)
    assert targets == [Target("ns-1", "plr-1"), Target("ns-1", "plr-2")]
    assert cluster.calls == 1


def test_live_session_wires_cluster_and_targets(tmp_path, monkeypatch):
    # One wiring for the live-mode cmd_* entry points: Cluster gets the
    # --ka-context/--ka-conf overrides, targets come from retrying discovery.
    built = {}

    class ListStub:
        def list_pipelinerun_names(self, namespace, since=None, until=None, label_selector=None):
            return ["plr-1"]

    def fake_cluster(**kwargs):
        built.update(kwargs)
        return ListStub()

    monkeypatch.setattr(plrtool.targets, "Cluster", fake_cluster)
    args = parse_cli(
        [
            "download",
            "--namespace",
            "ns-1",
            "--selector",
            "app=foo",
            "--cache",
            str(tmp_path),
            "--ka-context",
            "kubearchive-ctx",
            "--ka-conf",
            str(tmp_path / "ka.conf"),
        ]
    )
    cluster, targets = plrtool.live_session(args)
    assert built == {"ka_context": "kubearchive-ctx", "ka_conf": str(tmp_path / "ka.conf")}
    assert targets == [Target("ns-1", "plr-1")]


def test_live_session_without_ka_flags_uses_cluster_defaults(tmp_path, monkeypatch):
    # wait defines no --ka-context/--ka-conf -> Cluster defaults (None/None).
    built = {}

    def fake_cluster(**kwargs):
        built.update(kwargs)
        return FakeListClusterScript([["plr-1"]])

    monkeypatch.setattr(plrtool.targets, "Cluster", fake_cluster)
    args = parse_cli(
        ["wait", "--namespace", "ns-1", "--selector", "app=foo", "--cache", str(tmp_path)]
    )
    cluster, targets = plrtool.live_session(args)
    assert built == {"ka_context": None, "ka_conf": None}
    assert targets == [Target("ns-1", "plr-1")]
