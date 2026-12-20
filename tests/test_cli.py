"""Unit tests for CLI argparse wiring and subcommand option dataclasses."""

import json

import pytest

from helpers import parse_cli, raw_plr

import plrtool
from plrtool import (
    CacheStore,
    PlrtoolError,
    cmd_errors,
    cmd_timing,
)


def test_cli_subcommand_help_and_defaults():
    args = parse_cli(["download", "--namespace", "n", "--plr", "p"])
    assert args.subcommand == "download"
    assert args.concurrency == plrtool.DEFAULT_CONCURRENCY
    assert args.cache == "collected-data"
    # default log file lives under the XDG data dir (~/.local/share/plrtool).
    assert args.log_file == plrtool.DEFAULT_LOG_FILE
    assert args.log_file.endswith(".local/share/plrtool/plrtool.log")

    wait_args = parse_cli(["wait", "--namespace", "n", "--plr", "p"])
    assert wait_args.timeout == "100m"

    timing_args = parse_cli(["timing", "--gantt-chart", "g.png", "--summary", "s.json"])
    assert timing_args.gantt_chart == "g.png"
    assert timing_args.summary == "s.json"
    assert timing_args.gantt_no_taskruns is False
    assert timing_args.gantt_no_steps is False

    timing_args = parse_cli(["timing", "--gantt-no-taskruns", "--gantt-no-steps"])
    assert timing_args.gantt_no_taskruns is True
    assert timing_args.gantt_no_steps is True
    histogram_args = parse_cli(
        [
            "timing",
            "--created-at-histogram",
            "created.png",
            "--started-at-histogram",
            "starts.png",
            "--completed-at-histogram",
            "completed.png",
            "--duration-histogram",
            "durations.png",
            "--histogram-buckets",
            "42",
        ]
    )
    assert histogram_args.created_at_histogram == "created.png"
    assert histogram_args.started_at_histogram == "starts.png"
    assert histogram_args.completed_at_histogram == "completed.png"
    assert histogram_args.duration_histogram == "durations.png"
    assert histogram_args.histogram_buckets == 42
    over_time_args = parse_cli(["timing", "--duration-over-time", "over-time.png"])
    assert over_time_args.duration_over_time == "over-time.png"
    assert parse_cli(["timing"]).duration_over_time is None
    concurrency_args = parse_cli(["timing", "--concurrency-over-time", "concurrency.png"])
    assert concurrency_args.concurrency_over_time == "concurrency.png"
    assert parse_cli(["timing"]).concurrency_over_time is None
    plr_args = parse_cli(["timing", "--plr", "my-plr"])
    assert plr_args.plr == "my-plr"
    assert parse_cli(["timing"]).plr is None
    assert parse_cli(["timing", "--details-json", "d.json"]).details_json == "d.json"
    assert parse_cli(["timing"]).details_json is None


def test_cli_download_has_no_analysis_flags():
    # download no longer embeds timing/errors analysis - run those separately.
    args = parse_cli(["download", "--namespace", "n", "--plr", "p"])
    for flag in ("with_timing", "with_errors", "details_json", "summary", "gantt_chart"):
        assert not hasattr(args, flag)
    with pytest.raises(SystemExit):
        parse_cli(["download", "--namespace", "n", "--plr", "p", "--with-timing"])
    with pytest.raises(SystemExit):
        parse_cli(["download", "--namespace", "n", "--plr", "p", "--with-errors"])


def test_cli_wait_has_no_delete_on_timeout():
    with pytest.raises(SystemExit):
        parse_cli(["wait", "--namespace", "n", "--plr", "p", "--delete-on-timeout"])


def test_cli_label_filter_flag():
    # timing/errors accept --label; repeatable, default None; count does not
    args = parse_cli(["timing", "--label", "app=load-test"])
    assert args.label == ["app=load-test"]
    args = parse_cli(["timing", "--label", "a=1", "--label", "b=2"])
    assert args.label == ["a=1", "b=2"]
    assert parse_cli(["timing"]).label is None
    assert parse_cli(["errors", "--label", "a=1"]).label == ["a=1"]
    assert parse_cli(["errors"]).label is None
    assert not hasattr(parse_cli(["count"]), "label")


def test_cmd_timing_label_filter(tmp_path, capsys):
    store = CacheStore(tmp_path)
    store.add_plr(raw_plr("build-1", labels={"type": "build"}))
    store.add_plr(raw_plr("managed-1", labels={"type": "managed"}))
    summary = tmp_path / "summary.json"
    args = parse_cli(
        [
            "timing",
            "--cache",
            str(tmp_path),
            "--label",
            "type=build",
            "--summary",
            str(summary),
        ]
    )
    assert cmd_timing(args) == 0
    document = json.loads(summary.read_text(encoding="utf-8"))
    assert document["Succeeded"]["total"] == 1  # managed-1 is filtered out


def test_cmd_timing_invalid_label_spec(tmp_path):
    args = parse_cli(["timing", "--cache", str(tmp_path), "--label", "nope"])
    with pytest.raises(PlrtoolError, match="invalid --label"):
        cmd_timing(args)


def test_cmd_errors_label_filter(tmp_path, capsys):
    store = CacheStore(tmp_path)
    store.add_plr(raw_plr("build-1", status="False", reason="Failed", labels={"type": "build"}))
    store.add_plr(raw_plr("managed-1", status="False", reason="Failed", labels={"type": "managed"}))
    # without the filter both failed PLRs show up in the conditions histogram
    assert cmd_errors(parse_cli(["errors", "--cache", str(tmp_path)])) == 0
    assert "2  False | Failed" in capsys.readouterr().out
    # with the filter only the matching PLR is analyzed
    args = parse_cli(["errors", "--cache", str(tmp_path), "--label", "type=managed"])
    assert cmd_errors(args) == 0
    assert "1  False | Failed" in capsys.readouterr().out


def test_cmd_errors_details_flag(tmp_path, capsys):
    store = CacheStore(tmp_path)
    store.add_plr(raw_plr("bad-1", status="False", reason="Failed", msg="boom"))
    assert cmd_errors(parse_cli(["errors", "--cache", str(tmp_path)])) == 0
    assert "PipelineRun 'bad-1'" not in capsys.readouterr().out
    assert cmd_errors(parse_cli(["errors", "--cache", str(tmp_path), "--details"])) == 0
    assert "PipelineRun 'bad-1'" in capsys.readouterr().out


def test_cli_expect_count_flag_defaults():
    # selector-based subcommands expose the flag; default 0 = first match wins
    assert parse_cli(["wait", "--namespace", "n", "--plr", "p"]).expect_count == 0
    assert parse_cli(["download", "--namespace", "n", "--plr", "p"]).expect_count == 0
    assert parse_cli(["count"]).expect_count == 0
    args = parse_cli(["wait", "--namespace", "n", "--plr", "p", "--expect-count", "5"])
    assert args.expect_count == 5


def test_cli_count_defaults_and_outcomes():
    args = parse_cli(["count"])
    assert args.outcome == "all"
    assert args.cache == "collected-data"
    assert args.discovery_timeout == plrtool.DEFAULT_DISCOVERY_TIMEOUT

    args = parse_cli(["count", "--outcome", "succeeded"])
    assert args.outcome == "succeeded"
    assert parse_cli(["count", "--ka-context", "ka"]).ka_context == "ka"
    with pytest.raises(SystemExit):
        parse_cli(["count", "--outcome", "bogus"])


def test_cli_delete_defaults_and_override():
    args = parse_cli(["delete", "--namespace", "n", "--plr", "p"])
    assert args.timeout == "1m"
    assert args.concurrency == plrtool.DEFAULT_CONCURRENCY

    args = parse_cli(
        ["delete", "--namespace", "n", "--plr", "p", "--timeout", "5s", "--concurrency", "3"]
    )
    assert args.timeout == "5s"
    assert args.concurrency == 3
