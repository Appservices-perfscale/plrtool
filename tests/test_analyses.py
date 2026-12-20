"""Unit tests for timing and errors analysis (cache only, no cluster needed)."""

import json
import re
from datetime import UTC

from helpers import raw_plr, raw_pod, raw_taskrun

import plrtool
from plrtool import CacheStore, ErrorsOptions, TimingOptions, run_errors, run_timing
from plrtool.errors_report import (
    PLR_CANCELLED,
    PLR_COULDNT_GET_TASK,
    PLR_FAILED,
    PLR_NO_FAILED_TASKRUN,
    PLR_PENDING,
    PLR_STOPPED_MIDRUN,
    PLR_TIMEOUT,
    STEP_EC_ASSERT,
    STEP_FAILED,
    STEP_SKIPPED,
    TR_CANCELLED,
    TR_IMAGE_PULL_FAILED,
    TR_OOMKILLED,
    TR_POD_CREATION_FAILED,
    build_failure_report,
)
from plrtool.records import PLRRecord, StepRecord, TaskRunRecord
from plrtool.timing_report import PodScheduling, build_timing_report


def test_run_timing_only_succeeded_and_summary(tmp_path):
    store = CacheStore(tmp_path)
    store.add_plr(
        raw_plr(
            "ok-1",
            created="2026-08-13T10:00:00Z",
            started="2026-08-13T10:00:10Z",
            completed="2026-08-13T10:00:40Z",
        )
    )
    store.add_plr(
        raw_plr(
            "ok-2",
            created="2026-08-13T10:00:20Z",
            started="2026-08-13T10:00:40Z",
            completed="2026-08-13T10:01:00Z",
        )
    )
    store.add_plr(raw_plr("bad-1", status="False", reason="Failed"))
    summary = tmp_path / "summary.json"
    exit_code = run_timing(store, TimingOptions(summary=str(summary)))
    assert exit_code == 0
    assert summary.is_file()
    document = json.loads(summary.read_text(encoding="utf-8"))
    # Only the 2 succeeded PLRs contribute; grand totals reflect both.
    assert document["Succeeded"]["total"] == 2
    assert document["Succeeded"]["True"] == 2
    assert len(document["pending"]["data"]) == 2
    assert document["pending"]["min"] == 10
    assert document["pending"]["max"] == 20
    assert document["total"]["max"] == 40
    assert document["total"]["avg"] == 40


def test_run_timing_empty_store(tmp_path):
    assert run_timing(CacheStore(tmp_path), TimingOptions()) == 0


def test_run_timing_plr_name_filters_to_single_plr(tmp_path):
    store = CacheStore(tmp_path)
    store.add_plr(
        raw_plr(
            "ok-1",
            created="2026-08-13T10:00:00Z",
            started="2026-08-13T10:00:10Z",
            completed="2026-08-13T10:00:40Z",
        )
    )
    store.add_plr(
        raw_plr(
            "ok-2",
            created="2026-08-13T10:00:20Z",
            started="2026-08-13T10:00:40Z",
            completed="2026-08-13T10:01:00Z",
        )
    )
    summary = tmp_path / "summary.json"
    exit_code = run_timing(store, TimingOptions(summary=str(summary), plr_name="ok-1"))
    assert exit_code == 0
    document = json.loads(summary.read_text(encoding="utf-8"))
    assert document["Succeeded"]["total"] == 1
    assert document["pending"]["min"] == 10
    assert document["pending"]["max"] == 10


def test_run_timing_plr_name_not_found(tmp_path):
    store = CacheStore(tmp_path)
    store.add_plr(raw_plr("ok-1"))
    assert run_timing(store, TimingOptions(plr_name="nope")) == 1


def test_build_timing_report_derives_wait_times_and_scheduling(tmp_path):
    """Pure builder: records in, report out -- no rendering, no I/O."""
    store = CacheStore(tmp_path)
    store.add_plr(
        raw_plr(
            "ok-1",
            created="2026-08-13T10:00:00Z",
            started="2026-08-13T10:00:10Z",
            completed="2026-08-13T10:00:40Z",
            refs=["ok-1-task"],
        )
    )
    store.add_taskrun(
        raw_taskrun(
            "ok-1-task",
            pod="pod-1",
            steps=[("clone", "2026-08-13T10:00:11Z", "2026-08-13T10:00:14Z")],
        )
    )
    store.add_pod(
        raw_pod(
            "pod-1",
            created="2026-08-13T10:00:07Z",
            conds=[("PodScheduled", "True", "-", "2026-08-13T10:00:09Z")],
            containers=[
                ("prepare", "Completed", "2026-08-13T10:00:11Z", "2026-08-13T10:00:12Z", 0)
            ],
        )
    )
    store.load()  # link TaskRun/Pod onto the PLR record
    report = build_timing_report(store.plrs.values())
    assert [plr.name for plr in report.plrs] == ["ok-1"]
    plr = report.plrs[0]
    assert (plr.pending, plr.running, plr.total) == (10, 30, 40)
    assert plr.wait_time == 6  # PLR created 10:00:00, TR created 10:00:06
    tr = plr.taskruns[0]
    assert (tr.pending, tr.running, tr.total) == (1, 13, 14)
    assert tr.wait_time == 5  # TR created 10:00:06, first step start 10:00:11
    assert tr.steps[0].duration == 3
    assert tr.pod is not None
    assert tr.pod.scheduling == PodScheduling(2, 2, 1)


def test_build_timing_report_aggregates_and_sorts(tmp_path):
    """Succeeded PLRs sorted by startTime feed the aggregates; failed ones only histograms."""
    from datetime import datetime

    def epoch(*args) -> int:
        return int(datetime(*args, tzinfo=UTC).timestamp())

    store = CacheStore(tmp_path)
    # ok-1 is created first but starts later than ok-2.
    store.add_plr(
        raw_plr(
            "ok-1",
            created="2026-08-13T10:00:00Z",
            started="2026-08-13T10:00:30Z",
            completed="2026-08-13T10:01:00Z",
        )
    )
    store.add_plr(
        raw_plr(
            "ok-2",
            created="2026-08-13T10:00:10Z",
            started="2026-08-13T10:00:20Z",
            completed="2026-08-13T10:00:50Z",
        )
    )
    store.add_plr(
        raw_plr(
            "bad-1",
            status="False",
            reason="Failed",
            created="2026-08-13T09:00:00Z",
            started="2026-08-13T10:00:20Z",
            completed="2026-08-13T10:01:00Z",
        )
    )
    report = build_timing_report(store.plrs.values())
    # Succeeded PLRs only, ordered by startTime (ok-2 started first).
    assert [plr.name for plr in report.plrs] == ["ok-2", "ok-1"]
    assert report.pending_durations == [10, 30]
    assert report.running_durations == [30, 30]
    assert report.total_durations == [40, 60]
    assert report.created_epochs == [epoch(2026, 8, 13, 10, 0, 10), epoch(2026, 8, 13, 10, 0, 0)]
    assert report.completed_duration_pairs == [
        (epoch(2026, 8, 13, 10, 0, 50), 30),
        (epoch(2026, 8, 13, 10, 1, 0), 30),
    ]
    assert report.running_intervals == [
        (epoch(2026, 8, 13, 10, 0, 20), epoch(2026, 8, 13, 10, 0, 50)),
        (epoch(2026, 8, 13, 10, 0, 30), epoch(2026, 8, 13, 10, 1, 0)),
    ]
    # The all_* timestamp lists cover every cached PLR, failed included.
    assert [value.hour for value in report.all_created] == [10, 10, 9]
    assert [value.second for value in report.all_started] == [30, 20, 20]


def test_run_timing_gantt_pending_running_end_to_end(tmp_path, monkeypatch):
    from plrtool import timing as timing_mod

    captured = []
    monkeypatch.setattr(
        timing_mod,
        "_Gantt",
        type(
            "FakeGantt",
            (),
            {
                "__init__": lambda self: None,
                "add": lambda self, *a: captured.append(a),
                "render": lambda self, *a: None,
            },
        ),
    )
    store = CacheStore(tmp_path)
    store.add_plr(
        raw_plr(
            "ok-1",
            created="2026-08-13T10:00:00Z",
            started="2026-08-13T10:00:10Z",
            completed="2026-08-13T10:00:40Z",
            refs=("ok-1-build",),
        )
    )
    store.add_taskrun(
        raw_taskrun(
            "ok-1-build",
            created="2026-08-13T10:00:05Z",
            started="2026-08-13T10:00:10Z",
            completed="2026-08-13T10:00:40Z",
            steps=(("build", "2026-08-13T10:00:15Z", "2026-08-13T10:00:35Z"),),
        )
    )
    store.load()  # link the TaskRun onto the PLR record
    run_timing(store, TimingOptions(gantt_chart="chart.png"))
    pending = [c for c in captured if c[0] == "PLR ok-1" and c[3] == 0]
    running = [c for c in captured if c[0] == "PLR ok-1" and c[3] == 1]
    # Blue = created -> started, red = started -> completed, both on same row label.
    assert len(pending) == 1 and len(running) == 1
    assert pending[0][1].second == 0  # created
    assert running[0][2].second == 40  # completed
    assert pending[0][2] == running[0][1]  # red starts exactly where blue ends
    # TaskRun runs in a darker red than the PLR, the step darker still.
    tr_pending = [c for c in captured if c[0] == "TR build" and c[3] == 0]
    tr_running = [c for c in captured if c[0] == "TR build" and c[3] == 2]
    step = [c for c in captured if c[0] == "Step build" and c[3] == 3]
    assert len(tr_pending) == 1 and len(tr_running) == 1 and len(step) == 1


def test_run_timing_gantt_flags_drop_trs_and_steps(tmp_path, monkeypatch):
    """--gantt-no-taskruns / --gantt-no-steps keep only PLR bars in the chart."""
    from plrtool import timing as timing_mod

    captured = []
    monkeypatch.setattr(
        timing_mod,
        "_Gantt",
        type(
            "FakeGantt",
            (),
            {
                "__init__": lambda self: None,
                "add": lambda self, *a: captured.append(a),
                "render": lambda self, *a: None,
            },
        ),
    )
    store = CacheStore(tmp_path)
    store.add_plr(
        raw_plr(
            "ok-1",
            created="2026-08-13T10:00:00Z",
            started="2026-08-13T10:00:10Z",
            completed="2026-08-13T10:00:40Z",
            refs=["ok-1-build"],
        )
    )
    store.add_taskrun(
        raw_taskrun(
            "ok-1-build",
            steps=[("build", "2026-08-13T10:00:15Z", "2026-08-13T10:00:35Z")],
        )
    )
    store.load()
    run_timing(store, TimingOptions(gantt_chart="chart.png"))
    assert [c[0] for c in captured] == [
        "PLR ok-1",
        "PLR ok-1",
        "TR build",
        "TR build",
        "Step build",
    ]

    captured.clear()
    run_timing(store, TimingOptions(gantt_chart="chart.png", gantt_steps=False))
    assert [c[0] for c in captured] == ["PLR ok-1", "PLR ok-1", "TR build", "TR build"]

    captured.clear()
    run_timing(store, TimingOptions(gantt_chart="chart.png", gantt_taskruns=False))
    assert [c[0] for c in captured] == ["PLR ok-1", "PLR ok-1"]


def test_run_timing_gantt_orders_plr_rows_by_start(tmp_path, monkeypatch):
    """PLR rows on the Gantt Y-axis follow startTime, not creation order."""
    from plrtool import timing as timing_mod

    captured = []
    monkeypatch.setattr(
        timing_mod,
        "_Gantt",
        type(
            "FakeGantt",
            (),
            {
                "__init__": lambda self: None,
                "add": lambda self, *a: captured.append(a),
                "render": lambda self, *a: None,
            },
        ),
    )
    store = CacheStore(tmp_path)
    # ok-1 is created first but starts later than ok-2.
    store.add_plr(
        raw_plr(
            "ok-1",
            created="2026-08-13T10:00:00Z",
            started="2026-08-13T10:00:30Z",
            completed="2026-08-13T10:01:00Z",
        )
    )
    store.add_plr(
        raw_plr(
            "ok-2",
            created="2026-08-13T10:00:10Z",
            started="2026-08-13T10:00:20Z",
            completed="2026-08-13T10:00:50Z",
        )
    )
    run_timing(store, TimingOptions(gantt_chart="chart.png"))
    # Row order = first add per label (y=0 at top after invert_yaxis).
    seen: list = []
    seen_set = set()
    for label, *_rest in captured:
        if label.startswith("PLR ") and label not in seen_set:
            seen_set.add(label)
            seen.append(label)
    assert seen == ["PLR ok-2", "PLR ok-1"]


def test_gantt_render_valid_png(tmp_path):
    from datetime import datetime

    from plrtool.timing import _Gantt

    gantt = _Gantt()
    gantt.add(
        "PLR ok-1",
        datetime(2026, 8, 13, 10, 0, 0, tzinfo=UTC),
        datetime(2026, 8, 13, 10, 0, 10, tzinfo=UTC),
        0,
    )
    gantt.add(
        "PLR ok-1",
        datetime(2026, 8, 13, 10, 0, 10, tzinfo=UTC),
        datetime(2026, 8, 13, 10, 0, 40, tzinfo=UTC),
        1,
    )
    out = tmp_path / "gantt.png"
    gantt.render(str(out))
    assert out.is_file()
    assert out.stat().st_size > 0


def test_gantt_rows_group_repeated_labels_under_parent():
    """Same label far apart gets its own row, so rows nest PLR -> TR -> steps."""
    from datetime import datetime

    from plrtool.timing import _Gantt

    gantt = _Gantt()
    t0 = datetime(2026, 8, 13, 10, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 8, 13, 10, 1, 0, tzinfo=UTC)
    for label in ("PLR a", "TR x", "Step clone", "PLR b", "TR x", "Step clone"):
        gantt.add(label, t0, t1, 1)
    # Consecutive same-label adds still merge into one row.
    gantt.add("Step clone", t0, t1, 3)
    assert [label for label, _ in gantt.rows] == [
        "PLR a",
        "TR x",
        "Step clone",
        "PLR b",
        "TR x",
        "Step clone",
    ]
    assert len(gantt.rows[5][1]) == 2  # consecutive Step adds merged
    assert len(gantt.rows[2][1]) == 1  # non-consecutive ones stay separate rows


def test_run_timing_per_pr_detail_gated_by_details(tmp_path, capsys):
    store = CacheStore(tmp_path)
    store.add_plr(
        raw_plr(
            "ok-1",
            created="2026-08-13T10:00:00Z",
            started="2026-08-13T10:00:10Z",
            completed="2026-08-13T10:00:40Z",
        )
    )
    # Default: summary and totals only, no per-PR header lines.
    run_timing(store, TimingOptions())
    out = capsys.readouterr().out
    assert "PipelineRun 'ok-1'" not in out
    assert "=== Summary" in out
    # Single PLR => each timestamp range spans zero seconds.
    assert "span=0s" in out
    # --details: per-PR duration header lines are printed.
    run_timing(store, TimingOptions(details=True))
    out = capsys.readouterr().out
    assert "PipelineRun 'ok-1' (" in out
    assert "pending=10" in out
    assert "total=40" in out


def test_run_timing_details_json_writes_per_plr_document(tmp_path, capsys):
    """--details-json dumps the details investigation as a PLR-keyed dict, no --details needed."""
    store = CacheStore(tmp_path)
    store.add_plr(
        raw_plr(
            "ok-1",
            created="2026-08-13T10:00:00Z",
            started="2026-08-13T10:00:10Z",
            completed="2026-08-13T10:00:40Z",
            refs=["ok-1-task"],
        )
    )
    store.add_taskrun(
        raw_taskrun(
            "ok-1-task",
            pod="pod-1",
            steps=[("clone", "2026-08-13T10:00:11Z", "2026-08-13T10:00:14Z")],
        )
    )
    store.add_pod(
        raw_pod(
            "pod-1",
            conds=[("PodScheduled", "True", "-", "2026-08-13T10:00:09Z")],
            containers=[
                ("prepare", "Completed", "2026-08-13T10:00:11Z", "2026-08-13T10:00:12Z", 0)
            ],
        )
    )
    store.load()  # link TaskRun/Pod onto the PLR record
    out_file = tmp_path / "details.json"
    exit_code = run_timing(store, TimingOptions(details_json=str(out_file)))
    assert exit_code == 0
    # No --details flag => no per-PLR printout, only the file write message.
    out = capsys.readouterr().out
    assert "PipelineRun 'ok-1' (" not in out
    assert "Wrote PLR details to" in out
    document = json.loads(out_file.read_text(encoding="utf-8"))
    assert list(document) == ["ok-1"]
    plr = document["ok-1"]
    assert plr["name"] == "ok-1"
    assert plr["created"] == "2026-08-13T10:00:00+00:00"
    assert plr["pending"] == 10
    assert plr["running"] == 30
    assert plr["total"] == 40
    assert plr["plr_wait_time"] == 6  # PLR created 10:00:00, TR created 10:00:06
    tr = plr["taskruns"][0]
    assert tr["name"] == "ok-1-task"
    assert tr["tr_wait_time"] == 5  # TR created 10:00:06, first step start 10:00:11
    assert tr["steps"][0]["name"] == "clone"
    assert tr["steps"][0]["duration"] == 3
    assert tr["pod"]["containers"][0]["duration"] == 1


def test_run_timing_details_pod_scheduling_split(tmp_path, capsys):
    """--details/--details-json report the per-Pod scheduling split, with nulls for missing data."""
    store = CacheStore(tmp_path)
    store.add_plr(
        raw_plr(
            "ok-1",
            created="2026-08-13T10:00:00Z",
            started="2026-08-13T10:00:10Z",
            completed="2026-08-13T10:00:40Z",
            refs=["ok-1-task-a", "ok-1-task-b", "ok-1-task-c"],
        )
    )
    # Normal completed pod: init + main containers terminated, sidecar running.
    store.add_taskrun(raw_taskrun("ok-1-task-a", pod="pod-a"))
    store.add_pod(
        raw_pod(
            "pod-a",
            created="2026-08-13T10:00:00Z",
            conds=[("PodScheduled", "True", "-", "2026-08-13T10:00:02Z")],
            init_containers=[
                ("init", "Completed", "2026-08-13T10:00:04Z", "2026-08-13T10:00:06Z", 0)
            ],
            containers=[("main", "Completed", "2026-08-13T10:00:05Z", "2026-08-13T10:00:30Z", 0)],
            running=[("sidecar", "2026-08-13T10:00:03Z")],
        )
    )
    # Pod with only initContainerStatuses populated.
    store.add_taskrun(raw_taskrun("ok-1-task-b", pod="pod-b"))
    store.add_pod(
        raw_pod(
            "pod-b",
            created="2026-08-13T10:00:08Z",
            conds=[("PodScheduled", "True", "-", "2026-08-13T10:00:10Z")],
            init_containers=[
                ("init", "Completed", "2026-08-13T10:00:11Z", "2026-08-13T10:00:20Z", 0)
            ],
        )
    )
    # Pod with no PodScheduled condition: scheduling buckets become nulls.
    store.add_taskrun(raw_taskrun("ok-1-task-c", pod="pod-c"))
    store.add_pod(
        raw_pod(
            "pod-c",
            created="2026-08-13T10:00:15Z",
            containers=[("main", "Completed", "2026-08-13T10:00:18Z", "2026-08-13T10:00:25Z", 0)],
        )
    )
    store.load()  # link TaskRun/Pod records onto the PLR
    out_file = tmp_path / "details.json"
    assert run_timing(store, TimingOptions(details=True, details_json=str(out_file))) == 0
    out = capsys.readouterr().out
    # Strip ANSI color codes so the scheduling lines can be matched as plain text.
    out = re.sub(r"\x1b\[[0-9;]*m|\x1b\(B", "", out)
    # Text: the scheduling line per pod, n/a when data are missing.
    assert (
        "Pod scheduling: created->scheduled 2s, "
        "scheduled->first container start 1s (includes image pull), containers wall 27s" in out
    )
    assert (
        "Pod scheduling: created->scheduled 2s, "
        "scheduled->first container start 1s (includes image pull), containers wall 9s" in out
    )
    assert (
        "Pod scheduling: created->scheduled n/a, "
        "scheduled->first container start n/a (includes image pull), containers wall 7s" in out
    )
    document = json.loads(out_file.read_text(encoding="utf-8"))
    pods = {tr["pod"]["name"]: tr["pod"] for tr in document["ok-1"]["taskruns"]}
    # pod-a: earliest start is the running sidecar (10:00:03), latest finish 10:00:30.
    assert pods["pod-a"]["scheduling"] == {
        "pod_created_to_scheduled": 2,
        "pod_scheduled_to_first_start": 1,
        "pod_containers_wall": 27,
    }
    assert pods["pod-b"]["scheduling"] == {
        "pod_created_to_scheduled": 2,
        "pod_scheduled_to_first_start": 1,
        "pod_containers_wall": 9,
    }
    assert pods["pod-c"]["scheduling"] == {
        "pod_created_to_scheduled": None,
        "pod_scheduled_to_first_start": None,
        "pod_containers_wall": 7,
    }


def test_run_timing_details_labels_step_and_pod_sections(tmp_path, capsys):
    """--details labels the step list and the pod condition/container blocks."""
    store = CacheStore(tmp_path)
    store.add_plr(
        raw_plr(
            "ok-1",
            created="2026-08-13T10:00:00Z",
            started="2026-08-13T10:00:10Z",
            completed="2026-08-13T10:00:40Z",
            refs=["ok-1-task"],
        )
    )
    store.add_taskrun(
        raw_taskrun(
            "ok-1-task",
            pod="pod-1",
            steps=[("clone", "2026-08-13T10:00:11Z", "2026-08-13T10:00:14Z")],
        )
    )
    store.add_pod(
        raw_pod(
            "pod-1",
            conds=[("PodScheduled", "True", "-", "2026-08-13T10:00:09Z")],
            containers=[
                ("prepare", "Completed", "2026-08-13T10:00:11Z", "2026-08-13T10:00:12Z", 0)
            ],
        )
    )
    store.load()  # link TaskRun/Pod onto the PLR record
    run_timing(store, TimingOptions(details=True))
    out = capsys.readouterr().out
    assert "TaskRun steps:" in out
    assert "Pod conditions:" in out
    assert "Pod container durations:" in out


def test_run_timing_histograms(tmp_path, monkeypatch):
    from datetime import datetime

    captured = []

    def fake_render(values, buckets, title, xlabel, output, datetime_x=False):
        captured.append((values, buckets, title, datetime_x))

    monkeypatch.setattr("plrtool.timing._render_histogram", fake_render)
    store = CacheStore(tmp_path)
    store.add_plr(
        raw_plr(
            "ok-1",
            created="2026-08-13T10:00:00Z",
            started="2026-08-13T10:00:10Z",
            completed="2026-08-13T10:00:40Z",
        )
    )
    # Failed PLR has a start time too: must feed the start histogram.
    store.add_plr(
        raw_plr(
            "bad-1",
            status="False",
            reason="Failed",
            started="2026-08-13T10:00:20Z",
            completed="2026-08-13T10:01:00Z",
        )
    )
    run_timing(
        store,
        TimingOptions(
            started_histogram="starts.png",
            duration_histogram="durations.png",
            histogram_buckets=7,
        ),
    )
    starts, durations = captured
    # Start histogram: every cached PLR with a startTime, custom bucket count.
    assert starts[1] == 7 and starts[3] is True
    assert [v.second for v in starts[0]] == [10, 20]
    assert starts[0][1] == datetime(2026, 8, 13, 10, 0, 20, tzinfo=UTC)
    # Duration histogram: succeeded PLRs only, running seconds (startTime -> completion).
    assert durations[1] == 7 and durations[3] is False
    assert durations[0] == [30]


def test_render_histogram_valid_png(tmp_path):
    from plrtool.timing import _render_histogram

    out = tmp_path / "hist.png"
    _render_histogram([1, 2, 2, 3], 2, "t", "x", str(out))
    assert out.is_file()
    assert out.stat().st_size > 0
    # No data -> no file, just a skip message.
    skipped = tmp_path / "empty.png"
    _render_histogram([], 2, "t", "x", str(skipped))
    assert not skipped.exists()


def test_render_duration_over_time_valid_png(tmp_path):
    from plrtool.timing import _render_duration_over_time

    out = tmp_path / "over-time.png"
    # Two far-apart clusters: one short, one long duration.
    pairs = [(1_000_000_000 + 60 * i, 30) for i in range(10)] + [
        (1_000_000_000 + 3_600 * i, 600) for i in range(10)
    ]
    _render_duration_over_time(pairs, str(out))
    assert out.is_file()
    assert out.stat().st_size > 0
    # No data -> no file, just a skip message.
    skipped = tmp_path / "empty.png"
    _render_duration_over_time([], str(skipped))
    assert not skipped.exists()


def test_run_timing_duration_over_time(tmp_path, monkeypatch):
    from datetime import datetime

    captured = {}

    def fake_render(pairs, output):
        captured["pairs"] = pairs

    monkeypatch.setattr("plrtool.timing._render_duration_over_time", fake_render)
    store = CacheStore(tmp_path)
    store.add_plr(
        raw_plr(
            "ok-1",
            created="2026-08-13T10:00:00Z",
            started="2026-08-13T10:00:10Z",
            completed="2026-08-13T10:00:40Z",
        )
    )
    # Failed PLR must not feed the chart.
    store.add_plr(
        raw_plr(
            "bad-1",
            status="False",
            reason="Failed",
            started="2026-08-13T10:00:20Z",
            completed="2026-08-13T10:01:00Z",
        )
    )
    run_timing(store, TimingOptions(duration_over_time="over-time.png"))
    # One pair: (completion epoch, running seconds) of the succeeded PLR only.
    expected = int(datetime(2026, 8, 13, 10, 0, 40, tzinfo=UTC).timestamp())
    assert captured["pairs"] == [(expected, 30)]


def test_render_concurrency_over_time_valid_png(tmp_path):
    from plrtool.timing import _render_concurrency_over_time

    out = tmp_path / "concurrency.png"
    # Two overlapping intervals plus one far-apart short one.
    base = 1_000_000_000
    intervals = [
        (base, base + 3_600),
        (base + 60, base + 600),
        (base + 100_000, base + 100_060),
    ]
    _render_concurrency_over_time(intervals, base, base + 200_000, str(out))
    assert out.is_file()
    assert out.stat().st_size > 0
    # No data -> no file, just a skip message.
    skipped = tmp_path / "empty.png"
    _render_concurrency_over_time([], None, None, str(skipped))
    assert not skipped.exists()


def test_run_timing_concurrency_over_time(tmp_path, monkeypatch):
    from datetime import datetime

    captured = {}

    def fake_render(intervals, x0, x1, output):
        captured["intervals"] = intervals
        captured["x0"] = x0
        captured["x1"] = x1

    monkeypatch.setattr("plrtool.timing._render_concurrency_over_time", fake_render)
    store = CacheStore(tmp_path)
    store.add_plr(
        raw_plr(
            "ok-1",
            created="2026-08-13T10:00:00Z",
            started="2026-08-13T10:00:10Z",
            completed="2026-08-13T10:00:40Z",
        )
    )
    # Failed PLR must not feed the chart.
    store.add_plr(
        raw_plr(
            "bad-1",
            status="False",
            reason="Failed",
            created="2026-08-13T09:00:00Z",
            started="2026-08-13T10:00:20Z",
            completed="2026-08-13T10:01:00Z",
        )
    )
    run_timing(store, TimingOptions(concurrency_over_time="concurrency.png"))
    # One interval (started, completed) of the succeeded PLR only, spanned by
    # its own creation and completion epochs (the failed PLR's are excluded).
    start = int(datetime(2026, 8, 13, 10, 0, 10, tzinfo=UTC).timestamp())
    end = int(datetime(2026, 8, 13, 10, 0, 40, tzinfo=UTC).timestamp())
    created = int(datetime(2026, 8, 13, 10, 0, 0, tzinfo=UTC).timestamp())
    assert captured["intervals"] == [(start, end)]
    assert captured["x0"] == created
    assert captured["x1"] == end


def test_run_errors_summary_header_and_block_labels(tmp_path, capsys):
    store = CacheStore(tmp_path)
    store.add_plr(raw_plr("bad-1", status="False", reason="Failed"))
    store.add_plr(raw_plr("ok-1"))
    store.add_pod(raw_pod("pod-1", phase="Failed"))
    store.add_pod(raw_pod("pod-2", phase="Succeeded"))
    run_errors(store, ErrorsOptions())
    out = capsys.readouterr().out
    # One summary header carries the passed/failed/unfinished counts.
    assert "=== Summary (1 passed, 1 failed, 0 unfinished PipelineRuns) ===" in out
    # Histogram blocks are plain label lines with row counts, not headings.
    assert "PipelineRun conditions (1)" in out
    assert "TaskRun conditions per task (0)" in out
    assert "Pod phases (2)" in out
    assert "Pod condition failures, status=False (0)" in out
    assert "=== PipelineRun conditions" not in out
    assert "=== Pod phases" not in out


def test_run_errors_histograms_and_classification(tmp_path):
    store = CacheStore(tmp_path)
    store.add_plr(
        raw_plr(
            "bad-1",
            status="False",
            reason="Failed",
            refs=["bad-1-task"],
            msg="failed in load-test-123-pod",
        )
    )
    store.add_plr(raw_plr("ok-1"))
    store.add_taskrun(
        raw_taskrun(
            "bad-1-task", status="False", reason="TaskRunImagePullFailed", msg="image pull error"
        )
    )
    store.add_pod(raw_pod("pod-1", phase="Failed"))
    assert run_errors(store, ErrorsOptions()) == 0
    # Successful PLR/TR do not appear in the failure histograms.
    assert plrtool.collect_plr_conditions(store.plrs.values()) == {
        ("False", "Failed", "failed in load-test-..."): 1
    }
    assert plrtool.collect_taskrun_conditions(store.taskruns.values()) == {
        "task": {("False", "TaskRunImagePullFailed", "image pull error"): 1}
    }


def test_run_errors_details_gates_failure_report(tmp_path, capsys):
    store = CacheStore(tmp_path)
    store.add_plr(
        raw_plr(
            "bad-1",
            status="False",
            reason="Failed",
            refs=["bad-1-task"],
            msg="failed in load-test-123-pod",
        )
    )
    store.add_taskrun(
        raw_taskrun("bad-1-task", status="False", reason="TaskRunImagePullFailed", msg="boom")
    )
    store.load()
    run_errors(store, ErrorsOptions())
    out = capsys.readouterr().out
    # Default: summary only, no per-PLR failure blocks.
    assert "PipelineRun 'bad-1'" not in out
    run_errors(store, ErrorsOptions(details=True))
    out = capsys.readouterr().out
    assert "PipelineRun 'bad-1'" in out
    assert "TaskRun image pull failed" in out


def test_run_errors_summary_counts_unfinished(tmp_path, capsys):
    store = CacheStore(tmp_path)
    store.add_plr(raw_plr("ok-1"))
    store.add_plr(raw_plr("run-1", status=None, reason=None))
    run_errors(store, ErrorsOptions())
    out = capsys.readouterr().out
    # Unfinished PLRs (no Succeeded status) are counted in the summary header.
    assert "=== Summary (1 passed, 0 failed, 1 unfinished PipelineRuns) ===" in out


def _failed_plr(name, reason="Failed", taskruns=(), skipped_stopping=0, msg=None):
    """Build a failed PLRRecord with linked TaskRuns directly from records."""
    rec = PLRRecord(
        name=name,
        succeeded_status="False",
        succeeded_reason=reason,
        succeeded_message=msg,
        skipped_stopping=skipped_stopping,
    )
    rec.taskruns = list(taskruns)
    return rec


def _failed_tr(name, reason="Failed", msg=None, steps=()):
    """Build a failed TaskRunRecord with step records attached."""
    tr = TaskRunRecord(
        name=name,
        pipeline_task=name.split("-")[-1],
        succeeded_status="False",
        succeeded_reason=reason,
        succeeded_message=msg,
    )
    tr.steps = list(steps)
    return tr


def _step(name, exit_code=1, reason="Error", message=None):
    """Build a StepRecord with an explicit termination outcome."""
    return StepRecord(name=name, exit_code=exit_code, reason=reason, message=message)


def test_build_failure_report_skips_succeeded_plrs():
    report = build_failure_report(
        [PLRRecord(name="ok", succeeded_status="True", succeeded_reason="Succeeded")]
    )
    assert report.plrs == []


def test_build_failure_report_plr_reason_categories():
    """Reason-only categories carry no TaskRun investigation."""
    report = build_failure_report(
        [
            _failed_plr("c", reason="Cancelled"),
            _failed_plr("p", reason="PipelineRunPending"),
            _failed_plr("g", reason="CouldntGetTask"),
            _failed_plr("t", reason="PipelineRunTimeout"),
        ]
    )
    assert [failure.category for failure in report.plrs] == [
        PLR_CANCELLED,
        PLR_PENDING,
        PLR_COULDNT_GET_TASK,
        PLR_TIMEOUT,
    ]
    assert all(failure.taskruns == [] for failure in report.plrs)


def test_build_failure_report_taskrun_categories():
    trs = [
        _failed_tr("tr-image", reason="TaskRunImagePullFailed"),
        _failed_tr("tr-pod", reason="PodCreationFailed"),
        _failed_tr("tr-oom", msg="step exited with code 137: OOMKilled"),
        _failed_tr("tr-cancel", reason="TaskRunCancelled"),
        _failed_tr("tr-generic"),
    ]
    ok = TaskRunRecord(name="tr-ok", succeeded_status="True", succeeded_reason="Succeeded")
    rec = _failed_plr("f", taskruns=trs + [ok])
    report = build_failure_report([rec])
    assert report.plrs[0].category == PLR_FAILED
    assert [tr.category for tr in report.plrs[0].taskruns] == [
        TR_IMAGE_PULL_FAILED,
        TR_POD_CREATION_FAILED,
        TR_OOMKILLED,
        TR_CANCELLED,
        "failed",
    ]


def test_build_failure_report_no_failed_taskrun_variants():
    report = build_failure_report(
        [
            _failed_plr("s", taskruns=[], skipped_stopping=2),
            _failed_plr("n", taskruns=[], skipped_stopping=0),
        ]
    )
    assert [failure.category for failure in report.plrs] == [
        PLR_STOPPED_MIDRUN,
        PLR_NO_FAILED_TASKRUN,
    ]
    assert report.plrs[0].skipped_stopping == 2


def test_build_failure_report_step_evidence():
    """Steps with exit code 0/None are excluded; the rest get categories."""
    tr = _failed_tr(
        "tr-steps",
        steps=[
            _step("step-ok", exit_code=0),
            _step("step-none", exit_code=None),
            _step("step-skip", message="Skipping step because a previous step failed"),
            _step(
                "step-assert",
                message="key TEST_OUTPUT result: FAILURE",
            ),
            _step("step-bad", message="boom"),
        ],
    )
    report = build_failure_report([_failed_plr("f", taskruns=[tr])])
    steps = report.plrs[0].taskruns[0].steps
    assert [(step.name, step.category) for step in steps] == [
        ("step-skip", STEP_SKIPPED),
        ("step-assert", STEP_EC_ASSERT),
        ("step-bad", STEP_FAILED),
    ]


def test_classify_canceled_and_oom(tmp_path, capsys):
    store = CacheStore(tmp_path)
    store.add_plr(raw_plr("c1", status="False", reason="Cancelled"))
    store.add_plr(raw_plr("c2", status="False", reason="Failed", refs=["c2-task"]))
    store.add_taskrun(
        raw_taskrun(
            "c2-task", status="False", reason="Failed", msg="step exited with code 137: OOMKilled"
        )
    )
    store.load()  # (re)link TaskRuns onto the PLR records via childReferences
    plrtool.classify_failures(store.plrs.values())
    out = capsys.readouterr().out
    assert "was cancelled" in out
    assert "OOMKilled" in out


def test_fmt_bucket_width_units():
    from plrtool.timing import _fmt_bucket_width

    assert _fmt_bucket_width(0) == "0ms"
    assert _fmt_bucket_width(0.75) == "750ms"
    assert _fmt_bucket_width(30) == "30s"
    assert _fmt_bucket_width(90.5) == "1m 30s 500ms"
    assert _fmt_bucket_width(5400) == "1h 30m"
    assert _fmt_bucket_width(86400) == "24h"
    assert _fmt_bucket_width(3661) == "1h 1m 1s"
