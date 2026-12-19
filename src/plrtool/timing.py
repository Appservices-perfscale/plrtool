"""timing analysis over cached *succeeded* PipelineRuns (cache only)."""

from __future__ import annotations

import argparse
import datetime as dt
import json
from operator import attrgetter
from pathlib import Path

from .cache import CacheStore
from .constants import BLUE, RESET, TD_FMT, YELLOW
from .labelfilter import parse_label_specs
from .log import logger
from .options import TimingOptions
from .records import PLRRecord, PodRecord, TaskRunRecord
from .ui import section
from .utils import duration_seconds, epoch_of, fmt_ts, parse_ts_dt, percentile

__all__ = ["cmd_timing", "run_timing"]

# Beyond this many rows the per-row y-tick labels become an unreadable smear
# and their text rendering dominates the chart time; decimate to this count.
_MAX_GANTT_LABELS = 1000
# ---------------------------------------------------------------------------
# 8. timing analysis
# ---------------------------------------------------------------------------


def _print_duration_stats(label: str, values: list) -> None:
    """Print a min/avg/p99/max duration line (original summary format)."""
    if not values:
        print(f"  {label:<20} min={'n/a':<6} avg={'n/a':<6} p99={'n/a':<6} max={'n/a':<6}")
        return
    p9999 = percentile(values)
    print(
        f"  {label:<20} min={min(values)}s avg={sum(values) / len(values):.1f}s "
        f"p99={p9999}s max={max(values)}s"
    )


def _print_ts_range(label: str, values: list) -> None:
    """Print a min/max timestamp line with the span (original summary format)."""
    if not values:
        print(f"  {label:<20} min={'n/a':<22} max={'n/a':<22} span=n/a")
        return

    def fmt(value: int) -> str:
        return dt.datetime.fromtimestamp(value, tz=dt.UTC).strftime(TD_FMT)

    span = max(values) - min(values)
    print(f"  {label:<20} min={fmt(min(values)):<22} max={fmt(max(values)):<22} span={span}s")


def _ts_stat(values: list) -> dict:
    """Build the timestamp YAML/JSON stats dict (epoch ints)."""
    if not values:
        return {"min": None, "max": None, "data": []}
    return {"min": min(values), "max": max(values), "data": values}


def _duration_stat(values: list) -> dict:
    """Build a duration stats dict (seconds, p99 nearest-rank)."""
    if not values:
        return {"min": None, "avg": None, "p99": None, "max": None, "data": []}
    return {
        "min": min(values),
        "avg": round(sum(values) / len(values), 1),
        "p99": percentile(values),
        "max": max(values),
        "data": values,
    }


class _Gantt:
    """Collects (label, start, end, color) segments and renders a matplotlib chart.

    One horizontal row per label; consecutive ``add`` calls with the same label
    draw segments head-to-tail on that row (e.g. blue pending followed by red
    running for one object). A repeated label that is *not* consecutive gets its
    own row, so rows group under their parent (PLR, then its TRs, then each
    TR's steps) in call order.
    """

    # 0 = pending (blue), 1 = PLR running (red), 2 = TaskRun running (darker
    # red), 3 = step (darkest red) - deeper nesting gets a deeper red.
    COLORS = ("#0000FF", "#FF0000", "#B30000", "#660000")

    def __init__(self) -> None:
        self.rows: list[tuple[str, list[tuple[dt.datetime, dt.datetime, int]]]] = []

    def add(
        self,
        label: str,
        start: dt.datetime | None,
        end: dt.datetime | None,
        color: int,
    ) -> None:
        """Register one bar segment on the ``label`` row (skipped when a timestamp is missing)."""
        if start is None or end is None:
            return
        if end < start:
            start, end = end, start
        if self.rows and self.rows[-1][0] == label:
            self.rows[-1][1].append((start, end, color))
        else:
            self.rows.append((label, [(start, end, color)]))

    def render(self, output: str) -> None:
        """Render the Gantt chart to the given PNG path."""
        if not self.rows:
            print("Skipped generating Gantt diagram because data were missing")
            return
        import matplotlib
        import matplotlib.pyplot as plt
        from matplotlib import dates as mdates
        from matplotlib.collections import PolyCollection

        matplotlib.use("Agg")
        labels = [label for label, _ in self.rows]
        # Flatten into parallel lists first: one vectorized date2num call and
        # two PolyCollection artists (one per color) render vastly faster than
        # one barh patch per segment (the old path took minutes on 40k PLRs).
        starts: list[dt.datetime] = []
        ends: list[dt.datetime] = []
        ys: list[int] = []
        colors: list[int] = []
        for y, (_, segments) in enumerate(self.rows):
            for start, end, color in segments:
                starts.append(start)
                ends.append(end)
                ys.append(y)
                colors.append(color)
        x0s = mdates.date2num(starts)
        x1s = mdates.date2num(ends)
        fig = plt.figure(figsize=(12, min(max(len(labels) * 0.4, 4.0), 40.0)), dpi=100)
        ax = fig.add_subplot(111)
        half = 0.3  # bar height 0.6, centered on the row
        for color in range(len(self.COLORS)):
            verts = [
                [(x0, y - half), (x1, y - half), (x1, y + half), (x0, y + half)]
                for x0, x1, y, c in zip(x0s, x1s, ys, colors)
                if c == color
            ]
            if verts:
                ax.add_collection(
                    PolyCollection(verts, facecolors=self.COLORS[color], edgecolors="none")
                )
        x_min = min(x0s.min(), x1s.min())
        x_max = max(x0s.max(), x1s.max())
        # Data bbox of all bars so the y autoscale (with default margins)
        # matches what per-bar patches used to produce.
        ax.update_datalim([(x_min, -half), (x_max, len(labels) - 1 + half)])
        padding = max((x_max - x_min) * 0.02, 60.0 / 86400.0)
        ax.set_xlim(x_min - padding, x_max + padding)
        ax.invert_yaxis()
        step = max(1, -(-len(labels) // _MAX_GANTT_LABELS))  # ceil division
        ticks = list(range(0, len(labels), step))
        ax.set_yticks(ticks)
        ax.set_yticklabels([labels[i] for i in ticks], fontsize=8)
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M"))
        ax.grid(True, axis="x", alpha=0.3)
        fig.tight_layout()
        fig.savefig(output)
        plt.close(fig)
        print(f"Generated Gantt diagram to {BLUE}{output}{RESET}")


def _fmt_bucket_width(seconds: float) -> str:
    """Format a bucket width in seconds as a compact string, down to milliseconds."""
    ms = round(seconds * 1000)
    hours, ms = divmod(ms, 3_600_000)
    minutes, ms = divmod(ms, 60_000)
    secs, ms = divmod(ms, 1000)
    parts = [
        f"{value}{unit}"
        for value, unit in ((hours, "h"), (minutes, "m"), (secs, "s"), (ms, "ms"))
        if value
    ]
    return " ".join(parts) or "0ms"


def _render_histogram(
    values: list,
    buckets: int,
    title: str,
    xlabel: str,
    output: str,
    datetime_x: bool = False,
) -> None:
    """Render a count histogram (equal-width buckets over min..max) to the given PNG path."""
    if not values:
        print(f"Skipped generating {title} histogram because data were missing")
        return
    import matplotlib
    import matplotlib.pyplot as plt
    from matplotlib import dates as mdates

    matplotlib.use("Agg")
    fig = plt.figure(figsize=(12, 5), dpi=100)
    ax = fig.add_subplot(111)
    ax.hist(values, bins=buckets, color="#0000FF", edgecolor="black", linewidth=0.3)
    if datetime_x:
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%m-%d %H:%M"))
        span = (max(values) - min(values)).total_seconds()
        ax.set_xlabel(f"{xlabel} (bucket width: {_fmt_bucket_width(span / buckets)})")
    else:
        ax.set_xlabel(xlabel)
    ax.set_ylabel("count")
    ax.grid(True, axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(output)
    plt.close(fig)
    print(f"Generated {title} histogram to {BLUE}{output}{RESET}")


def _render_duration_over_time(pairs: list, output: str) -> None:
    """Render average PLR duration over completion time as a line chart.

    Completion times are split into 100 equal-width buckets spanning min..max;
    each plotted point is the average running duration of the succeeded PLRs
    completed inside that bucket (empty buckets are skipped). "pairs" holds
    (completion epoch, running seconds) tuples.
    """
    if not pairs:
        print("Skipped generating duration over time chart because data were missing")
        return
    import matplotlib
    import matplotlib.pyplot as plt
    from matplotlib import dates as mdates

    matplotlib.use("Agg")
    x0 = min(ts for ts, _ in pairs)
    x1 = max(ts for ts, _ in pairs)
    # Guard against all-identical completion times (zero-width range).
    width = max((x1 - x0) / 100, 1.0)
    sums = [0.0] * 100
    counts = [0] * 100
    for ts, duration in pairs:
        idx = min(int((ts - x0) / width), 99)
        sums[idx] += duration
        counts[idx] += 1
    xs = [
        mdates.date2num(dt.datetime.fromtimestamp(x0 + (i + 0.5) * width, tz=dt.UTC))
        for i in range(100)
        if counts[i]
    ]
    ys = [sums[i] / counts[i] for i in range(100) if counts[i]]
    fig = plt.figure(figsize=(12, 5), dpi=100)
    ax = fig.add_subplot(111)
    ax.plot(xs, ys, color="#0000FF", marker=".", markersize=4)
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%m-%d %H:%M"))
    ax.set_title("PipelineRun duration over time")
    ax.set_xlabel("completion time")
    ax.set_ylabel("average duration [s]")
    ax.grid(True, alpha=0.3)
    fig.tight_layout()
    fig.savefig(output)
    plt.close(fig)
    print(f"Generated duration over time chart to {BLUE}{output}{RESET}")


def _render_concurrency_over_time(
    intervals: list,
    x0: int | None,
    x1: int | None,
    output: str,
) -> None:
    """Render how many PLRs run concurrently over time as a line chart.

    The time axis spans ``x0`` (earliest creation) to ``x1`` (latest
    completion), split into 100 equal-width buckets. Each plotted point is
    the number of PLRs running (startTime <= bucket midpoint < completionTime)
    at the middle of that bucket. "intervals" holds (start epoch,
    completion epoch) tuples.
    """
    if not intervals or x0 is None or x1 is None:
        print("Skipped generating concurrency over time chart because data were missing")
        return
    import bisect

    import matplotlib
    import matplotlib.pyplot as plt
    from matplotlib import dates as mdates

    matplotlib.use("Agg")
    # Guard against all-identical timestamps (zero-width range).
    width = max((x1 - x0) / 100, 1.0)
    starts = sorted(start for start, _ in intervals)
    ends = sorted(end for _, end in intervals)
    xs = []
    ys = []
    for i in range(100):
        mid = x0 + (i + 0.5) * width
        running = bisect.bisect_right(starts, mid) - bisect.bisect_left(ends, mid)
        xs.append(mdates.date2num(dt.datetime.fromtimestamp(mid, tz=dt.UTC)))
        ys.append(running)
    fig = plt.figure(figsize=(12, 5), dpi=100)
    ax = fig.add_subplot(111)
    ax.plot(xs, ys, color="#0000FF", marker=".", markersize=4)
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%m-%d %H:%M"))
    ax.set_title("PipelineRun concurrency over time")
    ax.set_xlabel("time")
    ax.set_ylabel("running PipelineRuns")
    ax.grid(True, alpha=0.3)
    fig.tight_layout()
    fig.savefig(output)
    plt.close(fig)
    print(f"Generated concurrency over time chart to {BLUE}{output}{RESET}")


def run_timing(store: CacheStore, options: TimingOptions) -> int:
    """Timing analysis over cached *succeeded* PLRs (cache only, no cluster)."""
    if options.plr_name is not None:
        rec = store.plrs.get(options.plr_name)
        if rec is None:
            logger.warning("PipelineRun '%s' not found in %s", options.plr_name, store.path)
            return 1
        plr_records = [rec]
    else:
        plr_records = list(store.plrs.values())
    # All three timestamp histograms cover every cached PLR (not just the
    # succeeded ones), mirroring the historical --start-histogram behavior.
    for path, attr, noun in (
        (options.created_histogram, "created", "creation"),
        (options.started_histogram, "started", "start"),
        (options.completed_histogram, "completed", "completion"),
    ):
        if path is None:
            continue
        values = [value for value in map(attrgetter(attr), plr_records) if value is not None]
        _render_histogram(
            values,
            options.histogram_buckets,
            f"PipelineRun {noun}s",
            f"{noun} time",
            path,
            datetime_x=True,
        )
    plrs = sorted(
        (rec for rec in plr_records if rec.succeeded_status == "True"),
        key=lambda rec: (
            rec.started is None,
            rec.started or dt.datetime.min.replace(tzinfo=dt.UTC),
        ),
    )
    if not plrs:
        logger.warning("no succeeded PipelineRuns found in %s", store.path)
        return 0

    created_epochs: list[int] = []
    started_epochs: list[int] = []
    completed_epochs: list[int] = []
    pending_durations: list[int] = []
    running_durations: list[int] = []
    total_durations: list[int] = []
    completed_duration_pairs: list[tuple[int, int]] = []
    running_intervals: list[tuple[int, int]] = []
    gantt: _Gantt | None = _Gantt() if options.gantt_chart else None
    details_json: dict | None = {} if options.details_json else None

    for rec in plrs:
        pr_created = epoch_of(rec.created)
        pr_started = epoch_of(rec.started)
        pr_completed = epoch_of(rec.completed)
        for value, bucket in (
            (pr_created, created_epochs),
            (pr_started, started_epochs),
            (pr_completed, completed_epochs),
        ):
            if value is not None:
                bucket.append(value)
        pr_pending = duration_seconds(rec.created, rec.started)
        pr_running = duration_seconds(rec.started, rec.completed)
        pr_total = duration_seconds(rec.created, rec.completed)
        if pr_completed is not None and pr_running is not None:
            completed_duration_pairs.append((pr_completed, pr_running))
        if pr_started is not None and pr_completed is not None:
            running_intervals.append((pr_started, pr_completed))
        for value, bucket in (
            (pr_pending, pending_durations),
            (pr_running, running_durations),
            (pr_total, total_durations),
        ):
            if value is not None:
                bucket.append(value)

        if gantt is not None:
            gantt.add(f"PLR {rec.name}", rec.created, rec.started, 0)
            if rec.started is not None:
                gantt.add(f"PLR {rec.name}", rec.started, rec.completed, 1)

        if options.details:
            _print_plr_header(rec)
        if details_json is not None:
            details_json[rec.name] = _plr_details_entry(rec)

        trs_earliest: dt.datetime | None = None
        for tr in sorted(
            rec.taskruns, key=lambda item: item.created or dt.datetime.min.replace(tzinfo=dt.UTC)
        ):
            if tr.created is not None and (trs_earliest is None or tr.created < trs_earliest):
                trs_earliest = tr.created
            if options.details:
                _print_tr(tr)
            if gantt is not None and options.gantt_taskruns:
                gantt.add(f"TR {tr.pipeline_task}", tr.created, tr.started, 0)
                if tr.started is not None:
                    gantt.add(f"TR {tr.pipeline_task}", tr.started, tr.completed, 2)
            if tr.steps:
                first_step: dt.datetime | None = None
                if options.details:
                    print(f"     {YELLOW}TaskRun steps:{RESET}")
                for step in tr.steps:
                    duration = duration_seconds(step.started_at, step.finished_at)
                    reason = step.reason or "n/a"
                    if options.details:
                        print(
                            f"       {step.name!s:<35} {('n/a' if duration is None else str(duration) + 's'):>5}  {reason}"
                        )
                    if gantt is not None and options.gantt_taskruns and options.gantt_steps:
                        gantt.add(f"Step {step.name}", step.started_at, step.finished_at, 3)
                    if step.started_at is not None and (
                        first_step is None or step.started_at < first_step
                    ):
                        first_step = step.started_at
                if first_step is not None and tr.created is not None:
                    tr_wait = int((first_step - tr.created).total_seconds())
                    if options.details:
                        print(
                            f"     {YELLOW}TaskRun wait time (creation to first step): {tr_wait}s{RESET}"
                        )
            if options.details and tr.pod is not None:
                _print_pod(tr.pod)
            if options.details:
                print()
        if rec.created is not None and trs_earliest is not None:
            plr_wait = int((trs_earliest - rec.created).total_seconds())
            if options.details:
                print(
                    f" ⤷ {YELLOW}PipelineRun wait time (creation to first TaskRun): {plr_wait}s{RESET}"
                )
        if options.details:
            print()

    if gantt is not None:
        gantt.render(options.gantt_chart or "")

    if options.duration_histogram:
        _render_histogram(
            running_durations,
            options.histogram_buckets,
            "PipelineRun durations",
            "duration [s]",
            options.duration_histogram,
        )

    if options.duration_over_time:
        _render_duration_over_time(completed_duration_pairs, options.duration_over_time)

    if options.concurrency_over_time:
        _render_concurrency_over_time(
            running_intervals,
            min(created_epochs) if created_epochs else None,
            max(completed_epochs) if completed_epochs else None,
            options.concurrency_over_time,
        )

    section("Summary", f"{len(plrs)} succeeded PipelineRuns")
    _print_ts_range("creationTimestamp", created_epochs)
    _print_ts_range("startTime", started_epochs)
    _print_ts_range("completionTime", completed_epochs)
    _print_duration_stats("pending", pending_durations)
    _print_duration_stats("running", running_durations)
    _print_duration_stats("total", total_durations)

    if options.summary:
        _write_summary(
            options.summary,
            created_epochs,
            started_epochs,
            completed_epochs,
            pending_durations,
            running_durations,
            total_durations,
            len(plrs),
        )
    if details_json is not None:
        _write_details_json(options.details_json or "", details_json)
    return 0


def _iso_ts(value: dt.datetime | None) -> str | None:
    """Format a datetime as an ISO 8601 UTC string, or None."""
    if value is None:
        return None
    return value.astimezone(dt.UTC).isoformat()


def _plr_details_entry(rec: PLRRecord) -> dict:
    """Build the per-PLR details dict for --details-json (mirrors the printout)."""
    taskruns = []
    trs_earliest: dt.datetime | None = None
    for tr in sorted(
        rec.taskruns, key=lambda item: item.created or dt.datetime.min.replace(tzinfo=dt.UTC)
    ):
        if tr.created is not None and (trs_earliest is None or tr.created < trs_earliest):
            trs_earliest = tr.created
        taskruns.append(_tr_details_entry(tr))
    plr_wait = None
    if rec.created is not None and trs_earliest is not None:
        plr_wait = int((trs_earliest - rec.created).total_seconds())
    return {
        "name": rec.name,
        "pipeline": rec.pipeline,
        "created": _iso_ts(rec.created),
        "started": _iso_ts(rec.started),
        "completed": _iso_ts(rec.completed),
        "pending": duration_seconds(rec.created, rec.started),
        "running": duration_seconds(rec.started, rec.completed),
        "total": duration_seconds(rec.created, rec.completed),
        "plr_wait_time": plr_wait,
        "taskruns": taskruns,
    }


def _tr_details_entry(tr: TaskRunRecord) -> dict:
    """Build the per-TaskRun details dict for --details-json (mirrors the printout)."""
    steps = []
    first_step: dt.datetime | None = None
    for step in tr.steps:
        if step.started_at is not None and (first_step is None or step.started_at < first_step):
            first_step = step.started_at
        steps.append(
            {
                "name": step.name,
                "duration": duration_seconds(step.started_at, step.finished_at),
                "reason": step.reason,
                "started": _iso_ts(step.started_at),
                "finished": _iso_ts(step.finished_at),
            }
        )
    tr_wait = None
    if first_step is not None and tr.created is not None:
        tr_wait = int((first_step - tr.created).total_seconds())
    return {
        "name": tr.name,
        "pipeline_task": tr.pipeline_task,
        "created": _iso_ts(tr.created),
        "started": _iso_ts(tr.started),
        "completed": _iso_ts(tr.completed),
        "pending": duration_seconds(tr.created, tr.started),
        "running": duration_seconds(tr.started, tr.completed),
        "total": duration_seconds(tr.created, tr.completed),
        "tr_wait_time": tr_wait,
        "steps": steps,
        "pod": _pod_details_entry(tr.pod) if tr.pod is not None else None,
    }


def _pod_scheduled_time(pod: PodRecord) -> dt.datetime | None:
    """Return the lastTransitionTime of the PodScheduled=True condition, or None."""
    for ctype, cstatus, _reason, ctime in pod.conditions:
        if ctype == "PodScheduled" and cstatus == "True":
            return parse_ts_dt(ctime)
    return None


def _pod_scheduling(pod: PodRecord) -> dict:
    """Compute the pod scheduling split from the cached manifest, or Nones.

    Buckets: creationTimestamp -> PodScheduled=True, PodScheduled=True ->
    earliest container startedAt (kubelet startup + image pull), and the
    container wall time (earliest startedAt -> latest finishedAt).
    """
    scheduled = _pod_scheduled_time(pod)
    starts = [
        started
        for container in pod.containers
        for started in (container.running_started, container.terminated_started)
        if started is not None
    ]
    finishes = [c.terminated_finished for c in pod.containers if c.terminated_finished is not None]
    first_start = min(starts) if starts else None
    last_finish = max(finishes) if finishes else None
    return {
        "pod_created_to_scheduled": duration_seconds(pod.created, scheduled),
        "pod_scheduled_to_first_start": duration_seconds(scheduled, first_start),
        "pod_containers_wall": duration_seconds(first_start, last_finish),
    }


def _pod_details_entry(pod: PodRecord) -> dict:
    """Build the per-Pod details dict for --details-json (mirrors the printout)."""
    conditions = [
        {"type": ctype, "status": cstatus, "reason": creason, "time": ctime}
        for ctype, cstatus, creason, ctime in pod.conditions
    ]
    containers = [
        {
            "name": container.name,
            "duration": duration_seconds(
                container.terminated_started, container.terminated_finished
            ),
            "reason": container.terminated_reason,
        }
        for container in pod.containers
    ]
    return {
        "name": pod.name,
        "node": pod.node,
        "conditions": conditions,
        "containers": containers,
        "scheduling": _pod_scheduling(pod),
    }


def _print_plr_header(rec: PLRRecord) -> None:
    """Print the per-PLR timing header line (original format)."""
    pending = duration_seconds(rec.created, rec.started)
    total = duration_seconds(rec.created, rec.completed)
    running = duration_seconds(rec.started, rec.completed)
    print(f"{YELLOW}PipelineRun '{rec.name}' ({rec.pipeline}) duration:{RESET}")
    header = (
        f"  {'creationTimestamp':<22} {'startTime':<22} {'completionTime':<22}"
        f" pending={'n/a' if pending is None else pending} "
        f"total={'n/a' if total is None else total} "
        f"running={'n/a' if running is None else running}"
    )
    print(header.rstrip())
    print(f"  {fmt_ts(rec.created):<22} {fmt_ts(rec.started):<22} {fmt_ts(rec.completed):<22}")


def _print_tr(tr: TaskRunRecord) -> None:
    """Print the per-TaskRun timing lines (original format)."""
    print(f" ⤷ {YELLOW}TaskRun '{tr.pipeline_task}' ({tr.name}):{RESET}")
    pending = duration_seconds(tr.created, tr.started)
    running = duration_seconds(tr.started, tr.completed)
    total = duration_seconds(tr.created, tr.completed)
    print(
        f"     {fmt_ts(tr.created):<22} {fmt_ts(tr.started):<22} {fmt_ts(tr.completed):<22} "
        f"pending={'n/a' if pending is None else pending}s "
        f"running={'n/a' if running is None else running}s "
        f"total={'n/a' if total is None else total}s"
    )


def _print_pod(pod: PodRecord) -> None:
    """Print the pod node, conditions and container lines (original format)."""
    print(f"     {YELLOW}Pod '{pod.name}' on node {BLUE}{pod.node or 'null'}{RESET}")
    if pod.conditions:
        print(f"       {YELLOW}Pod conditions:{RESET}")
    for ctype, cstatus, creason, ctime in pod.conditions:
        print(f"         {ctype!s:<20} {cstatus or '-'!s:<6} {creason or '-'!s:<25} {ctime or '-'}")
    if pod.containers:
        print(f"       {YELLOW}Pod container durations:{RESET}")
    for container in pod.containers:
        duration = duration_seconds(container.terminated_started, container.terminated_finished)
        duration_text = "n/a" if duration is None else f"{duration}s"
        reason = container.terminated_reason or "n/a"
        print(f"         {container.name:<35} {duration_text:>5}  {reason}")
    scheduling = _pod_scheduling(pod)

    def _fmt_seconds(value: int | None) -> str:
        return "n/a" if value is None else f"{value}s"

    print(
        f"       {YELLOW}Pod scheduling:{RESET} "
        f"created->scheduled {_fmt_seconds(scheduling['pod_created_to_scheduled'])}, "
        f"scheduled->first container start "
        f"{_fmt_seconds(scheduling['pod_scheduled_to_first_start'])} (includes image pull), "
        f"containers wall {_fmt_seconds(scheduling['pod_containers_wall'])}"
    )


def _write_summary(
    path: str,
    created: list,
    started: list,
    completed: list,
    pending: list,
    running: list,
    total: list,
    succeeded_count: int,
) -> None:
    """Write aggregate timing stats as JSON (mirrors the old timings.yaml)."""
    document = {
        "creationTimestamp": _ts_stat(created),
        "startTime": _ts_stat(started),
        "completionTime": _ts_stat(completed),
        "pending": _duration_stat(pending),
        "running": _duration_stat(running),
        "total": _duration_stat(total),
        "Succeeded": {"total": succeeded_count, "True": succeeded_count},
    }
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(document, indent=1) + "\n", encoding="utf-8")
    print(f"Wrote summary stats to {BLUE}{target}{RESET}")


def _write_details_json(path: str, document: dict) -> None:
    """Write per-PLR timing details as JSON (top-level dict keyed by PLR name)."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(document, indent=1) + "\n", encoding="utf-8")
    print(f"Wrote PLR details to {BLUE}{target}{RESET}")


def cmd_timing(args: argparse.Namespace) -> int:
    """CLI entry for 'timing'."""
    store = CacheStore(Path(args.cache)).load(labels=parse_label_specs(args.label))
    options = TimingOptions(
        gantt_chart=args.gantt_chart,
        gantt_taskruns=not args.gantt_no_taskruns,
        gantt_steps=not args.gantt_no_steps,
        summary=args.summary,
        details=args.details,
        details_json=args.details_json,
        created_histogram=args.created_at_histogram,
        started_histogram=args.started_at_histogram,
        completed_histogram=args.completed_at_histogram,
        duration_histogram=args.duration_histogram,
        duration_over_time=args.duration_over_time,
        concurrency_over_time=args.concurrency_over_time,
        histogram_buckets=args.histogram_buckets,
        plr_name=args.plr,
    )
    return run_timing(store, options)
