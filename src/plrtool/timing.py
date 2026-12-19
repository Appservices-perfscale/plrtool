"""timing analysis over cached *succeeded* PipelineRuns (cache only).

``run_timing`` selects the cached PLRs, builds a :class:`TimingReport` via
``timing_report.build_timing_report`` (one walk over the Run Graph), and
dispatches the thin renderers below: text ``--details``, JSON
``--details-json``/``--summary``, and the matplotlib charts. All derived
values (wait times, scheduling splits, duration buckets) come from the
report; renderers only format and draw.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
from pathlib import Path

from .cache import CacheStore
from .constants import BLUE, RESET, TD_FMT, YELLOW
from .labelfilter import parse_label_specs
from .log import logger
from .options import TimingOptions
from .timing_report import (
    PLRTiming,
    PodTiming,
    TaskRunTiming,
    TimingReport,
    build_timing_report,
)
from .ui import section
from .utils import fmt_ts, percentile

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
    report = build_timing_report(plr_records)
    # All three timestamp histograms cover every cached PLR (not just the
    # succeeded ones), mirroring the historical --start-histogram behavior.
    for path, values, noun in (
        (options.created_histogram, report.all_created, "creation"),
        (options.started_histogram, report.all_started, "start"),
        (options.completed_histogram, report.all_completed, "completion"),
    ):
        if path is None:
            continue
        _render_histogram(
            values,
            options.histogram_buckets,
            f"PipelineRun {noun}s",
            f"{noun} time",
            path,
            datetime_x=True,
        )
    if not report.plrs:
        logger.warning("no succeeded PipelineRuns found in %s", store.path)
        return 0

    if options.details:
        _render_details_text(report)
    if options.gantt_chart:
        _render_gantt(report, options.gantt_chart, options.gantt_taskruns, options.gantt_steps)
    if options.duration_histogram:
        _render_histogram(
            report.running_durations,
            options.histogram_buckets,
            "PipelineRun durations",
            "duration [s]",
            options.duration_histogram,
        )
    if options.duration_over_time:
        _render_duration_over_time(report.completed_duration_pairs, options.duration_over_time)
    if options.concurrency_over_time:
        _render_concurrency_over_time(
            report.running_intervals,
            min(report.created_epochs) if report.created_epochs else None,
            max(report.completed_epochs) if report.completed_epochs else None,
            options.concurrency_over_time,
        )

    section("Summary", f"{len(report.plrs)} succeeded PipelineRuns")
    _print_ts_range("creationTimestamp", report.created_epochs)
    _print_ts_range("startTime", report.started_epochs)
    _print_ts_range("completionTime", report.completed_epochs)
    _print_duration_stats("pending", report.pending_durations)
    _print_duration_stats("running", report.running_durations)
    _print_duration_stats("total", report.total_durations)

    if options.summary:
        _write_summary(options.summary, report)
    if options.details_json:
        _write_details_json(options.details_json, _details_document(report))
    return 0


def _render_details_text(report: TimingReport) -> None:
    """Print the per-PLR timing details (original --details format)."""
    for plr in report.plrs:
        _print_plr_header(plr)
        for tr in plr.taskruns:
            _print_tr(tr)
            if tr.steps:
                print(f"     {YELLOW}TaskRun steps:{RESET}")
                for step in tr.steps:
                    duration_text = "n/a" if step.duration is None else f"{step.duration}s"
                    print(f"       {step.name!s:<35} {duration_text:>5}  {step.reason or 'n/a'}")
                if tr.wait_time is not None:
                    print(
                        f"     {YELLOW}TaskRun wait time (creation to first step): "
                        f"{tr.wait_time}s{RESET}"
                    )
            if tr.pod is not None:
                _print_pod(tr.pod)
            print()
        if plr.wait_time is not None:
            print(
                f" ⤷ {YELLOW}PipelineRun wait time (creation to first TaskRun): "
                f"{plr.wait_time}s{RESET}"
            )
        print()


def _render_gantt(report: TimingReport, output: str, taskruns: bool, steps: bool) -> None:
    """Feed the report's PLR/TR/step segments into the Gantt chart renderer."""
    gantt = _Gantt()
    for plr in report.plrs:
        gantt.add(f"PLR {plr.name}", plr.created, plr.started, 0)
        if plr.started is not None:
            gantt.add(f"PLR {plr.name}", plr.started, plr.completed, 1)
        if not taskruns:
            continue
        for tr in plr.taskruns:
            gantt.add(f"TR {tr.pipeline_task}", tr.created, tr.started, 0)
            if tr.started is not None:
                gantt.add(f"TR {tr.pipeline_task}", tr.started, tr.completed, 2)
            if steps:
                for step in tr.steps:
                    gantt.add(f"Step {step.name}", step.started, step.finished, 3)
    gantt.render(output)


def _iso_ts(value: dt.datetime | None) -> str | None:
    """Format a datetime as an ISO 8601 UTC string, or None."""
    if value is None:
        return None
    return value.astimezone(dt.UTC).isoformat()


def _details_document(report: TimingReport) -> dict:
    """Build the per-PLR details JSON document (top-level dict keyed by PLR name)."""
    return {plr.name: _plr_details_entry(plr) for plr in report.plrs}


def _plr_details_entry(plr: PLRTiming) -> dict:
    """Build the per-PLR details dict for --details-json (mirrors the printout)."""
    return {
        "name": plr.name,
        "pipeline": plr.pipeline,
        "created": _iso_ts(plr.created),
        "started": _iso_ts(plr.started),
        "completed": _iso_ts(plr.completed),
        "pending": plr.pending,
        "running": plr.running,
        "total": plr.total,
        "plr_wait_time": plr.wait_time,
        "taskruns": [_tr_details_entry(tr) for tr in plr.taskruns],
    }


def _tr_details_entry(tr: TaskRunTiming) -> dict:
    """Build the per-TaskRun details dict for --details-json (mirrors the printout)."""
    return {
        "name": tr.name,
        "pipeline_task": tr.pipeline_task,
        "created": _iso_ts(tr.created),
        "started": _iso_ts(tr.started),
        "completed": _iso_ts(tr.completed),
        "pending": tr.pending,
        "running": tr.running,
        "total": tr.total,
        "tr_wait_time": tr.wait_time,
        "steps": [
            {
                "name": step.name,
                "duration": step.duration,
                "reason": step.reason,
                "started": _iso_ts(step.started),
                "finished": _iso_ts(step.finished),
            }
            for step in tr.steps
        ],
        "pod": _pod_details_entry(tr.pod) if tr.pod is not None else None,
    }


def _pod_details_entry(pod: PodTiming) -> dict:
    """Build the per-Pod details dict for --details-json (mirrors the printout)."""
    conditions = [
        {"type": ctype, "status": cstatus, "reason": creason, "time": ctime}
        for ctype, cstatus, creason, ctime in pod.conditions
    ]
    return {
        "name": pod.name,
        "node": pod.node,
        "conditions": conditions,
        "containers": [
            {"name": c.name, "duration": c.duration, "reason": c.reason} for c in pod.containers
        ],
        "scheduling": {
            "pod_created_to_scheduled": pod.scheduling.created_to_scheduled,
            "pod_scheduled_to_first_start": pod.scheduling.scheduled_to_first_start,
            "pod_containers_wall": pod.scheduling.containers_wall,
        },
    }


def _print_plr_header(plr: PLRTiming) -> None:
    """Print the per-PLR timing header line (original format)."""
    print(f"{YELLOW}PipelineRun '{plr.name}' ({plr.pipeline}) duration:{RESET}")
    header = (
        f"  {'creationTimestamp':<22} {'startTime':<22} {'completionTime':<22}"
        f" pending={'n/a' if plr.pending is None else plr.pending} "
        f"total={'n/a' if plr.total is None else plr.total} "
        f"running={'n/a' if plr.running is None else plr.running}"
    )
    print(header.rstrip())
    print(f"  {fmt_ts(plr.created):<22} {fmt_ts(plr.started):<22} {fmt_ts(plr.completed):<22}")


def _print_tr(tr: TaskRunTiming) -> None:
    """Print the per-TaskRun timing lines (original format)."""
    print(f" ⤷ {YELLOW}TaskRun '{tr.pipeline_task}' ({tr.name}):{RESET}")
    print(
        f"     {fmt_ts(tr.created):<22} {fmt_ts(tr.started):<22} {fmt_ts(tr.completed):<22} "
        f"pending={'n/a' if tr.pending is None else tr.pending}s "
        f"running={'n/a' if tr.running is None else tr.running}s "
        f"total={'n/a' if tr.total is None else tr.total}s"
    )


def _print_pod(pod: PodTiming) -> None:
    """Print the pod node, conditions and container lines (original format)."""
    print(f"     {YELLOW}Pod '{pod.name}' on node {BLUE}{pod.node or 'null'}{RESET}")
    if pod.conditions:
        print(f"       {YELLOW}Pod conditions:{RESET}")
    for ctype, cstatus, creason, ctime in pod.conditions:
        print(f"         {ctype!s:<20} {cstatus or '-'!s:<6} {creason or '-'!s:<25} {ctime or '-'}")
    if pod.containers:
        print(f"       {YELLOW}Pod container durations:{RESET}")
    for container in pod.containers:
        duration_text = "n/a" if container.duration is None else f"{container.duration}s"
        reason = container.reason or "n/a"
        print(f"         {container.name:<35} {duration_text:>5}  {reason}")

    def _fmt_seconds(value: int | None) -> str:
        return "n/a" if value is None else f"{value}s"

    print(
        f"       {YELLOW}Pod scheduling:{RESET} "
        f"created->scheduled {_fmt_seconds(pod.scheduling.created_to_scheduled)}, "
        f"scheduled->first container start "
        f"{_fmt_seconds(pod.scheduling.scheduled_to_first_start)} (includes image pull), "
        f"containers wall {_fmt_seconds(pod.scheduling.containers_wall)}"
    )


def _write_summary(path: str, report: TimingReport) -> None:
    """Write aggregate timing stats as JSON (mirrors the old timings.yaml)."""
    document = {
        "creationTimestamp": _ts_stat(report.created_epochs),
        "startTime": _ts_stat(report.started_epochs),
        "completionTime": _ts_stat(report.completed_epochs),
        "pending": _duration_stat(report.pending_durations),
        "running": _duration_stat(report.running_durations),
        "total": _duration_stat(report.total_durations),
        "Succeeded": {"total": len(report.plrs), "True": len(report.plrs)},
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
