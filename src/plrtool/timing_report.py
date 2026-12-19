"""Pure timing report builder: records in, structured report out.

``build_timing_report`` walks the Run Graph (PLR → TaskRun → Pod) exactly
once and computes every derived timing value -- wait times, pod scheduling
splits, duration buckets, histogram values -- into a :class:`TimingReport`.
The output paths (text ``--details``, JSON ``--details-json``/``--summary``,
charts) are thin renderers behind the report and live in ``timing.py``;
the builder itself does no I/O, so tests are records-in/report-out.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Iterable
from dataclasses import dataclass

from .records import PLRRecord, PodRecord, TaskRunRecord
from .utils import duration_seconds, epoch_of, parse_ts_dt

__all__ = [
    "ContainerTiming",
    "PLRTiming",
    "PodScheduling",
    "PodTiming",
    "StepTiming",
    "TaskRunTiming",
    "TimingReport",
    "build_timing_report",
]
# ---------------------------------------------------------------------------
# timing report: one walk over the Run Graph, all derived values computed once
# ---------------------------------------------------------------------------

_MIN_DT = dt.datetime.min.replace(tzinfo=dt.UTC)


@dataclass(frozen=True)
class StepTiming:
    """One TaskRun step with its derived duration."""

    name: str | None
    started: dt.datetime | None
    finished: dt.datetime | None
    duration: int | None
    reason: str | None


@dataclass(frozen=True)
class ContainerTiming:
    """One pod container with its derived wall duration."""

    name: str | None
    duration: int | None
    reason: str | None


@dataclass(frozen=True)
class PodScheduling:
    """Pod scheduling split: creation → scheduled → first start → last finish."""

    created_to_scheduled: int | None
    scheduled_to_first_start: int | None
    containers_wall: int | None


@dataclass(frozen=True)
class PodTiming:
    """One Pod with its conditions, containers and scheduling split."""

    name: str
    node: str | None
    conditions: list  # (type, status, reason, time) tuples as cached
    containers: list[ContainerTiming]
    scheduling: PodScheduling


@dataclass(frozen=True)
class TaskRunTiming:
    """One TaskRun with derived durations and its wait time to the first step."""

    name: str
    pipeline_task: str | None
    created: dt.datetime | None
    started: dt.datetime | None
    completed: dt.datetime | None
    pending: int | None
    running: int | None
    total: int | None
    wait_time: int | None  # creation → first step start
    steps: list[StepTiming]
    pod: PodTiming | None


@dataclass(frozen=True)
class PLRTiming:
    """One succeeded PLR with derived durations and its wait time to the first TR."""

    name: str
    pipeline: str | None
    created: dt.datetime | None
    started: dt.datetime | None
    completed: dt.datetime | None
    pending: int | None
    running: int | None
    total: int | None
    wait_time: int | None  # creation → first TaskRun creation
    taskruns: list[TaskRunTiming]


@dataclass(frozen=True)
class TimingReport:
    """Everything the timing renderers need, computed in a single walk."""

    plrs: list[PLRTiming]  # succeeded PLRs sorted by startTime
    # Succeeded-only aggregates (summary ranges, duration histogram, charts).
    created_epochs: list[int]
    started_epochs: list[int]
    completed_epochs: list[int]
    pending_durations: list[int]
    running_durations: list[int]
    total_durations: list[int]
    completed_duration_pairs: list[tuple[int, int]]  # (completion epoch, running s)
    running_intervals: list[tuple[int, int]]  # (start epoch, completion epoch)
    # Every cached PLR (not just succeeded), for the timestamp histograms.
    all_created: list[dt.datetime]
    all_started: list[dt.datetime]
    all_completed: list[dt.datetime]


def _pod_scheduled_time(pod: PodRecord) -> dt.datetime | None:
    """Return the lastTransitionTime of the PodScheduled=True condition, or None."""
    for ctype, cstatus, _reason, ctime in pod.conditions:
        if ctype == "PodScheduled" and cstatus == "True":
            return parse_ts_dt(ctime)
    return None


def _pod_scheduling(pod: PodRecord) -> PodScheduling:
    """Compute the pod scheduling split from the cached manifest.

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
    return PodScheduling(
        created_to_scheduled=duration_seconds(pod.created, scheduled),
        scheduled_to_first_start=duration_seconds(scheduled, first_start),
        containers_wall=duration_seconds(first_start, last_finish),
    )


def _pod_timing(pod: PodRecord) -> PodTiming:
    """Build the per-Pod report entry."""
    return PodTiming(
        name=pod.name,
        node=pod.node,
        conditions=list(pod.conditions),
        containers=[
            ContainerTiming(
                name=container.name,
                duration=duration_seconds(
                    container.terminated_started, container.terminated_finished
                ),
                reason=container.terminated_reason,
            )
            for container in pod.containers
        ],
        scheduling=_pod_scheduling(pod),
    )


def _tr_timing(tr: TaskRunRecord) -> TaskRunTiming:
    """Build the per-TaskRun report entry (steps in cached order)."""
    steps = [
        StepTiming(
            name=step.name,
            started=step.started_at,
            finished=step.finished_at,
            duration=duration_seconds(step.started_at, step.finished_at),
            reason=step.reason,
        )
        for step in tr.steps
    ]
    first_step = min((step.started for step in steps if step.started is not None), default=None)
    wait_time = None
    if first_step is not None and tr.created is not None:
        wait_time = int((first_step - tr.created).total_seconds())
    return TaskRunTiming(
        name=tr.name,
        pipeline_task=tr.pipeline_task,
        created=tr.created,
        started=tr.started,
        completed=tr.completed,
        pending=duration_seconds(tr.created, tr.started),
        running=duration_seconds(tr.started, tr.completed),
        total=duration_seconds(tr.created, tr.completed),
        wait_time=wait_time,
        steps=steps,
        pod=_pod_timing(tr.pod) if tr.pod is not None else None,
    )


def _plr_timing(rec: PLRRecord) -> PLRTiming:
    """Build the per-PLR report entry (TaskRuns sorted by creation)."""
    taskruns = [
        _tr_timing(tr) for tr in sorted(rec.taskruns, key=lambda item: item.created or _MIN_DT)
    ]
    trs_earliest = min((tr.created for tr in rec.taskruns if tr.created is not None), default=None)
    wait_time = None
    if rec.created is not None and trs_earliest is not None:
        wait_time = int((trs_earliest - rec.created).total_seconds())
    return PLRTiming(
        name=rec.name,
        pipeline=rec.pipeline,
        created=rec.created,
        started=rec.started,
        completed=rec.completed,
        pending=duration_seconds(rec.created, rec.started),
        running=duration_seconds(rec.started, rec.completed),
        total=duration_seconds(rec.created, rec.completed),
        wait_time=wait_time,
        taskruns=taskruns,
    )


def _timestamps(records: list[PLRRecord], attr: str) -> list[dt.datetime]:
    """Collect the non-None values of one timestamp attribute across records."""
    return [value for value in (getattr(rec, attr) for rec in records) if value is not None]


def build_timing_report(records: Iterable[PLRRecord]) -> TimingReport:
    """Walk the Run Graph once and compute every derived timing value.

    Succeeded PLRs become :attr:`TimingReport.plrs` (sorted by startTime,
    mirroring the historical Gantt row order); the ``all_*`` timestamp lists
    cover every given PLR for the timestamp histograms.
    """
    all_records = list(records)
    succeeded = sorted(
        (rec for rec in all_records if rec.succeeded_status == "True"),
        key=lambda rec: (rec.started is None, rec.started or _MIN_DT),
    )
    plrs: list[PLRTiming] = []
    created_epochs: list[int] = []
    started_epochs: list[int] = []
    completed_epochs: list[int] = []
    pending_durations: list[int] = []
    running_durations: list[int] = []
    total_durations: list[int] = []
    completed_duration_pairs: list[tuple[int, int]] = []
    running_intervals: list[tuple[int, int]] = []
    for rec in succeeded:
        entry = _plr_timing(rec)
        plrs.append(entry)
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
        if pr_completed is not None and entry.running is not None:
            completed_duration_pairs.append((pr_completed, entry.running))
        if pr_started is not None and pr_completed is not None:
            running_intervals.append((pr_started, pr_completed))
        for value, bucket in (
            (entry.pending, pending_durations),
            (entry.running, running_durations),
            (entry.total, total_durations),
        ):
            if value is not None:
                bucket.append(value)
    return TimingReport(
        plrs=plrs,
        created_epochs=created_epochs,
        started_epochs=started_epochs,
        completed_epochs=completed_epochs,
        pending_durations=pending_durations,
        running_durations=running_durations,
        total_durations=total_durations,
        completed_duration_pairs=completed_duration_pairs,
        running_intervals=running_intervals,
        all_created=_timestamps(all_records, "created"),
        all_started=_timestamps(all_records, "started"),
        all_completed=_timestamps(all_records, "completed"),
    )
