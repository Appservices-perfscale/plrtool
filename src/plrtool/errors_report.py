"""Pure failure report builder: records in, structured report out.

``build_failure_report`` walks failed PipelineRuns and classifies each one
(PLR reason -> TaskRun reason -> step evidence) into :class:`FailureReport`
records -- categories like cancelled, timed out, image pull failed,
OOMKilled.  The text output in ``errors.py`` is a thin renderer over the
report; the builder itself does no I/O, so tests are records-in/report-out.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass

from .records import PLRRecord, StepRecord, TaskRunRecord

__all__ = [
    "FailureReport",
    "PLRFailure",
    "StepEvidence",
    "TaskRunFailure",
    "build_failure_report",
]
# ---------------------------------------------------------------------------
# failure report: classification rules as data, printing stays in errors.py
# ---------------------------------------------------------------------------

# PLR-level categories.
PLR_CANCELLED = "cancelled"
PLR_PENDING = "pending"
PLR_COULDNT_GET_TASK = "couldnt-get-task"
PLR_TIMEOUT = "timeout"
PLR_FAILED = "failed"
PLR_STOPPED_MIDRUN = "stopped-midrun"
PLR_NO_FAILED_TASKRUN = "no-failed-taskrun"

# TaskRun-level categories.
TR_IMAGE_PULL_FAILED = "image-pull-failed"
TR_POD_CREATION_FAILED = "pod-creation-failed"
TR_OOMKILLED = "oomkilled"
TR_CANCELLED = "cancelled"
TR_FAILED = "failed"

# Step-level categories.
STEP_SKIPPED = "skipped"
STEP_EC_ASSERT = "ec-assert"
STEP_FAILED = "failed"

_EC_ASSERT_RE = re.compile(r"key.*TEST_OUTPUT.*result.*FAILURE")


@dataclass(frozen=True)
class StepEvidence:
    """One non-zero TaskRun step with its classified category."""

    name: str | None
    exit_code: int | None
    reason: str | None
    message: str | None
    category: str  # STEP_SKIPPED | STEP_EC_ASSERT | STEP_FAILED


@dataclass(frozen=True)
class TaskRunFailure:
    """One failed TaskRun with its classified category and step evidence."""

    name: str
    pipeline_task: str | None
    category: str
    reason: str | None
    message: str
    steps: list[StepEvidence]


@dataclass(frozen=True)
class PLRFailure:
    """One failed PipelineRun with its classified category and failed TaskRuns."""

    name: str
    category: str
    reason: str | None
    message: str | None
    skipped_stopping: int
    taskruns: list[TaskRunFailure]


@dataclass(frozen=True)
class FailureReport:
    """Every failed PLR classified; renderers print this."""

    plrs: list[PLRFailure]


def _step_evidence(step: StepRecord) -> StepEvidence | None:
    """Classify one step; None when the step succeeded or never ran."""
    if step.exit_code is None or step.exit_code == 0:
        return None
    message = step.message or ""
    if "Skipping step because a previous step failed" in message:
        return StepEvidence(
            name=step.name,
            exit_code=step.exit_code,
            reason=step.reason,
            message=step.message,
            category=STEP_SKIPPED,
        )
    if step.name == "step-assert" and step.exit_code == 1 and _EC_ASSERT_RE.search(message):
        return StepEvidence(
            name=step.name,
            exit_code=step.exit_code,
            reason=step.reason,
            message=step.message,
            category=STEP_EC_ASSERT,
        )
    return StepEvidence(
        name=step.name,
        exit_code=step.exit_code,
        reason=step.reason,
        message=step.message,
        category=STEP_FAILED,
    )


def _taskrun_failure(tr: TaskRunRecord) -> TaskRunFailure:
    """Classify one failed TaskRun (check-plr-errors.sh logic)."""
    reason = tr.succeeded_reason
    message = tr.succeeded_message or ""
    if reason == "TaskRunImagePullFailed":
        category = TR_IMAGE_PULL_FAILED
    elif reason == "PodCreationFailed":
        category = TR_POD_CREATION_FAILED
    elif "OOMKilled" in message:
        category = TR_OOMKILLED
    elif reason == "TaskRunCancelled":
        category = TR_CANCELLED
    else:
        category = TR_FAILED
    steps = [evidence for step in tr.steps if (evidence := _step_evidence(step)) is not None]
    return TaskRunFailure(
        name=tr.name,
        pipeline_task=tr.pipeline_task,
        category=category,
        reason=tr.succeeded_reason,
        message=message,
        steps=steps,
    )


def _plr_failure(rec: PLRRecord) -> PLRFailure:
    """Classify one failed PipelineRun, including its failed TaskRuns."""
    reason = rec.succeeded_reason
    if reason == "Cancelled":
        category = PLR_CANCELLED
    elif reason == "PipelineRunPending":
        category = PLR_PENDING
    elif reason == "CouldntGetTask":
        category = PLR_COULDNT_GET_TASK
    elif reason == "PipelineRunTimeout":
        category = PLR_TIMEOUT
    else:
        taskruns = [_taskrun_failure(tr) for tr in rec.taskruns if tr.succeeded_status != "True"]
        if taskruns:
            category = PLR_FAILED
        elif rec.skipped_stopping > 0:
            category = PLR_STOPPED_MIDRUN
        else:
            category = PLR_NO_FAILED_TASKRUN
        return PLRFailure(
            name=rec.name,
            category=category,
            reason=reason,
            message=rec.succeeded_message,
            skipped_stopping=rec.skipped_stopping,
            taskruns=taskruns,
        )
    return PLRFailure(
        name=rec.name,
        category=category,
        reason=reason,
        message=rec.succeeded_message,
        skipped_stopping=rec.skipped_stopping,
        taskruns=[],
    )


def build_failure_report(records: Iterable[PLRRecord]) -> FailureReport:
    """Classify the root cause of every failed PLR into structured records."""
    return FailureReport(
        plrs=[_plr_failure(rec) for rec in records if rec.succeeded_status == "False"]
    )
