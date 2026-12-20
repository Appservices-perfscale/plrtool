"""errors analysis: condition histograms + failure classification (cache only)."""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from collections.abc import Iterable
from pathlib import Path

from .cache import CacheStore
from .constants import BLUE, RED, RESET, YELLOW
from .errors_report import (
    PLR_CANCELLED,
    PLR_COULDNT_GET_TASK,
    PLR_NO_FAILED_TASKRUN,
    PLR_PENDING,
    PLR_STOPPED_MIDRUN,
    PLR_TIMEOUT,
    STEP_EC_ASSERT,
    STEP_SKIPPED,
    TR_CANCELLED,
    TR_IMAGE_PULL_FAILED,
    TR_OOMKILLED,
    TR_POD_CREATION_FAILED,
    FailureReport,
    PLRFailure,
    TaskRunFailure,
    build_failure_report,
)
from .labelfilter import parse_label_specs
from .options import ErrorsOptions
from .records import PLRRecord, PodRecord, TaskRunRecord
from .ui import section
from .utils import MISSING, normalize_message

__all__ = [
    "classify_failures",
    "cmd_errors",
    "collect_plr_conditions",
    "collect_pod_data",
    "collect_taskrun_conditions",
    "print_failure_report",
    "run_errors",
]
# ---------------------------------------------------------------------------
# 9. errors analysis
# ---------------------------------------------------------------------------


def collect_plr_conditions(plrs: Iterable[PLRRecord]) -> Counter[tuple[str, str, str]]:
    """Count (status, reason, normalized message) across PipelineRuns."""
    histogram: Counter[tuple[str, str, str]] = Counter()
    for rec in plrs:
        if rec.succeeded_status == "True" and rec.succeeded_reason == "Succeeded":
            continue
        histogram[
            (
                rec.succeeded_status or MISSING,
                rec.succeeded_reason or MISSING,
                normalize_message(rec.succeeded_message),
            )
        ] += 1
    return histogram


def collect_taskrun_conditions(
    taskruns: Iterable[TaskRunRecord],
) -> defaultdict[str, Counter[tuple[str, str, str]]]:
    """Count (status, reason, message) per pipelineTask name across TaskRuns."""
    histograms: defaultdict[str, Counter[tuple[str, str, str]]] = defaultdict(Counter)
    for tr in taskruns:
        if tr.succeeded_status == "True" and tr.succeeded_reason == "Succeeded":
            continue
        histograms[tr.pipeline_task or MISSING][
            (
                tr.succeeded_status or MISSING,
                tr.succeeded_reason or MISSING,
                normalize_message(tr.succeeded_message),
            )
        ] += 1
    return histograms


def collect_pod_data(
    pods: Iterable[PodRecord],
) -> tuple[
    Counter[str],
    defaultdict[str, Counter[str]],
    defaultdict[str, Counter[str]],
    Counter[tuple[str, str]],
]:
    """Return (phases, terminated-reasons, waiting-reasons, false-conditions)."""
    phases: Counter[str] = Counter()
    terminated: defaultdict[str, Counter[str]] = defaultdict(Counter)
    waiting: defaultdict[str, Counter[str]] = defaultdict(Counter)
    false_conditions: Counter[tuple[str, str]] = Counter()
    for pod in pods:
        phases[pod.phase or MISSING] += 1
        for container in pod.containers:
            if container.terminated_reason and container.terminated_reason != "Completed":
                terminated[container.name][container.terminated_reason] += 1
            if container.waiting_reason:
                waiting[container.name][container.waiting_reason] += 1
        for ctype, cstatus, creason, _ctime in pod.conditions:
            if cstatus == "False":
                false_conditions[(ctype, creason or MISSING)] += 1
    return phases, terminated, waiting, false_conditions


def _print_histogram(title: str, histogram: Counter) -> None:
    """Print a single histogram sorted by count, most frequent first."""
    print(f"{title} ({len(histogram)})")
    if not histogram:
        print("  (no data)")
        print()
        return
    for key, count in sorted(histogram.items(), key=lambda kv: kv[1], reverse=True):
        if isinstance(key, tuple):
            key_str = " | ".join(str(part) for part in key)
        else:
            key_str = str(key)
        print(f"  {count:4d}  {key_str}")
    print()


def _print_grouped_histograms(title: str, histograms_by_group: defaultdict) -> None:
    """Print histograms for all groups combined, sorted by count."""
    rows = [
        (count, group, key)
        for group, histogram in histograms_by_group.items()
        for key, count in histogram.items()
    ]
    print(f"{title} ({len(rows)})")
    if not rows:
        print("  (no data)")
        print()
        return
    for count, group, key in sorted(rows, key=lambda row: row[0], reverse=True):
        if isinstance(key, tuple):
            key_str = " | ".join(str(part) for part in key)
        else:
            key_str = str(key)
        print(f"  {count:4d}  {group}: {key_str}")
    print()


def _print_taskrun_failure(tr: TaskRunFailure) -> None:
    """Render one classified TaskRun failure (thin renderer over the report)."""
    label = f"'{tr.pipeline_task}' ({tr.name})"
    if tr.category == TR_IMAGE_PULL_FAILED:
        print(f" ⤷ {BLUE}TaskRun image pull failed: {label}{RESET}")
        print(f"   {tr.message}")
        return
    if tr.category == TR_POD_CREATION_FAILED:
        print(f" ⤷ {BLUE}TaskRun pod creation failed: {label}{RESET}")
        print(f"   {tr.message}")
        return
    if tr.category == TR_OOMKILLED:
        print(f" ⤷ {BLUE}TaskRun OOMKilled: {label}{RESET}")
        print(f"   {tr.message}")
        return
    if tr.category == TR_CANCELLED:
        print(f" ⤷ {BLUE}TaskRun cancelled: {label}{RESET}")
        print(f"   {tr.message}")
        return
    print(f" ⤷ {RED}TaskRun failed: {label}{RESET}")
    print(f"   Reason: {tr.reason}")
    print(f"   Message: {tr.message}")
    for step in tr.steps:
        if step.category == STEP_SKIPPED:
            print(f"      ⤷ {BLUE}Step skipped: {step.name} (prior step failed){RESET}")
            continue
        if step.category == STEP_EC_ASSERT:
            print(f"      ⤷ {BLUE}Enterprise Contract assert failed: {step.name}{RESET}")
            print(f"        {(step.message or '')[:500]}")
            print()
            continue
        print(
            f"      ⤷ {RED}Step failed: {step.name} (exit code: {step.exit_code}, "
            f"reason: {step.reason or 'unknown'}){RESET}"
        )
        if step.message:
            print(f"        Message: {step.message[:1000]}")
            print()


def _print_plr_failure(failure: PLRFailure) -> None:
    """Render one classified PLR failure (thin renderer over the report)."""
    print()
    print(f"{YELLOW}PipelineRun '{failure.name}'{RESET}")
    print(f"Status: False | Reason: {failure.reason}{RESET}")
    print(f"Message: {failure.message}{RESET}")
    if failure.category == PLR_CANCELLED:
        print(f"{BLUE}PipelineRun was cancelled.{RESET}")
        return
    if failure.category == PLR_PENDING:
        print(f"{BLUE}PipelineRun was left pending (never started).{RESET}")
        print("Likely kueue/scheduling issue.")
        return
    if failure.category == PLR_COULDNT_GET_TASK:
        print(f"{BLUE}PipelineRun could not resolve a Task reference.{RESET}")
        return
    if failure.category == PLR_TIMEOUT:
        print(f"{BLUE}PipelineRun timed out.{RESET}")
        print("Check timing analysis to see which task was still running.")
        return
    print(f"{RED}PipelineRun failed ({failure.reason}). Checking TaskRuns...{RESET}")
    for tr in failure.taskruns:
        _print_taskrun_failure(tr)
    if failure.category == PLR_STOPPED_MIDRUN:
        print(
            f" ⤷ {BLUE}PipelineRun was stopped mid-run (all TaskRuns succeeded, "
            f"{failure.skipped_stopping} tasks skipped with 'PipelineRun was stopping'){RESET}"
        )
    elif failure.category == PLR_NO_FAILED_TASKRUN:
        print(
            f" ⤷ {YELLOW}No failed TaskRun found among childReferences "
            f"despite PipelineRun reporting failure{RESET}"
        )


def print_failure_report(report: FailureReport) -> None:
    """Print the failure report (thin renderer over structured records)."""
    for failure in report.plrs:
        _print_plr_failure(failure)


def classify_failures(records: Iterable[PLRRecord]) -> None:
    """Classify root cause of every failed PLR and print the report."""
    print_failure_report(build_failure_report(records))


def run_errors(store: CacheStore, options: ErrorsOptions) -> int:
    """Errors analysis over the cache (cache only, no cluster)."""
    plrs = list(store.plrs.values())
    passed = sum(1 for rec in plrs if rec.succeeded_status == "True")
    failed = sum(1 for rec in plrs if rec.succeeded_status == "False")
    unfinished = len(plrs) - passed - failed
    section(
        "Summary",
        f"{passed} passed, {failed} failed, {unfinished} unfinished PipelineRuns",
    )

    plr_histogram = collect_plr_conditions(store.plrs.values())
    _print_histogram("PipelineRun conditions", plr_histogram)

    taskrun_histograms = collect_taskrun_conditions(store.taskruns.values())
    _print_grouped_histograms("TaskRun conditions per task", taskrun_histograms)

    phases, terminated, waiting, false_conditions = collect_pod_data(store.pods.values())
    _print_histogram("Pod phases", phases)
    _print_grouped_histograms("Container terminated reasons per container", terminated)
    _print_grouped_histograms("Container waiting reasons per container", waiting)
    _print_histogram("Pod condition failures, status=False", false_conditions)

    if options.details:
        print_failure_report(build_failure_report(store.plrs.values()))
    return 0


def cmd_errors(args: argparse.Namespace) -> int:
    """CLI entry for 'errors'."""
    store = CacheStore(Path(args.cache)).load(labels=parse_label_specs(args.label))
    return run_errors(store, ErrorsOptions(details=args.details))
