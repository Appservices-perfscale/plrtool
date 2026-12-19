"""count subcommand: number of PipelineRuns matching an outcome.

Cache mode (no selector flags) counts cached PLR manifests; live mode (any of
``--namespace``/``--plr``/``--csv``/``--plr-since``/``--plr-until``/
``--selector``) resolves targets exactly like ``download``/``wait`` (including
the retrying discovery, ``--expect-count N`` to wait for a whole batch) and
fetches each manifest to classify
it.  Either way a single integer is printed to stdout, so shell one-liners can
consume it directly; all logging goes to stderr/the log file.
"""

from __future__ import annotations

import argparse
from collections.abc import Iterable
from pathlib import Path

from .cache import CacheStore
from .cluster import Cluster
from .log import logger
from .records import PLRRecord, parse_plr
from .targets import Target, resolve_targets_with_retry
from .utils import parse_duration

__all__ = [
    "OUTCOMES",
    "classify_outcome",
    "cmd_count",
    "count_outcome",
    "run_count_cache",
    "run_count_live",
]
# ---------------------------------------------------------------------------
# 9a. count analysis
# ---------------------------------------------------------------------------

OUTCOMES = ("all", "succeeded", "failed", "running", "pending")


def classify_outcome(rec: PLRRecord) -> str:
    """Map one PLR record to 'succeeded', 'failed', 'running' or 'pending'.

    Based on the Succeeded condition: True -> succeeded, False -> failed.
    An unfinished PLR is 'running' once startTime is set, 'pending' before.
    """
    if rec.succeeded_status == "True":
        return "succeeded"
    if rec.succeeded_status == "False":
        return "failed"
    return "running" if rec.started is not None else "pending"


def count_outcome(records: Iterable[PLRRecord], outcome: str) -> int:
    """Count records whose outcome matches; 'all' counts every record."""
    if outcome == "all":
        return sum(1 for _ in records)
    return sum(1 for rec in records if classify_outcome(rec) == outcome)


def run_count_cache(store: CacheStore, outcome: str) -> int:
    """Cache mode: count cached PLRs matching the outcome. Returns exit code."""
    count = count_outcome(store.plrs.values(), outcome)
    logger.info("count: %d/%d cached PLR(s) with outcome '%s'", count, len(store.plrs), outcome)
    print(count)
    return 0


def run_count_live(cluster: Cluster, targets: list[Target], outcome: str) -> int:
    """Live mode: count targets' PLRs by fetching each manifest. Returns exit code.

    'all' skips the per-PLR fetches: the target count is already the answer.
    A target that cannot be fetched anywhere (deleted and not archived between
    discovery and fetch) warns and is not counted - partial data beats a
    failed count.
    """
    if outcome == "all":
        logger.info("count: %d PLR target(s) with outcome 'all'", len(targets))
        print(len(targets))
        return 0
    count = 0
    for target in targets:
        raw = cluster.get_object("pipelinerun", target.namespace, target.plr)
        if raw is None:
            logger.warning(
                "%s/%s: PipelineRun not found on the cluster or in KubeArchive; not counted",
                target.namespace,
                target.plr,
            )
            continue
        if classify_outcome(parse_plr(raw, target.namespace)) == outcome:
            count += 1
    logger.info("count: %d/%d PLR(s) with outcome '%s'", count, len(targets), outcome)
    print(count)
    return 0


def _live_mode(args: argparse.Namespace) -> bool:
    """True when any selector flag asks for live-cluster targets."""
    return any(
        getattr(args, name, None)
        for name in ("namespace", "plr", "csv", "plr_since", "plr_until", "selector")
    )


def cmd_count(args: argparse.Namespace) -> int:
    """CLI entry for 'count'."""
    if not _live_mode(args):
        store = CacheStore(Path(args.cache)).load()
        return run_count_cache(store, args.outcome)
    cluster = Cluster(ka_context=args.ka_context, ka_conf=args.ka_conf)
    targets = resolve_targets_with_retry(
        args, cluster, parse_duration(args.discovery_timeout), expect_count=args.expect_count
    )
    return run_count_live(cluster, targets, args.outcome)
