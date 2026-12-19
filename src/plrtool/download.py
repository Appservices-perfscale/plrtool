"""download + wait subcommands: collection, retry, and the shared cache path.

``wait --dump-completed`` dumps each manifest the moment wait sees it
complete, so no second pass over the targets is needed.
"""

from __future__ import annotations

import argparse
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

from .cache import CacheStore
from .cluster import Cluster
from .errors import run_errors
from .exceptions import ClusterError
from .graph import link_plr_taskruns
from .log import logger
from .options import DeleteOptions, DownloadOptions, TimingOptions, WaitOptions
from .records import PLRRecord, parse_plr
from .targets import Target, resolve_targets, resolve_targets_with_retry
from .timing import run_timing
from .utils import parse_duration

__all__ = [
    "cmd_delete",
    "cmd_download",
    "cmd_wait",
    "collect_one",
    "collect_plr_manifest",
    "run_delete",
    "run_download",
    "run_wait",
]
# ---------------------------------------------------------------------------
# 7. download + wait operations
# ---------------------------------------------------------------------------


def collect_plr_manifest(
    store: CacheStore,
    cluster: Cluster,
    target: Target,
    also_incomplete: bool = False,
) -> tuple[str, PLRRecord | None]:
    """Fetch and cache one PLR manifest.

    Cached files win (fetch-or-cached.sh semantics): when the PLR is already in
    the cache it is used without touching the cluster.  Returns ("dumped",
    record) when the PLR was cached, ("missing", None) when it does not exist
    anywhere, or ("incomplete", None) when it is still running and
    --also-incomplete was not set.  Raises ClusterError on API problems.
    """
    raw = store.read_cached_object("pipelinerun", target.plr)
    if raw is None:
        raw = cluster.get_object("pipelinerun", target.namespace, target.plr)
        if raw is not None:
            logger.debug("fetched PipelineRun %s/%s", target.namespace, target.plr)
    else:
        logger.debug("using cached PipelineRun %s/%s", target.namespace, target.plr)
    if raw is None:
        logger.warning(
            "%s/%s: PipelineRun not found in cache, cluster or KubeArchive",
            target.namespace,
            target.plr,
        )
        return "missing", None
    parsed = parse_plr(raw, target.namespace)
    if parsed.succeeded_status not in ("True", "False") and not also_incomplete:
        logger.debug(
            "%s/%s: cached copy still running; use --also-incomplete to cache it anyway",
            target.namespace,
            target.plr,
        )
        return "incomplete", None
    record = store.add_plr(raw, target.namespace)
    return "dumped", record


def _fetch_details(
    store: CacheStore, cluster: Cluster, plr: PLRRecord, target: Target, no_logs: bool = False
) -> int:
    """Fetch TaskRuns, Pods and (unless ``no_logs``) container logs for a PLR.

    Already-cached TaskRun/Pod/log files are reused instead of re-fetching
    (same cached-wins policy as collect_plr_manifest).  The PLR -> TaskRun ->
    Pod graph is assembled through the shared ``link_plr_taskruns`` seam - the
    same one the offline ``CacheStore.load()`` uses - so the in-memory picture
    of a cache cannot drift from a later offline load of the same directory.

    Returns the number of container logs that could not be retrieved (pod no
    longer on the live cluster, or no container names in the TaskRun status).
    Logs are best-effort by design, but a silent gap hides real data loss, so
    the caller reports the count.  With ``no_logs`` the log loop is skipped
    entirely and this is always 0.
    """
    missing_logs = 0
    for tr_name in plr.tr_refs:
        raw_tr = store.read_cached_object("taskrun", tr_name)
        if raw_tr is None:
            raw_tr = cluster.get_object("taskrun", target.namespace, tr_name)
            if raw_tr is not None:
                logger.debug("fetched TaskRun %s/%s", target.namespace, tr_name)
        else:
            logger.debug("using cached TaskRun %s/%s", target.namespace, tr_name)
        if raw_tr is None:
            logger.warning("TaskRun %s/%s not found; skipping", target.namespace, tr_name)
            continue
        tr = store.add_taskrun(raw_tr, target.namespace)
        pod_name = tr.pod_name
        if not pod_name:
            continue
        raw_pod = store.read_cached_object("pod", pod_name)
        if raw_pod is None:
            raw_pod = cluster.get_object("pod", target.namespace, pod_name)
            if raw_pod is not None:
                logger.debug("fetched Pod %s/%s", target.namespace, pod_name)
        else:
            logger.debug("using cached Pod %s/%s", target.namespace, pod_name)
        if raw_pod is None:
            logger.warning("Pod %s/%s not found; skipping", target.namespace, pod_name)
        else:
            store.add_pod(raw_pod, target.namespace)
        if no_logs:
            continue
        containers = tr.log_containers
        if not containers:
            logger.warning(
                "TaskRun %s/%s: no container names in status, cannot fetch logs for pod %s",
                target.namespace,
                tr_name,
                pod_name,
            )
            missing_logs += 1
            continue
        for container in containers:
            text = store.read_cached_log(pod_name, container)
            if text is None:
                text = cluster.get_logs(target.namespace, pod_name, container)
            if text is not None:
                store.add_log(pod_name, container, text)
            else:
                logger.debug(
                    "no logs for %s/%s %s; log will be missing",
                    target.namespace,
                    pod_name,
                    container,
                )
                missing_logs += 1
    link_plr_taskruns(plr, store.taskruns, store.pods)
    return missing_logs


def collect_one(
    store: CacheStore, cluster: Cluster, options: DownloadOptions, target: Target
) -> bool:
    """Collect one PLR (and optionally its details). True on success.

    Not-found PLRs return False (counted as failures at the end); cluster-level
    errors propagate so the caller can retry.
    """
    result, record = collect_plr_manifest(
        store, cluster, target, also_incomplete=options.also_incomplete
    )
    if result == "missing":
        # collect_plr_manifest already logged the detailed warning.
        return False
    if result == "incomplete":
        logger.info(
            "%s/%s: still running, skipped (use --also-incomplete to cache it anyway)",
            target.namespace,
            target.plr,
        )
        return True
    assert record is not None
    if options.details_included or (
        options.details_if_failed and record.succeeded_status == "False"
    ):
        missing_logs = _fetch_details(store, cluster, record, target, no_logs=options.no_logs)
        if missing_logs:
            logger.warning(
                "%s/%s: %d container log(s) not downloaded (pods may no longer be on "
                "the cluster; logs only exist on the live cluster, not in KubeArchive)",
                target.namespace,
                target.plr,
                missing_logs,
            )
    return True


def _collect_with_retry(
    store: CacheStore, cluster: Cluster, options: DownloadOptions, target: Target
) -> bool:
    """collect_one with the retry-until-success policy from collect-plrs.sh."""
    last_error: Exception | None = None
    for attempt in range(1, options.retries + 1):
        try:
            return collect_one(store, cluster, options, target)
        except ClusterError as exc:
            last_error = exc
            logger.warning(
                "attempt %d/%d failed for %s/%s: %s",
                attempt,
                options.retries,
                target.namespace,
                target.plr,
                exc,
            )
            if attempt < options.retries:
                time.sleep(options.retry_sleep)
    assert last_error is not None
    raise last_error


def run_download(
    store: CacheStore, cluster: Cluster, options: DownloadOptions, targets: list[Target]
) -> int:
    """Run the whole download subcommand. Returns process exit code."""
    failed = 0
    done = 0
    with ThreadPoolExecutor(max_workers=options.concurrency) as pool:
        futures = {
            pool.submit(_collect_with_retry, store, cluster, options, target): target
            for target in targets
        }
        for future in as_completed(futures):
            target = futures[future]
            done += 1
            try:
                ok = future.result()
                if not ok:
                    failed += 1
                logger.info(
                    "[%d/%d] %s/%s: %s",
                    done,
                    len(targets),
                    target.namespace,
                    target.plr,
                    "failed" if not ok else "collected",
                )
            except Exception as exc:  # noqa: BLE001
                logger.error("%s/%s: collection failed: %s", target.namespace, target.plr, exc)
                failed += 1
    logger.info("download: %d/%d PLRs collected", len(targets) - failed, len(targets))
    return 1 if failed else 0


def cmd_download(args: argparse.Namespace) -> int:
    """CLI entry for 'download'."""
    options = DownloadOptions(
        cache_dir=Path(args.cache),
        concurrency=args.concurrency,
        also_incomplete=args.also_incomplete,
        details_if_failed=args.details_if_failed,
        details_included=args.details_included,
        no_logs=args.no_logs,
        with_timing=(
            TimingOptions(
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
                histogram_buckets=args.histogram_buckets,
            )
            if args.with_timing
            else None
        ),
        with_errors=args.with_errors,
        ka_context=args.ka_context,
        ka_conf=args.ka_conf,
    )
    cluster = Cluster(ka_context=options.ka_context, ka_conf=options.ka_conf)
    targets = resolve_targets_with_retry(
        args, cluster, parse_duration(args.discovery_timeout), expect_count=args.expect_count
    )
    store = CacheStore(options.cache_dir)
    exit_code = run_download(store, cluster, options, targets)
    if options.with_timing:
        run_timing(store, options.with_timing)
    if options.with_errors:
        run_errors(store)
    return exit_code


def run_wait(cluster: Cluster, options: WaitOptions, targets: list[Target]) -> int:
    """Run the whole wait subcommand. Returns process exit code."""
    if not targets:
        return 0
    failed = 0
    store = CacheStore(options.cache_dir) if options.dump_completed else None
    # Canary first (original behavior): a broken cluster fails fast on one PLR.
    canary = targets[-1]
    logger.info(
        "waiting for canary %s/%s (timeout %.0fs)", canary.namespace, canary.plr, options.timeout
    )
    if not _wait_one(cluster, canary, options, store):
        return 1
    logger.info("canary %s/%s completed", canary.namespace, canary.plr)
    rest = targets[:-1]
    with ThreadPoolExecutor(max_workers=options.concurrency) as pool:
        futures = {pool.submit(_wait_one, cluster, t, options, store): t for t in rest}
        for future in as_completed(futures):
            if not future.result():
                failed += 1
    print(f"wait: {len(targets)} PLRs, {len(targets) - failed} completed")
    return 1 if failed else 0


def _wait_one(
    cluster: Cluster, target: Target, options: WaitOptions, store: CacheStore | None = None
) -> bool:
    """Wait for one PLR to complete; on timeout optionally delete it.

    Returns True when the PLR completed before the timeout.  When ``store`` is
    given the completed manifest is dumped to the cache right away, so
    ``--dump-completed`` needs no second pass over the targets.  On timeout the
    failure is logged and, when ``delete_on_timeout`` is set, the PLR is
    deleted from the live cluster (best-effort, deletion failures only warn).
    A dump failure only warns and does not fail the wait.
    """
    obj = cluster.wait_completed(target.namespace, target.plr, options.timeout)
    if obj is not None:
        if store is not None:
            try:
                store.add_plr(obj, target.namespace)
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "%s/%s: could not dump completed PLR: %s",
                    target.namespace,
                    target.plr,
                    exc,
                )
        return True
    logger.error(
        "%s/%s did not complete within %.0fs",
        target.namespace,
        target.plr,
        options.timeout,
    )
    if options.delete_on_timeout and not cluster.delete_pipelinerun(target.namespace, target.plr):
        logger.warning(
            "%s/%s: --delete-on-timeout set but delete failed",
            target.namespace,
            target.plr,
        )
    return False


def cmd_wait(args: argparse.Namespace) -> int:
    """CLI entry for 'wait'."""
    options = WaitOptions(
        cache_dir=Path(args.cache),
        concurrency=args.concurrency,
        timeout=parse_duration(args.timeout),
        dump_completed=args.dump_completed,
        delete_on_timeout=args.delete_on_timeout,
    )
    cluster = Cluster()
    targets = resolve_targets_with_retry(
        args, cluster, parse_duration(args.discovery_timeout), expect_count=args.expect_count
    )
    return run_wait(cluster, options, targets)


def _delete_one(cluster: Cluster, target: Target, timeout: float) -> bool:
    """Delete one PLR and wait for it to actually disappear. True on success.

    A DELETE request alone is not enough: with stuck finalizers the object
    lingers forever, so this waits up to ``timeout`` seconds for the live
    cluster to report it gone.  Errors are logged by the caller.
    """
    if not cluster.delete_pipelinerun(target.namespace, target.plr):
        logger.error("%s/%s: delete request failed", target.namespace, target.plr)
        return False
    if cluster.wait_deleted(target.namespace, target.plr, timeout):
        return True
    logger.error(
        "%s/%s: did not finish deleting within %.0fs",
        target.namespace,
        target.plr,
        timeout,
    )
    return False


def run_delete(cluster: Cluster, options: DeleteOptions, targets: list[Target]) -> int:
    """Run the whole delete subcommand. Returns process exit code."""
    if not targets:
        return 0
    failed = 0
    with ThreadPoolExecutor(max_workers=options.concurrency) as pool:
        futures = {pool.submit(_delete_one, cluster, t, options.timeout): t for t in targets}
        for future in as_completed(futures):
            target = futures[future]
            try:
                if not future.result():
                    failed += 1
            except Exception as exc:  # noqa: BLE001
                logger.error("%s/%s: delete failed: %s", target.namespace, target.plr, exc)
                failed += 1
    print(f"delete: {len(targets)} PLRs, {len(targets) - failed} deleted")
    return 1 if failed else 0


def cmd_delete(args: argparse.Namespace) -> int:
    """CLI entry for 'delete'."""
    options = DeleteOptions(
        concurrency=args.concurrency,
        timeout=parse_duration(args.timeout),
    )
    cluster = Cluster()
    targets = resolve_targets(args, cluster)
    return run_delete(cluster, options, targets)
