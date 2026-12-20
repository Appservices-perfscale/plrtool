"""argparse wiring + process entry point (``main``)."""

from __future__ import annotations

import argparse
import os
import sys

from .kubearchive import DEFAULT_KA_CONF, DEFAULT_KA_CONF_ENV
from .constants import (
    DEFAULT_CACHE,
    DEFAULT_CACHE_ENV,
    DEFAULT_CONCURRENCY,
    DEFAULT_DELETE_TIMEOUT,
    DEFAULT_DISCOVERY_TIMEOUT,
    DEFAULT_HISTOGRAM_BUCKETS,
    DEFAULT_LOG_FILE,
    DEFAULT_TIMEOUT,
)
from .count import OUTCOMES, cmd_count
from .download import cmd_delete, cmd_download, cmd_wait
from .errors import cmd_errors
from .log import setup_logging
from .normalize import cmd_normalize
from .targets import add_selector_args
from .timing import cmd_timing

__all__ = [
    "add_cache_arg",
    "add_concurrency_arg",
    "add_discovery_timeout_arg",
    "add_expect_count_arg",
    "add_label_filter_arg",
    "add_timing_output_args",
    "build_arg_parser",
    "main",
]
# ---------------------------------------------------------------------------
# 11. CLI
# ---------------------------------------------------------------------------


def add_cache_arg(parser: argparse.ArgumentParser) -> None:
    """Add the shared --cache flag."""
    parser.add_argument(
        "--cache",
        default=os.environ.get(DEFAULT_CACHE_ENV, DEFAULT_CACHE),
        help=f"cache directory (default: ${DEFAULT_CACHE_ENV} or {DEFAULT_CACHE})",
    )


def add_concurrency_arg(parser: argparse.ArgumentParser) -> None:
    """Add the shared --concurrency flag (single default)."""
    parser.add_argument(
        "--concurrency",
        type=int,
        default=DEFAULT_CONCURRENCY,
        help=f"number of parallel PLRs to process (default: {DEFAULT_CONCURRENCY})",
    )


def add_discovery_timeout_arg(parser: argparse.ArgumentParser) -> None:
    """Add the shared --discovery-timeout flag for selector-based subcommands."""
    parser.add_argument(
        "--discovery-timeout",
        default=DEFAULT_DISCOVERY_TIMEOUT,
        help=(
            "how long to retry selector discovery while no PLRs match yet "
            f"(default: {DEFAULT_DISCOVERY_TIMEOUT})"
        ),
    )


def add_expect_count_arg(parser: argparse.ArgumentParser) -> None:
    """Add the shared --expect-count flag for selector-based subcommands."""
    parser.add_argument(
        "--expect-count",
        type=int,
        default=0,
        metavar="N",
        help=(
            "keep polling selector discovery until at least N PLRs match, then "
            "process all of them (requires --selector or --plr-since; default 0 "
            "= first match wins; on --discovery-timeout with fewer than N, warns "
            "and continues with the ones found)"
        ),
    )


def add_label_filter_arg(parser: argparse.ArgumentParser) -> None:
    """Add the shared --label flag (client-side key=value cache filter)."""
    parser.add_argument(
        "--label",
        metavar="KEY=VALUE",
        action="append",
        help=(
            "only load cached PipelineRuns whose metadata.labels contain this "
            "key=value pair (repeatable, all must match)"
        ),
    )


def add_timing_output_args(parser: argparse.ArgumentParser) -> None:
    """Add the timing output flags (used by the timing subcommand only)."""
    parser.add_argument(
        "--gantt-chart",
        metavar="PATH",
        help="render a Gantt chart to this PNG file (only when requested)",
    )
    parser.add_argument(
        "--gantt-no-taskruns",
        action="store_true",
        help="omit TaskRun bars from the Gantt chart",
    )
    parser.add_argument(
        "--gantt-no-steps",
        action="store_true",
        help="omit step bars from the Gantt chart",
    )
    parser.add_argument(
        "--summary",
        metavar="FILE",
        help="write aggregate timing stats as JSON to this file (only when requested)",
    )
    parser.add_argument(
        "--details", action="store_true", help="print per-PipelineRun timing detail lines"
    )
    parser.add_argument(
        "--details-json",
        metavar="FILE",
        help=(
            "write per-PipelineRun timing details as JSON to this file "
            "(implies --details data, no printing needed)"
        ),
    )
    for flag, help_text in (
        ("--created-at-histogram", "render a histogram of PLR creation times (all cached PLRs)"),
        ("--started-at-histogram", "render a histogram of PLR start times (all cached PLRs)"),
        (
            "--completed-at-histogram",
            "render a histogram of PLR completion times (all cached PLRs)",
        ),
    ):
        parser.add_argument(flag, metavar="PATH", help=help_text + " to this PNG file")
    parser.add_argument(
        "--duration-histogram",
        metavar="PATH",
        help=(
            "render a histogram of succeeded PLR durations "
            "(startTime to completionTime) to this PNG file"
        ),
    )
    parser.add_argument(
        "--duration-over-time",
        metavar="PATH",
        help=(
            "render average succeeded PLR duration over completion time "
            "(100 completion-time buckets) to this PNG file"
        ),
    )
    parser.add_argument(
        "--concurrency-over-time",
        metavar="PATH",
        help=(
            "render number of concurrently running succeeded PLRs "
            "(startTime to completionTime) over time (100 buckets spanning "
            "earliest creation to latest completion) to this PNG file"
        ),
    )
    parser.add_argument(
        "--histogram-buckets",
        type=int,
        default=DEFAULT_HISTOGRAM_BUCKETS,
        help=f"number of buckets in the histograms (default: {DEFAULT_HISTOGRAM_BUCKETS})",
    )


def build_arg_parser() -> argparse.ArgumentParser:
    """Build the full argparse interface."""
    parser = argparse.ArgumentParser(
        prog="plrtool",
        description="PipelineRun toolkit for kube-shard load tests.",
    )
    parser.add_argument("-d", "--debug", action="store_true", help="debug level to stderr is DEBUG")
    parser.add_argument(
        "-v", "--verbose", action="store_true", help="debug level to stderr is INFO"
    )
    parser.add_argument(
        "--log-file", default=DEFAULT_LOG_FILE, help=f"log file (default: {DEFAULT_LOG_FILE})"
    )
    subparsers = parser.add_subparsers(dest="subcommand", required=True)

    download = subparsers.add_parser(
        "download", help="fetch PLR manifests (+details) into the cache"
    )
    add_selector_args(download)
    add_discovery_timeout_arg(download)
    add_expect_count_arg(download)
    add_cache_arg(download)
    add_concurrency_arg(download)
    download.add_argument(
        "--also-incomplete", action="store_true", help="cache PLR even if not completed"
    )
    details = download.add_mutually_exclusive_group()
    details.add_argument(
        "--details-if-failed",
        action="store_true",
        help="fetch TR/pod/logs for failed, finished PLRs",
    )
    details.add_argument(
        "--details-included", action="store_true", help="fetch TR/pod/logs for every PLR"
    )
    download.add_argument(
        "--no-logs", action="store_true", help="fetch TR/pod manifests but skip container logs"
    )
    download.add_argument(
        "--ka-context", default=None, help="kubeconfig context pointing at KubeArchive"
    )
    download.add_argument(
        "--ka-conf",
        default=None,
        metavar="FILE",
        help=(
            "kubectl-ka.conf mapping cluster -> KubeArchive host "
            f"(default: ${DEFAULT_KA_CONF_ENV} or {DEFAULT_KA_CONF})"
        ),
    )

    wait = subparsers.add_parser("wait", help="wait for PLR(s) to complete")
    add_selector_args(wait)
    add_discovery_timeout_arg(wait)
    add_expect_count_arg(wait)
    add_cache_arg(wait)
    add_concurrency_arg(wait)
    wait.add_argument(
        "--timeout", default=DEFAULT_TIMEOUT, help=f"per-PLR timeout (default: {DEFAULT_TIMEOUT})"
    )
    wait.add_argument(
        "--dump-completed", action="store_true", help="dump completed PLR manifests into the cache"
    )

    timing = subparsers.add_parser(
        "timing", help="analyze cached succeeded PLR timings (cache only)"
    )
    add_cache_arg(timing)
    add_label_filter_arg(timing)
    timing.add_argument(
        "--plr",
        metavar="PLR_NAME",
        help=(
            "restrict the analysis to a single PipelineRun by name; the PLR "
            "must already be in the cache"
        ),
    )
    add_timing_output_args(timing)

    errors = subparsers.add_parser(
        "errors", help="histogram + classify failures in the cache (cache only)"
    )
    add_cache_arg(errors)
    add_label_filter_arg(errors)
    errors.add_argument(
        "--details", action="store_true", help="print per-PipelineRun failure detail lines"
    )

    count = subparsers.add_parser(
        "count",
        help="count PLRs by outcome and print a single integer",
        description=(
            "Count PLRs matching an outcome and print a single integer. "
            "Hybrid input: with no selector flags it counts the cache; with "
            "--namespace/--plr, --csv, --plr-since/--plr-until or --selector "
            "it resolves live-cluster targets (live cluster + KubeArchive) "
            "exactly like download/wait, including the retrying discovery "
            "(--discovery-timeout, --expect-count). 'all' needs no per-PLR "
            "fetches; other outcomes fetch each manifest to classify it."
        ),
    )
    add_cache_arg(count)
    add_selector_args(count)
    add_discovery_timeout_arg(count)
    add_expect_count_arg(count)
    count.add_argument(
        "--outcome",
        choices=OUTCOMES,
        default="all",
        help=(
            "which PLRs to count: succeeded (Succeeded=True), failed "
            "(Succeeded=False), running, pending, or all (default: all)"
        ),
    )
    count.add_argument(
        "--ka-context", default=None, help="kubeconfig context pointing at KubeArchive"
    )
    count.add_argument(
        "--ka-conf",
        default=None,
        metavar="FILE",
        help=(
            "kubectl-ka.conf mapping cluster -> KubeArchive host "
            f"(default: ${DEFAULT_KA_CONF_ENV} or {DEFAULT_KA_CONF})"
        ),
    )

    normalize = subparsers.add_parser(
        "normalize", help="normalize a PLR manifest for diffing (reads YAML or JSON)"
    )
    normalize.add_argument("file", metavar="FILE", help="PipelineRun manifest to normalize")
    normalize.add_argument("--params-only", action="store_true", help="print only spec.params")

    delete = subparsers.add_parser("delete", help="delete PLR(s) and wait for them to be gone")
    add_selector_args(delete)
    add_concurrency_arg(delete)
    delete.add_argument(
        "--timeout",
        default=DEFAULT_DELETE_TIMEOUT,
        help=f"per-PLR timeout waiting for deletion (default: {DEFAULT_DELETE_TIMEOUT})",
    )

    return parser


COMMANDS = {
    "download": cmd_download,
    "wait": cmd_wait,
    "timing": cmd_timing,
    "errors": cmd_errors,
    "count": cmd_count,
    "normalize": cmd_normalize,
    "delete": cmd_delete,
}


def main(argv: list[str] | None = None) -> int:
    """Entry point: parse args, set up logging, dispatch to a subcommand."""
    args = build_arg_parser().parse_args(argv)
    logger = setup_logging(args.log_file, verbose=args.verbose, debug=args.debug)
    # Run marker for the appended log file; argparse namespace holds no secrets
    # (paths, flags, selectors, context names, timeouts only).
    logger.info("plrtool started: subcommand=%s args=%s", args.subcommand, vars(args))
    command = COMMANDS[args.subcommand]
    return command(args)


if __name__ == "__main__":
    sys.exit(main())
