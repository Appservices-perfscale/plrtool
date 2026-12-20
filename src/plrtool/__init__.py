"""plrtool - PipelineRun toolkit for kube-shard load tests.

Package (src layout) split from the original single-file script along its
existing internal section boundaries; the public surface below keeps the
``import plrtool; plrtool.<name>`` API identical.

Subcommands (see ``plrtool.cli`` / ``plrtool download --help``):

Live cluster (read/write the cluster, may populate the cache):

  download --cache DIR (--namespace NS --plr NAME | --csv FILE |
                     --namespace NS --plr-since ISO [--plr-until ISO] |
                     --namespace NS --selector SELECTOR)
           [--concurrency N] [--also-incomplete]
           [--details-if-failed | --details-included] [--no-logs]
           [--ka-context NAME] [--ka-conf FILE]
  wait     --cache DIR (--namespace NS --plr NAME | --csv FILE)
           [--concurrency N] [--timeout 100m] [--dump-completed]
  delete   (--namespace NS --plr NAME | --csv FILE)
           [--concurrency N] [--timeout 1m]

Cache only (offline analysis, no cluster access):

  timing   --cache DIR [--label KEY=VALUE] [--gantt-chart PATH [--gantt-no-taskruns]
           [--gantt-no-steps]] [--summary FILE] [--plr PLR_NAME]
  errors   --cache DIR [--label KEY=VALUE] [--details]
  count    --cache DIR [--outcome succeeded|failed|running|pending|all]
            (or live targets: --namespace NS with --plr/--csv/--plr-since/
            --plr-until/--selector) - prints a single integer

Utility:

  normalize FILE [--params-only]

Concurrency, cache path and log verbosity all have sensible defaults.
"""

__version__ = "0.1.0"

from .cache import CacheStore, strip_managed_fields
from .cli import build_arg_parser, main
from .cluster import KIND_API, Cluster
from .kubearchive import (
    DEFAULT_KA_CONF,
    DEFAULT_KA_CONF_ENV,
    ka_host_for_cluster,
    load_ka_conf,
)
from .constants import (
    BLUE,
    DEFAULT_CACHE,
    DEFAULT_CACHE_ENV,
    DEFAULT_CONCURRENCY,
    DEFAULT_DELETE_TIMEOUT,
    DEFAULT_DISCOVERY_TIMEOUT,
    DEFAULT_LOG_DIR,
    DEFAULT_LOG_DIR_ENV,
    DEFAULT_LOG_FILE,
    DEFAULT_TIMEOUT,
    LOG_FILENAME,
    MISSING,
    POLL_INTERVAL,
    RED,
    RESET,
    RETRIES,
    RETRY_SLEEP,
    TD_FMT,
    YELLOW,
)
from .count import (
    OUTCOMES,
    classify_outcome,
    cmd_count,
    count_outcome,
    run_count_cache,
    run_count_live,
)
from .download import (
    cmd_delete,
    cmd_download,
    cmd_wait,
    collect_one,
    collect_plr_manifest,
    run_delete,
    run_download,
    run_wait,
)
from .errors import (
    classify_failures,
    cmd_errors,
    collect_plr_conditions,
    collect_pod_data,
    collect_taskrun_conditions,
    run_errors,
)
from .exceptions import ClusterError, NoTargetsFound, PlrtoolError
from .graph import link_plr_taskruns, link_run_graph
from .labelfilter import matches_labels, parse_label_specs
from .normalize import cmd_normalize, load_manifest, normalize_plr
from .options import DeleteOptions, DownloadOptions, ErrorsOptions, TimingOptions, WaitOptions
from .records import (
    ContainerStatusRecord,
    PLRRecord,
    PodRecord,
    StepRecord,
    TaskRunRecord,
    parse_plr,
    parse_pod,
    parse_taskrun,
    succeeded_condition,
)
from .targets import (
    CsvSelector,
    NamespacePlrSelector,
    Target,
    TargetSelector,
    TimeRangeSelector,
    add_selector_args,
    get_selectors,
    live_session,
    resolve_targets,
    resolve_targets_with_retry,
)
from .timing import cmd_timing, run_timing
from .utils import (
    duration_seconds,
    epoch_of,
    fmt_ts,
    normalize_message,
    parse_duration,
    parse_iso_datetime,
    parse_ts_dt,
    percentile,
)

__all__ = [
    "BLUE",
    "DEFAULT_CACHE",
    "DEFAULT_CACHE_ENV",
    "DEFAULT_CONCURRENCY",
    "DEFAULT_DELETE_TIMEOUT",
    "DEFAULT_DISCOVERY_TIMEOUT",
    "DEFAULT_KA_CONF",
    "DEFAULT_KA_CONF_ENV",
    "DEFAULT_LOG_DIR",
    "DEFAULT_LOG_DIR_ENV",
    "DEFAULT_LOG_FILE",
    "DEFAULT_TIMEOUT",
    # cluster
    "KIND_API",
    # constants
    "LOG_FILENAME",
    "MISSING",
    "OUTCOMES",
    "POLL_INTERVAL",
    "RED",
    "RESET",
    "RETRIES",
    "RETRY_SLEEP",
    "TD_FMT",
    "YELLOW",
    # cache
    "CacheStore",
    "Cluster",
    "ClusterError",
    "ContainerStatusRecord",
    "CsvSelector",
    # options
    "DeleteOptions",
    "DownloadOptions",
    "ErrorsOptions",
    "NamespacePlrSelector",
    "NoTargetsFound",
    "PLRRecord",
    # exceptions
    "PlrtoolError",
    "PodRecord",
    # records
    "StepRecord",
    # targets
    "Target",
    "TargetSelector",
    "TaskRunRecord",
    "TimeRangeSelector",
    "TimingOptions",
    "WaitOptions",
    "__version__",
    "add_selector_args",
    # cli
    "build_arg_parser",
    "classify_failures",
    "classify_outcome",
    "cmd_count",
    "cmd_delete",
    "cmd_download",
    "cmd_errors",
    "cmd_normalize",
    "cmd_timing",
    "cmd_wait",
    "collect_one",
    # errors
    "collect_plr_conditions",
    # download/wait
    "collect_plr_manifest",
    "collect_pod_data",
    "collect_taskrun_conditions",
    # count
    "count_outcome",
    "duration_seconds",
    "epoch_of",
    "fmt_ts",
    "get_selectors",
    "ka_host_for_cluster",
    "link_plr_taskruns",
    "link_run_graph",
    "live_session",
    "load_ka_conf",
    "load_manifest",
    "main",
    "matches_labels",
    "normalize_message",
    "normalize_plr",
    "parse_duration",
    "parse_iso_datetime",
    "parse_label_specs",
    "parse_plr",
    "parse_pod",
    "parse_taskrun",
    # utils
    "parse_ts_dt",
    "percentile",
    "resolve_targets",
    "resolve_targets_with_retry",
    "run_count_cache",
    "run_count_live",
    "run_delete",
    "run_download",
    "run_errors",
    # timing
    "run_timing",
    "run_wait",
    "strip_managed_fields",
    "succeeded_condition",
]
