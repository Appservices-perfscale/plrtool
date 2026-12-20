# plrtool

PipelineRun toolkit is a CLI tool for downloading Tekton PipelineRuns
(& it's TaskRuns and it's pods and it's container logs), waiting for it to
finish and exploring their duration and errors.

## Install

Requires Python >= 3.12 and [uv](https://docs.astral.sh/uv/).

```bash
uv sync                 # create venv + install deps (from uv.lock)
make bootstrap          # dev tools + pre-commit hooks (first time)
```

## Usage

Commands come in three groups: `download`, `wait` and `delete` operate on the
live cluster (and may populate the cache); `timing`, `errors` and `count`
analyze the cache; `normalize` is a utility for diffing manifests.

```bash
uv run plrtool download --namespace NS --plr NAME --cache DIR
uv run plrtool download --csv targets.csv --cache DIR --details-if-failed
uv run plrtool download --namespace NS --plr-since 2026-08-01 --plr-until 2026-08-02 --cache DIR
uv run plrtool download --namespace NS --selector app=load-test --cache DIR
uv run plrtool wait     --namespace NS --selector app=load-test --expect-count 42 --dump-completed
uv run plrtool wait     --csv targets.csv --timeout 100m --dump-completed
uv run plrtool delete   --csv targets.csv --timeout 1m
uv run plrtool timing   --cache DIR --label 'pipelines.appstudio.openshift.io/type=build' --gantt-chart chart.png --summary stats.json
uv run plrtool timing   --cache DIR --created-at-histogram created.png --started-at-histogram starts.png --completed-at-histogram completed.png --duration-histogram durations.png --histogram-buckets 50
uv run plrtool errors   --cache DIR
uv run plrtool errors   --cache DIR --details
uv run plrtool errors   --cache DIR --label 'pipelines.appstudio.openshift.io/type=managed'
uv run plrtool count   --cache DIR --outcome succeeded
uv run plrtool count   --namespace NS --selector 'app=load-test' --outcome succeeded
uv run plrtool normalize plr.yaml [--params-only]
```

Diff two PLRs after stripping run-specific noise:

```bash
diff -u <(plrtool normalize aaa.yaml) <(plrtool normalize bbb.yaml)
```

`normalize` drops `status` and volatile metadata (UID, resource version,
creation timestamp, managed fields, owner references, kubectl last-applied
annotation), sorts map keys and lists of named objects. `--params-only` prints
just `spec.params`. Input can be YAML or JSON.

### Logging levels

Default stderr shows WARNING and above (data gaps and failures). `--verbose`
adds INFO progress (one `[done/total]` line per PLR, phase summaries);
`--debug` adds per-API-call chatter (every fetch, cache hit, list page).
The log file (`~/.local/share/plrtool/plrtool.log`) always records DEBUG.
See the convention in `src/plrtool/log.py`.

### Time-range download

`--plr-since`/`--plr-until` (with `--namespace`) select every PipelineRun
created strictly inside the given time range, in ISO format (date-only
allowed, then midnight UTC):

```bash
uv run plrtool download --namespace NS --plr-since 2026-08-01T00:00:00Z \
    --plr-until 2026-08-02T00:00:00Z --cache DIR --details-if-failed
```

Both bounds are optional (open-ended). PLRs are discovered by listing from
the live cluster and KubeArchive (KubeArchive filters server-side, results
are unioned and deduplicated), so both still-running and already-archived
PLRs are found. Combinable with `--plr` and `--csv` (union).

### Label-selector download

`--selector` (with `--namespace`) selects every PipelineRun matching a
Kubernetes label selector, applied server-side on the live cluster and
KubeArchive:

```bash
uv run plrtool download --namespace NS --selector 'app=load-test,tier!=canary' --cache DIR
```

Like the time-range selector, results are unioned and deduplicated with
the other selectors (`--plr`, `--csv`, `--plr-since`/`--plr-until`).

### Waiting for a whole batch

`wait`, `download` and `count` retry selector discovery until the **first**
PLR matches.  When a batch trickles in (e.g. one test PLR per Snapshot,
spread over minutes in a 100-namespace run), `--expect-count N` makes
discovery keep polling until at least N PLRs match, then processes all of
them:

```bash
uv run plrtool wait --namespace NS --selector 'app=load-test' --expect-count 42 --dump-completed
```

`--expect-count 0` (the default) keeps the first-match-wins behavior.
Polling is bounded by `--discovery-timeout`; if it hits with fewer than N
matches, plrtool warns and continues with the PLRs found so far (with zero
matches it still fails).

### Label-filtered offline analysis

`timing` and `errors` accept `--label KEY=VALUE` (repeatable, all pairs must
match) to analyze only the cached PipelineRuns whose `metadata.labels`
contain the given key=value pair - handy when one cache mixes PLR types:

```bash
uv run plrtool timing --cache DIR --label 'pipelines.appstudio.openshift.io/type=build' --summary build-stats.json
uv run plrtool errors --cache DIR --label 'pipelines.appstudio.openshift.io/type=managed'
```

Matching PLRs keep their TaskRuns and Pods; everything else is skipped.

### Counting PipelineRuns

`count` prints a single integer to stdout (all logging goes to stderr/the
log file), so scripts can use it directly without `yq`:

```bash
uv run plrtool count --cache DIR --outcome succeeded
uv run plrtool count --namespace NS --selector 'app=load-test' --outcome all
```

Outcomes: `succeeded` (Succeeded=True condition), `failed` (Succeeded=False),
`running` (started, not completed), `pending` (not started yet) and `all`
(total, the default). Without selector flags it counts the cache; with
`--namespace`/`--plr`, `--csv`, `--plr-since`/`--plr-until` or `--selector` it
resolves live-cluster targets (live cluster + KubeArchive) exactly like
`download`/`wait`, including the retrying selector discovery (`--expect-count`
to wait for a whole batch). `all` needs no per-PLR fetches; other outcomes
fetch each manifest to classify it.

### Subcommands

Live cluster (talk to the cluster and KubeArchive, may populate the cache):

| command    | does                                                            |
------------|-------------------------------------------------------------------|
| `download` | fetch PLR manifests (+ TaskRun/Pod/container logs) into a cache   |
| `wait`     | poll PLRs until `status.completionTime` is set (canary first)     |
| `delete`   | delete PLRs and wait for them to be gone (timeout per PLR)       |

Cache only (offline analysis, no cluster access):

| command    | does                                                              |
|------------|-------------------------------------------------------------------|
| `timing`   | aggregate timing stats of cached *succeeded* PLRs (cache only)    |
| `errors`   | histogram conditions/reasons + classify failures (cache only)     |
| `count`    | print how many PLRs match an outcome (cache or live cluster)      |

Utility:

| command    | does                                                              |
|------------|-------------------------------------------------------------------|
| `normalize`| print PLR manifest with run-specific noise removed (for diffing)  |

## Cache layout

`--cache DIR` (default `$PLR_CACHE_DIR` or `./collected-data`) holds one JSON
file per fetched object plus one log file per container:

```
collected-pipelinerun-NAME.json
collected-taskrun-NAME.json
collected-pod-NAME.json
pod-POD-CONTAINER.log
```

`managedFields` are stripped on dump.
YAML cache files with `{items:[...]}` are still read (and re-dumped as JSON).
`timing`/`errors` are offline: they only read what is already in the cache.

## Development

```bash
make test        # full pytest suite
make check-all   # all pre-commit checks (ruff, format, mypy, bandit, gitleaks, ...)
make typecheck   # static type checking (mypy)
make audit       # dependency vulnerability check (uv/OSV)
```

## Project layout

```
src/plrtool/          Python package (src layout)
  cli.py              argparse wiring + entry point
  download.py         download + wait subcommands
  timing.py           timing analysis
  errors.py           failure analysis
  normalize.py        manifest normalization for diffing
  cluster.py          Kubernetes / KubeArchive access
  cache.py            on-disk JSON cache + in-memory records
  records.py          manifest -> record dataclasses
  graph.py            Run Graph assembly seam (PLR -> TaskRun -> Pod)
  targets.py          target selectors (--namespace/--plr, --csv, --selector)
  options.py          subcommand option dataclasses
  utils.py            pure helpers (time, stats, normalization)
  constants.py        shared defaults + ANSI colors
  log.py / exceptions.py
tests/                pytest suite (unit, no cluster needed)
```
