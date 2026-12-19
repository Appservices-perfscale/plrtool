# plrtool domain glossary (CONTEXT)

Terms an architecture review should use. Kept current as refactors deepen or
rename modules.

## Domain concepts

- **PLR (PipelineRun)** — a Tekton PipelineRun; the top-level unit the tool
  downloads, waits on, and analyzes. Identified by namespace + name.
- **TaskRun (TR)** — a Tekton TaskRun created under a PLR. A PLR lists its
  child TaskRuns in `status.childReferences`.
- **Pod** — the Pod a TaskRun runs in; a TR names it via `status.podName`.
- **Run Graph** — the assembled PLR → TaskRun → Pod linkage over the in-memory
  records. Assembly lives in ONE place: the `graph.py` seam
  (`link_run_graph` / `link_plr_taskruns`), shared by the online collector and
  the offline load, so the two provenance paths cannot produce differing
  pictures of the same cache.
- **Timing Report** — the structured result of ONE walk over the Run Graph
  (`timing_report.build_timing_report`): wait times, scheduling splits,
  duration buckets and histogram values, computed once. The `timing` outputs
  (text details, JSON details/summary, charts) are thin renderers behind it.
- **Cache / Archive** — the on-disk JSON (plus legacy YAML) dump of every
  fetched object and one log file per container; the source of truth for
  offline analysis.
- **Record** — the in-memory subset (`PLRRecord` / `TaskRunRecord` /
  `PodRecord`) extracted from a raw manifest by `records.parse_*`.
- **Collection** — fetching a PLR (and optionally its details) from cluster or
  KubeArchive into the cache, cached-wins. The cached-wins policy has ONE
  home: `_fetch_or_cached` in `download.py` (PLR/TaskRun/Pod manifests;
  container logs keep their own cache/read signatures). The live-mode session
  wiring shared by `download`/`wait`/`count` (Cluster construction + retrying
  target discovery) is `live_session` in `targets.py`.
- **Target / Selector** — a single (namespace, plr) pair the tool operates on;
  selectors (`--namespace/--plr`, `--csv`) provide the targets.

## Architecture vocabulary

Uses the `/codebase-design` vocabulary: *module, interface, depth, seam,
adapter, leverage, locality.*

- **Backend** — the seam in `cluster.py` between `Cluster` and its collection
  sources: `get_one` / `list_kind` / `get_logs` over one source. Two adapters:
  `LiveBackend` (kubernetes DynamicClient; owns api-version probing and
  limit/continue paging) and `ArchiveBackend` (KubeArchive; owns
  creationTimestampAfter/Before filters and archive paging). `Cluster` only
  orchestrates candidate order (live first, KubeArchive fallback) plus
  union/partial-failure handling — no `isinstance` branches on clients.
- **KubeArchive module** — `kubearchive.py`: single home of KubeArchive
  endpoint resolution and transport. Interface: `resolve_ka_client`
  (explicit `--ka-context` → kubectl-ka.conf host → auto-detected
  kubearchive context) → client or None; implementation owns kubeconfig/
  ka.conf parsing and the discovery-free `_KubeArchiveClient` HTTP adapter.
  `Cluster` wires the resolved client into the `ArchiveBackend`.
