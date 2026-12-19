"""Cluster: direct Kubernetes API access (no ``oc`` subprocesses).

Kinds are fetched from the live cluster API first; when that fails the client
falls back to KubeArchive.  Each source sits behind the ``Backend`` seam
(``LiveBackend`` / ``ArchiveBackend``); ``Cluster`` only orchestrates the
candidate order and union/error policy.  KubeArchive endpoint resolution and
transport live in :mod:`plrtool.kubearchive` (``resolve_ka_client``); this
module only wires the resolved client into the ``ArchiveBackend`` adapter.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from datetime import datetime
from typing import Any, Protocol

from .constants import LIST_PAGE_SIZE, POLL_INTERVAL
from .exceptions import ClusterError
from .kubearchive import _KubeArchiveClient, resolve_ka_client
from .utils import fmt_ts, log_text, parse_ts_dt

logger = logging.getLogger("plrtool")

__all__ = [
    "KIND_API",
    "ArchiveBackend",
    "Backend",
    "Cluster",
    "LiveBackend",
]
# ---------------------------------------------------------------------------
# 5. Cluster: direct API access loaded from kubeconfig
# ---------------------------------------------------------------------------

# api_version candidates are tried in order: the live cluster and KubeArchive
# both serve tekton as v1 (KubeArchive's aggregated tekton.dev/v1 returns the
# archived object; v1beta1 404s for it), so v1 is tried first with v1beta1 as
# a fallback for older servers.  The first api_version that resolves and
# returns a hit wins.
KIND_API = {
    "pipelinerun": (("tekton.dev/v1", "tekton.dev/v1beta1"), "PipelineRun"),
    "taskrun": (("tekton.dev/v1", "tekton.dev/v1beta1"), "TaskRun"),
    "pod": (("v1",), "Pod"),
}


def _build_api_client(context: str | None) -> Any:
    """Build a Kubernetes DynamicClient from a kubeconfig context (or current)."""
    from kubernetes import client as kubernetes_client
    from kubernetes import config as kubernetes_config
    from kubernetes.dynamic import DynamicClient

    configuration = kubernetes_client.Configuration()
    try:
        kubernetes_config.load_kube_config(client_configuration=configuration, context=context)
    except Exception as exc:
        raise ClusterError(f"cannot load kubeconfig (context={context!r}): {exc}") from exc
    return DynamicClient(kubernetes_client.ApiClient(configuration))


def _to_plain_dict(obj: Any) -> dict:
    """Convert a Kubernetes client response object into a plain dict."""
    to_dict = getattr(obj, "to_dict", None)
    if callable(to_dict):
        return to_dict()
    if isinstance(obj, dict):
        return obj
    return dict(obj)


# ---------------------------------------------------------------------------
# Backends: one adapter per collection source (the Cluster seam)
# ---------------------------------------------------------------------------


def _probe_api_versions[T](client: Any, kind: str, fetch: Callable[[Any], T]) -> T:
    """Run fetch(resource) on each api_version candidate for a kind.

    KIND_API lists the api_version candidates per kind; both backends try
    them in order (tekton v1 first, v1beta1 fallback for older servers).
    Discovery failures and ApiException from fetch move on to the next
    candidate; other exceptions propagate immediately (fail-fast).  The
    last error seen is re-raised when every candidate failed.
    """
    from kubernetes.client.rest import ApiException

    api_versions, kubernetes_kind = KIND_API[kind]
    last_error: Exception | None = None
    for api_version in api_versions:
        try:
            resource = client.resources.get(api_version=api_version, kind=kubernetes_kind)
        except Exception as exc:  # noqa: BLE001 - version not in discovery
            last_error = exc
            continue
        try:
            return fetch(resource)
        except ApiException as exc:
            # Try the next api_version candidate.
            last_error = exc
    if last_error is not None:
        raise last_error
    raise ClusterError(f"no api_version available for {kind}")


def _page_all(kind: str, namespace: str, fetch_page: Callable[[str | None], dict]) -> list[dict]:
    """Follow limit/continue paging until the source stops issuing tokens.

    Pages through the collection with ``limit`` + ``continue`` so results
    beyond one page (KubeArchive defaults to 100 entries, max 1000) are not
    silently truncated.  ``fetch_page(token)`` returns one raw list
    response dict; one DEBUG line is logged per page with running totals.
    """
    items: list[dict] = []
    token: str | None = None
    page = 0
    while True:
        response = fetch_page(token)
        page_items = response.get("items") or []
        items.extend(page_items)
        token = (response.get("metadata") or {}).get("continue") or None
        page += 1
        logger.debug(
            "listing %s in %s: page %d returned %d item(s), %d total, more=%s",
            kind,
            namespace,
            page,
            len(page_items),
            len(items),
            bool(token),
        )
        if not token:
            return items


class Backend(Protocol):
    """One source of PipelineRun/TaskRun/Pod objects and pod logs.

    This is the seam between ``Cluster`` and its collection sources: a
    backend owns its transport quirks (api-version probing, paging,
    source-specific filters) behind three operations, so ``Cluster`` only
    orchestrates candidates (live first, KubeArchive fallback) without
    knowing which client sits behind each one.
    """

    label: str

    def get_one(self, kind: str, namespace: str, name: str) -> dict:
        """Fetch one object as a plain dict; not-found raises ApiException."""
        ...

    def list_kind(
        self,
        kind: str,
        namespace: str,
        since: datetime | None = None,
        until: datetime | None = None,
        label_selector: str | None = None,
    ) -> list[dict]:
        """List all objects of a kind in one namespace.

        ``since``/``until`` bound creationTimestamp (strict, either bound
        optional) and ``label_selector`` is a Kubernetes label selector
        string; each backend applies them the way its API supports.
        """
        ...

    def get_logs(self, namespace: str, pod: str, container: str) -> str:
        """Fetch one container's logs as text; not-found raises ApiException."""
        ...


class LiveBackend:
    """Backend over the live cluster API (kubernetes DynamicClient).

    Owns the DynamicClient quirks: api-version probing against discovery,
    limit/``_continue`` paging (a collection list is a ``get`` without a
    name), and the CoreV1Api log endpoint.
    """

    label = "cluster"

    def __init__(self, dyn: Any):
        """Bind a DynamicClient; pod logs go through its CoreV1Api."""
        self.dyn = dyn
        from kubernetes import client as kubernetes_client

        self.core = kubernetes_client.CoreV1Api(dyn.client)

    def get_one(self, kind: str, namespace: str, name: str) -> dict:
        """Fetch one live object as a plain dict; not-found raises ApiException."""
        return _probe_api_versions(
            self.dyn,
            kind,
            lambda resource: _to_plain_dict(self.dyn.get(resource, namespace=namespace, name=name)),
        )

    def list_kind(
        self,
        kind: str,
        namespace: str,
        since: datetime | None = None,
        until: datetime | None = None,
        label_selector: str | None = None,
    ) -> list[dict]:
        """List live objects of a kind in one namespace, following continue tokens.

        The Kubernetes API has no creationTimestamp filter, so ``since``/
        ``until`` are ignored here (callers filter client-side);
        ``label_selector`` is applied server-side.
        """

        def fetch(resource: Any) -> list[dict]:
            def fetch_page(token: str | None) -> dict:
                query: dict = {"limit": LIST_PAGE_SIZE}
                if label_selector:
                    query["label_selector"] = label_selector
                if token:
                    query["_continue"] = token
                # DynamicClient has no .list method; a GET without a name
                # lists the collection, mapping limit/_continue to the
                # standard query params.
                return _to_plain_dict(self.dyn.get(resource, namespace=namespace, **query))

            return _page_all(kind, namespace, fetch_page)

        return _probe_api_versions(self.dyn, kind, fetch)

    def get_logs(self, namespace: str, pod: str, container: str) -> str:
        """Fetch one live container's logs; not-found raises ApiException.

        Bypasses client deserialization (_preload_content=False) and decodes
        the raw body itself, so the text is identical whichever kubernetes
        client version is installed.
        """
        response = self.core.read_namespaced_pod_log(
            name=pod, namespace=namespace, container=container, _preload_content=False
        )
        return log_text(response)

    def delete_pipelinerun(self, namespace: str, name: str) -> bool:
        """Best-effort delete of a PipelineRun; True when acknowledged.

        Returns True when the delete is acknowledged or the PLR is already
        gone (404); False when every api_version candidate failed (warning
        logged).  Background propagation lets the Tekton controller
        garbage-collect the owned TaskRuns/Pods.
        """
        from kubernetes.client.rest import ApiException

        def fetch(resource: Any) -> bool:
            try:
                self.dyn.delete(
                    resource,
                    namespace=namespace,
                    name=name,
                    propagation_policy="Background",
                )
            except ApiException as exc:
                if exc.status == 404:
                    logger.debug("%s/%s: already gone", namespace, name)
                    return True
                raise
            logger.info("%s/%s: delete requested", namespace, name)
            return True

        try:
            return _probe_api_versions(self.dyn, "pipelinerun", fetch)
        except Exception as exc:  # noqa: BLE001 - best-effort delete
            logger.warning("%s/%s: delete failed: %s", namespace, name, exc)
            return False


class ArchiveBackend:
    """Backend over the KubeArchive API (read-only archive of deleted objects).

    Owns the KubeArchive quirks: server-side ``creationTimestampAfter``/
    ``Before`` filters, limit/continue paging, and the archive log endpoint.
    """

    label = "kubearchive"

    def __init__(self, client: _KubeArchiveClient):
        """Bind a KubeArchive API client."""
        self.client = client

    def get_one(self, kind: str, namespace: str, name: str) -> dict:
        """Fetch one archived object as a plain dict; not-found raises ApiException."""
        return _probe_api_versions(
            self.client,
            kind,
            lambda resource: self.client.get(resource, namespace=namespace, name=name),
        )

    def list_kind(
        self,
        kind: str,
        namespace: str,
        since: datetime | None = None,
        until: datetime | None = None,
        label_selector: str | None = None,
    ) -> list[dict]:
        """List archived objects of a kind, time filters applied server-side.

        ``since``/``until`` become the KubeArchive ``creationTimestampAfter``/
        ``Before`` query filters (callers still enforce strict bounds
        client-side); ``label_selector`` rides along as ``labelSelector``.
        """

        def fetch(resource: Any) -> list[dict]:
            def fetch_page(token: str | None) -> dict:
                query: dict = {}
                if since is not None:
                    query["creationTimestampAfter"] = fmt_ts(since)
                if until is not None:
                    query["creationTimestampBefore"] = fmt_ts(until)
                query["limit"] = LIST_PAGE_SIZE
                if label_selector:
                    query["labelSelector"] = label_selector
                if token:
                    query["continue"] = token
                return self.client.list(resource, namespace=namespace, **query)

            return _page_all(kind, namespace, fetch_page)

        return _probe_api_versions(self.client, kind, fetch)

    def get_logs(self, namespace: str, pod: str, container: str) -> str:
        """Fetch one archived container's logs; not-found raises ApiException."""
        return self.client.get_logs(namespace, pod, container)


class Cluster:
    """Direct Kubernetes API access (no `oc` subprocesses).

    Kinds are fetched from the live cluster API first; when that fails the
    client falls back to KubeArchive.  The KubeArchive client is resolved by
    ``kubearchive.resolve_ka_client`` (explicit --ka-context, a kubectl-ka.conf
    host for the current cluster, or an auto-detected kubearchive context).
    """

    def __init__(self, ka_context: str | None = None, ka_conf: str | None = None):
        self.ka_context = ka_context
        self.ka_conf = ka_conf
        self.live = LiveBackend(_build_api_client(None))
        self.backends: list[Backend] = [self.live]
        ka_client = resolve_ka_client(ka_context, ka_conf, self.live.dyn.client.configuration)
        if ka_client is not None:
            self.backends.append(ArchiveBackend(ka_client))

    def list_pipelinerun_names(
        self,
        namespace: str,
        since: datetime | None = None,
        until: datetime | None = None,
        label_selector: str | None = None,
    ) -> list[str]:
        """PLR names in a namespace, optionally filtered by creationTimestamp.

        Queries the live cluster and KubeArchive and unions the results.  A PLR
        matches when ``since < creationTimestamp < until`` (strict bounds,
        either bound optional) and, when ``label_selector`` is given, carries
        labels matching that Kubernetes label selector string (applied
        server-side on both backends).  KubeArchive filters creation timestamps
        server-side (creationTimestampAfter/Before), the live cluster
        client-side.  Raises ClusterError when every backend failed with a
        non-404 error and nothing was found; a backend that fails while another
        returns results only warns (partial data beats no data).
        """
        from kubernetes.client.rest import ApiException

        names: list[str] = []
        seen: set[str] = set()
        errors: list[str] = []
        counts: dict[str, int] = {}
        for backend in self.backends:
            try:
                items = backend.list_kind(
                    "pipelinerun",
                    namespace,
                    since=since,
                    until=until,
                    label_selector=label_selector,
                )
            except ApiException as exc:
                if exc.status != 404:
                    errors.append(f"{backend.label}: HTTP {exc.status} {exc.reason}")
                continue
            except Exception as exc:  # noqa: BLE001
                errors.append(f"{backend.label}: {exc}")
                continue
            counts[backend.label] = len(items)
            logger.debug("%s: listed %d PipelineRun(s) in %s", backend.label, len(items), namespace)
            for item in items:
                meta = item.get("metadata") or {}
                created = parse_ts_dt(meta.get("creationTimestamp"))
                if since is not None and (created is None or created <= since):
                    continue
                if until is not None and (created is None or created >= until):
                    continue
                name = meta.get("name")
                if name and name not in seen:
                    seen.add(name)
                    names.append(name)
        if not names and errors:
            raise ClusterError(f"could not list PipelineRuns in {namespace}: " + "; ".join(errors))
        if errors:
            logger.warning(
                "partial PipelineRun list for %s (some backends failed): %s",
                namespace,
                "; ".join(errors),
            )
        logger.info(
            "%s: %d PipelineRun(s) in range (%s)",
            namespace,
            len(names),
            ", ".join(f"{label}: {count}" for label, count in counts.items()) or "no backend",
        )
        return names

    def get_object(self, kind: str, namespace: str, name: str) -> dict | None:
        """Fetch one object as a plain dict; None when not found anywhere.

        Raises ClusterError only when every backend failed with a non-404
        error (network/auth/API problem) - that is a fail-fast condition.
        """
        from kubernetes.client.rest import ApiException

        errors: list[str] = []
        not_found = False
        for index, backend in enumerate(self.backends):
            try:
                obj = backend.get_one(kind, namespace, name)
                logger.debug("%s: fetched %s %s/%s", backend.label, kind, namespace, name)
                return obj
            except ApiException as exc:
                if exc.status == 404:
                    not_found = True
                    body = str(getattr(exc, "body", None) or "").strip()
                    detail = f": {body[:300]}" if body else ""
                    # live cluster is always the first backend; say where the
                    # search continues so a 404 is not read as "does not exist"
                    next_hint = (
                        "; will try KubeArchive now" if index + 1 < len(self.backends) else ""
                    )
                    logger.debug(
                        "%s: %s %s/%s: not found%s%s",
                        backend.label,
                        kind,
                        namespace,
                        name,
                        detail,
                        next_hint,
                    )
                    continue
                errors.append(f"{backend.label}: HTTP {exc.status} {exc.reason}")
            except Exception as exc:  # noqa: BLE001
                errors.append(f"{backend.label}: {exc}")
                continue
        if not_found:
            return None
        raise ClusterError(
            f"could not fetch {kind} {namespace}/{name}: "
            + ("; ".join(errors) if errors else "no backend available")
        )

    def get_logs(self, namespace: str, pod: str, container: str) -> str | None:
        """Return a container's logs, or None when unavailable (best-effort).

        Tries the live cluster first, then falls back to the KubeArchive
        logs endpoint so logs from pods that have already been cleaned off
        the live cluster but are archived are still recoverable.
        """
        from kubernetes.client.rest import ApiException

        for backend in self.backends:
            try:
                return backend.get_logs(namespace, pod, container)
            except ApiException as exc:
                body = str(getattr(exc, "body", None) or "").strip()
                logger.debug(
                    "no %s logs for %s/%s %s: HTTP %d %s",
                    backend.label,
                    namespace,
                    pod,
                    container,
                    exc.status,
                    body[:300],
                )
            except Exception as exc:  # noqa: BLE001
                logger.debug(
                    "no %s logs for %s/%s %s: %s", backend.label, namespace, pod, container, exc
                )
        return None

    def wait_completed(
        self, namespace: str, name: str, timeout: float, interval: float = POLL_INTERVAL
    ) -> dict | None:
        """Poll until status.completionTime is set; None on timeout."""
        deadline = time.monotonic() + timeout
        while True:
            obj = self.get_object("pipelinerun", namespace, name)
            if obj is not None and (obj.get("status") or {}).get("completionTime"):
                return obj
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            time.sleep(min(interval, remaining))

    def delete_pipelinerun(self, namespace: str, name: str) -> bool:
        """Best-effort delete of a PipelineRun on the live cluster.

        Returns True when the delete is acknowledged (or the PLR is already
        gone); False when every api_version failed (warnings logged).  Only
        the live backend is used - KubeArchive is a read-only archive, and a
        PLR we still want to delete is by definition still running there.
        """
        return self.live.delete_pipelinerun(namespace, name)

    def _live_get(self, kind: str, namespace: str, name: str) -> dict | None:
        """Fetch one object from the live backend only; None when absent.

        Unlike ``get_object`` this does NOT fall back to KubeArchive, so it
        can tell whether an object actually exists on the live cluster (used
        to verify a delete completed).
        """
        from kubernetes.client.rest import ApiException

        try:
            return self.live.get_one(kind, namespace, name)
        except ApiException as exc:
            if exc.status == 404:
                return None
            raise

    def wait_deleted(
        self, namespace: str, name: str, timeout: float, interval: float = POLL_INTERVAL
    ) -> bool:
        """Poll the live cluster until the PipelineRun is gone; False on timeout.

        The live cluster is the only source of truth here: a delete can hang
        indefinitely when finalizers are stuck, and KubeArchive may keep an
        archived copy long after the live object is gone (which must not
        count as "still present").
        """
        deadline = time.monotonic() + timeout
        while True:
            if self._live_get("pipelinerun", namespace, name) is None:
                return True
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            time.sleep(min(interval, remaining))
