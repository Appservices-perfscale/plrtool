"""Cluster: direct Kubernetes API access (no ``oc`` subprocesses).

Kinds are fetched from the live cluster API first; when that fails the client
falls back to KubeArchive.  Each source sits behind the ``Backend`` seam
(``LiveBackend`` / ``ArchiveBackend``); ``Cluster`` only orchestrates the
candidate order and union/error policy.  KubeArchive is resolved in order of:
1. an explicit kubeconfig context (--ka-context)
2. a kubectl-ka.conf endpoint for the current cluster (--ka-conf)
3. an auto-detected kubeconfig context whose name/server host it (kubearchive)
"""

from __future__ import annotations

import json
import logging
import os
import time
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import urlencode

import yaml

from .constants import LIST_PAGE_SIZE, POLL_INTERVAL
from .exceptions import ClusterError
from .utils import fmt_ts, parse_ts_dt

logger = logging.getLogger("plrtool")

__all__ = [
    "DEFAULT_KA_CONF",
    "DEFAULT_KA_CONF_ENV",
    "KIND_API",
    "ArchiveBackend",
    "Backend",
    "Cluster",
    "LiveBackend",
    "ka_host_for_cluster",
    "load_ka_conf",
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


def _kubeconfig_paths() -> list[str]:
    """Return the kubeconfig file paths to consider (KUBECONFIG first)."""
    env = os.environ.get("KUBECONFIG")
    if env:
        return [path for path in env.split(os.pathsep) if path]
    return [str(Path.home() / ".kube" / "config")]


def _current_cluster() -> tuple[str | None, str | None]:
    """Return (cluster_name, server_url) of the current kubeconfig context."""
    for path in _kubeconfig_paths():
        try:
            data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
        except Exception as exc:  # noqa: BLE001 - tolerate unreadable kubeconfigs
            logger.debug("could not read kubeconfig %s: %s", path, exc)
            continue
        if not isinstance(data, dict):
            continue
        clusters = {
            (cluster.get("name") or ""): (cluster.get("cluster") or {})
            for cluster in data.get("clusters") or []
        }
        current = data.get("current-context")
        for context in data.get("contexts") or []:
            if context.get("name") == current:
                cluster_name = (context.get("context") or {}).get("cluster")
                server = (clusters.get(cluster_name) or {}).get("server")
                return cluster_name, server
    return None, None


def _current_cluster_name() -> str | None:
    """Return the cluster name of the current kubeconfig context, or None."""
    return _current_cluster()[0]


def _normalize_url(url: object) -> str | None:
    """Canonical form of a server URL for comparison (host:port, lowercased)."""
    if not url:
        return None
    text = str(url).strip()
    for scheme in ("https://", "http://"):
        text = text.removeprefix(scheme)
    text = text.rstrip("/").lower()
    return text or None


DEFAULT_KA_CONF = Path.home() / ".config" / "kubectl-ka.conf"
DEFAULT_KA_CONF_ENV = "KUBECTL_KA_CONFIG"


def load_ka_conf(path: str) -> dict:
    """Load a kubectl-ka.conf file -> {cluster_name: {server_url, host}}."""
    try:
        data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    except Exception as exc:
        raise ClusterError(f"cannot read KubeArchive config {path}: {exc}") from exc
    if not isinstance(data, dict):
        raise ClusterError(f"{path}: expected a mapping at top level")
    clusters = data.get("clusters")
    if not isinstance(clusters, dict):
        raise ClusterError(f"{path}: missing 'clusters' mapping")
    return clusters


def ka_host_for_cluster(
    clusters: dict,
    cluster_name: str | None = None,
    server_url: str | None = None,
) -> str | None:
    """KubeArchive API host for a cluster, or None.

    Matches by kubeconfig cluster name first (exact), then by API server URL
    (normalized).  Kubeconfig cluster names are often OCP-normalized
    (dots->dashes, with port) while kubectl-ka.conf keys use the raw server
    hostname, so server_url matching is the reliable fallback.
    """
    if cluster_name:
        entry = clusters.get(cluster_name)
        if isinstance(entry, dict):
            return entry.get("host")
    if server_url:
        want = _normalize_url(server_url)
        if want:
            for entry in clusters.values():
                if isinstance(entry, dict) and _normalize_url(entry.get("server_url")) == want:
                    return entry.get("host")
    return None


def _ka_conf_host(ka_conf: str | None = None) -> str | None:
    """Resolve the KubeArchive API host for the current cluster.

    Reads a kubectl-ka.conf (--ka-conf, $KUBECTL_KA_CONFIG, or
    ~/.config/kubectl-ka.conf) and looks up the cluster of the current
    kubeconfig context.  Returns None when no KA endpoint is configured.
    """
    path = ka_conf or os.environ.get(DEFAULT_KA_CONF_ENV) or str(DEFAULT_KA_CONF)
    if not Path(path).is_file():
        logger.debug("no KubeArchive config file: %s", path)
        return None
    clusters = load_ka_conf(path)
    cluster_name, server = _current_cluster()
    host = ka_host_for_cluster(clusters, cluster_name, server)
    if host is None:
        logger.warning(
            "no KubeArchive host for cluster %r (server %r) in %s",
            cluster_name,
            server,
            path,
        )
        return None
    logger.debug("KubeArchive host for cluster %r: %s", cluster_name, host)
    return host


def _find_ka_context() -> str | None:
    """Best-effort: find a kubeconfig context pointing at KubeArchive.

    Looks for a context whose name contains 'kubearchive' or whose cluster
    server URL does.  Returns None when none is found (fallback disabled).
    """
    for path in _kubeconfig_paths():
        try:
            data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
        except Exception as exc:  # noqa: BLE001 - tolerate unreadable kubeconfigs
            logger.debug("could not read kubeconfig %s: %s", path, exc)
            continue
        if not isinstance(data, dict):
            continue
        clusters = {
            (cluster.get("name") or ""): (cluster.get("cluster") or {})
            for cluster in data.get("clusters") or []
        }
        for context in data.get("contexts") or []:
            context_meta = context.get("context") or {}
            cluster_name = context_meta.get("cluster")
            server = (clusters.get(cluster_name) or {}).get("server") or ""
            candidate = context.get("name") or ""
            if "kubearchive" in candidate.lower() or "kubearchive" in (server or "").lower():
                return candidate
    return None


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


class _KubeArchiveResource:
    """Path token for one KubeArchive resource (DynamicClient Resource stand-in)."""

    __slots__ = ("group", "resource", "version")

    def __init__(self, group: str, version: str, resource: str):
        """Store the path parts of a KubeArchive resource request."""
        self.group = group
        self.version = version
        self.resource = resource


class _KubeArchiveResources:
    """`resources` attribute of _KubeArchiveClient (DynamicClient-like)."""

    def __init__(self, client: _KubeArchiveClient):
        """Bind the finder to its owning client."""
        self._client = client

    def get(self, api_version: str = "", kind: str = "") -> _KubeArchiveResource:
        """Resolve an api_version + kind to its KubeArchive path token.

        KubeArchive serves archived objects under the resource's own
        apiVersion (``/apis/<group>/<version>/...``, core under
        ``/api/<version>/...``), so group/version split the api_version and
        the path uses the plural lowercase resource name.  No network access
        happens here (the token only carries path parts).
        """
        if "/" in api_version:
            group, version = api_version.split("/", 1)
        else:
            group, version = "", api_version
        # Kinds handled by plrtool pluralize with a plain trailing "s";
        # anything else falls back to lowercase + "s" as a best effort.
        plural = {"PipelineRun": "pipelineruns", "TaskRun": "taskruns", "Pod": "pods"}.get(
            kind, f"{kind.lower()}s"
        )
        return _KubeArchiveResource(group, version, plural)


class _KubeArchiveClient:
    """DynamicClient-compatible adapter for the KubeArchive API.

    KubeArchive (Web API) serves archived objects at the object's own
    apiVersion path (``/apis/<group>/<version>/namespaces/<ns>/<plural>/<name>``,
    core under ``/api/<version>/...``) and exposes NO Kubernetes discovery
    endpoints (``/version``, ``/api``, ``/apis`` all 404).  A stock
    DynamicClient would die on construction because its eager discovery
    requests ``/version`` first.  This adapter exposes just the DynamicClient
    surface plrtool uses (``resources.get`` + ``get``/``list``) over a plain
    authenticated ``kubernetes.client.ApiClient``.
    """

    def __init__(self, api_client: Any):
        """Wrap a plain kubernetes ApiClient pointed at the KubeArchive host."""
        self.client = api_client
        self.configuration = api_client.configuration

    @property
    def resources(self) -> _KubeArchiveResources:
        """Finder for resource path tokens (mirrors DynamicClient.resources)."""
        return _KubeArchiveResources(self)

    def _request(self, path: str, accept: str) -> Any:
        """GET one KubeArchive endpoint; return a response whose ``data`` is bytes.

        Works across kubernetes client generations: older ApiClient.call_api
        takes auth_settings/_preload_content/_return_http_data_only directly,
        while >= 37 dropped those kwargs (passing them raises TypeError) and
        expects a pre-serialized request.  On both, non-2xx raises ApiException
        so callers can treat 404 as "not archived".
        """
        headers = {"Accept": accept}
        try:
            return self.client.call_api(
                path,
                "GET",
                header_params=headers,
                auth_settings=["BearerToken"],
                _preload_content=False,
                _return_http_data_only=True,
            )
        except TypeError:
            # kubernetes >= 37: call_api(method, url, header_params, ...) only;
            # apply the bearer token and absolute URL ourselves.
            auth = self.client.configuration.auth_settings().get("BearerToken")
            if auth and auth.get("in") == "header":
                headers[auth["key"]] = auth["value"]
            url = self.client.configuration.host.rstrip("/") + path
            response = self.client.call_api("GET", url, header_params=headers)
            response.read()
            self._raise_unless_ok(response)
            return response

    @staticmethod
    def _raise_unless_ok(response: Any) -> None:
        """Raise ApiException on non-2xx (legacy call_api path does this itself)."""
        status = getattr(response, "status", None)
        if isinstance(status, int) and not 200 <= status <= 299:
            from kubernetes.client.rest import ApiException

            body = getattr(response, "data", None)
            exc = ApiException(status=status, reason=str(getattr(response, "reason", "")))
            exc.body = body.decode("utf-8", errors="replace") if isinstance(body, bytes) else None
            raise exc

    def get(self, resource: _KubeArchiveResource, namespace: str = "", name: str = "") -> dict:
        """Fetch one archived object as a plain dict; 404 raises ApiException.

        The request goes through the ApiClient so the bearer token / client
        certs from the main cluster configuration are applied, the same way
        DynamicClient talks to a live cluster.
        """
        if resource.group:
            path = (
                f"/apis/{resource.group}/{resource.version}"
                f"/namespaces/{namespace}/{resource.resource}/{name}"
            )
        else:
            path = f"/api/{resource.version}/namespaces/{namespace}/{resource.resource}/{name}"
        response = self._request(path, "application/json")
        return _parse_ka_json(path, response)

    def list(self, resource: _KubeArchiveResource, namespace: str = "", **query: object) -> dict:
        """List archived objects of a kind in a namespace as a plain dict.

        KubeArchive mirrors the Kubernetes collection endpoints
        (``/apis/<group>/<version>/namespaces/<ns>/<plural>``, core under
        ``/api/<version>/...``) and supports the standard ``limit``/``continue``
        pagination plus its own ``creationTimestampAfter``/``creationTimestampBefore``
        filters, which are passed through from ``query``.
        """
        if resource.group:
            path = (
                f"/apis/{resource.group}/{resource.version}"
                f"/namespaces/{namespace}/{resource.resource}"
            )
        else:
            path = f"/api/{resource.version}/namespaces/{namespace}/{resource.resource}"
        if query:
            path = f"{path}?{urlencode(query)}"
        response = self._request(path, "application/json")
        return _parse_ka_json(path, response)

    def get_logs(self, namespace: str, pod: str, container: str) -> str:
        """Fetch one archived container's logs as plain text.

        Uses the KubeArchive logs endpoint, which mirrors the Kubernetes
        core-v1 API (``/api/v1/namespaces/{ns}/pods/{pod}/log`` with a
        ``container`` query param) and returns text/plain.  404 raises
        ApiException so callers can treat it as "not archived".
        """
        path = f"/api/v1/namespaces/{namespace}/pods/{pod}/log"
        query = urlencode({"container": container})
        response = self._request(f"{path}?{query}", "text/plain")
        return _log_text(response)


def _build_ka_client_from_context(context: str) -> Any:
    """Build a KubeArchive client from a kubeconfig context (no discovery).

    Raises ClusterError when the context cannot be loaded.
    """
    from kubernetes import client as kubernetes_client
    from kubernetes import config as kubernetes_config

    configuration = kubernetes_client.Configuration()
    try:
        kubernetes_config.load_kube_config(client_configuration=configuration, context=context)
    except Exception as exc:
        raise ClusterError(f"cannot load kubeconfig (context={context!r}): {exc}") from exc
    return _KubeArchiveClient(kubernetes_client.ApiClient(configuration))


def _build_ka_client_from_host(main_cfg: Any, host: str) -> Any:
    """Build a KubeArchive client for a KubeArchive API host.

    Returns a _KubeArchiveClient (plain ApiClient, no Kubernetes discovery -
    KubeArchive has none and 404s ``/version`` outright).  Reuses the
    authentication (bearer token / certs) from the main cluster configuration;
    KubeArchive authenticates via TokenReview against the cluster it fronts,
    so the same token works.

    A plain copy of the main configuration is NOT safe here: load_kube_config
    installs refresh_api_key_hook on it, and that hook re-applies the whole
    cluster context (host, TLS, token) onto the configuration, so the first
    request would re-stamp the live cluster's host over our KubeArchive host
    (silently turning the "fallback" into a second query against the live
    cluster).  We copy the auth/TLS fields we actually need instead.
    """
    from kubernetes import client as kubernetes_client

    ka_cfg = kubernetes_client.Configuration()
    ka_cfg.host = host if host.startswith(("http://", "https://")) else f"https://{host}"
    for attr in (
        "api_key",
        "api_key_prefix",
        "ssl_ca_cert",
        "cert_file",
        "key_file",
        "verify_ssl",
        "assert_hostname",
        "tls_server_name",
        "proxy",
        "no_proxy",
    ):
        if hasattr(main_cfg, attr):
            try:
                setattr(ka_cfg, attr, getattr(main_cfg, attr))
            except Exception as exc:  # noqa: BLE001 - tolerate odd auth setups
                logger.debug(
                    "could not copy auth config attr %s onto KubeArchive client: %s", attr, exc
                )
    return _KubeArchiveClient(kubernetes_client.ApiClient(ka_cfg))


def _to_plain_dict(obj: Any) -> dict:
    """Convert a Kubernetes client response object into a plain dict."""
    to_dict = getattr(obj, "to_dict", None)
    if callable(to_dict):
        return to_dict()
    if isinstance(obj, dict):
        return obj
    return dict(obj)


def _log_text(payload: object) -> str:
    """Normalize a fetched log payload to text, whatever the client returns.

    Log endpoints are plain text, so no client deserialization is trusted
    (kubernetes 36.0.x notably returns the body's bytes repr as str from
    typed log methods).  Payloads may be str, bytes, or a response object
    exposing ``data`` (urllib3 HTTPResponse / kubernetes RESTResponse).
    Decoding uses errors="replace" because container logs routinely contain
    non-UTF-8 bytes.
    """
    if isinstance(payload, str):
        return payload
    if isinstance(payload, (bytes, bytearray)):
        return bytes(payload).decode("utf-8", errors="replace")
    data = getattr(payload, "data", None)
    if data is None and hasattr(payload, "read"):
        data = payload.read()
    if isinstance(data, (bytes, bytearray)):
        return bytes(data).decode("utf-8", errors="replace")
    if isinstance(data, str):
        return data
    raise ClusterError(f"cannot decode log payload of type {type(payload).__name__}")


def _parse_ka_json(path: str, response: Any) -> dict:
    """Decode a KubeArchive JSON body; ClusterError on truncated output.

    The KubeArchive API server streams large list responses row by row;
    when the database errors mid-stream (e.g. a statement timeout) it has
    already sent HTTP 200 plus a partial body and simply stops.  The client
    then sees invalid JSON, so a raw JSONDecodeError is wrapped into a
    ClusterError that says what actually happened.
    """
    body = response.data.decode("utf-8", errors="replace")
    try:
        return json.loads(body)
    except json.JSONDecodeError as exc:
        raise ClusterError(
            f"kubearchive returned invalid JSON from {path} "
            f"({len(body)} bytes, parse error at char {exc.pos}): "
            "response was likely truncated by a server-side stream error"
        ) from exc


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
        return _log_text(response)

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
    client falls back to KubeArchive.  KubeArchive is resolved in order of:
    1. an explicit kubeconfig context (--ka-context)
    2. a kubectl-ka.conf endpoint for the current cluster (--ka-conf)
    3. an auto-detected kubeconfig context whose name/server host it
       (kubearchive)
    """

    def __init__(self, ka_context: str | None = None, ka_conf: str | None = None):
        self.ka_context = ka_context
        self.ka_conf = ka_conf
        self.live = LiveBackend(_build_api_client(None))
        self.backends: list[Backend] = [self.live]
        ka_client = self._resolve_ka_client()
        if ka_client is not None:
            self.backends.append(ArchiveBackend(ka_client))

    def _resolve_ka_client(self) -> Any:
        """Build the KubeArchive client (or None when none is configured)."""
        if self.ka_context:
            try:
                client = _build_ka_client_from_context(self.ka_context)
            except ClusterError as exc:
                raise ClusterError(
                    f"requested KubeArchive context not in kubeconfig: {self.ka_context}"
                ) from exc
            logger.info("using KubeArchive context: %s", self.ka_context)
            return client
        host = _ka_conf_host(self.ka_conf)
        if host:
            logger.info("using KubeArchive API server: %s", host)
            return _build_ka_client_from_host(self.live.dyn.client.configuration, host)
        context = _find_ka_context()
        if context:
            logger.info("using KubeArchive context (auto): %s", context)
            return _build_ka_client_from_context(context)
        logger.warning(
            "KubeArchive fallback not configured: deleted/archived PLRs and their "
            "logs will NOT be found (waiting on a deleted PLR then blocks until "
            "timeout). Configure it by running 'oc ka' against the current "
            "cluster, or point --ka-context at a KubeArchive kubeconfig context."
        )
        return None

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
