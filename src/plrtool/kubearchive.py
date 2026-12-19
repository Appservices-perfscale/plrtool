"""KubeArchive endpoint resolution + transport (client behind ArchiveBackend).

Resolution answers "which KubeArchive API host serves the current cluster and
how do I authenticate to it", tried in order:

1. an explicit kubeconfig context (--ka-context)
2. a kubectl-ka.conf endpoint for the current cluster (--ka-conf)
3. an auto-detected kubeconfig context whose name/server host it
   (kubearchive)

Transport is :class:`_KubeArchiveClient`, a DynamicClient-compatible adapter
for the KubeArchive Web API (no Kubernetes discovery endpoints).  ``Cluster``
in cluster.py consumes both through one interface, ``resolve_ka_client``; the
``ArchiveBackend`` adapter wraps the client it is given.
"""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import yaml

from .exceptions import ClusterError
from .utils import log_text

logger = logging.getLogger("plrtool")

__all__ = [
    "DEFAULT_KA_CONF",
    "DEFAULT_KA_CONF_ENV",
    "ka_host_for_cluster",
    "load_ka_conf",
    "resolve_ka_client",
]
# ---------------------------------------------------------------------------
# KubeArchive: endpoint resolution + transport
# ---------------------------------------------------------------------------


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
    except Exception as exc:  # noqa: BLE001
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
        return log_text(response)


def _build_ka_client_from_context(context: str) -> Any:
    """Build a KubeArchive client from a kubeconfig context (no discovery).

    Raises ClusterError when the context cannot be loaded.
    """
    from kubernetes import client as kubernetes_client
    from kubernetes import config as kubernetes_config

    configuration = kubernetes_client.Configuration()
    try:
        kubernetes_config.load_kube_config(client_configuration=configuration, context=context)
    except Exception as exc:  # noqa: BLE001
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


def resolve_ka_client(ka_context: str | None, ka_conf: str | None, live_cfg: Any) -> Any:
    """Build the KubeArchive client for a session, or None when unconfigured.

    Single home of the KubeArchive resolution order: an explicit kubeconfig
    context (``ka_context``) first, then a kubectl-ka.conf host for the
    current cluster (``ka_conf``), then an auto-detected kubearchive context.
    Warns with the 'oc ka' fix hint when nothing is configured.  ``live_cfg``
    is the live cluster's client configuration, whose auth the ka.conf host
    path reuses.
    """
    if ka_context:
        try:
            client = _build_ka_client_from_context(ka_context)
        except ClusterError as exc:
            raise ClusterError(
                f"requested KubeArchive context not in kubeconfig: {ka_context}"
            ) from exc
        logger.info("using KubeArchive context: %s", ka_context)
        return client
    host = _ka_conf_host(ka_conf)
    if host:
        logger.info("using KubeArchive API server: %s", host)
        return _build_ka_client_from_host(live_cfg, host)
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
