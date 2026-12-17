"""Cluster: direct Kubernetes API access (no ``oc`` subprocesses).

Kinds are fetched from the live cluster API first; when that fails the client
falls back to KubeArchive.  KubeArchive is resolved in order of:
1. an explicit kubeconfig context (--ka-context)
2. a kubectl-ka.conf endpoint for the current cluster (--ka-conf)
3. an auto-detected kubeconfig context whose name/server host it (kubearchive)
"""

from __future__ import annotations

import json
import logging
import os
import time
from collections.abc import Iterator
from datetime import datetime
from pathlib import Path
from typing import Any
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
    "Cluster",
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
        self.dyn = _build_api_client(None)
        self.ka_dyn = self._resolve_ka_client()
        from kubernetes import client as kubernetes_client

        self.core = kubernetes_client.CoreV1Api(self.dyn.client)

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
            return _build_ka_client_from_host(self.dyn.client.configuration, host)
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

    @property
    def _candidates(self) -> Iterator:
        """Yield (client, label) pairs: live cluster then KubeArchive."""
        yield self.dyn, "cluster"
        if self.ka_dyn is not None:
            yield self.ka_dyn, "kubearchive"

    @staticmethod
    def _get_from(client: Any, kind: str, namespace: str, name: str) -> dict:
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
                instance = client.get(resource, namespace=namespace, name=name)
                return _to_plain_dict(instance)
            except ApiException as exc:
                # Try the next api_version candidate.
                last_error = exc
                continue
        if last_error is not None:
            raise last_error
        raise ClusterError(f"no api_version available for {kind}")

    @staticmethod
    def _list_from(
        client: Any,
        kind: str,
        namespace: str,
        query: dict | None = None,
        label_selector: str | None = None,
    ) -> list[dict]:
        """List all objects of a kind in one namespace, following continue tokens.

        Pages through the collection with ``limit`` + ``continue`` so results
        beyond one page (KubeArchive defaults to 100 entries, max 1000) are not
        silently truncated.  ``query`` holds the KubeArchive-only filters;
        ``label_selector`` (a Kubernetes label selector string) is applied
        server-side on both backends.
        Raises the last error seen when every api_version candidate failed.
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
                items: list[dict] = []
                token: str | None = None
                page = 0
                while True:
                    page_query: dict = dict(query or {})
                    page_query["limit"] = LIST_PAGE_SIZE
                    if label_selector:
                        page_query["labelSelector"] = label_selector
                    if token:
                        page_query["continue"] = token
                    if isinstance(client, _KubeArchiveClient):
                        response = _to_plain_dict(
                            client.list(resource, namespace=namespace, **page_query)
                        )
                    else:
                        # kubernetes DynamicClient has no .list method; a GET
                        # without a name lists the collection, and request()
                        # maps limit/_continue/label_selector to the standard
                        # query params.
                        dyn_query: dict = {"limit": page_query["limit"]}
                        if label_selector:
                            dyn_query["label_selector"] = label_selector
                        if token:
                            dyn_query["_continue"] = token
                        response = _to_plain_dict(
                            client.get(resource, namespace=namespace, **dyn_query)
                        )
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
            except ApiException as exc:
                # Try the next api_version candidate.
                last_error = exc
                continue
        if last_error is not None:
            raise last_error
        raise ClusterError(f"no api_version available for {kind}")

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
        for client, label in self._candidates:
            query: dict[str, str] = {}
            if client is self.ka_dyn:
                if since is not None:
                    query["creationTimestampAfter"] = fmt_ts(since)
                if until is not None:
                    query["creationTimestampBefore"] = fmt_ts(until)
            try:
                items = self._list_from(client, "pipelinerun", namespace, query, label_selector)
            except ApiException as exc:
                if exc.status != 404:
                    errors.append(f"{label}: HTTP {exc.status} {exc.reason}")
                continue
            except Exception as exc:  # noqa: BLE001
                errors.append(f"{label}: {exc}")
                continue
            counts[label] = len(items)
            logger.debug("%s: listed %d PipelineRun(s) in %s", label, len(items), namespace)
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
        for client, label in self._candidates:
            try:
                obj = self._get_from(client, kind, namespace, name)
                logger.debug("%s: fetched %s %s/%s", label, kind, namespace, name)
                return obj
            except ApiException as exc:
                if exc.status == 404:
                    not_found = True
                    body = str(getattr(exc, "body", None) or "").strip()
                    detail = f": {body[:300]}" if body else ""
                    # live cluster is always the first candidate; say where the
                    # search continues so a 404 is not read as "does not exist"
                    next_hint = "; will try KubeArchive now" if label == "cluster" else ""
                    logger.debug(
                        "%s: %s %s/%s: not found%s%s",
                        label,
                        kind,
                        namespace,
                        name,
                        detail,
                        next_hint,
                    )
                    continue
                errors.append(f"{label}: HTTP {exc.status} {exc.reason}")
            except Exception as exc:  # noqa: BLE001
                errors.append(f"{label}: {exc}")
                continue
        if not_found:
            return None
        raise ClusterError(
            f"could not fetch {kind} {namespace}/{name}: "
            + ("; ".join(errors) if errors else "no backend available")
        )

    def get_logs(self, namespace: str, pod: str, container: str) -> str | None:
        """Return a container's logs, or None when unavailable (best-effort).

        Tries the live cluster first (CoreV1Api), then falls back to the
        KubeArchive logs endpoint so logs from pods that have already been
        cleaned off the live cluster but are archived are still recoverable.
        The live fetch bypasses client deserialization (_preload_content=False)
        and decodes the raw body itself, so the text is identical whichever
        kubernetes client version is installed.
        """
        from kubernetes.client.rest import ApiException

        try:
            response = self.core.read_namespaced_pod_log(
                name=pod, namespace=namespace, container=container, _preload_content=False
            )
            return _log_text(response)
        except ApiException as exc:
            body = str(getattr(exc, "body", None) or "").strip()
            logger.debug(
                "no live logs for %s/%s %s: HTTP %d %s",
                namespace,
                pod,
                container,
                exc.status,
                body[:300],
            )
        except Exception as exc:  # noqa: BLE001
            logger.debug("no live logs for %s/%s %s: %s", namespace, pod, container, exc)
        if self.ka_dyn is None:
            return None
        try:
            return self.ka_dyn.get_logs(namespace, pod, container)
        except ApiException as exc:
            body = str(getattr(exc, "body", None) or "").strip()
            logger.debug(
                "no KubeArchive logs for %s/%s %s: HTTP %d %s",
                namespace,
                pod,
                container,
                exc.status,
                body[:300],
            )
            return None
        except Exception as exc:  # noqa: BLE001
            logger.debug("no KubeArchive logs for %s/%s %s: %s", namespace, pod, container, exc)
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
        the live cluster is used - KubeArchive is a read-only archive, and a
        PLR we still want to delete is by definition still running there.
        Background propagation lets the Tekton controller garbage-collect the
        owned TaskRuns/Pods.
        """
        from kubernetes.client.rest import ApiException

        api_versions, _ = KIND_API["pipelinerun"]
        last_error: Exception | None = None
        for api_version in api_versions:
            try:
                resource = self.dyn.resources.get(api_version=api_version, kind="PipelineRun")
            except Exception as exc:  # noqa: BLE001 - version not in discovery
                last_error = exc
                continue
            try:
                self.dyn.delete(
                    resource,
                    namespace=namespace,
                    name=name,
                    propagation_policy="Background",
                )
                logger.info("%s/%s: delete requested", namespace, name)
                return True
            except ApiException as exc:
                if exc.status == 404:
                    logger.debug("%s/%s: already gone", namespace, name)
                    return True
                last_error = exc
        logger.warning(
            "%s/%s: delete failed: %s",
            namespace,
            name,
            last_error or "no api_version available",
        )
        return False

    def _live_get(self, kind: str, namespace: str, name: str) -> dict | None:
        """Fetch one object from the live cluster only; None when absent.

        Unlike ``get_object`` this does NOT fall back to KubeArchive, so it
        can tell whether an object actually exists on the live cluster (used
        to verify a delete completed).
        """
        from kubernetes.client.rest import ApiException

        try:
            return self._get_from(self.dyn, kind, namespace, name)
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
