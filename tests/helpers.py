"""Shared test helpers for plrtool tests.

Builders for fake raw Kubernetes manifests (PipelineRun/TaskRun/Pod), stubs
for the cluster client, and a CLI-argv parser helper shared across modules.
"""

import plrtool


def raw_plr(
    name,
    ns="test-rhtap-1-tenant",
    status="True",
    reason="Succeeded",
    created="2026-08-13T10:00:00Z",
    started="2026-08-13T10:00:05Z",
    completed="2026-08-13T10:05:00Z",
    refs=(),
    skipped=0,
    msg=None,
    managed_fields=True,
    labels=None,
):
    status_dict = {
        "startTime": started,
        "completionTime": completed,
        "conditions": [{"type": "Succeeded", "status": status, "reason": reason, "message": msg}],
    }
    if refs:
        status_dict["childReferences"] = [
            {"apiVersion": "tekton.dev/v1", "kind": "TaskRun", "name": ref} for ref in refs
        ]
    if skipped:
        status_dict["skippedTasks"] = [
            {"name": f"t{i}", "reason": "PipelineRun was stopping"} for i in range(skipped)
        ]
    metadata = {"name": name, "namespace": ns, "creationTimestamp": created}
    if labels:
        metadata["labels"] = dict(labels)
    raw = {
        "apiVersion": "tekton.dev/v1",
        "kind": "PipelineRun",
        "metadata": metadata,
        "spec": {},
        "status": status_dict,
    }
    if managed_fields:
        raw["metadata"]["managedFields"] = [{"manager": "oc", "operation": "Update"}]
    return raw


def raw_taskrun(
    name,
    ns="test-rhtap-1-tenant",
    status="True",
    reason="Succeeded",
    created="2026-08-13T10:00:06Z",
    started="2026-08-13T10:00:07Z",
    completed="2026-08-13T10:00:20Z",
    pod="pod-1",
    steps=(),
    msg=None,
):
    status_dict = {
        "startTime": started,
        "completionTime": completed,
        "podName": pod,
        "conditions": [{"type": "Succeeded", "status": status, "reason": reason, "message": msg}],
    }
    if steps:
        status_dict["steps"] = [
            {
                "name": sname,
                "container": f"step-{sname}",
                "terminated": {
                    "startedAt": sstart,
                    "finishedAt": sfinish,
                    "reason": "Completed",
                    "exitCode": 0,
                },
            }
            for sname, sstart, sfinish in steps
        ]
    return {
        "apiVersion": "tekton.dev/v1",
        "kind": "TaskRun",
        "metadata": {
            "name": name,
            "namespace": ns,
            "creationTimestamp": created,
            "labels": {
                "tekton.dev/pipeline": "load-test",
                "tekton.dev/pipelineTask": name.split("-")[-1],
            },
        },
        "spec": {},
        "status": status_dict,
    }


def raw_pod(
    name,
    ns="test-rhtap-1-tenant",
    phase="Succeeded",
    node="worker-1",
    conds=(),
    containers=(),
    created=None,
    init_containers=(),
    running=(),
):
    status_dict = {"phase": phase}
    if conds:
        status_dict["conditions"] = [
            {"type": ctype, "status": cstatus, "reason": creason, "lastTransitionTime": ctime}
            for ctype, cstatus, creason, ctime in conds
        ]
    if containers:
        status_dict["containerStatuses"] = [
            {
                "name": cname,
                "state": {
                    "terminated": {
                        "reason": creason,
                        "startedAt": cstart,
                        "finishedAt": cfinish,
                        "exitCode": cexit,
                    }
                },
            }
            for cname, creason, cstart, cfinish, cexit in containers
        ]
    if init_containers:
        status_dict["initContainerStatuses"] = [
            {
                "name": cname,
                "state": {
                    "terminated": {
                        "reason": creason,
                        "startedAt": cstart,
                        "finishedAt": cfinish,
                        "exitCode": cexit,
                    }
                },
            }
            for cname, creason, cstart, cfinish, cexit in init_containers
        ]
    if running:
        status_dict.setdefault("containerStatuses", []).extend(
            {"name": rname, "state": {"running": {"startedAt": rstart}}}
            for rname, rstart in running
        )
    metadata = {"name": name, "namespace": ns}
    if created:
        metadata["creationTimestamp"] = created
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": metadata,
        "spec": {"nodeName": node},
        "status": status_dict,
    }


class StubCluster:
    """Minimal Cluster stand-in for the collect helpers."""

    def __init__(self, objects=None, logs=None):
        self.objects = objects or {}
        self.logs = logs or {}

    def get_object(self, kind, namespace, name):
        return self.objects.get((kind, namespace, name))

    def get_logs(self, namespace, pod, container):
        return self.logs.get((pod, container))


class FakeDynClient:
    """Stand-in for a kubernetes DynamicClient recording api_version attempts.

    Mirrors the real DynamicClient surface: it has no ``list`` method, so a
    collection list is a ``get`` without a name (``limit``/``_continue`` ride
    along as query params).
    """

    def __init__(
        self,
        served_versions,
        get_404_for=(),
        fail_discovery_for=(),
        delete_404_for=(),
        delete_error_for=(),
        list_pages=None,
    ):
        self.served_versions = set(served_versions)
        self.get_404_for = set(get_404_for)
        self.fail_discovery_for = set(fail_discovery_for)
        self.delete_404_for = set(delete_404_for)
        self.delete_error_for = set(delete_error_for)
        self.list_pages = list(list_pages) if list_pages is not None else None
        self.calls = []

    class _Resources:
        def __init__(self, owner):
            self.owner = owner

        def get(self, api_version="", kind=""):
            self.owner.calls.append(("discover", api_version, kind))
            if api_version in self.owner.fail_discovery_for or (
                api_version not in self.owner.served_versions
            ):
                raise RuntimeError(f"version not served: {api_version}")
            return {"api_version": api_version}

    @property
    def resources(self):
        return self._Resources(self)

    def get(self, resource, namespace="", name=None, **kwargs):
        """Object GET; without a name, the next configured list page."""
        from kubernetes.client.rest import ApiException

        api_version = resource["api_version"]
        if name is None:
            self.calls.append(("list", api_version, namespace, kwargs))
            if self.list_pages:
                return self.list_pages.pop(0)
            return {"metadata": {}, "items": []}
        self.calls.append(("get", api_version, namespace, name))
        if api_version in self.get_404_for:
            raise ApiException(status=404)
        return {"metadata": {"name": name}, "ok": True}

    def delete(self, resource, namespace="", name="", **kwargs):
        from kubernetes.client.rest import ApiException

        api_version = resource["api_version"]
        self.calls.append(("delete", api_version, namespace, name, kwargs))
        if api_version in self.delete_404_for:
            raise ApiException(status=404)
        if api_version in self.delete_error_for:
            raise ApiException(status=500)
        return {"metadata": {"name": name}}


def parse_cli(argv):
    """Parse a real CLI argv (argparse wiring is part of the contract)."""
    return plrtool.build_arg_parser().parse_args(argv)
