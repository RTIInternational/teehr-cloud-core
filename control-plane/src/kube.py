"""Kubernetes Jobs the control plane starts (ADR-0014; as VeriRace's runs/jobs.py).

A job runs in its own pod, ``python -m src.jobs run <job id>``, from the control
plane's image; a gridded job (:data:`GRIDDED`) from the gridded image, the same plus
teehr-icechunk. The control plane creates it through the cluster's REST API with its
own service account, which may only manage Jobs (and read their pods) in its
namespace (manifests/rbac.yaml). Job pods get no Kubernetes token, and no
credentials but their job grant.

A job's state lives in the control-plane database; the Kubernetes Job is only where
it executes. :func:`job_state` says whether it's still running and, if its pod
died, why ("killed for running out of memory"), so a crashed job is reported, not
left running for good.

Routes depend on :func:`get_kube`, which tests replace.
"""

from collections.abc import Generator
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any, Literal, Protocol

import httpx

from src.config import Settings, get_settings

_SERVICE_ACCOUNT = Path("/var/run/secrets/kubernetes.io/serviceaccount")
#: Gridded run kinds (ADR-0021): their jobs read Icechunk repos, from the gridded
#: image.
GRIDDED = frozenset({"weights", "mean_areal"})


class KubeError(Exception):
    """The Kubernetes API refused or failed."""


class TokenFileAuth(httpx.Auth):
    """Bearer auth from a token file, read for every request.

    The pod's service-account token is short-lived (an hour); the kubelet rewrites
    the file before it expires. A token read once at startup is refused once it
    expires, so read the file each time (a small local read).
    """

    def __init__(self, path: Path):
        self.path = path

    def auth_flow(
        self, request: httpx.Request
    ) -> Generator[httpx.Request, httpx.Response, None]:
        token = self.path.read_text().strip()
        request.headers["Authorization"] = f"Bearer {token}"
        yield request


class Kube(Protocol):
    def create_job(self, manifest: dict[str, Any]) -> str:
        """Create a Job; returns its name."""

    def get_job(self, name: str) -> dict[str, Any] | None:
        """The Job, or None if it's gone."""

    def job_pods(self, name: str) -> list[dict[str, Any]]:
        """The Job's pods."""

    def scale_job(self, name: str, pods: int) -> None:
        """Run ``pods`` pods of an Indexed Job."""

    def delete_job(self, name: str) -> None:
        """Delete the Job and its pods; no error if it's gone."""


def whole_cpus(request: str | None) -> int | None:
    """Whole CPUs in a Kubernetes CPU quantity ("7", "7.5", "7500m"), at least 1."""
    if not request:
        return None
    cpus = int(request[:-1]) / 1000 if request.endswith("m") else float(request)
    return max(1, int(cpus))


@dataclass(frozen=True)
class JobSize:
    """Where a job's pod runs and what it asks for."""

    memory_request: str
    memory_limit: str
    cpu_request: str | None
    node_selector: tuple[tuple[str, str], ...]
    tolerations: tuple[tuple[str, str | None, str | None], ...]


def _size(settings: Settings, kind: str) -> JobSize:
    """A job's size: a drain's own settings where set (src/drain.py), else the jobs'."""
    drain = kind == "drain"

    def pick(own, default):
        return own if drain and own is not None else default

    return JobSize(
        memory_request=pick(settings.drain_memory_request, settings.job_memory_request),
        memory_limit=pick(settings.drain_memory_limit, settings.job_memory_limit),
        cpu_request=pick(settings.drain_cpu_request, settings.job_cpu_request),
        node_selector=pick(settings.drain_node_selector, settings.job_node_selector),
        tolerations=pick(settings.drain_tolerations, settings.job_tolerations),
    )


def _gridded_env(settings: Settings) -> list[dict[str, Any]]:
    """What a gridded job needs to read repos: xpublish-api, which gives the caller's
    credentials; on local S3 (no STS) the keys and endpoint notebooks use there."""
    env: list[dict[str, Any]] = [
        {"name": "XPUBLISH_INTERNAL_URL", "value": settings.xpublish_internal_url or ""}
    ]
    if settings.gridded_storage_endpoint:
        env.append(
            {
                "name": "GRIDDED_STORAGE_ENDPOINT",
                "value": settings.gridded_storage_endpoint,
            }
        )
    if settings.gridded_storage_secret:
        env += [
            {
                "name": name,
                "valueFrom": {
                    "secretKeyRef": {
                        "name": settings.gridded_storage_secret,
                        "key": key,
                    }
                },
            }
            for name, key in (
                ("AWS_ACCESS_KEY_ID", "accesskey"),
                ("AWS_SECRET_ACCESS_KEY", "secretkey"),
            )
        ]
    return env


def job_manifest(
    settings: Settings, kind: str, job_id: str, grant: str
) -> dict[str, Any]:
    """The Job for one control-plane job: non-root, no privilege escalation, no
    Kubernetes token, memory-bounded, never restarted (a crashed job fails), kept
    a day for its log."""
    labels = {"app": "teehr-job", "teehr.io/job": job_id, "teehr.io/kind": kind}
    size = _size(settings, kind)
    pod: dict[str, Any] = {
        "restartPolicy": "Never",
        "automountServiceAccountToken": False,
        "enableServiceLinks": False,
        "securityContext": {
            "runAsNonRoot": True,
            "runAsUser": 10001,
            "runAsGroup": 10001,
            "seccompProfile": {"type": "RuntimeDefault"},
        },
        "containers": [
            {
                "name": "job",
                "image": (
                    settings.gridded_job_image
                    if kind in GRIDDED
                    else settings.job_image
                ),
                "imagePullPolicy": "IfNotPresent",
                "command": ["python", "-m", "src.jobs", "run", job_id],
                "env": [
                    {"name": "JOB_GRANT", "value": grant},
                    {
                        "name": "CONTROL_PLANE_INTERNAL_URL",
                        "value": settings.internal_url,
                    },
                    *(
                        {"name": name, "value": str(value)}
                        for name, value in (
                            ("RUN_ROWS_PER_SHARD", settings.run_rows_per_shard),
                            ("JOB_THREADS", settings.job_threads),
                            # teehr-core's worker processes (e.g. bootstrap): the CPUs
                            # requested, which a pod without a CPU limit can't see.
                            (
                                "TEEHR_CORE_WORKERS",
                                whole_cpus(size.cpu_request),
                            ),
                        )
                        if value
                    ),
                    *(_gridded_env(settings) if kind in GRIDDED else ()),
                ],
                "resources": {
                    "requests": {
                        "memory": size.memory_request,
                        **({"cpu": size.cpu_request} if size.cpu_request else {}),
                    },
                    "limits": {"memory": size.memory_limit},
                },
                "securityContext": {
                    "allowPrivilegeEscalation": False,
                    "capabilities": {"drop": ["ALL"]},
                },
            }
        ],
    }
    if size.node_selector:
        pod["nodeSelector"] = dict(size.node_selector)
    if size.tolerations:
        pod["tolerations"] = [
            {
                "key": key,
                **({"operator": "Equal", "value": value} if value is not None
                   else {"operator": "Exists"}),
                **({"effect": effect} if effect else {}),
            }
            for key, value, effect in size.tolerations
        ]  # fmt: skip
    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "generateName": f"{kind.replace('_', '-')}-{job_id[:8]}-",
            "namespace": settings.job_namespace,
            "labels": labels,
        },
        "spec": {
            # Indexed, one pod to start: a run that needs more is scaled up once its
            # shards are planned (ADR-0017). Pod 0 does the job and reports it; a
            # failed pod isn't retried (a run's shards are, through its queue).
            "completionMode": "Indexed",
            "completions": 1,
            "parallelism": 1,
            "backoffLimitPerIndex": 0,
            "ttlSecondsAfterFinished": settings.job_ttl_seconds,
            "template": {"metadata": {"labels": labels}, "spec": pod},
        },
    }


class InClusterKube:
    """:class:`Kube` over the cluster's REST API with the pod's service account."""

    def __init__(self, namespace: str):
        import os

        host = os.environ["KUBERNETES_SERVICE_HOST"]
        port = os.environ.get("KUBERNETES_SERVICE_PORT", "443")
        self.namespace = namespace
        self._client = httpx.Client(
            base_url=f"https://{host}:{port}",
            auth=TokenFileAuth(_SERVICE_ACCOUNT / "token"),
            verify=str(_SERVICE_ACCOUNT / "ca.crt"),
            timeout=30,
        )

    def _jobs(self) -> str:
        return f"/apis/batch/v1/namespaces/{self.namespace}/jobs"

    def _check(self, resp: httpx.Response) -> None:
        if resp.status_code >= 400:
            raise KubeError(f"{resp.status_code}: {resp.text[:200]}")

    def create_job(self, manifest: dict[str, Any]) -> str:
        resp = self._client.post(self._jobs(), json=manifest)
        self._check(resp)
        return str(resp.json()["metadata"]["name"])

    def get_job(self, name: str) -> dict[str, Any] | None:
        resp = self._client.get(f"{self._jobs()}/{name}")
        if resp.status_code == 404:
            return None
        self._check(resp)
        return resp.json()

    def job_pods(self, name: str) -> list[dict[str, Any]]:
        resp = self._client.get(
            f"/api/v1/namespaces/{self.namespace}/pods",
            params={"labelSelector": f"job-name={name}"},
        )
        self._check(resp)
        return resp.json().get("items", [])

    def scale_job(self, name: str, pods: int) -> None:
        """Run ``pods`` pods of an Indexed Job (indexes 0..pods-1)."""
        resp = self._client.patch(
            f"{self._jobs()}/{name}",
            json={"spec": {"completions": pods, "parallelism": pods}},
            headers={"Content-Type": "application/merge-patch+json"},
        )
        self._check(resp)

    def delete_job(self, name: str) -> None:
        resp = self._client.delete(
            f"{self._jobs()}/{name}", params={"propagationPolicy": "Background"}
        )
        if resp.status_code != 404:
            self._check(resp)


@dataclass(frozen=True)
class JobState:
    """Where a Kubernetes Job is: active, succeeded, failed or missing."""

    phase: Literal["active", "succeeded", "failed", "missing"]
    reason: str = ""

    @property
    def ended(self) -> bool:
        return self.phase != "active"


def _indexes(text: str | None) -> set[int]:
    """An Indexed Job's index set ("0,2-4")."""
    out: set[int] = set()
    for part in (text or "").split(","):
        if "-" in part:
            low, high = part.split("-")
            out |= set(range(int(low), int(high) + 1))
        elif part.strip():
            out.add(int(part))
    return out


def job_state(kube: Kube, name: str) -> JobState:
    """A Job's state, and why its pod stopped if it failed. A job is pod 0's (it
    does the job and reports it): other pods of a run (ADR-0017) finishing or
    failing doesn't end it."""
    job = kube.get_job(name)
    if job is None:
        return JobState("missing", "its job no longer exists")
    status = job.get("status") or {}
    conditions = {
        c.get("type"): c
        for c in status.get("conditions") or []
        if c.get("status") == "True"
    }
    indexed = (job.get("spec") or {}).get("completionMode") == "Indexed"
    done = (
        0 in _indexes(status.get("completedIndexes"))
        if indexed
        else bool(status.get("succeeded"))
    )
    if "Complete" in conditions or done:
        return JobState("succeeded")
    failed = conditions.get("Failed") or conditions.get("FailureTarget")
    lost = (
        0 in _indexes(status.get("failedIndexes"))
        if indexed
        else bool(status.get("failed"))
    )
    if failed is not None or lost:
        return JobState("failed", _why(kube, name, failed or {}))
    return JobState("active")


def _why(kube: Kube, name: str, condition: dict[str, Any]) -> str:
    index = "batch.kubernetes.io/job-completion-index"
    pods = sorted(  # pod 0's first: its failure is the job's
        kube.job_pods(name),
        key=lambda p: (
            ((p.get("metadata") or {}).get("annotations") or {}).get(index) != "0"
        ),
    )
    for pod in pods:
        for c in (pod.get("status") or {}).get("containerStatuses") or []:
            ended = (c.get("state") or {}).get("terminated") or {}
            if ended.get("reason") == "OOMKilled":
                return "its pod was killed for running out of memory"
            if ended:
                code, reason = ended.get("exitCode"), ended.get("reason") or "error"
                return f"its pod exited with code {code} ({reason})"
        meta, status = pod.get("metadata") or {}, pod.get("status") or {}
        if meta.get("deletionTimestamp") or status.get("reason") == "Evicted":
            return "its pod was deleted or evicted"
    if not pods:
        return "its pod is gone (deleted or evicted)"
    return f"its job failed ({condition.get('reason') or 'failed'})"


@lru_cache
def get_kube() -> Kube | None:
    """Kubernetes, or None outside a cluster / when jobs aren't configured."""
    settings = get_settings()
    if not (settings.job_image and settings.job_namespace):
        return None
    return InClusterKube(settings.job_namespace)
