"""Gridded runs (ADR-0021): work over Icechunk repos, done by a job as its caller.

A weights run builds a layer's coverage weights on a repo's grid into the layer's
`weights` dataset on that grid (registered on first use, replaced whole by each run).
A mean areal run averages a repo variable over a layer's polygons with those weights,
for the written steps in a window, into a timeseries dataset keyed by the layer (the
window's steps replaced in one commit). The repo is a registered one (src.routes.repos),
which the run is checked against when it starts; the job reads it with read-only
credentials xpublish-api gives the caller, so only repos they may read can be used.
Gridded runs are rows of ``runs`` (kind ``weights`` or ``mean_areal``), started with
``POST /v1/projects/{name}/runs`` and followed like every run (src.routes.runs); this
module checks what they're asked and starts their jobs, which run from the gridded
image (:data:`MODULE`, ADR-0028).
"""

from datetime import datetime
from typing import Any, Literal

from fastapi import HTTPException, status
from pydantic import Field, field_validator, model_validator
from sqlalchemy import select
from sqlalchemy.orm import Session

from src.auth import Identity
from src.config import Settings
from src.dataset_types import TIMESERIES
from src.delegation import Delegation, Sealer
from src.errors import APIError
from src.kube import Kube
from src.models import Dataset, Job, Project, Repo, Run
from src.refs import qualify
from src.registry import JobKind, Module, RunKind
from src.routes.datasets import find_layer, find_weights
from src.routes.jobs import RunRecord, commit_with_job, start_caller_job
from src.routes.repos import find_repo, utc
from src.routes.repos import router as repos_router
from src.schemas import DATASET_REF_PATTERN, PROJECT_NAME_PATTERN, StrictInput


class WeightsRunCreate(StrictInput):
    """Build a layer's coverage weights on an Icechunk repo's grid: one row per polygon
    and grid cell it covers, into the layer's `weights` dataset on that grid."""

    kind: Literal["weights"]
    repo: str = Field(
        pattern=DATASET_REF_PATTERN,
        description="The registered repo whose grid the weights index (`<name>` or "
        "`public.<name>`; one you may read)",
    )
    layer: str = Field(
        pattern=DATASET_REF_PATTERN,
        description="The layer whose polygons are weighted (`<name>` or `public.<name>`)",
    )
    variable: str | None = Field(
        default=None,
        max_length=200,
        description="The repo variable whose grid is used; default: its first",
    )
    grid_name: str | None = Field(
        default=None,
        pattern=PROJECT_NAME_PATTERN,
        description="The grid's name; default: the repo's own (refused if they differ)",
    )
    weights_method: Literal["exactextract_coverage"] = Field(
        default="exactextract_coverage", description="How the weights are computed"
    )
    min_coverage: float = Field(
        default=0.9,
        ge=0,
        le=1,
        description="Polygons with less of their area inside the grid are left out",
    )
    dataset: str | None = Field(
        default=None,
        pattern=PROJECT_NAME_PATTERN,
        description="A name for the weights dataset if the layer has none on this "
        "grid yet; default: `<grid_name>_<layer>_weights`",
    )


class MeanArealRunCreate(StrictInput):
    """Average a repo variable over a layer's polygons, weighted by their coverage of
    its grid, for every written step in a window: into a timeseries dataset whose
    location layer is that layer, replacing the window's steps."""

    kind: Literal["mean_areal"]
    repo: str = Field(
        pattern=DATASET_REF_PATTERN,
        description="The registered repo the values come from (`<name>` or "
        "`public.<name>`; one you may read)",
    )
    variable: str = Field(max_length=200, description="The repo variable averaged")
    dataset: str = Field(
        pattern=PROJECT_NAME_PATTERN,
        description="The timeseries dataset written, in this project; its location "
        "layer's weights on the repo's grid are used",
    )
    start: datetime = Field(
        description="The window's first step (a forecast's reference_time, else "
        "value_time); without a zone, UTC"
    )
    end: datetime = Field(description="The window's last step, as start")
    unit: str | None = Field(
        default=None,
        max_length=64,
        description="The unit of the variable's values; default: its units attribute",
    )
    grid_name: str | None = Field(
        default=None,
        pattern=PROJECT_NAME_PATTERN,
        description="The grid's name; default: the repo's own (refused if they differ)",
    )
    min_coverage: float = Field(
        default=0.9,
        ge=0,
        le=1,
        description="A polygon gets no value at a step where less of its weight has data",
    )
    segment_steps: int = Field(
        default=365,
        gt=0,
        le=100_000,
        description="Steps (along the repo's append axis) a segment computes, rounded up "
        "to whole chunks; a run of several segments spreads them across pods",
    )

    @field_validator("start", "end")
    @classmethod
    def _in_utc(cls, value: datetime) -> datetime:
        return utc(value)

    @model_validator(mode="after")
    def _window(self) -> "MeanArealRunCreate":
        if self.end < self.start:
            raise ValueError("end is before start")
        return self


def shown_task(task: dict) -> dict:
    """A gridded run's task as its run shows it: its datasets as references."""
    shown = dict(task)
    shown["repo"] = task["repo"]["ref"]
    shown["layer"] = task["layer"]["ref"]
    if "weights" in task:
        shown["weights"] = [w["ref"] for w in task["weights"]]
    return shown


def start(
    session: Session,
    settings: Settings,
    kube: Kube | None,
    delegation: Delegation | None,
    sealer: Sealer | None,
    identity: Identity,
    project: Project,
    body: WeightsRunCreate | MeanArealRunCreate,
) -> Run:
    """Start a weights or mean areal run's job as the caller; 503 if gridded runs
    aren't configured."""
    if (
        kube is None
        or delegation is None
        or sealer is None
        or not settings.gridded_job_image
        or not settings.xpublish_internal_url
    ):
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE, detail="Gridded runs aren't configured"
        )
    if isinstance(body, WeightsRunCreate):
        task = _weights_task(session, project, body)
    else:
        task = _mean_areal_task(session, project, body)
    job = start_caller_job(
        session, settings, kube, delegation, sealer, identity, project, body.kind, "run"
    )
    run = Run(
        project_id=project.id,
        job_id=job.id,
        kind=body.kind,
        status=job.status.value,
        task=task,
        created_by=identity.subject,
    )
    session.add(run)
    commit_with_job(session, kube, job)
    session.refresh(run)
    return run


def _hold_source(target: Dataset, source: dict) -> None:
    """Record a timeseries' source on its first mean areal run, saved with the run;
    another source needs another dataset."""
    held = (target.properties or {}).get("mean_areal")
    if held is None:
        target.properties = {**(target.properties or {}), "mean_areal": source}
    elif held != source:
        raise _unprocessable(
            f"'{target.name}' holds {held['variable']} of {held['repo']} on grid "
            f"{held['grid_name']}: write another source into another dataset"
        )


def _unprocessable(detail: str) -> APIError:
    return APIError(status.HTTP_422_UNPROCESSABLE_CONTENT, detail)


def _repo(session: Session, project: Project, body) -> tuple[dict, Repo, str]:
    """The run's repo as its task names it, its entry, and its grid's name: the
    repo's own, or the one given when the repo has none."""
    owner, repo = find_repo(session, project, body.repo)
    names = {v["name"] for v in repo.variables}
    if body.variable is not None and body.variable not in names:
        raise _unprocessable(
            f"'{body.repo}' has no variable '{body.variable}' ({', '.join(sorted(names))})"
        )
    grid_name = repo.grid_name or body.grid_name
    if grid_name is None:
        raise _unprocessable(f"'{body.repo}' has no grid_name: give grid_name")
    if body.grid_name not in (None, grid_name):
        raise _unprocessable(
            f"grid_name '{body.grid_name}' differs from '{body.repo}''s '{grid_name}'"
        )
    ref = {"project": owner.name, "name": repo.name, "location": repo.location,
           "ref": qualify(owner, project, repo.name)}  # fmt: skip
    return ref, repo, grid_name


def _weights_task(session: Session, project: Project, body: WeightsRunCreate) -> dict:
    repo_ref, repo, grid_name = _repo(session, project, body)
    found = find_layer(session, project, body.layer)
    layer = found.dataset
    if "geometry_hash" not in {c["name"] for c in layer.columns or []}:
        raise APIError(
            status.HTTP_422_UNPROCESSABLE_CONTENT,
            f"'{body.layer}' was registered before layers had a geometry_hash "
            "column: register it again (and load its rows) to build weights",
        )
    return body.model_dump(exclude={"kind", "layer"}) | {
        "repo": repo_ref,
        "variable": body.variable or repo.variables[0]["name"],
        "grid_name": grid_name,
        "layer": {
            "project": found.project.name,
            "name": layer.name,
            "ref": qualify(found.project, project, layer.name),
            "columns": layer.columns,
        },
    }


def _mean_areal_task(
    session: Session, project: Project, body: MeanArealRunCreate
) -> dict:
    """The task: the repo, the dataset, its layer and the layer's weights on the
    repo's grid the run may use (this project's, then the layer's own project's). The
    dataset's first run records its source (``_hold_source``)."""
    repo_ref, repo, grid_name = _repo(session, project, body)
    if repo.first_step is None or not (
        body.start <= utc(repo.last_step) and body.end >= utc(repo.first_step)
    ):
        span = (
            f"{repo.first_step:%Y-%m-%dT%H:%MZ} to {repo.last_step:%Y-%m-%dT%H:%MZ}"
            if repo.first_step
            else "nothing yet"
        )
        raise _unprocessable(
            f"'{body.repo}' has no steps written in the window (it holds {span})"
        )
    target = session.scalar(
        select(Dataset).where(
            Dataset.project_id == project.id, Dataset.name == body.dataset
        )
    )
    if target is None:
        raise _unprocessable(f"'{body.dataset}' is not a dataset in '{project.name}'")
    ref = (target.properties or {}).get("location_layer")
    if target.kind != TIMESERIES or not ref:
        raise APIError(
            status.HTTP_422_UNPROCESSABLE_CONTENT,
            f"'{body.dataset}' isn't a timeseries dataset with a location layer",
        )
    found = find_layer(session, project, ref)
    owners = [project] if found.project.id == project.id else [project, found.project]
    weights: dict[str, dict] = {}
    for owner in owners:
        for w in find_weights(
            session, owner, qualify(found.project, owner, found.dataset.name)
        ):
            props = w.properties or {}
            weights.setdefault(props["grid_name"], {
                "project": owner.name, "name": w.name,
                "ref": qualify(owner, project, w.name),
                "layer": props["layer"], "grid_name": props["grid_name"],
            })  # fmt: skip
    if grid_name not in weights:
        raise _unprocessable(
            f"'{ref}' has no weights on grid {grid_name}: build them with a weights run"
        )
    _hold_source(target, {"repo": repo_ref["ref"], "variable": body.variable,
                          "grid_name": grid_name})  # fmt: skip
    return body.model_dump(mode="json", exclude={"kind"}) | {
        "repo": repo_ref,
        "grid_name": grid_name,
        "layer": {
            "project": found.project.name,
            "name": found.dataset.name,
            "ref": ref,
        },
        "weights": [weights[grid_name]],
    }


# --- what the module adds (ADR-0028) ----------------------------------------------


class GriddedRuns(RunRecord):
    """A gridded run's job writes its layer's weights datasets, or its mean areal
    dataset."""

    def writes(self, session: Session, job: Job, run: Any) -> set[str]:
        if run is None:
            return set()
        if job.kind == "mean_areal":
            return {run.task["dataset"]}
        project = session.get(Project, job.project_id)
        return {
            d.name for d in find_weights(session, project, run.task["layer"]["ref"])
        }


def _env(settings: Settings) -> list[dict[str, Any]]:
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


def _job_kind(name: str, entry: str, worker: str | None = None) -> JobKind:
    return JobKind(
        name, entry=entry, worker=worker, record=GriddedRuns(), sharded=bool(worker),
        image=lambda settings: settings.gridded_job_image, env=_env,
    )  # fmt: skip


def _shown(run: Run) -> dict:
    return {"task": shown_task(run.task)}


MODULE = Module(
    "gridded",
    routers=(repos_router,),
    job_kinds=(
        _job_kind("weights", "src.jobs.weights:build_weights"),
        _job_kind(
            "mean_areal",
            "src.jobs.mean_areal:mean_areal",
            worker="src.jobs.mean_areal:work_segments",
        ),
    ),  # fmt: skip
    run_kinds=(
        RunKind("weights", shown=_shown, body=WeightsRunCreate, start=start),
        RunKind("mean_areal", shown=_shown, body=MeanArealRunCreate, start=start),
    ),
)
