"""Gridded runs (ADR-0021): work over Icechunk repos, done by a job as its caller.

A weights run builds a layer's coverage weights on a repo's grid into the layer's
`weights` dataset on that grid (registered on first use, replaced whole by each run).
A mean areal run averages a repo variable over a layer's polygons with those weights,
for the written steps in a window, into a timeseries dataset keyed by the layer (the
window's steps replaced in one commit). The job reads the repo with read-only
credentials xpublish-api gives the caller, so only repos they may read can be used.

- ``POST /v1/projects/{name}/gridded-runs`` starts one (write role); 202.
- ``GET …/gridded-runs`` lists the project's, newest first; ``GET …/{id}`` follows one;
  ``GET …/{id}/logs`` reads its log; ``POST …/{id}/cancel`` stops it.
"""

import uuid
from datetime import datetime
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, status
from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy import select
from sqlalchemy.orm import Session

from src import job_logs
from src.access import project_roles
from src.dataset_types import TIMESERIES
from src.delegation import (
    Delegation,
    DelegationError,
    Sealer,
    get_delegation,
    get_sealer,
)
from src.errors import APIError
from src.jobs import ACTIVE, JobRefused, cancel, reconcile, start_job
from src.kube import Kube, KubeError, get_kube
from src.models import Dataset, GriddedRun, Job, Project, Role
from src.refs import qualify
from src.routes.datasets import _authorize_dataset_op, _layer, _weights
from src.routes.projects import (
    IdentityDep,
    ProjectName,
    SessionDep,
    SettingsDep,
    _authorize,
    _errors,
)
from src.schemas import (
    DATASET_REF_PATTERN,
    PROJECT_NAME_PATTERN,
    LogsOut,
    StrictInput,
)

router = APIRouter(prefix="/v1/projects/{name}/gridded-runs", tags=["gridded runs"])

KubeDep = Annotated[Kube | None, Depends(get_kube)]
REPO_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9_.\-]{0,199}$"
ACTIVE_STATUS = tuple(s.value for s in ACTIVE)


class WeightsRunCreate(StrictInput):
    """Build a layer's coverage weights on an Icechunk repo's grid: one row per polygon
    and grid cell it covers, into the layer's `weights` dataset on that grid."""

    kind: Literal["weights"]
    repo: str = Field(
        pattern=REPO_PATTERN,
        description="The Icechunk repo whose grid the weights index (one you may read)",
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
        pattern=REPO_PATTERN,
        description="The Icechunk repo the values come from (one you may read)",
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

    @model_validator(mode="after")
    def _window(self) -> "MeanArealRunCreate":
        if self.end < self.start:
            raise ValueError("end is before start")
        return self


GriddedRunCreate = Annotated[
    WeightsRunCreate | MeanArealRunCreate, Field(discriminator="kind")
]


class GriddedRunOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    kind: str = Field(description="weights | mean_areal")
    status: str = Field(description="queued | running | succeeded | failed | cancelled")
    task: dict[str, Any] = Field(description="What the run was asked to do")
    result: dict[str, Any] | None = Field(
        description="When it succeeded: the dataset written, its rows and snapshots"
    )
    error: str | None
    created_by: str
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None


def _out(run: GriddedRun) -> GriddedRunOut:
    """The run, with its task's datasets as references."""
    out = GriddedRunOut.model_validate(run)
    task = dict(run.task)
    task["layer"] = task["layer"]["ref"]
    if "weights" in task:
        task["weights"] = [w["ref"] for w in task["weights"]]
    out.task = task
    return out


def _sync(session: Session, kube: Kube | None, run: GriddedRun) -> None:
    """Bring a run up to date with its job (fail it if its pod died unreported)."""
    job = session.get(Job, run.job_id) if run.job_id else None
    if job is None:
        return
    if reconcile(kube, job) or run.status != job.status.value:
        run.status, run.error = job.status.value, job.error or run.error
        run.started_at = run.started_at or job.started_at
        run.finished_at = job.finished_at
        session.commit()


def _get(session: Session, project_id: uuid.UUID, run_id: uuid.UUID) -> GriddedRun:
    run = session.get(GriddedRun, run_id)
    if run is None or run.project_id != project_id:
        raise HTTPException(status.HTTP_404_NOT_FOUND, detail="Gridded run not found")
    return run


@router.post(
    "",
    operation_id="start_gridded_run",
    response_model=GriddedRunOut,
    status_code=status.HTTP_202_ACCEPTED,
    responses=_errors(401, 403, 404, 429, 502, 503),
)
def start_gridded_run(
    name: ProjectName,
    body: GriddedRunCreate,
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
    kube: KubeDep,
    delegation: Annotated[Delegation | None, Depends(get_delegation)],
    sealer: Annotated[Sealer | None, Depends(get_sealer)],
) -> GriddedRunOut:
    """Start a weights or mean areal run (write role): 202 with the run, followed with
    `GET …/gridded-runs/{id}`. The repo is read with your Icechunk access, so a repo
    you may not read fails the run."""
    project, my_role = _authorize_dataset_op(
        session, name, identity, settings, Role.WRITE
    )
    if (
        my_role is not None
        and not identity.has_any_role(settings.admin_roles)
        and project_roles(project.name)[my_role] not in identity.roles
    ):
        # The job acts with this token's roles (token exchange can't add any).
        raise APIError(
            status.HTTP_403_FORBIDDEN,
            f"Your access token doesn't carry your {my_role.value} role in "
            f"'{project.name}', so the run would go without it. Get a new token "
            "and retry.",
            code="token_refresh_required",
        )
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
    try:
        job = start_job(
            session, settings, kube, delegation, sealer,
            kind=body.kind, project=project,
            caller=identity.subject, caller_token=identity.token,
            caller_session=identity.session_id,
        )  # fmt: skip
    except JobRefused as exc:
        session.rollback()
        raise HTTPException(status.HTTP_429_TOO_MANY_REQUESTS, detail=str(exc)) from exc
    except DelegationError as exc:
        session.rollback()
        raise HTTPException(
            status.HTTP_502_BAD_GATEWAY,
            detail="Couldn't get a token for the job to act as you; sign in again and retry",
        ) from exc
    except KubeError as exc:
        session.rollback()
        raise HTTPException(
            status.HTTP_502_BAD_GATEWAY, detail="Couldn't start the run's job"
        ) from exc
    run = GriddedRun(
        project_id=project.id,
        job_id=job.id,
        kind=body.kind,
        status=job.status.value,
        task=task,
        created_by=identity.subject,
    )
    session.add(run)
    session.commit()
    session.refresh(run)
    return _out(run)


def _weights_task(session: Session, project: Project, body: WeightsRunCreate) -> dict:
    found = _layer(session, project, body.layer)
    layer = found.dataset
    if "geometry_hash" not in {c["name"] for c in layer.columns or []}:
        raise APIError(
            status.HTTP_422_UNPROCESSABLE_CONTENT,
            f"'{body.layer}' has no geometry_hash column: reload it to build weights",
        )
    return body.model_dump(exclude={"kind", "layer"}) | {
        "layer": {
            "project": found.project.name,
            "name": layer.name,
            "ref": qualify(found.project, project, layer.name),
            "columns": layer.columns,
        }
    }


def _mean_areal_task(
    session: Session, project: Project, body: MeanArealRunCreate
) -> dict:
    """The task: the dataset, its layer and the layer's weights the run may use (this
    project's, then the layer's own project's), one per grid."""
    target = session.scalar(
        select(Dataset).where(
            Dataset.project_id == project.id, Dataset.name == body.dataset
        )
    )
    if target is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"No dataset '{body.dataset}'")
    ref = (target.properties or {}).get("location_layer")
    if target.kind != TIMESERIES or not ref:
        raise APIError(
            status.HTTP_422_UNPROCESSABLE_CONTENT,
            f"'{body.dataset}' isn't a timeseries dataset with a location layer",
        )
    found = _layer(session, project, ref)
    owners = [project] if found.project.id == project.id else [project, found.project]
    weights: dict[str, dict] = {}
    for owner in owners:
        for w in _weights(
            session, owner, qualify(found.project, owner, found.dataset.name)
        ):
            props = w.properties or {}
            weights.setdefault(props["grid_name"], {
                "project": owner.name, "name": w.name,
                "ref": qualify(owner, project, w.name),
                "layer": props["layer"], "grid_name": props["grid_name"],
            })  # fmt: skip
    if body.grid_name is not None:
        weights = {k: v for k, v in weights.items() if k == body.grid_name}
    if not weights:
        raise APIError(
            status.HTTP_422_UNPROCESSABLE_CONTENT,
            f"'{ref}' has no weights"
            + (f" on grid {body.grid_name}" if body.grid_name else "")
            + ": build them with a weights run",
        )
    return body.model_dump(mode="json", exclude={"kind"}) | {
        "layer": {
            "project": found.project.name,
            "name": found.dataset.name,
            "ref": ref,
        },
        "weights": list(weights.values()),
    }


@router.get(
    "",
    operation_id="list_gridded_runs",
    response_model=list[GriddedRunOut],
    responses=_errors(401, 404),
)
def list_gridded_runs(
    name: ProjectName,
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
    kube: KubeDep,
    limit: Annotated[int, Query(ge=1, le=500, description="Runs per page")] = 50,
    before: Annotated[
        datetime | None,
        Query(description="Only runs started before this (the next page)"),
    ] = None,
) -> list[GriddedRunOut]:
    """The project's gridded runs, newest first. Needs the read role."""
    project, _ = _authorize(session, name, identity, settings, Role.READ)
    query = select(GriddedRun).where(GriddedRun.project_id == project.id)
    if before is not None:
        query = query.where(GriddedRun.created_at < before)
    runs = session.scalars(
        query.order_by(GriddedRun.created_at.desc()).limit(limit)
    ).all()
    for run in runs:
        if run.status in ACTIVE_STATUS:  # finished runs don't change
            _sync(session, kube, run)
    return [_out(r) for r in runs]


@router.get(
    "/{run_id}",
    operation_id="get_gridded_run",
    response_model=GriddedRunOut,
    responses=_errors(401, 404),
)
def get_gridded_run(
    name: ProjectName,
    run_id: uuid.UUID,
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
    kube: KubeDep,
) -> GriddedRunOut:
    """A gridded run's status and, once it has succeeded, what it wrote. Needs the
    read role."""
    project, _ = _authorize(session, name, identity, settings, Role.READ)
    run = _get(session, project.id, run_id)
    _sync(session, kube, run)
    return _out(run)


@router.get(
    "/{run_id}/logs",
    operation_id="read_gridded_run_logs",
    response_model=LogsOut,
    responses=_errors(401, 404),
)
def read_gridded_run_logs(
    name: ProjectName,
    run_id: uuid.UUID,
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
    kube: KubeDep,
    after: Annotated[
        int | None, Query(description="Only lines after this one (its `id`)")
    ] = None,
    limit: Annotated[int, Query(ge=1, le=10_000)] = 1000,
) -> LogsOut:
    """A gridded run's log, oldest first. Poll with ``after`` (the last line's ``id``)
    until ``ended``. Needs the read role."""
    project, _ = _authorize(session, name, identity, settings, Role.READ)
    run = _get(session, project.id, run_id)
    _sync(session, kube, run)
    lines = job_logs.read(session, run.job_id, after, limit) if run.job_id else []
    return LogsOut(lines=lines, ended=run.status not in ACTIVE_STATUS)


@router.post(
    "/{run_id}/cancel",
    operation_id="cancel_gridded_run",
    response_model=GriddedRunOut,
    responses=_errors(401, 403, 404, 409, 502, 503),
)
def cancel_gridded_run(
    name: ProjectName,
    run_id: uuid.UUID,
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
    kube: KubeDep,
) -> GriddedRunOut:
    """Stop a gridded run that's queued or running; what it would have written isn't
    (a run commits once, at its end). Needs the write role."""
    project, _ = _authorize(session, name, identity, settings, Role.WRITE)
    run = _get(session, project.id, run_id)
    _sync(session, kube, run)
    job = session.get(Job, run.job_id) if run.job_id else None
    if job is None or job.status not in ACTIVE:
        raise HTTPException(
            status.HTTP_409_CONFLICT, detail=f"Run is {run.status}, not going"
        )
    if kube is None:
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Gridded runs aren't configured; can't stop the job",
        )
    try:
        cancel(kube, job)
    except KubeError as exc:
        raise HTTPException(
            status.HTTP_502_BAD_GATEWAY, detail="Couldn't stop the job"
        ) from exc
    run.status, run.finished_at = job.status.value, job.finished_at
    session.commit()
    session.refresh(run)
    return _out(run)
