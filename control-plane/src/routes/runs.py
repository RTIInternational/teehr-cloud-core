"""Runs (Phase 5): evaluation runs, and gridded runs (weights, mean areal; ADR-0021).

``GET /v1/projects/{name}/runs`` lists the project's runs, newest first (evaluation
runs unless ``kind`` asks for others). ``POST /v1/projects/{name}/runs`` starts a
weights or mean areal run; runs of a saved evaluation start at
``POST .../evaluations/{slug}/runs``. ``GET .../runs/{id}`` follows any run, with its
logs and cancel. ``POST .../runs/plan`` checks an evaluation spec against the
project's datasets (and ``public.<name>`` ones) and says what a run will do, or
everything that stops it, as 422 ``errors``; nothing runs. ``GET .../runs/{id}/results``
reads an evaluation run's results.

A version's results table keeps every run's rows (``run_id`` says which; read as a
dataset, it shows them all); pairs and state hold the latest run's.
"""

import uuid
from datetime import datetime
from typing import Annotated, Any

from fastapi import APIRouter, Body, Depends, HTTPException, Query, Request, status
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.orm import Session
from teehr_core.metrics.units import result_factors
from teehr_core.model.units import Conversion
from teehr_core.spec import load_spec

from src.auth import Identity
from src.config import Settings
from src.delegation import Delegation, Sealer, get_delegation, get_sealer
from src.errors import APIError, problem
from src.evaluations import EVALUATION, SpecProblems, plan
from src.formats import ARROW_STREAM, PARQUET
from src.geometry import GEOJSON
from src.kube import GRIDDED, Kube, get_kube
from src.models import EvaluationVersion, JobStatus, Project, Role, Run
from src.places import placer
from src.routes import gridded_runs
from src.routes.datasets import (
    TablesDep,
    authorize_dataset_op,
    distinct_rows,
    read_dataset_rows,
    require_tables,
)
from src.routes.jobs import (
    find_run,
    latest_runs,
    require_token_role,
    run_logs,
    stop_run,
)
from src.routes.projects import (
    IdentityDep,
    ProjectName,
    SessionDep,
    SettingsDep,
    authorize,
    error_responses,
)
from src.schemas import DataPageOut, DistinctOut, LogsOut, SpecJson

router = APIRouter(prefix="/v1/projects/{name}/runs", tags=["runs"])

#: Every kind of run.
RUN_KINDS = frozenset({EVALUATION, *GRIDDED})


class ConversionOut(BaseModel):
    scale: float
    offset: float


class PlannedInputOut(BaseModel):
    dataset: str = Field(
        description="As the spec names it (`<name>` or `public.<name>`)"
    )
    side: str = Field(description="primary | secondary")
    role: str
    variable: str | None
    unit: str | None = Field(description="The unit the dataset is stored in")
    period: str | None
    conversion: ConversionOut = Field(
        description="value × scale + offset gives the evaluation unit"
    )


class PlannedRelationOut(BaseModel):
    dataset: str
    reversed: bool = Field(
        description="The crosswalk's left keys are the secondary side's series"
    )


class PlannedStageOut(BaseModel):
    group_by: list[str]
    columns: list[str] = Field(
        description="The stage's result columns, besides group_by"
    )


class PlanOut(BaseModel):
    unit: str | None = Field(
        description="The evaluation unit (output.unit, else the primary's)"
    )
    inputs: list[PlannedInputOut]
    relation: PlannedRelationOut | None
    stages: list[PlannedStageOut]
    warnings: list[str] = Field(
        default_factory=list,
        description=(
            "What the spec does that it may not expect, e.g. that every run is full"
        ),
    )


@router.post(
    "/plan",
    operation_id="plan_run",
    response_model=PlanOut,
    responses=error_responses(401, 404),
)
def plan_run(
    name: ProjectName,
    spec: Annotated[
        SpecJson,
        Body(description="An evaluation spec (teehr-shared-eval-spec v1), as JSON"),
    ],
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
):
    """Check an evaluation spec against the project's datasets, without running it.

    Checks the spec's shape, that every dataset it names exists (`<name>` here,
    `public.<name>` in the public project), and everything the engine can check
    without the data: roles, units and conversions, periods, the crosswalk linking
    the inputs, fields and metric options. Needs the read role.
    """
    project, _ = authorize(session, name, identity, settings, Role.READ)
    try:
        summary = plan(session, project, spec)
    except SpecProblems as exc:
        first = exc.errors[0]["msg"] if exc.errors else "Invalid spec"
        return problem(422, first, errors=exc.errors)
    return PlanOut.model_validate(summary, from_attributes=True)


# --- runs ---------------------------------------------------------------------


class RunOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    kind: str = Field(description="evaluation | weights | mean_areal")
    evaluation: str | None = Field(description="An evaluation run's evaluation (slug)")
    version: int | None = Field(description="The evaluation version it ran")
    status: str = Field(description="queued | running | succeeded | failed | cancelled")
    results_dataset: str | None = Field(
        description=(
            "An evaluation run's results table: results_<slug>_v<version>, which keeps "
            "every run's rows (run_id says which); GET .../runs/{id}/results reads this "
            "run's"
        )
    )
    task: dict[str, Any] | None = Field(
        description=(
            "What a weights or mean areal run was asked to do; none for an evaluation "
            "run (its evaluation and version say)"
        )
    )
    result: dict[str, Any] | None = Field(
        description=(
            "When it succeeded: an evaluation run's rows, each input's snapshot and "
            "engine version; a gridded run's dataset written, its rows and snapshots"
        )
    )
    error: str | None
    created_by: str
    created_by_name: str | None = Field(
        default=None, description="Who started it, by name (username, else email)"
    )
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None


def run_out(run: Run) -> RunOut:
    task = run.task or {}
    return RunOut(
        id=run.id, kind=run.kind, evaluation=task.get("evaluation"),
        version=task.get("version"), status=run.status,
        results_dataset=task.get("results_dataset"),
        task=gridded_runs.shown_task(task) if run.kind in GRIDDED else None,
        result=run.result, error=run.error, created_by=run.created_by,
        created_by_name=run.created_by_name,
        created_at=run.created_at, started_at=run.started_at,
        finished_at=run.finished_at,
    )  # fmt: skip


@router.post(
    "",
    operation_id="start_project_run",
    response_model=RunOut,
    status_code=status.HTTP_202_ACCEPTED,
    responses=error_responses(401, 403, 404, 429, 502, 503),
)
def start_project_run(
    name: ProjectName,
    body: gridded_runs.GriddedRunCreate,
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
    kube: Annotated[Kube | None, Depends(get_kube)],
    delegation: Annotated[Delegation | None, Depends(get_delegation)],
    sealer: Annotated[Sealer | None, Depends(get_sealer)],
):
    """Start a weights or mean areal run (write role): 202 with the run, followed with
    `GET …/runs/{id}`. The repo is read with your Icechunk access, so a repo you may
    not read fails the run. Evaluation runs start at `POST …/evaluations/{slug}/runs`."""
    project, my_role = authorize_dataset_op(
        session, name, identity, settings, Role.WRITE
    )
    require_token_role(project, my_role, identity, settings, "run")
    run = gridded_runs.start(
        session, settings, kube, delegation, sealer, identity, project, body
    )
    return run_out(run)


@router.get(
    "",
    operation_id="list_project_runs",
    response_model=list[RunOut],
    responses=error_responses(401, 404),
)
def list_project_runs(
    name: ProjectName,
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
    kube: Annotated[Kube | None, Depends(get_kube)],
    kind: Annotated[
        list[str] | None,
        Query(
            description="Only runs of these kinds (repeatable): evaluation, weights, "
            "mean_areal; default evaluation"
        ),
    ] = None,
    status_: Annotated[
        list[JobStatus] | None,
        Query(alias="status", description="Only runs in these states (repeatable)"),
    ] = None,
    before: Annotated[
        datetime | None,
        Query(
            description="Only runs started before this (the last one's created_at: "
            "the next page)"
        ),
    ] = None,
    limit: Annotated[int, Query(ge=1, le=500, description="Runs per page")] = 50,
):
    """The project's runs, newest first: its evaluation runs, unless ``kind`` asks
    for other kinds. Needs the read role."""
    project, _ = authorize(session, name, identity, settings, Role.READ)
    kinds = set(kind or [EVALUATION])
    if unknown := kinds - RUN_KINDS:
        raise APIError(
            status.HTTP_422_UNPROCESSABLE_CONTENT,
            f"No run kind {', '.join(sorted(unknown))}; the kinds are "
            f"{', '.join(sorted(RUN_KINDS))}",
        )
    where = [Run.status.in_([s.value for s in status_])] if status_ else []
    runs = latest_runs(session, kube, project, kinds, before, limit, *where)
    return [run_out(r) for r in runs]


@router.get(
    "/{run_id}",
    operation_id="get_run",
    response_model=RunOut,
    responses=error_responses(401, 404),
)
def get_run(
    name: ProjectName,
    run_id: uuid.UUID,
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
    kube: Annotated[Kube | None, Depends(get_kube)],
):
    """A run's status and, once it has succeeded, what it wrote. Needs the read
    role."""
    project, _ = authorize(session, name, identity, settings, Role.READ)
    return run_out(find_run(session, kube, project, run_id, RUN_KINDS))


@router.get(
    "/{run_id}/results",
    operation_id="read_run_results",
    response_model=DataPageOut,
    responses={
        **error_responses(400, 401, 403, 404, 409, 410, 502, 503),
        200: {
            "description": (
                "A page of the run's results: JSON by default, or Arrow / Parquet / "
                "GeoJSON (with output.geometry) when the Accept header asks (as "
                "reading a dataset)."
            ),
            "content": {
                ARROW_STREAM: {"schema": {"type": "string", "format": "binary"}},
                PARQUET: {"schema": {"type": "string", "format": "binary"}},
                GEOJSON: {"schema": {"type": "object"}},
            },
        },
    },
)
def read_run_results(
    request: Request,
    name: ProjectName,
    run_id: uuid.UUID,
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
    tables: TablesDep,
    kube: Annotated[Kube | None, Depends(get_kube)],
    columns: Annotated[
        str | None,
        Query(description="Comma-separated columns to return (default: all)"),
    ] = None,
    filter: Annotated[
        str | None,
        Query(max_length=2000, description="Rows to return, as when reading a dataset"),
    ] = None,
    limit: Annotated[int | None, Query(ge=1, description="Rows per page")] = None,
    cursor: Annotated[str | None, Query(description="From the previous page")] = None,
    count: Annotated[bool, Query(description="Also count the matching rows")] = False,
    geometry: Annotated[
        bool,
        Query(
            description=(
                "With output.geometry: give each row its place (and output.attributes); "
                "false leaves them out"
            )
        ),
    ] = True,
    unit: Annotated[
        str | None,
        Query(
            description=(
                "Return the results in this unit (UCUM) instead of the evaluation "
                "unit: each metric converts by its kind (errors by scale alone, "
                "squares by its square, ratios not across an offset); the filter's "
                "numbers are in it too. 422 unit_not_convertible names the columns "
                "that can't be. The response's unit is in X-Unit."
            )
        ),
    ] = None,
):
    """A succeeded run's results: its rows of its version's results table (which
    keeps every run's), paged as reading a dataset. With ``output.geometry`` each
    row gets its place: GeoJSON geometry in JSON rows, a feature collection for
    ``Accept: application/geo+json``, GeoParquet / GeoArrow for Parquet and Arrow.
    Needs the read role."""
    project, run, dataset = _succeeded(session, identity, settings, kube, name, run_id)
    mine = f"run_id = '{run.id}'"
    place = None
    version = session.get(EvaluationVersion, run.evaluation_version_id)
    if geometry and version is not None:
        place = placer(
            session, project, identity, require_tables(tables), load_spec(version.spec)
        )
    units = _result_units(session, project, version) if version is not None else None
    return read_dataset_rows(
        request, name, dataset, session, identity, settings, tables,
        columns=columns, filter=f"({filter}) AND {mine}" if filter else mine,
        limit=limit, cursor=cursor, count=count, bbox=None, place=place,
        unit=unit, results=units,
    )  # fmt: skip


def _succeeded(
    session: Session,
    identity: Identity,
    settings: Settings,
    kube: Kube | None,
    name: str,
    run_id: uuid.UUID,
) -> tuple[Project, Run, str]:
    """A succeeded run the caller may read, and its results dataset (409 before)."""
    project, _ = authorize(session, name, identity, settings, Role.READ)
    run = find_run(session, kube, project, run_id, (EVALUATION,))
    dataset = (run.task or {}).get("results_dataset")
    if run.status != "succeeded" or not dataset:
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            detail=f"The run is {run.status}; its results come once it succeeds",
        )
    return project, run, dataset


@router.get(
    "/{run_id}/results/distinct",
    operation_id="read_run_results_distinct",
    response_model=DistinctOut,
    responses=error_responses(400, 401, 403, 404, 409, 502, 503),
)
def read_run_results_distinct(
    name: ProjectName,
    run_id: uuid.UUID,
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
    tables: TablesDep,
    kube: Annotated[Kube | None, Depends(get_kube)],
    columns: Annotated[
        str, Query(description="Comma-separated columns whose combinations to list")
    ],
    filter: Annotated[
        str | None,
        Query(max_length=2000, description="Rows to consider, as when reading"),
    ] = None,
) -> DistinctOut:
    """The distinct combinations of ``columns`` among the run's results (that the
    filter keeps), with their row counts, as for a dataset: e.g. a dashboard's filter
    options. Needs the read role."""
    project, run, dataset = _succeeded(session, identity, settings, kube, name, run_id)
    mine = f"run_id = '{run.id}'"
    return distinct_rows(
        name, dataset, session, identity, settings, tables, columns=columns,
        filter=f"({filter}) AND {mine}" if filter else mine, pin=f"run:{run.id}",
    )  # fmt: skip


def _result_units(session: Session, project, version: EvaluationVersion):
    """The results' unit (the evaluation unit: output.unit, else the primary's, as
    the datasets are now) and each column's conversion from it."""
    spec = load_spec(version.spec)
    unit = spec.output.unit
    if unit is None:
        try:
            unit = plan(session, project, version.spec).unit
        except SpecProblems:
            unit = None  # a dataset it read is gone: the unit can't be told

    def factors(scale: float, offset: float):
        return result_factors(spec, Conversion(scale, offset))

    return unit, factors


@router.get(
    "/{run_id}/logs",
    operation_id="read_run_logs",
    response_model=LogsOut,
    responses=error_responses(401, 404),
)
def read_run_logs(
    name: ProjectName,
    run_id: uuid.UUID,
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
    kube: Annotated[Kube | None, Depends(get_kube)],
    after: Annotated[
        int | None, Query(description="Only lines after this one (its `id`)")
    ] = None,
    limit: Annotated[int, Query(ge=1, le=10_000)] = 1000,
):
    """A run's log: its plan, each shard or segment (from every pod), its writes and
    outcome, oldest first. Poll with ``after`` (the last line's ``id``) to follow it
    until ``ended``. Needs the read role."""
    project, _ = authorize(session, name, identity, settings, Role.READ)
    return run_logs(
        session, find_run(session, kube, project, run_id, RUN_KINDS), after, limit
    )


@router.post(
    "/{run_id}/cancel",
    operation_id="cancel_run",
    response_model=RunOut,
    responses=error_responses(401, 403, 404, 409, 502, 503),
)
def cancel_run(
    name: ProjectName,
    run_id: uuid.UUID,
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
    kube: Annotated[Kube | None, Depends(get_kube)],
):
    """Stop a run that's queued or running. Its tables keep what an earlier run
    wrote (a run writes only as it finishes). Needs the write role."""
    project, _ = authorize(session, name, identity, settings, Role.WRITE)
    run = find_run(session, kube, project, run_id, RUN_KINDS)
    stop_run(session, kube, run)
    return run_out(run)
