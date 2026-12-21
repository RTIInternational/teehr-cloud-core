"""Evaluation runs (Phase 5): what the evaluation module adds to runs (ADR-0028).

``POST /v1/projects/{name}/runs/plan`` checks an evaluation spec against the
project's datasets (and ``public.<name>`` ones) and says what a run will do, or
everything that stops it, as 422 ``errors``; nothing runs. Runs of a saved
evaluation start at ``POST .../evaluations/{slug}/runs`` and are followed like every
run (``src.routes.runs``); ``GET .../runs/{id}/results`` reads one's results.

A version's results table keeps every run's rows (``run_id`` says which; read as a
dataset, it shows them all); pairs and state hold the latest run's.

A run's job also asks, with its job grant:

- ``POST /v1/job-grants/run-table``: one of a run's tables (``results``,
  ``pairs``, ``state``: ``<kind>_<slug>_v<version>``), created as the caller and
  registered (runs may write them; the caller needn't be able to register untyped
  datasets).
- ``POST /v1/job-grants/work``, ``DELETE /v1/job-grants/work``: URLs to put and get
  a run's work files (its shards' state parts, ADR-0017) in the staging bucket, under
  ``runs/<run id>/``, and their deletion (also when the job finishes).
"""

import re
import uuid
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Body, Depends, HTTPException, Query, Request, status
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.orm import Session
from teehr_core.metrics.units import result_factors
from teehr_core.model.units import Conversion
from teehr_core.spec import load_spec

from src.auth import Identity
from src.config import Settings
from src.dataset_types import TABLE
from src.delegation import Delegation, Sealer, get_delegation, get_sealer
from src.errors import problem
from src.evaluations import EVALUATION, SpecProblems, plan
from src.formats import ARROW_STREAM, PARQUET
from src.geometry import GEOJSON
from src.kube import Kube, get_kube
from src.models import Dataset, EvaluationVersion, Job, Project, Role, Run
from src.places import placer
from src.registry import GrantContext, JobKind, Outcome, RunKind
from src.routes.datasets import (
    TablesDep,
    distinct_rows,
    read_dataset_rows,
    require_tables,
)
from src.routes.job_grants import JobDep, caller_token
from src.routes.jobs import RunRecord, find_run
from src.routes.projects import (
    IdentityDep,
    ProjectName,
    SessionDep,
    SettingsDep,
    authorize,
    error_responses,
)
from src.schemas import DataPageOut, DatasetColumn, DistinctOut, SpecJson
from src.staging import Staging, get_staging
from src.tables import TableError, TableExists, Tables, get_tables

router = APIRouter(prefix="/v1/projects/{name}/runs", tags=["runs"])
grants = APIRouter(prefix="/v1/job-grants", include_in_schema=False)

#: An evaluation run's job kind.
RUN_JOB = "run"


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


# --- what a run's job asks for ------------------------------------------------


RUN_TABLES = {
    "results": "Results",
    "pairs": "Pairs",
    "state": "Metric state (per group and month)",
}


class RunTable(BaseModel):
    kind: Literal["results", "pairs", "state"] = "results"
    columns: list[DatasetColumn] = Field(min_length=1, max_length=1000)


@grants.post("/run-table")
def run_table(
    body: RunTable,
    job: JobDep,
    session: SessionDep,
    delegation: Annotated[Delegation | None, Depends(get_delegation)],
    sealer: Annotated[Sealer | None, Depends(get_sealer)],
    tables: Annotated[Tables | None, Depends(get_tables)],
) -> dict:
    """Create and register one of a run's tables (``<kind>_<slug>_v<version>``) as
    the caller, or confirm the one there has these columns."""
    run = RECORD.find(session, job)
    if job.kind != RUN_JOB or run is None or not run.task:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Not a run's job")
    if tables is None:
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "No table storage")
    project = session.get(Project, job.project_id)
    name = f"{body.kind}_{run.task['evaluation']}_v{run.task['version']}"
    columns = [c.model_dump(exclude_none=True) for c in body.columns]
    existing = session.scalar(
        select(Dataset).where(Dataset.project_id == project.id, Dataset.name == name)
    )
    if existing is not None:
        if existing.columns != columns:
            raise HTTPException(
                status.HTTP_409_CONFLICT,
                f"'{name}' has other columns than this run's {body.kind} (an "
                "earlier engine's?); delete it and run again",
            )
        return {"dataset": name, "created": False}
    token, _ = caller_token(job, session, delegation, sealer)
    try:
        tables.create_table(token, project.name, name, columns, None)
    except TableExists as exc:
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            f"A table '{name}' exists in '{project.name}' but isn't a registered dataset",
        ) from exc
    except TableError as exc:
        raise HTTPException(
            status.HTTP_502_BAD_GATEWAY, "The catalog could not create the table"
        ) from exc
    session.add(
        Dataset(
            project_id=project.id,
            name=name,
            kind=TABLE,
            description=(
                f"{RUN_TABLES[body.kind]} of evaluation '{run.task['evaluation']}' "
                f"version {run.task['version']}"
                + (
                    "; every run's rows (run_id says which)"
                    if body.kind == "results"
                    else "; the latest run's"
                )
            ),  # fmt: skip
            columns=columns,
            properties={
                "evaluation": run.task["evaluation"],
                "version": run.task["version"],
                "run_table": body.kind,
            },
            table_identifier=f"{project.name}.{name}",
            created_by=job.created_by,
        )
    )
    session.commit()
    return {"dataset": name, "created": True}


_WORK_NAME = re.compile(r"^[A-Za-z0-9_\-]+(/[A-Za-z0-9_\-][A-Za-z0-9_.\-]*)*$")
WORK_URL_TTL = 6 * 3600


def _work_prefix(run: Run) -> str:
    return f"runs/{run.id}/"


class WorkFiles(BaseModel):
    put: list[str] = Field(default_factory=list, max_length=1000)
    get: list[str] = Field(default_factory=list, max_length=10_000)


def _run_staging(
    job: Job, session: Session, staging: Staging | None
) -> tuple[Run, Staging]:
    run = RECORD.find(session, job)
    if job.kind != RUN_JOB or run is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Not a run's job")
    if staging is None:
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "No staging")
    return run, staging


@grants.post("/work")
def work_urls(
    body: WorkFiles,
    job: JobDep,
    session: SessionDep,
    staging: Annotated[Staging | None, Depends(get_staging)],
) -> dict:
    """URLs to put and get the run's work files (names relative to its prefix)."""
    run, staging = _run_staging(job, session, staging)
    bad = [n for n in body.put + body.get if not _WORK_NAME.match(n) or len(n) > 200]
    if bad:
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_CONTENT, f"Bad work file name: {bad[0]}"
        )
    prefix = _work_prefix(run)
    return {
        "put": {
            n: staging.internal_upload_url(prefix + n, WORK_URL_TTL) for n in body.put
        },
        "get": {n: staging.download_url(prefix + n, WORK_URL_TTL) for n in body.get},
    }


@grants.delete("/work")
def delete_work(
    job: JobDep,
    session: SessionDep,
    staging: Annotated[Staging | None, Depends(get_staging)],
) -> dict:
    """Delete the run's work files."""
    run, staging = _run_staging(job, session, staging)
    return {"deleted": staging.delete_prefix(_work_prefix(run))}


class EvaluationRuns(RunRecord):
    """An evaluation run's job: its work files go when it finishes, and it writes
    its version's tables."""

    def finished(self, ctx: GrantContext, job: Job, run: Any, outcome: Outcome) -> None:
        if run is not None and ctx.staging is not None:
            try:
                ctx.staging.delete_prefix(_work_prefix(run))
            except Exception:  # noqa: BLE001 - leftovers don't change the outcome
                pass
        super().finished(ctx, job, run, outcome)

    def writes(self, session: Session, job: Job, run: Any) -> set[str]:
        if run is None or not run.task:
            return set()
        t = run.task
        return {f"{k}_{t['evaluation']}_v{t['version']}" for k in RUN_TABLES}


RECORD = EvaluationRuns()


def _shown(run: Run) -> dict:
    task = run.task or {}
    return {k: task.get(k) for k in ("evaluation", "version", "results_dataset")}


JOB_KIND = JobKind(
    RUN_JOB,
    entry="src.jobs.run:run_evaluation",
    worker="src.jobs.run:work_shards",
    record=RECORD,
    sharded=True,
)
RUN_KIND = RunKind(EVALUATION, shown=_shown, listed_by_default=True)
