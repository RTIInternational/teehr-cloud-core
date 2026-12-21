"""Saved dashboards: specs (``dashboard_spec``) over a project's evaluations.

Readers list, read and validate them; writers save and delete them. A saved
dashboard comes with ``sources``: the run each evaluation it reads shows (its latest
succeeded run), so a client draws it without looking runs up itself.
"""

from datetime import datetime
from typing import Annotated, Any

from fastapi import APIRouter, Body, Depends, HTTPException, Path, Response, status
from pydantic import BaseModel, Field, ValidationError
from pydantic.json_schema import WithJsonSchema
from sqlalchemy import select
from sqlalchemy.orm import Session

from src import dashboards
from src.dashboard_spec import Values, load_dashboard, stored_dashboard
from src.errors import problem
from src.models import Dashboard, Project, Role
from src.routes.projects import (
    IdentityDep,
    ProjectName,
    SessionDep,
    SettingsDep,
    authorize,
    error_responses,
)
from src.schemas import ValidationProblem
from src.tables import TableError, TableForbidden, TableMissing, Tables, get_tables
from src.values import ValuesProblem, hydrograph

router = APIRouter(prefix="/v1/projects/{name}/dashboards", tags=["dashboards"])

DASHBOARD_SCHEMA = "DashboardSpec"
#: A dashboard spec, as JSON: checked by the API, documented as its schema.
DashboardJson = Annotated[
    dict[str, Any],
    WithJsonSchema({"allOf": [{"$ref": f"#/components/schemas/{DASHBOARD_SCHEMA}"}]}),
]

#: Values a hydrograph reads per dataset (its lowest and highest per bucket beyond).
LIVE_POINTS = 20_000

DASHBOARD_PATTERN = r"^[a-z][a-z0-9_]{0,63}$"
DashboardName = Annotated[
    str, Path(pattern=DASHBOARD_PATTERN, description="The dashboard's name")
]


class SourceRunOut(BaseModel):
    """The run a dashboard shows for one evaluation."""

    evaluation: str
    evaluation_version: int = Field(description="The evaluation's latest version")
    run_id: str | None = Field(description="Its latest succeeded run (null: none yet)")
    run_version: int | None = Field(
        description="The version that run ran (below evaluation_version: the latest "
        "hasn't run yet)"
    )
    finished_at: datetime | None


class DashboardOut(BaseModel):
    name: str
    title: str
    version: int = Field(description="Goes up each time the spec changes")
    created_by: str
    created_by_name: str | None = None
    created_at: datetime
    updated_by: str
    updated_by_name: str | None = Field(
        default=None, description="Who last changed it, by name"
    )
    updated_at: datetime
    evaluations: list[str] = Field(description="The evaluations it reads")
    spec: DashboardJson | None = Field(
        default=None, description="The spec, as saved (not in lists)"
    )
    sources: list[SourceRunOut] | None = Field(
        default=None,
        description="Each evaluation it reads, with the run it shows (not in lists; "
        "empty when the stored spec no longer validates)",
    )


class DashboardCheckOut(BaseModel):
    """Whether a spec would save, and what it would show."""

    valid: bool
    errors: list[ValidationProblem]
    warnings: list[str] = Field(
        description="E.g. an evaluation with no succeeded run (its panels are empty)"
    )
    sources: list[SourceRunOut]


class ValuesIn(BaseModel):
    """A hydrograph to draw: a panel's values source and the series chosen."""

    values: Annotated[
        dict[str, Any],
        WithJsonSchema({"allOf": [{"$ref": "#/components/schemas/DashboardValues"}]}),
    ] = Field(description="The panel's source.values")
    key: str = Field(min_length=1, description="The series, e.g. the chosen gage")
    unit: str | None = Field(
        default=None, description="Values in this unit (default: the first dataset's)"
    )


class ValueRow(BaseModel):
    dataset: str
    series_key: str | None
    reference_time: datetime | None
    member: str | None
    value_time: datetime | None
    value: float | None


class ValuesOut(BaseModel):
    unit: str | None = Field(description="The values' unit")
    thinned: bool = Field(
        description="Some dataset had more values than drawn: its lowest and highest "
        "per time bucket"
    )
    rows: list[ValueRow]


def _sources(runs: list[dashboards.SourceRun]) -> list[SourceRunOut]:
    return [
        SourceRunOut(**{**vars(r), "run_id": str(r.run_id) if r.run_id else None})
        for r in runs
    ]


def _out(
    session: Session, project: Project, d: Dashboard, full: bool = False
) -> DashboardOut:
    spec = stored_dashboard(d.spec)
    out = DashboardOut(
        name=d.name,
        title=str(d.spec.get("title") or d.name),
        version=d.version,
        created_by=d.created_by,
        created_by_name=d.created_by_name,
        created_at=d.created_at,
        updated_by=d.updated_by,
        updated_by_name=d.updated_by_name,
        updated_at=d.updated_at,
        evaluations=sorted(
            spec.evaluations()
            if spec is not None
            else dashboards.referenced_evaluations(d.spec)
        ),
    )
    if full:
        out.spec = d.spec
        runs = dashboards.resolve_runs(session, project, spec) if spec else []
        out.sources = _sources(runs)
    return out


def _problems(exc: ValidationError) -> list[dict[str, Any]]:
    return [
        {"loc": ["body", *map(str, e["loc"])], "msg": e["msg"], "type": e["type"]}
        for e in exc.errors(include_url=False)
    ]


def _references(problems: list[str]) -> list[dict[str, Any]]:
    return [{"loc": ["body"], "msg": p, "type": "reference"} for p in problems]


def _not_found() -> HTTPException:
    return HTTPException(status.HTTP_404_NOT_FOUND, detail="Dashboard not found")


@router.get(
    "",
    operation_id="list_dashboards",
    response_model=list[DashboardOut],
    response_model_exclude_none=True,
    responses=error_responses(401, 404),
)
def list_dashboards(
    name: ProjectName, session: SessionDep, identity: IdentityDep, settings: SettingsDep
):
    """The project's saved dashboards (without their specs). Needs the read role."""
    project, _ = authorize(session, name, identity, settings, Role.READ)
    rows = session.scalars(
        select(Dashboard)
        .where(Dashboard.project_id == project.id)
        .order_by(Dashboard.name)
    )
    return [_out(session, project, d) for d in rows]


@router.post(
    "/validate",
    operation_id="validate_dashboard",
    response_model=DashboardCheckOut,
    responses=error_responses(401, 404),
)
def validate_dashboard(
    name: ProjectName,
    spec: Annotated[DashboardJson, Body(description="A dashboard spec, as JSON")],
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
):
    """Check a spec against the schema and the project's evaluations and runs, as
    saving would (200 either way), and say which run each evaluation would show, so
    an editor can preview a spec before it's saved. Warnings name columns and levels
    the spec uses that those runs' results don't have. Needs the read role."""
    project, _ = authorize(session, name, identity, settings, Role.READ)
    try:
        parsed = load_dashboard(spec)
    except ValidationError as exc:
        return DashboardCheckOut(
            valid=False, errors=_problems(exc), warnings=[], sources=[]
        )
    problems = dashboards.check_references(session, project, parsed)
    if problems:
        return DashboardCheckOut(
            valid=False, errors=_references(problems), warnings=[], sources=[]
        )
    runs = dashboards.resolve_runs(session, project, parsed)
    warnings = [
        f"evaluation {r.evaluation!r} has no succeeded run yet: its panels will be "
        "empty"
        for r in runs
        if r.run_id is None
    ]
    warnings += dashboards.check_columns(session, project, parsed, runs)
    return DashboardCheckOut(
        valid=True, errors=[], warnings=warnings, sources=_sources(runs)
    )


@router.post(
    "/values",
    operation_id="dashboard_values",
    response_model=ValuesOut,
    responses=error_responses(401, 403, 404, 502, 503),
)
def dashboard_values(
    name: ProjectName,
    body: ValuesIn,
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
    tables: Annotated[Tables | None, Depends(get_tables)],
):
    """A hydrograph panel's rows: the series, its matching series in the other
    datasets, over the period, in one unit, read as you. Each dataset gives at most
    20,000 values (its lowest and highest per time bucket beyond: ``thinned``).
    Needs the read role."""
    project, _ = authorize(session, name, identity, settings, Role.READ)
    try:
        values = Values.model_validate(body.values)
    except ValidationError as exc:
        errors = [
            {"loc": ["body", "values", *map(str, e["loc"])], "msg": e["msg"],
             "type": e["type"]}
            for e in exc.errors(include_url=False)
        ]  # fmt: skip
        return problem(422, errors[0]["msg"], errors=errors)
    if tables is None:
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE, "Table storage is not configured"
        )
    try:
        drawn = hydrograph(
            session, project, tables, identity.token, values, body.key, body.unit,
            LIVE_POINTS,
        )  # fmt: skip
    except ValuesProblem as exc:
        raise HTTPException(exc.status, str(exc)) from exc
    except TableForbidden as exc:
        raise HTTPException(
            status.HTTP_403_FORBIDDEN, "The catalog refused reading the values"
        ) from exc
    except TableMissing as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, str(exc)) from exc
    except TableError as exc:
        raise HTTPException(
            status.HTTP_502_BAD_GATEWAY, "The catalog could not read the values"
        ) from exc
    return ValuesOut(
        unit=drawn.unit, thinned=drawn.thinned, rows=drawn.rows.to_pylist()
    )


@router.get(
    "/{dashboard}",
    operation_id="get_dashboard",
    response_model=DashboardOut,
    responses=error_responses(401, 404),
)
def get_dashboard(
    name: ProjectName,
    dashboard: DashboardName,
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
):
    """A saved dashboard: its spec, and the run each evaluation it reads shows.
    Needs the read role."""
    project, _ = authorize(session, name, identity, settings, Role.READ)
    found = dashboards.get_dashboard(session, project, dashboard)
    if found is None:
        raise _not_found()
    return _out(session, project, found, full=True)


@router.put(
    "/{dashboard}",
    operation_id="save_dashboard",
    response_model=DashboardOut,
    responses={
        201: {"model": DashboardOut, "description": "Saved as a new dashboard"},
        **error_responses(401, 403, 404),
    },  # fmt: skip
)
def save_dashboard(
    name: ProjectName,
    dashboard: DashboardName,
    spec: Annotated[DashboardJson, Body(description="A dashboard spec, as JSON")],
    response: Response,
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
):
    """Create or update a dashboard (422 with every problem: the spec's, or
    evaluations and runs it names that aren't in the project). A spec that means
    the same as the saved one keeps its version. Needs the write role."""
    project, _ = authorize(session, name, identity, settings, Role.WRITE)
    try:
        saved, created = dashboards.save_dashboard(
            session, project, dashboard, spec, identity.subject
        )
    except ValidationError as exc:
        errors = _problems(exc)
        return problem(422, errors[0]["msg"], errors=errors)
    except dashboards.BadReferences as exc:
        return problem(422, exc.problems[0], errors=_references(exc.problems))
    session.commit()
    session.refresh(saved)
    if created:
        response.status_code = status.HTTP_201_CREATED
    return _out(session, project, saved, full=True)


@router.delete(
    "/{dashboard}",
    operation_id="delete_dashboard",
    status_code=status.HTTP_204_NO_CONTENT,
    responses=error_responses(401, 403, 404),
)
def delete_dashboard(
    name: ProjectName,
    dashboard: DashboardName,
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
):
    """Delete a dashboard (the evaluations and runs it reads stay). Needs the write
    role."""
    project, _ = authorize(session, name, identity, settings, Role.WRITE)
    found = dashboards.get_dashboard(session, project, dashboard)
    if found is None:
        raise _not_found()
    session.delete(found)
    session.commit()
