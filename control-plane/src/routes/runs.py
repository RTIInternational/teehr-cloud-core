"""Runs: the project's runs of every kind (``runs`` rows; ADR-0028).

``GET /v1/projects/{name}/runs`` lists them, newest first (the kinds listed by
default, unless ``kind`` asks for others); ``GET .../runs/{id}`` follows one, with
its logs and cancel. ``POST .../runs`` starts a run of a kind that starts here (its
body's ``kind``). Run kinds come from ``src.registry``; their modules add their own
routes (an evaluation's plan, a run's results).
"""

import uuid
from collections.abc import Iterable
from datetime import datetime
from typing import Annotated, Any, Union

from fastapi import APIRouter, Depends, Query, status
from pydantic import BaseModel, ConfigDict, Field

from src.delegation import Delegation, Sealer, get_delegation, get_sealer
from src.errors import APIError
from src.kube import Kube, get_kube
from src.models import JobStatus, Role, Run
from src.registry import RUN_KINDS, RunKind
from src.routes.datasets import authorize_dataset_op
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
from src.schemas import LogsOut

router = APIRouter(prefix="/v1/projects/{name}/runs", tags=["runs"])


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
    """The run, with what its kind shows (``RunKind.shown``)."""
    kind = RUN_KINDS.get(run.kind)
    fields = dict.fromkeys(("evaluation", "version", "results_dataset", "task"))
    fields |= kind.shown(run) if kind else {}
    return RunOut(
        id=run.id, kind=run.kind, status=run.status,
        result=run.result, error=run.error, created_by=run.created_by,
        created_by_name=run.created_by_name,
        created_at=run.created_at, started_at=run.started_at,
        finished_at=run.finished_at, **fields,
    )  # fmt: skip


def _listed_by_default() -> set[str]:
    """The kinds ``GET /runs`` lists unasked: those that say so, else every kind."""
    return {k.name for k in RUN_KINDS.values() if k.listed_by_default} or set(RUN_KINDS)


def add_start_route(kinds: Iterable[RunKind]) -> None:
    """``POST /runs``, for the kinds that start here: its body is theirs, chosen by
    ``kind``. Added once the modules are registered (src.modules)."""
    starting = {k.body: k for k in kinds if k.body is not None and k.start}
    if not starting:
        return
    bodies = tuple(starting)
    StartBody = (
        bodies[0]
        if len(bodies) == 1
        else Annotated[Union[bodies], Field(discriminator="kind")]  # noqa: UP007
    )

    @router.post(
        "",
        operation_id="start_project_run",
        response_model=RunOut,
        status_code=status.HTTP_202_ACCEPTED,
        responses=error_responses(401, 403, 404, 429, 502, 503),
    )
    def start_project_run(
        name: ProjectName,
        body: StartBody,
        session: SessionDep,
        identity: IdentityDep,
        settings: SettingsDep,
        kube: Annotated[Kube | None, Depends(get_kube)],
        delegation: Annotated[Delegation | None, Depends(get_delegation)],
        sealer: Annotated[Sealer | None, Depends(get_sealer)],
    ):
        """Start a run (write role) of a kind that starts here; its body's ``kind``
        says which. 202 with the run, followed with `GET …/runs/{id}`. Other kinds
        start elsewhere (an evaluation's runs at `POST …/evaluations/{slug}/runs`)."""
        project, my_role = authorize_dataset_op(
            session, name, identity, settings, Role.WRITE
        )
        require_token_role(project, my_role, identity, settings, "run")
        start = starting[type(body)].start
        run = start(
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
            description="Only runs of these kinds (repeatable), e.g. evaluation, "
            "weights, mean_areal; by default, evaluation runs"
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
    """The project's runs, newest first: those of the kinds listed by default
    (evaluation runs), unless ``kind`` asks for others. Needs the read role."""
    project, _ = authorize(session, name, identity, settings, Role.READ)
    kinds = set(kind or _listed_by_default())
    if unknown := kinds - set(RUN_KINDS):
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
