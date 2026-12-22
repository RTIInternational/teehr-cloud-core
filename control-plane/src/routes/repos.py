"""Repos: a project's Icechunk repos, registered like its datasets (ADR-0021).

An entry points at a repo its ingest builds in object storage and says what it holds:
its grid, variables and the steps written, as teehr-icechunk's ``repo_info`` reads
them. Registering doesn't create the repo. Ingests report each commit (``POST
.../{repo}/writes``, as producers report dataset writes, ADR-0027), which keeps the
entry current. Gridded runs check what they're asked against it (src.routes.gridded_runs).

Runs refer to a repo as ``<name>`` or ``public.<name>``, as they do to layers. Jobs still
open it by name through xpublish-api, which lists repos by prefix and vends their
credentials.

Access: as datasets'. Listing needs read; registering needs write; reporting is for
service accounts and platform admins; deleting the entry (not the repo) needs admin.
"""

import uuid
from datetime import UTC, datetime
from typing import Annotated, Literal

from fastapi import APIRouter, HTTPException, Path, Query, Response, status
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from src.errors import APIError
from src.models import Project, Repo, RepoWrite, Role
from src.refs import owner_of
from src.routes.datasets import SERVICE_ACCOUNT_PREFIX
from src.routes.projects import (
    IdentityDep,
    ProjectName,
    SessionDep,
    SettingsDep,
    authorize,
    error_responses,
)
from src.schemas import PROJECT_NAME_PATTERN, StrictInput

router = APIRouter(prefix="/v1/projects/{name}/repos", tags=["repos"])

RepoName = Annotated[str, Path(pattern=PROJECT_NAME_PATTERN, description="Repo name")]


def utc(value: datetime | None) -> datetime | None:
    """The time in UTC; without a zone, read as UTC (SQLite drops zones)."""
    if value is None:
        return None
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _check_span(first: datetime | None, last: datetime | None) -> None:
    if (first is None) != (last is None):
        raise ValueError("give both first_step and last_step, or neither")
    if first and last < first:
        raise ValueError("last_step is before first_step")


class RepoVariable(StrictInput):
    """A variable along the repo's append axis."""

    name: str = Field(max_length=200)
    dims: list[str] = Field(max_length=10)
    units: str | None = Field(default=None, max_length=64)
    long_name: str | None = Field(default=None, max_length=500)


class RepoState(StrictInput):
    """What a repo holds, as teehr-icechunk's ``repo_info`` reads it."""

    grid_name: str | None = Field(
        default=None, pattern=PROJECT_NAME_PATTERN, description="The grid's name"
    )
    append_dim: str = Field(max_length=64, description="The axis steps are written on")
    time_step: str | None = Field(
        default=None,
        max_length=32,
        description="The step, as an ISO 8601 duration (e.g. P0DT1H0M0S)",
    )
    variables: list[RepoVariable] = Field(min_length=1, max_length=500)
    first_step: datetime | None = Field(
        default=None, description="The first written step; without a zone, UTC"
    )
    last_step: datetime | None = Field(default=None, description="The last, as first")

    @field_validator("first_step", "last_step")
    @classmethod
    def _in_utc(cls, value: datetime | None) -> datetime | None:
        return utc(value)

    @model_validator(mode="after")
    def _span(self):
        _check_span(self.first_step, self.last_step)
        return self


class RepoCreate(RepoState):
    """Register a repo its ingest built (or will build): where it is and what it holds."""

    name: str = Field(pattern=PROJECT_NAME_PATTERN)
    location: str = Field(
        pattern=r"^s3://[a-z0-9][a-z0-9.\-]{1,62}/\S*$",
        max_length=1024,
        description="The repo's storage, e.g. s3://bucket/icechunk/<name>",
    )
    description: str | None = Field(default=None, max_length=2000)


class RepoOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    name: str
    location: str
    description: str | None
    grid_name: str | None
    append_dim: str
    time_step: str | None
    variables: list[RepoVariable]
    first_step: datetime | None
    last_step: datetime | None
    created_at: datetime
    updated_at: datetime | None


class RepoWriteIn(StrictInput):
    """A commit an ingest made to the repo, and what the repo holds after it."""

    mode: Literal["append", "upsert", "overwrite"]
    snapshot_id: str = Field(max_length=64, description="The snapshot the commit made")
    first_step: datetime | None = Field(
        default=None,
        description="The first step of the window written; without a zone, UTC",
    )
    last_step: datetime | None = Field(default=None, description="Its last, as first")
    notes: list[str] | None = Field(default=None, max_length=100)
    state: RepoState = Field(description="The repo after the commit")

    @field_validator("first_step", "last_step")
    @classmethod
    def _in_utc(cls, value: datetime | None) -> datetime | None:
        return utc(value)

    @model_validator(mode="after")
    def _span(self):
        _check_span(self.first_step, self.last_step)
        return self


class RepoWriteOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    mode: str
    snapshot_id: str
    first_step: datetime | None
    last_step: datetime | None
    notes: list[str] | None
    written_by: str
    written_at: datetime


def find_repo(session: Session, project: Project, ref: str) -> tuple[Project, Repo]:
    """The repo a reference names (``<name>`` or ``public.<name>``), or 422."""
    owner, name = owner_of(session, project, ref)
    repo = owner and session.scalar(
        select(Repo).where(Repo.project_id == owner.id, Repo.name == name)
    )
    if repo is None:
        raise APIError(
            status.HTTP_422_UNPROCESSABLE_CONTENT,
            f"'{ref}' is not a registered repo (use <name> or public.<name>)",
        )
    return owner, repo


def _repo(session: Session, project: Project, name: str) -> Repo:
    repo = session.scalar(
        select(Repo).where(Repo.project_id == project.id, Repo.name == name)
    )
    if repo is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, detail="Repo not found")
    return repo


def _set_state(repo: Repo, state: RepoState) -> None:
    for field, value in state.model_dump(include=set(RepoState.model_fields)).items():
        setattr(repo, field, value)


@router.post(
    "",
    status_code=status.HTTP_201_CREATED,
    operation_id="register_repo",
    responses=error_responses(401, 403, 404, 409),
)
def register_repo(
    name: ProjectName,
    body: RepoCreate,
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
) -> RepoOut:
    """Register an Icechunk repo: a pointer to it and what it holds. The repo isn't
    created or read here; its ingest reads what it holds (teehr-icechunk's
    ``repo_info``) and keeps the entry current with its write reports."""
    project, _ = authorize(session, name, identity, settings, Role.WRITE)
    repo = Repo(
        project_id=project.id,
        name=body.name,
        location=body.location,
        description=body.description,
        created_by=identity.subject,
    )
    _set_state(repo, body)
    session.add(repo)
    try:
        session.commit()
    except IntegrityError as exc:
        session.rollback()
        raise HTTPException(
            status.HTTP_409_CONFLICT, detail=f"Repo '{body.name}' already exists"
        ) from exc
    session.refresh(repo)
    return RepoOut.model_validate(repo)


@router.get("", operation_id="list_repos", responses=error_responses(401, 404))
def list_repos(
    name: ProjectName,
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
) -> list[RepoOut]:
    """The project's repos, by name. Needs the read role."""
    project, _ = authorize(session, name, identity, settings, Role.READ, metadata=True)
    rows = session.scalars(
        select(Repo).where(Repo.project_id == project.id).order_by(Repo.name)
    )
    return [RepoOut.model_validate(r) for r in rows]


@router.get("/{repo}", operation_id="get_repo", responses=error_responses(401, 404))
def get_repo(
    name: ProjectName,
    repo: RepoName,
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
) -> RepoOut:
    project, _ = authorize(session, name, identity, settings, Role.READ, metadata=True)
    return RepoOut.model_validate(_repo(session, project, repo))


@router.delete(
    "/{repo}",
    status_code=status.HTTP_204_NO_CONTENT,
    operation_id="delete_repo",
    responses=error_responses(401, 403, 404),
)
def delete_repo(
    name: ProjectName,
    repo: RepoName,
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
) -> Response:
    """Delete the entry and its write reports; the repo itself is left alone."""
    project, _ = authorize(session, name, identity, settings, Role.ADMIN)
    session.delete(_repo(session, project, repo))
    session.commit()
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.get(
    "/{repo}/writes",
    operation_id="list_repo_writes",
    responses=error_responses(401, 404),
)
def list_repo_writes(
    name: ProjectName,
    repo: RepoName,
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
    limit: Annotated[int, Query(ge=1, le=1000)] = 100,
) -> list[RepoWriteOut]:
    """The commits reported to the repo, newest first."""
    project, _ = authorize(session, name, identity, settings, Role.READ)
    record = _repo(session, project, repo)
    rows = session.scalars(
        select(RepoWrite)
        .where(RepoWrite.repo_id == record.id)
        .order_by(RepoWrite.written_at.desc(), RepoWrite.id)
        .limit(limit)
    )
    return [RepoWriteOut.model_validate(w) for w in rows]


@router.post(
    "/{repo}/writes",
    operation_id="report_repo_write",
    status_code=status.HTTP_201_CREATED,
    responses={
        **error_responses(401, 403, 404),
        200: {
            "model": RepoWriteOut,
            "description": "Already reported: the write as recorded",
        },
    },
)
def report_repo_write(
    name: ProjectName,
    repo: RepoName,
    body: RepoWriteIn,
    response: Response,
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
) -> RepoWriteOut:
    """Report a commit an ingest made to the repo, with what the repo holds after it,
    which the entry takes. Reporting the same snapshot again returns the recorded
    write (200) and changes nothing. A report whose last step is before the entry's (a
    retry landing after a later commit's report) is recorded but leaves the entry, unless
    the commit overwrote the repo.

    For producers (service accounts, ADR-0020) and platform admins.
    """
    project, _ = authorize(session, name, identity, settings, Role.WRITE)
    if not (
        (identity.username or "").startswith(SERVICE_ACCOUNT_PREFIX)
        or identity.has_any_role(settings.admin_roles)
    ):
        raise APIError(
            status.HTTP_403_FORBIDDEN,
            "Only service accounts and platform admins report repo writes",
        )
    record = _repo(session, project, repo)
    if (done := _reported(session, record, body.snapshot_id)) is not None:
        response.status_code = status.HTTP_200_OK
        return RepoWriteOut.model_validate(done)
    write = RepoWrite(
        repo_id=record.id,
        written_by=identity.subject,
        **body.model_dump(exclude={"state"}),
    )
    if body.mode == "overwrite" or not _behind(body.state, record):
        _set_state(record, body.state)
        record.updated_at = datetime.now(UTC)
    session.add(write)
    try:
        session.commit()
    except IntegrityError:  # the same snapshot, reported at once by another call
        session.rollback()
        response.status_code = status.HTTP_200_OK
        return RepoWriteOut.model_validate(_reported(session, record, body.snapshot_id))
    session.refresh(write)
    return RepoWriteOut.model_validate(write)


def _reported(session: Session, repo: Repo, snapshot_id: str) -> RepoWrite | None:
    return session.scalar(
        select(RepoWrite).where(
            RepoWrite.repo_id == repo.id, RepoWrite.snapshot_id == snapshot_id
        )
    )


def _behind(state: RepoState, repo: Repo) -> bool:
    """Whether the reported state ends before the entry's: an earlier commit's report."""
    return bool(
        state.last_step and repo.last_step and state.last_step < utc(repo.last_step)
    )
