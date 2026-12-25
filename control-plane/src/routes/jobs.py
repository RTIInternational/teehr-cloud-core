"""What routes that start and follow jobs share: starting one as the caller, and the
runs a job does (``runs`` rows of every kind, :class:`RunRecord`)."""

import contextlib
import logging
import uuid
from collections.abc import Collection
from datetime import datetime
from typing import Any

from fastapi import HTTPException, status
from sqlalchemy import select
from sqlalchemy.orm import Session

from src import job_logs
from src.access import project_roles
from src.auth import Identity
from src.config import Settings
from src.delegation import Delegation, DelegationError, Sealer
from src.errors import APIError
from src.jobs import ACTIVE, JobRefused, cancel, reconcile, start_job
from src.kube import Kube, KubeError
from src.models import Job, JobStatus, Project, Role, Run
from src.registry import GrantContext, JobRecord, Outcome
from src.routes.datasets import TOKEN_REFRESH
from src.schemas import LogsOut

ACTIVE_STATUS = tuple(s.value for s in ACTIVE)

log = logging.getLogger(__name__)


def require_token_role(
    project: Project,
    my_role: Role | None,
    identity: Identity,
    settings: Settings,
    what: str,
) -> None:
    """403 if the caller's token lacks their project role: the job acts with this
    token's roles (token exchange can't add any), so the ``what`` would go without it."""
    if (
        my_role is not None
        and not identity.has_any_role(settings.admin_roles)
        and project_roles(project.name)[my_role] not in identity.roles
    ):
        raise APIError(
            status.HTTP_403_FORBIDDEN,
            f"Your access token doesn't carry your {my_role.value} role in "
            f"'{project.name}', so the {what} would go without it. Get a new token "
            "and retry; if a new token still lacks it, the role assignment is "
            f"missing: POST /v1/projects/{project.name}/provision restores it.",
            code=TOKEN_REFRESH,
        )


def start_caller_job(
    session: Session,
    settings: Settings,
    kube: Kube,
    delegation: Delegation,
    sealer: Sealer,
    identity: Identity,
    project: Project,
    kind: str,
    what: str,
) -> Job:
    """Start a job of ``kind`` acting as the caller; 429 / 502 if it can't."""
    try:
        return start_job(
            session, settings, kube, delegation, sealer,
            kind=kind, project=project,
            caller=identity.subject, caller_token=identity.token,
            caller_session=identity.session_id,
        )  # fmt: skip
    except JobRefused as exc:
        session.rollback()
        raise HTTPException(status.HTTP_429_TOO_MANY_REQUESTS, detail=str(exc)) from exc
    except DelegationError as exc:
        session.rollback()
        log.warning("no delegated token for %s's %s: %s", identity.subject, what, exc)
        # A token tied to an offline session (e.g. a notebook's) can't be exchanged:
        # a personal token starts jobs without an exchange (ADR-0018).
        raise HTTPException(
            status.HTTP_502_BAD_GATEWAY,
            detail=(
                "Couldn't get a token for the job to act as you. From a notebook or "
                "script, sign in with a personal token (`teehr auth login`) and retry; "
                "otherwise sign in again and retry"
            ),
        ) from exc
    except KubeError as exc:
        session.rollback()
        raise HTTPException(
            status.HTTP_502_BAD_GATEWAY, detail=f"Couldn't start the {what}'s job"
        ) from exc


def commit_with_job(session: Session, kube: Kube, job: Job) -> None:
    """Commit the row a job was started for; if that fails, delete the job (without
    its row its grant is refused anyway)."""
    try:
        session.commit()
    except Exception:
        session.rollback()
        with contextlib.suppress(KubeError):
            kube.delete_job(job.k8s_name)
        raise


# --- runs ---------------------------------------------------------------------


class RunRecord(JobRecord):
    """A run kind's job keeps its ``runs`` row current; its task is the run's,
    under the job's kind."""

    def find(self, session: Session, job: Job) -> Run | None:
        return session.scalar(select(Run).where(Run.job_id == job.id))

    def task(self, ctx: GrantContext, job: Job, run: Any) -> dict:
        return {job.kind: {"id": str(run.id), **(run.task or {})}} if run else {}

    def started(self, run: Any, now: datetime) -> None:
        if run is not None:
            run.status, run.started_at = JobStatus.RUNNING.value, now

    def finished(self, ctx: GrantContext, job: Job, run: Any, outcome: Outcome) -> None:
        if run is not None:
            run.status = job.status.value
            run.result, run.error = outcome.result, outcome.error
            run.finished_at = job.finished_at


def sync(session: Session, kube: Kube | None, run: Run) -> None:
    """Bring a run up to date with its job (fail it if its pod died unreported)."""
    job = session.get(Job, run.job_id) if run.job_id else None
    if job is None:
        return
    if reconcile(kube, job) or run.status != job.status.value:
        run.status, run.error = job.status.value, job.error or run.error
        run.started_at = run.started_at or job.started_at
        run.finished_at = job.finished_at
        session.commit()


def find_run(
    session: Session,
    kube: Kube | None,
    project: Project,
    run_id: uuid.UUID,
    kinds: Collection[str],
) -> Run:
    """The project's run of one of ``kinds``, up to date with its job; 404 if it has
    none by that id."""
    run = session.get(Run, run_id)
    if run is None or run.project_id != project.id or run.kind not in kinds:
        raise HTTPException(status.HTTP_404_NOT_FOUND, detail="Run not found")
    sync(session, kube, run)
    return run


def latest_runs(
    session: Session,
    kube: Kube | None,
    project: Project,
    kinds: Collection[str],
    before: datetime | None,
    limit: int,
    *where,
) -> list[Run]:
    """The project's runs of ``kinds`` (that ``where`` keeps), newest first, a page
    at a time."""
    query = select(Run).where(Run.project_id == project.id, Run.kind.in_(kinds), *where)
    if before is not None:
        query = query.where(Run.created_at < before)
    runs = session.scalars(query.order_by(Run.created_at.desc()).limit(limit)).all()
    for run in runs:
        if run.status in ACTIVE_STATUS:  # finished runs don't change
            sync(session, kube, run)
    return list(runs)


def run_logs(session: Session, run: Run, after: int | None, limit: int) -> LogsOut:
    lines = job_logs.read(session, run.job_id, after, limit) if run.job_id else []
    return LogsOut(lines=lines, ended=run.status not in ACTIVE_STATUS)


def stop_run(session: Session, kube: Kube | None, run: Run) -> None:
    """Cancel a queued or running run's job: 409 if it isn't going, 503 without jobs."""
    job = session.get(Job, run.job_id) if run.job_id else None
    if job is None or job.status not in ACTIVE:
        raise HTTPException(
            status.HTTP_409_CONFLICT, detail=f"Run is {run.status}, not going"
        )
    if kube is None:
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Runs (jobs) aren't configured; can't stop the job",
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
