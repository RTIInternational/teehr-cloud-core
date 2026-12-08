"""The work a write leads to, done after writes settle (ADR-0027).

A timeseries' series inventory (ADR-0023) and a layer's vector tiles (ADR-0026) follow
its table. Every recorded write marks its dataset pending (:func:`mark`): writes through
the API, a load's report, and producers' reports alike. Then a project's **drain job**
(:func:`ensure`), started as that writer if the project hasn't one going, does the work:
it asks for pending datasets that have had no write for ``drain_settle_seconds``
(:func:`next_work`), so a burst of writes is followed up once, refreshes or builds each,
and clears it (:func:`done`) unless another write came meanwhile. It ends only when
nothing is pending: the check and the end hold the project's row, as does a writer's
check for a drain going, so no write is left without one.

A drain is outside the limit on a project's jobs, one at a time per project. One that
fails leaves its datasets pending for the next write's drain; the platform's refresh
flows can still force the work.
"""

import logging
import uuid
from datetime import UTC, datetime, timedelta

from sqlalchemy import select
from sqlalchemy.orm import Session

from src.config import Settings
from src.dataset_types import LAYER, TIMESERIES
from src.delegation import Delegation, Sealer
from src.jobs import ACTIVE, DRAIN, reconcile, start_job
from src.kube import Kube
from src.models import Dataset, Job, Project

log = logging.getLogger(__name__)

#: What follows a write, by dataset kind.
WORK = {TIMESERIES: "inventory", LAYER: "tiles"}


def _utc(at: datetime) -> datetime:
    return at if at.tzinfo else at.replace(tzinfo=UTC)


def mark(record: Dataset) -> bool:
    """Mark ``record`` as having work to follow its write; whether it has any. Not
    committed."""
    if record.kind not in WORK:
        return False
    record.pending_at = datetime.now(UTC)
    return True


def _lock(session: Session, project_id: uuid.UUID) -> None:
    """Hold the project's row until the transaction ends (a no-op on SQLite, whose
    writes are serialized anyway)."""
    session.scalar(select(Project.id).where(Project.id == project_id).with_for_update())


def ensure(
    session: Session,
    settings: Settings,
    kube: Kube | None,
    delegation: Delegation | None,
    sealer: Sealer | None,
    project: Project,
    *,
    caller: str,
    caller_token: str = "",
    caller_session: uuid.UUID | None = None,
) -> Job | None:
    """Make sure ``project`` has a drain going, after a write marked one of its
    datasets pending (and was committed); start one as the caller if not.

    Never raises: the write stands, and a drain that can't start now starts with the
    next write. Returns the drain, or None.
    """
    if kube is None or delegation is None or sealer is None:
        return None
    try:
        _lock(session, project.id)
        going = session.scalar(
            select(Job)
            .where(
                Job.project_id == project.id,
                Job.kind == DRAIN,
                Job.status.in_(ACTIVE),
            )
            .order_by(Job.created_at.desc())
        )
        if going is not None and not reconcile(kube, going):
            session.commit()
            return going
        job = start_job(
            session, settings, kube, delegation, sealer,
            kind=DRAIN, project=project, caller=caller, caller_token=caller_token,
            caller_session=caller_session,
        )  # fmt: skip
        session.commit()
        log.info("drain %s started in %s by %s", job.id, project.name, caller)
        return job
    except Exception:  # noqa: BLE001 - the write stands; the next one tries again
        session.rollback()
        log.exception("couldn't start a drain in %s", project.name)
        return None


def next_work(
    session: Session, settings: Settings, job: Job, skip: set[str]
) -> dict | None:
    """What the drain ``job`` does next: ``{"datasets": [...]}`` that are pending and
    settled, ``{"wait": seconds}`` when the pending ones aren't settled yet, or None
    when nothing is pending (but ``skip``, those it couldn't do): the caller ends the
    job before releasing the project's row."""
    _lock(session, job.project_id)
    pending = [
        d
        for d in session.scalars(
            select(Dataset).where(
                Dataset.project_id == job.project_id,
                Dataset.pending_at.is_not(None),
                Dataset.kind.in_(tuple(WORK)),
            )
        )
        if d.name not in skip
    ]
    if not pending:
        return None
    now, settle = datetime.now(UTC), timedelta(seconds=settings.drain_settle_seconds)
    ready = [d for d in pending if _utc(d.pending_at) + settle <= now]
    if not ready:
        soonest = min(_utc(d.pending_at) for d in pending) + settle
        return {"wait": max(1, int((soonest - now).total_seconds()) + 1)}
    return {
        "datasets": [
            {"name": d.name, "kind": d.kind, "work": WORK[d.kind],
             "pending_at": _utc(d.pending_at).isoformat()}
            for d in sorted(ready, key=lambda d: d.name)
        ]
    }  # fmt: skip


def done(session: Session, job: Job, name: str, pending_at: datetime) -> bool:
    """Clear ``name``'s pending mark, unless a write came after the one the work
    followed (``pending_at``, as :func:`next_work` gave it). Whether it cleared."""
    record = session.scalar(
        select(Dataset).where(
            Dataset.project_id == job.project_id, Dataset.name == name
        )
    )
    if record is None or record.pending_at is None:
        return False
    if _utc(record.pending_at) != _utc(pending_at):
        return False
    record.pending_at = None
    return True
