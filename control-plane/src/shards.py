"""A job's shard queue, which every pod of the job works (ADR-0017): an evaluation
run's, or a gridded run's.

Pod 0 plans the work and queues its shards; every pod, pod 0 included, claims shards
one at a time, runs them, and records what each wrote; pod 0 then merges and
commits. The queue lives here, in the control plane's database; pods reach it only
through their job grant (``routes/job_grants.py``).

Claiming takes the lowest shard that is queued, or whose pod stopped heartbeating
(its heartbeat older than the lapse), by raising its ``attempt`` only if nobody
changed the row since. Every later call names that attempt, so a pod that lost its
shard can't record it. A shard is tried ``MAX_ATTEMPTS`` times (VeriRace's rules).
"""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from sqlalchemy import and_, delete, or_, select, update
from sqlalchemy.orm import Session

from src.models import Job, JobShard

MAX_ATTEMPTS = 3
QUEUED, RUNNING, DONE, FAILED = "queued", "running", "done", "failed"


def _now() -> datetime:
    return datetime.now(UTC)


def queue(
    session: Session, job: Job, plan: dict, shards: list[list[str] | None]
) -> None:
    """Replace the job's queue with ``shards`` (each one's keys: a run's observed
    keys, None for every series in one shard; a gridded run's segment)."""
    session.execute(delete(JobShard).where(JobShard.job_id == job.id))
    job.shard_plan = plan
    session.add_all(
        JobShard(
            job_id=job.id,
            index=i,
            keys=None if keys is None else list(keys),
            status=QUEUED,
            attempt=0,
        )  # fmt: skip
        for i, keys in enumerate(shards)
    )
    session.commit()


@dataclass
class Claim:
    shard: JobShard | None
    settled: bool  # every shard is done or failed: nothing more will come


def claim(session: Session, job: Job, worker: str, lapse: timedelta) -> Claim:
    """The next shard for ``worker``, if one can be had now."""
    stale = _now() - lapse
    while True:
        candidate = session.scalar(
            select(JobShard)
            .where(
                JobShard.job_id == job.id,
                or_(
                    JobShard.status == QUEUED,
                    and_(JobShard.status == RUNNING, JobShard.heartbeat_at < stale),
                ),
            )
            .order_by(JobShard.index)
            .limit(1)
        )
        if candidate is None:
            open_ = session.scalar(
                select(JobShard.id).where(
                    JobShard.job_id == job.id, JobShard.status.in_((QUEUED, RUNNING))
                )
            )
            return Claim(None, settled=open_ is None)
        if candidate.status == RUNNING and candidate.attempt >= MAX_ATTEMPTS:
            _settle(session, candidate, RUNNING, FAILED,
                    error=f"its pod stopped responding ({candidate.attempt} tries)")  # fmt: skip
            continue
        taken = session.execute(
            update(JobShard)
            .where(
                JobShard.id == candidate.id,
                JobShard.attempt == candidate.attempt,
                JobShard.status == candidate.status,
            )
            .values(
                status=RUNNING,
                attempt=candidate.attempt + 1,
                worker=worker,
                heartbeat_at=_now(),
                error=None,
            )  # fmt: skip
        ).rowcount
        session.commit()
        if taken:
            session.refresh(candidate)
            return Claim(candidate, settled=False)
        # Another pod took it first: look again.


def _settle(session: Session, shard: JobShard, was: str, status: str, **values) -> bool:
    done = session.execute(
        update(JobShard)
        .where(
            JobShard.id == shard.id,
            JobShard.attempt == shard.attempt,
            JobShard.status == was,
        )
        .values(**{"status": status, "finished_at": _now(), **values})
    ).rowcount
    session.commit()
    return bool(done)


def _mine(session: Session, job: Job, index: int, attempt: int) -> JobShard | None:
    """The shard, if ``attempt`` still holds it (running, not taken over)."""
    return session.scalar(
        select(JobShard).where(
            JobShard.job_id == job.id,
            JobShard.index == index,
            JobShard.attempt == attempt,
            JobShard.status == RUNNING,
        )
    )


def heartbeat(session: Session, job: Job, index: int, attempt: int) -> bool:
    """Whether the shard is still this attempt's (and keep it so)."""
    shard = _mine(session, job, index, attempt)
    if shard is None:
        return False
    shard.heartbeat_at = _now()
    session.commit()
    return True


def done(session: Session, job: Job, index: int, attempt: int, outputs: dict) -> bool:
    shard = _mine(session, job, index, attempt)
    return shard is not None and _settle(session, shard, RUNNING, DONE, outputs=outputs)


def fail(
    session: Session, job: Job, index: int, attempt: int, error: str, retry: bool
) -> bool:
    """The attempt failed: queue the shard again (up to MAX_ATTEMPTS), or fail it."""
    shard = _mine(session, job, index, attempt)
    if shard is None:
        return False
    if retry and shard.attempt < MAX_ATTEMPTS:
        return _settle(session, shard, RUNNING, QUEUED, error=error, finished_at=None)
    return _settle(session, shard, RUNNING, FAILED, error=error)


def summary(session: Session, job: Job) -> dict:
    """Counts by status, and the outputs of the shards done (in order)."""
    rows = session.scalars(
        select(JobShard).where(JobShard.job_id == job.id).order_by(JobShard.index)
    ).all()
    counts = dict.fromkeys((QUEUED, RUNNING, DONE, FAILED), 0)
    for row in rows:
        counts[row.status] += 1
    return {
        "counts": counts,
        "done": [
            {"index": r.index, "outputs": r.outputs} for r in rows if r.status == DONE
        ],  # fmt: skip
        "failed": [
            {"index": r.index, "error": r.error} for r in rows if r.status == FAILED
        ],  # fmt: skip
    }
