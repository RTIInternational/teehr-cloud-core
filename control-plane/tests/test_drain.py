"""A project's drain (ADR-0027): writes mark their datasets pending, one drain job per
project follows them up once they settle, and ends only when nothing is pending."""

import dataclasses
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from sqlalchemy import select

from src.config import get_settings
from src.jobs import drain as drain_job
from src.jobs import end, grant_hash
from src.jobs.grant import GrantClient
from src.main import app
from src.models import Dataset, DelegatedSession, Job, JobStatus
from src.sessions import JOB
from tests.test_datasets import add_member
from tests.test_datasets import tables as tables  # noqa: F401  (fixture)
from tests.test_ingest import db, grant_of
from tests.test_ingest import jobs as jobs  # noqa: F401  (fixture)
from tests.test_layers import layer, timeseries
from tests.test_uploads import staging as staging  # noqa: F401  (fixture)
from tests.test_writes import PRODUCER

SNAPSHOT = 9_000_000_000_000_000_001
DATASETS = "/v1/projects/flood/datasets"


@pytest.fixture
def lake(client, tables, jobs):  # noqa: F811
    tables.snapshot = SNAPSHOT + 5
    timeseries(client, "obs")
    layer(client, "gauges")
    add_member(client, "ingest-sa", "write")
    return jobs[0]


def settle(seconds: int) -> None:
    settings = app.dependency_overrides[get_settings]()
    app.dependency_overrides[get_settings] = lambda: dataclasses.replace(
        settings, drain_settle_seconds=seconds
    )


def report(client, dataset, snapshot=SNAPSHOT):
    return client.post(
        f"{DATASETS}/{dataset}/writes",
        json={"mode": "upsert", "rows": 1, "snapshot_id": snapshot},
        headers=PRODUCER,
    )


def drains(kube) -> list[dict]:
    return [
        m for m in kube.created if m["metadata"]["labels"]["teehr.io/kind"] == "drain"
    ]


def pending() -> dict[str, datetime | None]:
    with db() as s:
        return {d.name: d.pending_at for d in s.scalars(select(Dataset))}


def ask(client, grant, skip=()):
    return client.post(
        "/v1/job-grants/drain/next",
        json={"skip": list(skip)},
        headers={"Authorization": f"Bearer {grant}"},
    )


def test_writes_mark_their_datasets_and_start_one_drain(client, lake):
    assert report(client, "obs").status_code == 201
    assert report(client, "gauges", SNAPSHOT + 1).status_code == 201
    marked = pending()
    assert marked["obs"] and marked["gauges"] and marked["obs_series"] is None
    assert len(drains(lake)) == 1  # the second write found it going
    assert report(client, "obs").status_code == 200  # a repeat marks nothing new
    assert len(drains(lake)) == 1


def test_a_drain_waits_for_writes_to_settle_then_ends_when_none_are_pending(
    client, lake
):
    report(client, "obs")
    grant = grant_of(drains(lake)[-1])
    waiting = ask(client, grant).json()
    assert 0 < waiting["wait"] <= 121

    settle(0)
    work = ask(client, grant).json()["datasets"]
    assert [(d["name"], d["work"]) for d in work] == [("obs", "inventory")]
    done = client.post(
        "/v1/job-grants/drain/done",
        json={"dataset": "obs", "pending_at": work[0]["pending_at"]},
        headers={"Authorization": f"Bearer {grant}"},
    )
    assert done.status_code == 204 and pending()["obs"] is None
    assert ask(client, grant).json() == {"done": True}
    assert ask(client, grant).status_code == 401  # ended: its grant stops
    with db() as s:
        assert s.scalar(select(Job).where(Job.kind == "drain")).status == "succeeded"


def test_a_write_during_the_work_keeps_its_dataset_pending(client, lake):
    settle(0)
    report(client, "obs")
    grant = grant_of(drains(lake)[-1])
    first = ask(client, grant).json()["datasets"][0]
    report(client, "obs", SNAPSHOT + 1)  # while the drain worked
    client.post(
        "/v1/job-grants/drain/done",
        json={"dataset": "obs", "pending_at": first["pending_at"]},
        headers={"Authorization": f"Bearer {grant}"},
    )
    assert pending()["obs"] is not None
    again = ask(client, grant).json()["datasets"][0]
    assert again["pending_at"] != first["pending_at"]
    assert len(drains(lake)) == 1


def test_skipped_datasets_dont_keep_a_drain_going(client, lake):
    settle(0)
    report(client, "obs")
    grant = grant_of(drains(lake)[-1])
    assert ask(client, grant, skip=["obs"]).json() == {"done": True}
    assert pending()["obs"] is not None  # for the next write's drain
    report(client, "obs", SNAPSHOT)  # a repeat: nothing new, no drain
    assert len(drains(lake)) == 1


def test_a_drain_is_outside_the_projects_job_limit(client, lake):
    settings = app.dependency_overrides[get_settings]()
    app.dependency_overrides[get_settings] = lambda: dataclasses.replace(
        settings, max_active_jobs_per_project=0
    )
    assert report(client, "obs").status_code == 201
    assert len(drains(lake)) == 1


def test_a_dead_drain_is_replaced(client, lake):
    report(client, "obs")
    name = next(iter(lake.jobs))
    lake.jobs[name] = {"status": {"failed": 1}}
    report(client, "gauges")
    assert len(drains(lake)) == 2


def test_only_a_drains_grant_drains(client, lake):
    with db() as s:
        s.add(Job(kind="tiles", project_id=s.scalar(select(Dataset.project_id)),
                  created_by="alice", grant_hash=grant_hash("tjg_tiles"),
                  grant_expires_at=datetime.now(UTC) + timedelta(hours=1)))  # fmt: skip
        s.commit()
    assert ask(client, "tjg_tiles").status_code == 403
    assert ask(client, "tjg_nope").status_code == 401


def test_a_shared_session_is_revoked_by_the_last_job_to_end(client, lake):
    with db() as s:
        project = s.scalar(select(Dataset.project_id))
        shared = DelegatedSession(subject="alice", kind=JOB, refresh_token="r",
                                  expires_at=datetime.now(UTC) + timedelta(hours=1))  # fmt: skip
        s.add(shared)
        s.flush()
        a, b = (Job(kind=k, project_id=project, created_by="alice", grant_hash=k,
                    session_id=shared.id,
                    grant_expires_at=datetime.now(UTC) + timedelta(hours=1))
                for k in ("upload", "drain"))  # fmt: skip
        s.add_all([a, b])
        s.flush()
        end(a, JobStatus.SUCCEEDED)
        s.flush()
        assert shared.revoked_at is None
        end(b, JobStatus.SUCCEEDED)
        assert shared.revoked_at is not None


class Asks:
    """A drain's grant, answering asks from a script."""

    def __init__(self, answers):
        self.answers, self.asked, self.cleared = list(answers), [], []

    def drain_next(self, skip):
        self.asked.append(skip)
        return self.answers.pop(0)

    def drain_done(self, dataset, pending_at):
        self.cleared.append(dataset)


def test_the_job_follows_up_each_dataset_and_skips_failures(monkeypatch):
    def refresh(client, task, name):
        if name == "bad":
            raise RuntimeError("boom")
        return {"refreshed": True}

    monkeypatch.setattr(drain_job, "refresh", refresh)
    monkeypatch.setattr(drain_job, "tiles", lambda c, t, name: {"features": 3})
    waits, asks = [], []
    client = Asks([
        {"wait": 5},
        {"datasets": [
            {"name": "obs", "work": "inventory", "pending_at": "t1"},
            {"name": "bad", "work": "inventory", "pending_at": "t2"},
            {"name": "gauges", "work": "tiles", "pending_at": "t3"},
        ]},
        {"done": True},
    ])  # fmt: skip
    out = drain_job.drain(client, {"project": "flood", "job": "j"},
                          before_ask=lambda: asks.append(1), sleep=waits.append)  # fmt: skip
    assert waits == [5] and len(asks) == 3
    assert client.cleared == ["obs", "gauges"]
    assert client.asked[-1] == ["bad"]
    assert set(out["done"]) == {"obs", "gauges"} and "boom" in out["failed"]["bad"]


def test_the_grant_client_asks_and_clears(client, lake):
    report(client, "obs")
    settle(0)
    grant = GrantClient("http://testserver", grant_of(drains(lake)[-1]), http=client)
    work = grant.drain_next([])
    grant.drain_done("obs", work["datasets"][0]["pending_at"])
    assert grant.drain_next([]) == {"done": True}
    with pytest.raises(httpx.HTTPStatusError):
        grant.drain_next([])


def test_a_loaded_timeseries_is_drained_through_the_loads_session(
    client,
    staging,
    jobs,
    tables,  # noqa: F811
):
    from tests.test_ingest import ingest, inspected, run_load

    kube, _ = jobs
    ingest(client, inspected(client, staging))
    run_load(client, staging, kube)
    kinds = [m["metadata"]["labels"]["teehr.io/kind"] for m in kube.created]
    assert kinds == ["upload", "drain"]
    with db() as s:
        load, drained = (s.scalar(select(Job).where(Job.kind == k))
                         for k in ("upload", "drain"))  # fmt: skip
        assert load.status == JobStatus.SUCCEEDED
        assert drained.session_id == load.session_id
        assert drained.session.revoked_at is None  # the drain still acts through it
