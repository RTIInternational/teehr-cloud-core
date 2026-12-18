"""What a job's pod asks the control plane for, with its job grant (ADR-0014).

``Authorization: Bearer tjg_...`` (the grant, from the pod's environment), never a
user token. A grant works only while its job is queued or running:

- ``POST /v1/job-grants/token``: a fresh access token as the job's caller.
- ``GET /v1/job-grants/task``: what to do (for an upload: the mapping, the dataset,
  and a URL to read the staged file); marks the job running.
- ``POST /v1/job-grants/progress``: rows done so far.
- ``POST /v1/job-grants/finish``: the outcome; the grant stops working.
- ``POST /v1/job-grants/run-table``: one of a run's tables (``results``,
  ``pairs``, ``state``: ``<kind>_<slug>_v<version>``), created as the caller and
  registered (runs may write them; the caller needn't be able to register untyped
  datasets).
- ``POST /v1/job-grants/work``, ``DELETE /v1/job-grants/work``: URLs to put and get
  a run's work files (its shards' state parts, ADR-0017) in the staging bucket, under
  ``runs/<run id>/``, and their deletion (also when the job finishes).
- ``/v1/job-grants/shards...``: the run's shard queue (ADR-0017, ``src/shards.py``):
  pod 0 queues the plan and shards; pods claim, heartbeat, finish or fail shards.
- ``POST /v1/job-grants/writes``: a write the job committed to one of its run's
  tables itself (ADR-0016): checked against the table's snapshots and recorded as
  the dataset's lineage, as a write through ``/data`` is.

Internal: not in the published API.
"""

import logging
import re
import time
import uuid
from datetime import UTC, datetime, timedelta
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, Header, HTTPException, Response, status
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.orm import Session

from src import drain, job_logs, sessions, shards
from src.config import Settings
from src.dataset_types import LAYER, TABLE
from src.delegation import (
    Delegation,
    DelegationError,
    Sealer,
    get_delegation,
    get_sealer,
)
from src.errors import APIError
from src.jobs import DRAIN, by_grant, end
from src.kube import Kube, KubeError, get_kube
from src.models import (
    Dataset,
    GriddedRun,
    Job,
    JobStatus,
    LayerTiles,
    Project,
    Run,
    Upload,
    UploadStatus,
)
from src.routes.datasets import _weights
from src.routes.projects import SessionDep, SettingsDep
from src.schemas import DatasetColumn
from src.staging import Staging, get_staging, get_tiles
from src.tables import TableError, TableExists, Tables, get_tables
from src.tiles import finish_build, object_key
from src.tiles import record_finish as tiles_finished
from src.write_reports import WriteReportIn, record_reported

router = APIRouter(prefix="/v1/job-grants", include_in_schema=False)
log = logging.getLogger(__name__)

SESSION_ENDED = "session_ended"


def _job(
    session: SessionDep, authorization: Annotated[str | None, Header()] = None
) -> Job:
    token = (authorization or "").removeprefix("Bearer ").strip()
    job = by_grant(session, token) if token else None
    if job is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Unknown, expired or finished job grant",
        )
    return job


JobDep = Annotated[Job, Depends(_job)]


def _upload(session: Session, job: Job) -> Upload | None:
    return session.scalar(select(Upload).where(Upload.job_id == job.id))


def _tiles_build(session: Session, job: Job) -> LayerTiles | None:
    return session.scalar(select(LayerTiles).where(LayerTiles.job_id == job.id))


def _run(session: Session, job: Job) -> Run | None:
    return session.scalar(select(Run).where(Run.job_id == job.id))


def _gridded(session: Session, job: Job) -> GriddedRun | None:
    return session.scalar(select(GriddedRun).where(GriddedRun.job_id == job.id))


@router.post("/token")
def token(
    job: JobDep,
    session: SessionDep,
    delegation: Annotated[Delegation | None, Depends(get_delegation)],
    sealer: Annotated[Sealer | None, Depends(get_sealer)],
    fresh: bool = False,
) -> dict:
    """An access token as the caller, from their delegated session (cached;
    ``fresh`` mints a new one, e.g. after the caller's roles changed)."""
    token, expires = _caller_token(job, session, delegation, sealer, fresh)
    return {
        "access_token": token,
        "expires_in": max(0, int(expires.timestamp() - time.time())),
    }


@router.get("/task")
def task(
    job: JobDep,
    session: SessionDep,
    settings: SettingsDep,
    staging: Annotated[Staging | None, Depends(get_staging)],
    tiles: Annotated[Staging | None, Depends(get_tiles)],
) -> dict:
    """What the job is to do. The first call marks it running."""
    project = session.get(Project, job.project_id)
    build = _tiles_build(session, job)
    body: dict = {"job": str(job.id), "kind": job.kind, "project": project.name}
    upload = _upload(session, job)
    if job.kind == "upload" and upload is not None:
        if staging is None:
            raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "No staging")
        body["upload"] = {
            "id": str(upload.id),
            "filename": upload.filename,
            "format": upload.format,
            "mapping": upload.mapping,
            "dataset": upload.dataset,
            # Long enough for a big file to download.
            "download_url": staging.download_url(upload.object_key, 6 * 3600),
        }
    run = _run(session, job)
    if job.kind == "run" and run is not None:
        body["run"] = {"id": str(run.id), **(run.task or {})}
    gridded = _gridded(session, job)
    if gridded is not None:
        body[gridded.kind] = {"id": str(gridded.id), **gridded.task}
    if job.kind == "tiles" and build is not None:
        layer = session.get(Dataset, build.dataset_id)
        if tiles is None or layer is None:
            raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "No tiles bucket")
        body["tiles"] = {
            "id": str(build.id),
            "layer": {"project": project.name, "name": layer.name,
                      "columns": layer.columns or []},
            # Long enough for a big layer's build.
            "upload_url": tiles.internal_upload_url(build.object_key, 6 * 3600),
        }  # fmt: skip
    # Where the job reads and writes tables, as the caller (src/jobs/reads.py,
    # src/jobs/writes.py).
    body["catalog"] = (
        {
            "uri": f"{settings.polaris_url.rstrip('/')}/api/catalog",
            "warehouse": settings.polaris_catalog,
            "realm": settings.polaris_realm,
            "region": settings.storage_region,
            "endpoint": settings.storage_endpoint,
            "path_style": settings.storage_path_style,
        }
        if settings.polaris_url
        else None
    )
    if job.status == JobStatus.QUEUED:
        now = datetime.now(UTC)
        job.status, job.started_at = JobStatus.RUNNING, now
        if upload is not None:
            upload.status, upload.started_at = UploadStatus.RUNNING, now
        if run is not None:
            run.status, run.started_at = JobStatus.RUNNING.value, now
        if build is not None:
            build.status = JobStatus.RUNNING.value
        if gridded is not None:
            gridded.status, gridded.started_at = JobStatus.RUNNING.value, now
        session.commit()
    return body


class Progress(BaseModel):
    rows_done: int = Field(ge=0)


@router.post("/progress", status_code=status.HTTP_204_NO_CONTENT)
def progress(body: Progress, job: JobDep, session: SessionDep) -> Response:
    upload = _upload(session, job)
    if upload is not None:
        upload.rows_done = body.rows_done
        session.commit()
    return Response(status_code=status.HTTP_204_NO_CONTENT)


class LogLine(BaseModel):
    at: datetime
    level: str = Field(max_length=16)
    message: str = Field(max_length=10_000)


class Logs(BaseModel):
    pod: str | None = Field(default=None, max_length=255)
    lines: list[LogLine] = Field(max_length=1000)


@router.post("/logs", status_code=status.HTTP_204_NO_CONTENT)
def logs(body: Logs, job: JobDep, session: SessionDep) -> Response:
    """Keep lines the job's pod logged (up to a limit per job)."""
    job_logs.add(session, job.id, body.pod, [line.model_dump() for line in body.lines])
    return Response(status_code=status.HTTP_204_NO_CONTENT)


class Finish(BaseModel):
    status: Literal["succeeded", "failed"]
    result: dict | None = None
    problems: list[str] | None = Field(default=None, max_length=1000)
    error: str | None = Field(default=None, max_length=10_000)


@router.post("/finish", status_code=status.HTTP_204_NO_CONTENT)
def finish(
    body: Finish,
    job: JobDep,
    session: SessionDep,
    staging: Annotated[Staging | None, Depends(get_staging)],
    tiles: Annotated[Staging | None, Depends(get_tiles)],
) -> Response:
    """The job's outcome. Its grant stops working; a run's work files go."""
    ok = body.status == "succeeded"
    end(job, JobStatus.SUCCEEDED if ok else JobStatus.FAILED, body.error)
    if job.kind == "tiles":
        tiles_finished(session, tiles, job, ok, body.result, body.error)
    upload = _upload(session, job)
    if upload is not None:
        upload.status = UploadStatus.SUCCEEDED if ok else UploadStatus.FAILED
        upload.result, upload.problems, upload.error = (
            body.result,
            body.problems,
            body.error,
        )
        upload.finished_at = job.finished_at
    run = _run(session, job)
    if run is not None and staging is not None:
        try:
            staging.delete_prefix(_work_prefix(run))
        except Exception:  # noqa: BLE001 - leftovers don't change the outcome
            pass
    if run is not None:
        run.status = job.status.value
        run.result, run.error, run.finished_at = (
            body.result,
            body.error,
            job.finished_at,
        )
    gridded = _gridded(session, job)
    if gridded is not None:
        gridded.status = job.status.value
        gridded.result, gridded.error = body.result, body.error
        gridded.finished_at = job.finished_at
    session.commit()
    return Response(status_code=status.HTTP_204_NO_CONTENT)


RUN_TABLES = {
    "results": "Results",
    "pairs": "Pairs",
    "state": "Metric state (per group and month)",
}


class RunTable(BaseModel):
    kind: Literal["results", "pairs", "state"] = "results"
    columns: list[DatasetColumn] = Field(min_length=1, max_length=1000)


def _caller_token(
    job: Job,
    session: Session,
    delegation: Delegation | None,
    sealer: Sealer | None,
    fresh: bool = False,
) -> tuple[str, datetime]:
    """An access token as the job's caller, and its expiry."""
    if delegation is None or sealer is None or job.session is None:
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE, "Jobs aren't configured"
        )
    try:
        return sessions.access_token(session, job.session, delegation, sealer, fresh)
    except DelegationError as exc:
        raise APIError(
            status.HTTP_401_UNAUTHORIZED,
            "The caller's login session has ended; the job can't act as them",
            code=SESSION_ENDED,
        ) from exc


@router.post("/run-table")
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
    run = _run(session, job)
    if job.kind != "run" or run is None or not run.task:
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
    token, _ = _caller_token(job, session, delegation, sealer)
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


class WriteReport(WriteReportIn):
    dataset: str = Field(max_length=255)


def _job_datasets(session: Session, job: Job) -> set[str]:
    """The datasets a job writes: its run's tables, its upload's dataset (and that
    dataset's series table, for a timeseries), its layer's weights datasets, or its
    mean areal dataset."""
    if job.kind == "run":
        run = _run(session, job)
        if run is not None and run.task:
            t = run.task
            return {f"{k}_{t['evaluation']}_v{t['version']}" for k in RUN_TABLES}
    if job.kind == "upload":
        upload = _upload(session, job)
        if upload is not None and upload.dataset:
            name = upload.dataset["name"]
            record = session.scalar(
                select(Dataset).where(
                    Dataset.project_id == job.project_id, Dataset.name == name
                )
            )
            series = record and (record.properties or {}).get("series_table")
            return {name, series} - {None}
    if job.kind == "weights":
        gridded = _gridded(session, job)
        if gridded is not None:
            project = session.get(Project, job.project_id)
            layer = gridded.task["layer"]["ref"]
            return {d.name for d in _weights(session, project, layer)}
    if job.kind == "mean_areal":
        gridded = _gridded(session, job)
        if gridded is not None:
            return {gridded.task["dataset"]}
    return set()


@router.post("/writes", status_code=status.HTTP_201_CREATED)
def record_write(
    body: WriteReport,
    job: JobDep,
    session: SessionDep,
    settings: SettingsDep,
    delegation: Annotated[Delegation | None, Depends(get_delegation)],
    sealer: Annotated[Sealer | None, Depends(get_sealer)],
    tables: Annotated[Tables | None, Depends(get_tables)],
    kube: Annotated[Kube | None, Depends(get_kube)],
) -> dict:
    """Record a write the job committed (ADR-0016) to one of its run's tables or
    its upload's dataset, once its snapshot is on the table. Reporting the same
    snapshot again is a no-op. A load's timeseries is then followed up by the
    project's drain (its inventory; a load builds a layer's tiles itself), acting
    through the load's session."""
    own = _job_datasets(session, job)
    if not own:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "The job writes no datasets")
    if body.dataset not in own:
        raise HTTPException(status.HTTP_403_FORBIDDEN, "Not one of this job's datasets")
    if tables is None:
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "No table storage")
    project = session.get(Project, job.project_id)
    record = session.scalar(
        select(Dataset).where(
            Dataset.project_id == project.id, Dataset.name == body.dataset
        )
    )
    if record is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"No dataset '{body.dataset}'")

    def token() -> str:  # only if the snapshot is new
        return _caller_token(job, session, delegation, sealer)[0]

    try:
        done, new = record_reported(
            session, tables, token, project, record, body, job.created_by
        )
    except TableError as exc:
        raise HTTPException(
            status.HTTP_502_BAD_GATEWAY, "The catalog could not be read"
        ) from exc
    follows = new and record.kind != LAYER and drain.mark(record)
    session.commit()
    if follows and job.session_id is not None:
        drain.ensure(
            session, settings, kube, delegation, sealer, project,
            caller=job.created_by, caller_session=job.session_id,
        )  # fmt: skip
    return {"id": str(done.id), "snapshot_id": done.snapshot_id}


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
    run = _run(session, job)
    if job.kind != "run" or run is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Not a run's job")
    if staging is None:
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "No staging")
    return run, staging


@router.post("/work")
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


@router.delete("/work")
def delete_work(
    job: JobDep,
    session: SessionDep,
    staging: Annotated[Staging | None, Depends(get_staging)],
) -> dict:
    """Delete the run's work files."""
    run, staging = _run_staging(job, session, staging)
    return {"deleted": staging.delete_prefix(_work_prefix(run))}


# -- the run's shard queue (ADR-0017) ----------------------------------------------


def _shard_run(job: Job, session: Session) -> Run:
    run = _run(session, job)
    if job.kind != "run" or run is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Not a run's job")
    return run


class ShardPlan(BaseModel):
    plan: dict
    # Each shard's observed series keys (None: all of them, one shard).
    shards: list[list[str] | None] = Field(max_length=100_000)


def run_pods(settings: Settings, shard_count: int) -> int:
    """Pods for a run of ``shard_count`` shards: one per ``run_shards_per_pod``,
    up to ``run_max_pods``."""
    per_pod = max(1, settings.run_shards_per_pod)
    return max(1, min(settings.run_max_pods, -(-shard_count // per_pod)))


@router.put("/shards", status_code=status.HTTP_204_NO_CONTENT)
def queue_shards(
    body: ShardPlan,
    job: JobDep,
    session: SessionDep,
    settings: SettingsDep,
    kube: Annotated[Kube | None, Depends(get_kube)],
) -> Response:
    """Pod 0: the run's plan and shards (replacing any queued before). A run with
    enough shards gets more pods: its Job is scaled up (ADR-0017)."""
    shards.queue(session, _shard_run(job, session), body.plan, body.shards)
    pods = run_pods(settings, len(body.shards))
    if pods > 1 and kube is not None and job.k8s_name:
        try:
            kube.scale_job(job.k8s_name, pods)
        except KubeError as exc:  # pod 0 works the queue alone
            log.warning("couldn't scale %s to %d pods: %s", job.k8s_name, pods, exc)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.get("/shards/plan")
def shard_plan(job: JobDep, session: SessionDep) -> dict:
    run = _shard_run(job, session)
    if run.shard_plan is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Not planned yet")
    return {"plan": run.shard_plan}


class ShardClaim(BaseModel):
    worker: str = Field(max_length=255)


@router.post("/shards/claim")
def claim_shard(
    body: ShardClaim, job: JobDep, session: SessionDep, settings: SettingsDep
) -> dict:
    """The next shard to run, or none (``settled``: none will come)."""
    lapse = timedelta(seconds=settings.shard_heartbeat_lapse_seconds)
    got = shards.claim(session, _shard_run(job, session), body.worker, lapse)
    if got.shard is None:
        return {"shard": None, "settled": got.settled}
    s = got.shard
    return {"shard": {"index": s.index, "attempt": s.attempt, "keys": s.keys},
            "settled": False}  # fmt: skip


class ShardAttempt(BaseModel):
    attempt: int = Field(ge=1)


def _lost() -> HTTPException:
    return HTTPException(
        status.HTTP_409_CONFLICT, "This attempt no longer holds the shard"
    )


@router.post("/shards/{index}/heartbeat", status_code=status.HTTP_204_NO_CONTENT)
def shard_heartbeat(
    index: int, body: ShardAttempt, job: JobDep, session: SessionDep
) -> Response:
    if not shards.heartbeat(session, _shard_run(job, session), index, body.attempt):
        raise _lost()
    return Response(status_code=status.HTTP_204_NO_CONTENT)


class ShardDone(ShardAttempt):
    outputs: dict


@router.post("/shards/{index}/done", status_code=status.HTTP_204_NO_CONTENT)
def shard_done(
    index: int, body: ShardDone, job: JobDep, session: SessionDep
) -> Response:
    run = _shard_run(job, session)
    if not shards.done(session, run, index, body.attempt, body.outputs):
        raise _lost()
    return Response(status_code=status.HTTP_204_NO_CONTENT)


class ShardFailed(ShardAttempt):
    error: str = Field(max_length=10_000)
    retry: bool = True


@router.post("/shards/{index}/fail", status_code=status.HTTP_204_NO_CONTENT)
def shard_fail(
    index: int, body: ShardFailed, job: JobDep, session: SessionDep
) -> Response:
    run = _shard_run(job, session)
    if not shards.fail(session, run, index, body.attempt, body.error, body.retry):
        raise _lost()
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.get("/shards")
def shard_summary(job: JobDep, session: SessionDep) -> dict:
    """Counts by status, and the outputs of the shards done."""
    return shards.summary(session, _shard_run(job, session))


# -- tiles built by a load (ADR-0026) --------------------------------------------------


class TilesStart(BaseModel):
    dataset: str = Field(min_length=1, max_length=60)


class TilesFinish(BaseModel):
    status: Literal["succeeded", "failed"]
    result: dict | None = None
    error: str | None = Field(default=None, max_length=10_000)


@router.post("/tiles")
def start_tiles(
    body: TilesStart,
    job: JobDep,
    session: SessionDep,
    tiles: Annotated[Staging | None, Depends(get_tiles)],
) -> dict:
    """A load that wrote a layer, or a drain following up a layer's writes, builds
    its tiles in its own pod: record the build and say where its archive goes. 503
    when tiles aren't configured."""
    if job.kind not in ("upload", DRAIN):
        raise HTTPException(
            status.HTTP_403_FORBIDDEN, "Only a load or a drain builds tiles here"
        )
    if tiles is None:
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "No tiles bucket")
    project = session.get(Project, job.project_id)
    layer = session.scalar(
        select(Dataset).where(
            Dataset.project_id == job.project_id, Dataset.name == body.dataset
        )
    )
    if layer is None or layer.kind != LAYER:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"No layer '{body.dataset}'")
    build_id = uuid.uuid4()
    build = LayerTiles(
        id=build_id, dataset_id=layer.id, job_id=job.id,
        status=JobStatus.RUNNING.value,
        object_key=object_key(project, layer, build_id), created_by=job.created_by,
    )  # fmt: skip
    session.add(build)
    session.commit()
    return {
        "id": str(build_id),
        "layer": {"project": project.name, "name": layer.name,
                  "columns": layer.columns or []},
        "upload_url": tiles.internal_upload_url(build.object_key, 6 * 3600),
    }  # fmt: skip


@router.post("/tiles/{build_id}/finish", status_code=status.HTTP_204_NO_CONTENT)
def finish_tiles(
    build_id: uuid.UUID,
    body: TilesFinish,
    job: JobDep,
    session: SessionDep,
    tiles: Annotated[Staging | None, Depends(get_tiles)],
) -> Response:
    """How a load's or a drain's tiles build went."""
    build = session.get(LayerTiles, build_id)
    if build is None or build.job_id != job.id:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "No such build")
    finish_build(session, tiles, build, body.status, body.result, body.error)
    session.commit()
    return Response(status_code=status.HTTP_204_NO_CONTENT)


class DrainNext(BaseModel):
    skip: list[str] = Field(default_factory=list, max_length=10_000)


@router.post("/drain/next")
def drain_next(
    body: DrainNext, job: JobDep, session: SessionDep, settings: SettingsDep
) -> dict:
    """A drain's next work (src/drain.py): datasets to follow up, a wait while
    pending ones settle, or ``done``, when nothing is pending but ``skip`` (those it
    couldn't do): the drain is then ended, and its grant stops."""
    if job.kind != DRAIN:
        raise HTTPException(status.HTTP_403_FORBIDDEN, "Not a drain")
    work = drain.next_work(session, settings, job, set(body.skip))
    if work is None:
        end(job, JobStatus.SUCCEEDED)
        session.commit()
        return {"done": True}
    session.commit()
    return work


class DrainDone(BaseModel):
    dataset: str = Field(min_length=1, max_length=60)
    pending_at: datetime


@router.post("/drain/done", status_code=status.HTTP_204_NO_CONTENT)
def drain_done(body: DrainDone, job: JobDep, session: SessionDep) -> Response:
    """A drain followed up a dataset: its pending mark is cleared, unless it was
    written again meanwhile."""
    if job.kind != DRAIN:
        raise HTTPException(status.HTTP_403_FORBIDDEN, "Not a drain")
    drain.done(session, job, body.dataset, body.pending_at)
    session.commit()
    return Response(status_code=status.HTTP_204_NO_CONTENT)
