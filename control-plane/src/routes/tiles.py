"""Layer vector tiles (ADR-0026): a PMTiles archive per layer, built in a job and served
by byte range.

- ``PUT …/datasets/{layer}/tiles`` builds them: a job reads the layer as the caller,
  runs tippecanoe and uploads the archive to the tiles bucket by a presigned URL. Nothing
  starts when the tiles are already of the table's current snapshot, or a build is going.
- ``GET …/datasets/{layer}/tiles`` says how the latest build went.
- ``GET …/datasets/{layer}/tiles.pmtiles`` serves the archive, whole or by ``Range``, to
  whoever can read the layer (a map reads it by range requests).
"""

import re
import uuid
from datetime import UTC, datetime
from typing import Annotated

from fastapi import (
    APIRouter,
    Depends,
    Header,
    HTTPException,
    Query,
    Request,
    Response,
    status,
)
from sqlalchemy import select
from sqlalchemy.orm import Session

from src.dataset_types import LAYER
from src.delegation import (
    Delegation,
    Sealer,
    get_delegation,
    get_sealer,
)
from src.errors import APIError
from src.jobs import reconcile
from src.kube import Kube, get_kube
from src.models import Dataset, Job, JobStatus, LayerTiles, Project, Role
from src.registry import GrantContext, JobKind, JobRecord, Outcome
from src.routes.datasets import (
    DatasetName,
    TablesDep,
    _catalog_errors,
    _dataset,
    authorize_dataset_op,
    require_tables,
)
from src.routes.jobs import commit_with_job, require_token_role, start_caller_job
from src.routes.projects import (
    IdentityDep,
    ProjectName,
    SessionDep,
    SettingsDep,
    authorize,
    error_responses,
)
from src.schemas import TilesBuildOut
from src.staging import StagedMissing, Staging, get_tiles
from src.tiles import _builds, finish_build, job_layer, latest_built, object_key

router = APIRouter(prefix="/v1/projects/{name}/datasets", tags=["datasets"])

TilesDep = Annotated[Staging | None, Depends(get_tiles)]
KubeDep = Annotated[Kube | None, Depends(get_kube)]
ACTIVE = (JobStatus.QUEUED.value, JobStatus.RUNNING.value)
PMTILES = "application/vnd.pmtiles"
#: How long a browser may keep a range of an archive: one never changes (a rebuild
#: writes a new one, with a new ETag).
CACHE = "private, max-age=86400"
_RANGE = re.compile(r"bytes=(\d*)-(\d*)$")


def _layer(session: Session, project: Project, name: str) -> Dataset:
    record = _dataset(session, project, name)
    if record.kind != LAYER:
        raise APIError(
            status.HTTP_422_UNPROCESSABLE_ENTITY,
            f"'{record.name}' is a {record.kind}: only layers have tiles",
        )
    return record


def _sync(session: Session, kube: Kube | None, build: LayerTiles) -> None:
    """Fail a build whose job ended without finishing it: its pod died, or the drain
    or load building it did (their job can end, or be failed, before the build is)."""
    job = session.get(Job, build.job_id) if build.job_id else None
    if job is not None:
        reconcile(kube, job)
        if job.status.value in ACTIVE:
            return
    ended = job is not None and job.status != JobStatus.SUCCEEDED
    build.status = job.status.value if ended else JobStatus.FAILED.value
    build.error = (job.error if ended else None) or "Its job ended before the build did"
    build.finished_at = (job.finished_at if job else None) or datetime.now(UTC)
    session.commit()


def _out(build: LayerTiles, snapshot: int | None) -> TilesBuildOut:
    out = TilesBuildOut.model_validate(build)
    if build.snapshot_id is not None and snapshot is not None:
        out.current = build.snapshot_id == snapshot
    return out


def _snapshot(tables, identity, project, my_role, record) -> int | None:
    with _catalog_errors(project, my_role, record.name):
        return tables.current_snapshot(identity.token, project.name, record.name)


@router.put(
    "/{dataset}/tiles",
    operation_id="build_layer_tiles",
    response_model=TilesBuildOut,
    responses={
        **error_responses(401, 403, 404, 409, 429, 502, 503),
        202: {"description": "A build started, or one is going"},
    },
)
def build_layer_tiles(
    name: ProjectName,
    dataset: DatasetName,
    response: Response,
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
    tables: TablesDep,
    kube: KubeDep,
    store: TilesDep,
    delegation: Annotated[Delegation | None, Depends(get_delegation)],
    sealer: Annotated[Sealer | None, Depends(get_sealer)],
    force: Annotated[
        bool, Query(description="Build even if the tiles are of the current snapshot")
    ] = False,
) -> TilesBuildOut:
    """Build the layer's vector tiles from its table now (write role): 202 with the
    build, polled with `GET …/tiles`. When they're already of the table's current
    snapshot, nothing starts (200) unless `force` (after a change to how tiles are
    built); when a build is going, that one is returned (202)."""
    project, my_role = authorize_dataset_op(
        session, name, identity, settings, Role.WRITE
    )
    require_token_role(project, my_role, identity, settings, "build")
    if store is None or kube is None or delegation is None or sealer is None:
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE, detail="Tiles aren't configured"
        )
    record = _layer(session, project, dataset)
    snapshot = _snapshot(require_tables(tables), identity, project, my_role, record)
    going = _builds(session, record, ACTIVE).first()
    if going is not None:
        _sync(session, kube, going)
        if going.status in ACTIVE:
            response.status_code = status.HTTP_202_ACCEPTED
            return _out(going, snapshot)
    built = latest_built(session, record)
    if (
        not force
        and built is not None
        and snapshot is not None
        and built.snapshot_id == snapshot
    ):
        return _out(built, snapshot)
    if snapshot is None:
        raise HTTPException(
            status.HTTP_409_CONFLICT, detail=f"'{record.name}' has no rows to tile yet"
        )
    job = start_caller_job(
        session, settings, kube, delegation, sealer, identity, project, "tiles", "build"
    )
    build_id = uuid.uuid4()
    build = LayerTiles(
        id=build_id,
        dataset_id=record.id,
        job_id=job.id,
        status=job.status.value,
        object_key=object_key(project, record, build_id),
        created_by=identity.subject,
    )
    session.add(build)
    commit_with_job(session, kube, job)
    session.refresh(build)
    response.status_code = status.HTTP_202_ACCEPTED
    return _out(build, snapshot)


@router.get(
    "/{dataset}/tiles",
    operation_id="get_layer_tiles",
    response_model=TilesBuildOut,
    responses=error_responses(401, 403, 404, 503),
)
def get_layer_tiles(
    name: ProjectName,
    dataset: DatasetName,
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
    tables: TablesDep,
    kube: KubeDep,
) -> TilesBuildOut:
    """The layer's latest tiles build: going, failed (with why), or done, and whether
    it's of the table's current snapshot. 404 if none was ever started."""
    project, my_role = authorize_dataset_op(
        session, name, identity, settings, Role.READ
    )
    record = _layer(session, project, dataset)
    build = _builds(session, record).first()
    if build is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, detail="No tiles build yet")
    if build.status in ACTIVE:
        _sync(session, kube, build)
    snapshot = _snapshot(require_tables(tables), identity, project, my_role, record)
    return _out(build, snapshot)


def _range(header: str | None, size: int) -> tuple[int, int] | None:
    """The first and last byte a ``Range`` header asks for, or None for the whole."""
    if not header:
        return None
    found = _RANGE.match(header.strip())
    if found is None:
        return None  # not a single byte range: the whole archive
    first, last = found.groups()
    if first == "":
        if last == "" or int(last) == 0:
            raise HTTPException(status.HTTP_416_REQUESTED_RANGE_NOT_SATISFIABLE)
        return max(0, size - int(last)), size - 1
    start = int(first)
    end = min(int(last), size - 1) if last else size - 1
    if start >= size or end < start:
        raise HTTPException(
            status.HTTP_416_REQUESTED_RANGE_NOT_SATISFIABLE,
            headers={"Content-Range": f"bytes */{size}"},
        )
    return start, end


@router.get(
    "/{dataset}/tiles.pmtiles",
    operation_id="read_layer_tiles",
    response_class=Response,
    responses={
        **error_responses(401, 403, 404, 503),
        416: {"description": "The Range is outside the archive"},
        200: {"content": {PMTILES: {}}, "description": "The whole archive"},
        206: {"content": {PMTILES: {}}, "description": "The bytes the Range asks for"},
    },
)
def read_layer_tiles(
    name: ProjectName,
    dataset: DatasetName,
    request: Request,
    session: SessionDep,
    identity: IdentityDep,
    settings: SettingsDep,
    store: TilesDep,
    range_: Annotated[str | None, Header(alias="Range")] = None,
) -> Response:
    """The layer's vector tiles, a PMTiles archive, to anyone who can read the layer:
    whole, or the bytes a `Range` asks for (maps read it so, with MapLibre and the
    `pmtiles` library). The ETag is the build; 404 until tiles are built."""
    project, _ = authorize(session, name, identity, settings, Role.READ)
    if store is None:
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE, detail="Tiles aren't configured"
        )
    record = _layer(session, project, dataset)
    build = latest_built(session, record)
    if build is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            detail=f"'{record.name}' has no tiles yet: build them with PUT …/tiles",
        )
    etag = f'"{build.id}"'
    headers = {"ETag": etag, "Cache-Control": CACHE, "Accept-Ranges": "bytes"}
    if request.headers.get("If-None-Match") == etag:
        return Response(status_code=status.HTTP_304_NOT_MODIFIED, headers=headers)
    try:
        size = store.size(build.object_key)
    except StagedMissing as exc:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND, detail=f"'{record.name}''s tiles are missing"
        ) from exc
    wanted = _range(range_, size)
    first, last = wanted if wanted is not None else (0, size - 1)
    with store.open(build.object_key) as f:
        f.seek(first)
        body = f.read(last - first + 1)
    if wanted is None:
        return Response(body, media_type=PMTILES, headers=headers)
    headers["Content-Range"] = f"bytes {first}-{last}/{size}"
    return Response(
        body, status_code=status.HTTP_206_PARTIAL_CONTENT, media_type=PMTILES,
        headers=headers,
    )  # fmt: skip


class TilesBuilds(JobRecord):
    """A tiles job keeps its build current."""

    def find(self, session: Session, job: Job) -> LayerTiles | None:
        return session.scalar(select(LayerTiles).where(LayerTiles.job_id == job.id))

    def task(self, ctx: GrantContext, job: Job, build: LayerTiles | None) -> dict:
        if build is None:
            return {}
        layer = ctx.session.get(Dataset, build.dataset_id)
        if ctx.tiles is None or layer is None:
            raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "No tiles bucket")
        project = ctx.session.get(Project, job.project_id)
        return {
            "tiles": {
                "id": str(build.id),
                "layer": job_layer(project, layer),
                # Long enough for a big layer's build.
                "upload_url": ctx.tiles.internal_upload_url(build.object_key, 6 * 3600),
            }
        }  # fmt: skip

    def started(self, build: LayerTiles | None, now: datetime) -> None:
        if build is not None:
            build.status = JobStatus.RUNNING.value

    def finished(
        self, ctx: GrantContext, job: Job, build: LayerTiles | None, outcome: Outcome
    ) -> None:
        if build is not None:
            finish_build(
                ctx.session, ctx.tiles, build, job.status.value, outcome.result,
                outcome.error,
            )  # fmt: skip


JOB_KIND = JobKind("tiles", entry="src.jobs.tiles:build_tiles", record=TilesBuilds())
