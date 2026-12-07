"""Layer vector tiles (ADR-0026): where a build's archive goes, a layer's builds, and a
tiles job's outcome. The routes are ``src/routes/tiles.py``; the job, ``src/jobs/tiles.py``."""

import uuid
from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.orm import Session

from src.models import Dataset, Job, JobStatus, LayerTiles, Project
from src.staging import Staging


def object_key(project: Project, layer: Dataset, build: uuid.UUID) -> str:
    """Where a build's archive goes in the tiles bucket."""
    return f"{project.id}/{layer.id}/{build}.pmtiles"


def layer_prefix(project_id: uuid.UUID, layer_id: uuid.UUID) -> str:
    """Where a layer's archives are: deleted with it."""
    return f"{project_id}/{layer_id}/"


def _builds(session: Session, layer: Dataset, statuses: tuple[str, ...] | None = None):
    query = select(LayerTiles).where(LayerTiles.dataset_id == layer.id)
    if statuses:
        query = query.where(LayerTiles.status.in_(statuses))
    return session.scalars(query.order_by(LayerTiles.created_at.desc()))


def latest_built(session: Session, layer: Dataset) -> LayerTiles | None:
    """The layer's tiles: its latest succeeded build."""
    return _builds(session, layer, (JobStatus.SUCCEEDED.value,)).first()


def record_finish(
    session: Session,
    store: Staging | None,
    job: Job,
    ok: bool,
    result: dict | None,
    error: str | None,
) -> None:
    """A tiles job's outcome, on its build (see :func:`finish_build`)."""
    build = session.scalar(select(LayerTiles).where(LayerTiles.job_id == job.id))
    if build is not None:
        finish_build(session, store, build, job.status.value, result, error)


def finish_build(
    session: Session,
    store: Staging | None,
    build: LayerTiles,
    status: str,
    result: dict | None,
    error: str | None,
) -> None:
    """A build's outcome: the archive's snapshot, features and size, and on the layer
    (its tiles). Older archives of the layer go."""
    build.status, build.error = status, error
    build.finished_at = datetime.now(UTC)
    if status != JobStatus.SUCCEEDED.value or not result:
        return
    build.snapshot_id = result.get("snapshot_id")
    build.features, build.bytes = result.get("features"), result.get("bytes")
    layer = session.get(Dataset, build.dataset_id)
    if layer is None:
        return
    layer.properties = {
        **(layer.properties or {}),
        "tiles": {
            "snapshot_id": build.snapshot_id, "features": build.features,
            "bytes": build.bytes, "built_at": build.finished_at.isoformat(),
            "kind": result.get("kind"),
        },
    }  # fmt: skip
    for other in _builds(session, layer, (JobStatus.SUCCEEDED.value,)):
        if other.id != build.id and store is not None:
            try:
                store.delete(other.object_key)
            except Exception:  # noqa: BLE001 - a leftover archive changes nothing
                pass
