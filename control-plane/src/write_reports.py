"""Writes committed outside the API and reported to it: by jobs (ADR-0016) and by
producers writing the catalog directly (ADR-0027).

A report is recorded like a write through ``/data`` once the table is found to have
its snapshot, so ``dataset_writes`` holds every write, however it arrived. Reporting
the same snapshot again is a no-op.
"""

from typing import Literal

from fastapi import HTTPException, status
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.orm import Session

from src.models import Dataset, DatasetWrite, Project
from src.tables import TableError, TableForbidden, TableMissing, Tables, Token


class WriteReportIn(BaseModel):
    """A commit made to a dataset's table outside the API."""

    mode: Literal["append", "overwrite", "upsert"]
    filter: str | None = Field(
        default=None, max_length=2000, description="overwrite: the rows replaced"
    )
    rows: int = Field(ge=0, description="Rows written")
    snapshot_id: int = Field(description="The snapshot the commit made")
    months: list[str] | None = Field(
        default=None,
        max_length=100_000,
        description="Timeseries: the months (YYYY-MM, UTC) of value_time touched",
    )
    unit: str | None = Field(default=None, max_length=64)
    series_added: int | None = Field(default=None, ge=0)
    notes: list[str] | None = Field(default=None, max_length=100)


def record_reported(
    session: Session,
    tables: Tables,
    token: Token,
    project: Project,
    record: Dataset,
    body: WriteReportIn,
    written_by: str,
) -> tuple[DatasetWrite, bool]:
    """Record ``body`` against ``record``, once its table has the snapshot (read with
    ``token``); return the write and whether it's new. Not committed.

    :class:`~src.tables.TableForbidden` is left to the caller (whose message depends
    on who's asking); a missing table or snapshot is 409, other catalog errors 502.
    """
    done = session.scalar(
        select(DatasetWrite).where(
            DatasetWrite.dataset_id == record.id,
            DatasetWrite.snapshot_id == body.snapshot_id,
        )
    )
    if done is not None:
        return done, False
    try:
        found = tables.has_snapshot(token, project.name, record.name, body.snapshot_id)
    except TableForbidden:
        raise
    except TableMissing as exc:
        raise HTTPException(
            status.HTTP_409_CONFLICT, f"Dataset '{record.name}' has no table"
        ) from exc
    except TableError as exc:
        raise HTTPException(
            status.HTTP_502_BAD_GATEWAY, "The catalog could not be read"
        ) from exc
    if not found:
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            f"'{record.name}' has no snapshot {body.snapshot_id}",
        )
    done = DatasetWrite(
        dataset_id=record.id,
        written_by=written_by,
        **body.model_dump(include=set(WriteReportIn.model_fields)),
    )
    session.add(done)
    return done, True
