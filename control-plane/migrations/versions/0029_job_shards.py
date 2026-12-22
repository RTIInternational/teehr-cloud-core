"""The shard queue belongs to the job, so any job kind can fan out (ADR-0017): run
shards and plans move to the run's job.

Revision ID: 0029
Revises: 0028
Create Date: 2026-12-18
"""

import sqlalchemy as sa
from alembic import op

from src.db import schema_for

revision = "0029"
down_revision = "0028"
branch_labels = None
depends_on = None

COLUMNS = ("id", "index", "keys", "status", "attempt", "worker", "heartbeat_at",
           "outputs", "error", "finished_at")  # fmt: skip


def _create(name: str, owner: str, parent: str, schema: str | None) -> None:
    """The queue table ``name``, its shards keyed by ``owner`` (a ``parent`` row)."""
    op.create_table(
        name,
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column(owner, sa.Uuid(), nullable=False),
        sa.Column("index", sa.Integer(), nullable=False),
        sa.Column("keys", sa.JSON()),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("attempt", sa.Integer(), nullable=False),
        sa.Column("worker", sa.String(255)),
        sa.Column("heartbeat_at", sa.DateTime(timezone=True)),
        sa.Column("outputs", sa.JSON()),
        sa.Column("error", sa.Text()),
        sa.Column("finished_at", sa.DateTime(timezone=True)),
        sa.ForeignKeyConstraint(
            [owner],
            [f"{schema}.{parent}.id" if schema else f"{parent}.id"],
            ondelete="CASCADE",
        ),  # fmt: skip
        sa.UniqueConstraint(owner, "index"),
        schema=schema,
    )


def _table(name: str, *columns: str, schema: str | None) -> sa.TableClause:
    return sa.table(name, *(sa.column(c) for c in columns), schema=schema)


def upgrade() -> None:
    schema = schema_for(op.get_bind())
    with op.batch_alter_table("jobs", schema=schema) as batch:
        batch.add_column(sa.Column("shard_plan", sa.JSON()))
    _create("job_shards", "job_id", "jobs", schema)
    # Runs going during the upgrade keep their queues.
    jobs = _table("jobs", "id", "shard_plan", schema=schema)
    runs = _table("runs", "id", "job_id", "shard_plan", schema=schema)
    old = _table("run_shards", "run_id", *COLUMNS, schema=schema)
    new = _table("job_shards", "job_id", *COLUMNS, schema=schema)
    op.execute(
        jobs.update()
        .where(jobs.c.id == runs.c.job_id, runs.c.shard_plan.is_not(None))
        .values(shard_plan=runs.c.shard_plan)
    )
    op.execute(
        new.insert().from_select(
            ["job_id", *COLUMNS],
            sa.select(runs.c.job_id, *(old.c[c] for c in COLUMNS))
            .select_from(old.join(runs, runs.c.id == old.c.run_id))
            .where(runs.c.job_id.is_not(None)),
        )
    )
    op.drop_table("run_shards", schema=schema)
    with op.batch_alter_table("runs", schema=schema) as batch:
        batch.drop_column("shard_plan")


def downgrade() -> None:
    schema = schema_for(op.get_bind())
    with op.batch_alter_table("runs", schema=schema) as batch:
        batch.add_column(sa.Column("shard_plan", sa.JSON()))
    _create("run_shards", "run_id", "runs", schema)
    op.drop_table("job_shards", schema=schema)
    with op.batch_alter_table("jobs", schema=schema) as batch:
        batch.drop_column("shard_plan")
