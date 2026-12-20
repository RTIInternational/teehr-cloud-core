"""Runs have a kind: an evaluation run, or a gridded run (weights, mean areal;
ADR-0021), all rows of ``runs``. The rows already there are evaluation runs.

Revision ID: 0028
Revises: 0027
Create Date: 2026-12-18
"""

import sqlalchemy as sa
from alembic import op

from src.db import schema_for

revision = "0028"
down_revision = "0027"
branch_labels = None
depends_on = None


def upgrade() -> None:
    schema = schema_for(op.get_bind())
    op.add_column(
        "runs",
        sa.Column("kind", sa.String(32), nullable=False, server_default="evaluation"),
        schema=schema,
    )
    with op.batch_alter_table("runs", schema=schema) as batch:
        batch.alter_column("kind", server_default=None)
    op.create_index("ix_runs_project_id", "runs", ["project_id"], schema=schema)


def downgrade() -> None:
    schema = schema_for(op.get_bind())
    runs = sa.table("runs", sa.column("kind"), schema=schema)
    op.execute(runs.delete().where(runs.c.kind != "evaluation"))
    op.drop_index("ix_runs_project_id", table_name="runs", schema=schema)
    with op.batch_alter_table("runs", schema=schema) as batch:
        batch.drop_column("kind")
