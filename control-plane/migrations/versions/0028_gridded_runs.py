"""Gridded runs: a layer's weights on a repo's grid, done by a job (ADR-0021).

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
    projects = f"{schema}.projects" if schema else "projects"
    jobs = f"{schema}.jobs" if schema else "jobs"
    op.create_table(
        "gridded_runs",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("project_id", sa.Uuid(), nullable=False),
        sa.Column("job_id", sa.Uuid(), nullable=True),
        sa.Column("kind", sa.String(32), nullable=False),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("task", sa.JSON(), nullable=False),
        sa.Column("result", sa.JSON(), nullable=True),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column("created_by", sa.String(255), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(["project_id"], [f"{projects}.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["job_id"], [f"{jobs}.id"], ondelete="SET NULL"),
        schema=schema,
    )
    op.create_index(
        "ix_gridded_runs_project_id", "gridded_runs", ["project_id"], schema=schema
    )


def downgrade() -> None:
    schema = schema_for(op.get_bind())
    op.drop_index(
        "ix_gridded_runs_project_id", table_name="gridded_runs", schema=schema
    )
    op.drop_table("gridded_runs", schema=schema)
