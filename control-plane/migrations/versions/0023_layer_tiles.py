"""Layer tiles: builds of layers' vector tiles (ADR-0026).

Revision ID: 0023
Revises: 0022
Create Date: 2026-12-07
"""

import sqlalchemy as sa
from alembic import op

from src.db import schema_for

revision = "0023"
down_revision = "0022"
branch_labels = None
depends_on = None


def upgrade() -> None:
    schema = schema_for(op.get_bind())
    datasets = f"{schema}.datasets" if schema else "datasets"
    jobs = f"{schema}.jobs" if schema else "jobs"
    op.create_table(
        "layer_tiles",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("dataset_id", sa.Uuid(), nullable=False),
        sa.Column("job_id", sa.Uuid(), nullable=True),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("object_key", sa.String(512), nullable=False),
        sa.Column("snapshot_id", sa.BigInteger(), nullable=True),
        sa.Column("features", sa.Integer(), nullable=True),
        sa.Column("bytes", sa.BigInteger(), nullable=True),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column("created_by", sa.String(255), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(["dataset_id"], [f"{datasets}.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["job_id"], [f"{jobs}.id"], ondelete="SET NULL"),
        schema=schema,
    )
    op.create_index(
        "ix_layer_tiles_dataset_id", "layer_tiles", ["dataset_id"], schema=schema
    )


def downgrade() -> None:
    schema = schema_for(op.get_bind())
    op.drop_index("ix_layer_tiles_dataset_id", table_name="layer_tiles", schema=schema)
    op.drop_table("layer_tiles", schema=schema)
