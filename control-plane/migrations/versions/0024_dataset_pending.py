"""Datasets: when a write's follow-up work (inventory, tiles) became due (ADR-0027).

Revision ID: 0024
Revises: 0023
Create Date: 2026-12-08
"""

import sqlalchemy as sa
from alembic import op

from src.db import schema_for

revision = "0024"
down_revision = "0023"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "datasets",
        sa.Column("pending_at", sa.DateTime(timezone=True), nullable=True),
        schema=schema_for(op.get_bind()),
    )


def downgrade() -> None:
    with op.batch_alter_table("datasets", schema=schema_for(op.get_bind())) as batch:
        batch.drop_column("pending_at")
