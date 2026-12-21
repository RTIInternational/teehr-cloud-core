"""People's preferences (the web app's settings), and units' display labels.

Revision ID: 0026
Revises: 0025
Create Date: 2026-12-09
"""

import sqlalchemy as sa
from alembic import op

from src.db import schema_for

revision = "0026"
down_revision = "0025"
branch_labels = None
depends_on = None

#: How the public units are shown; the rest show their symbol.
LABELS = {
    "m3/s": "m³/s",
    "L/s": "L/s",
    "[cft_i]/s": "ft³/s",
    "m3": "m³",
    "m": "m",
    "[ft_i]": "ft",
    "[in_i]": "in",
    "mm/h": "mm/h",
    "[in_i]/h": "in/h",
    "Cel": "°C",
    "[degF]": "°F",
}


def upgrade() -> None:
    schema = schema_for(op.get_bind())
    op.add_column(
        "users", sa.Column("preferences", sa.JSON(), nullable=True), schema=schema
    )
    op.add_column(
        "units", sa.Column("label", sa.String(32), nullable=True), schema=schema
    )
    units = sa.table(
        "units",
        sa.column("symbol", sa.String),
        sa.column("project_id", sa.Uuid),
        sa.column("label", sa.String),
        schema=schema,
    )
    for symbol, label in LABELS.items():
        op.execute(
            units.update()
            .where(units.c.symbol == symbol, units.c.project_id.is_(None))
            .values(label=label)
        )


def downgrade() -> None:
    schema = schema_for(op.get_bind())
    with op.batch_alter_table("units", schema=schema) as batch:
        batch.drop_column("label")
    with op.batch_alter_table("users", schema=schema) as batch:
        batch.drop_column("preferences")
