"""Units: other spellings each is accepted by (CF/UDUNITS and common ones), ADR-0005.

Revision ID: 0025
Revises: 0024
Create Date: 2026-12-08
"""

import sqlalchemy as sa
from alembic import op

from src.db import schema_for

revision = "0025"
down_revision = "0024"
branch_labels = None
depends_on = None

#: The public units' aliases. 1, m, cm, mm and K are spelled the same in CF.
ALIASES = {
    "m3/s": ["m3 s-1", "m^3/s", "m3.s-1", "cms"],
    "L/s": ["L s-1", "l s-1"],
    "[cft_i]/s": ["ft3 s-1", "ft^3/s", "ft3/s", "cfs"],
    "m3": ["m^3"],
    "[ft_i]": ["ft", "feet", "foot"],
    "[in_i]": ["in", "inch", "inches"],
    "m/s": ["m s-1"],
    "mm/h": ["mm h-1", "mm hr-1", "mm/hr"],
    "[in_i]/h": ["in h-1", "in/h", "in/hr", "in hr-1"],
    "Cel": ["degC", "degree_Celsius", "celsius", "°C"],
    "[degF]": ["degF", "degree_Fahrenheit", "fahrenheit", "°F"],
}


def upgrade() -> None:
    schema = schema_for(op.get_bind())
    op.add_column(
        "units", sa.Column("aliases", sa.JSON(), nullable=True), schema=schema
    )
    units = sa.table(
        "units",
        sa.column("symbol", sa.String),
        sa.column("project_id", sa.Uuid),
        sa.column("aliases", sa.JSON),
        schema=schema,
    )
    for symbol, aliases in ALIASES.items():
        op.execute(
            units.update()
            .where(units.c.symbol == symbol, units.c.project_id.is_(None))
            .values(aliases=aliases)
        )


def downgrade() -> None:
    with op.batch_alter_table("units", schema=schema_for(op.get_bind())) as batch:
        batch.drop_column("aliases")
