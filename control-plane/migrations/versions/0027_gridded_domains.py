"""Domains for gridded mean areal values (teehr-hub #707): 3 h and 6 h windows,
precipitation as a rate, and its unit.

GEFS values cover windows of 3 or 6 hours ending at value_time; NWM forcing gives
precipitation as a mean rate in mm/s, stored as NOAA writes it.

Revision ID: 0027
Revises: 0026
Create Date: 2026-12-17
"""

import uuid

import sqlalchemy as sa
from alembic import op

from src.db import schema_for

revision = "0027"
down_revision = "0026"
branch_labels = None
depends_on = None

# symbol, dimension, to_si, offset, description, aliases, label
UNITS = [
    (
        "mm/s",
        "length_rate",
        0.001,
        0.0,
        "millimeters per second",
        ["mm s-1", "mm s^-1"],
        "mm/s",
    ),
]

# name, form, length, value_time_at, description
PERIODS = [
    ("three_hours_ending", "duration", "PT3H", "end", "The 3 hours ending at value_time"),
    ("six_hours_ending", "duration", "PT6H", "end", "The 6 hours ending at value_time"),
]  # fmt: skip

# name, canonical_unit, description
VARIABLES = [
    ("precipitation_rate", "mm/s", "Precipitation rate (mean over the period)"),
]


def _tables(schema):
    def table(name, *columns):
        return sa.table(
            name, sa.column("id", sa.Uuid), sa.column("project_id", sa.Uuid), *columns,
            schema=schema,
        )  # fmt: skip

    text = [sa.column(c, sa.String) for c in ("dimension", "description", "label")]
    units = table(
        "units", sa.column("symbol", sa.String), *text, sa.column("to_si", sa.Float),
        sa.column("offset", sa.Float), sa.column("aliases", sa.JSON),
    )  # fmt: skip
    periods = table(
        "periods",
        *(sa.column(c, sa.String) for c in ("name", "form", "length", "value_time_at")),
        sa.column("description", sa.String),
    )
    variables = table(
        "variables",
        *(sa.column(c, sa.String) for c in ("name", "canonical_unit", "description")),
    )
    return units, periods, variables


def _missing(table, column: str, rows: list[tuple]) -> list[tuple]:
    """The rows whose public name isn't there yet (an admin may have added one)."""
    names = [row[0] for row in rows]
    there = set(
        op.get_bind().scalars(
            sa.select(table.c[column]).where(
                table.c[column].in_(names), table.c.project_id.is_(None)
            )
        )
    )
    return [row for row in rows if row[0] not in there]


def upgrade() -> None:
    units, periods, variables = _tables(schema_for(op.get_bind()))
    for table, column, fields, rows in (
        (units, "symbol",
         ("symbol", "dimension", "to_si", "offset", "description", "aliases", "label"),
         UNITS),
        (periods, "name", ("name", "form", "length", "value_time_at", "description"),
         PERIODS),
        (variables, "name", ("name", "canonical_unit", "description"), VARIABLES),
    ):  # fmt: skip
        if missing := _missing(table, column, rows):
            op.bulk_insert(
                table,
                [
                    dict(zip(fields, row, strict=True), id=uuid.uuid4())
                    for row in missing
                ],
            )


def downgrade() -> None:
    units, periods, variables = _tables(schema_for(op.get_bind()))
    for table, column, rows in (
        (variables, "name", VARIABLES),
        (periods, "name", PERIODS),
        (units, "symbol", UNITS),
    ):
        names = [row[0] for row in rows]
        op.execute(
            table.delete().where(
                table.c[column].in_(names), table.c.project_id.is_(None)
            )
        )
