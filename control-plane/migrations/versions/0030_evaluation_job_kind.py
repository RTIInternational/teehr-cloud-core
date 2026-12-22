"""An evaluation run's job kind is ``evaluation``, its run kind (was ``run``), so every
run's job kind is its run kind (ADR-0028).

Revision ID: 0030
Revises: 0029
Create Date: 2026-12-21
"""

import sqlalchemy as sa
from alembic import op

from src.db import schema_for

revision = "0030"
down_revision = "0029"
branch_labels = None
depends_on = None


def _rename(old: str, new: str) -> None:
    jobs = sa.table("jobs", sa.column("kind"), schema=schema_for(op.get_bind()))
    op.execute(jobs.update().where(jobs.c.kind == old).values(kind=new))


def upgrade() -> None:
    _rename("run", "evaluation")


def downgrade() -> None:
    _rename("evaluation", "run")
