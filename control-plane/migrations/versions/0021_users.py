"""Users: who each Keycloak subject is, to show people by name in "by" fields.

Filled from memberships and personal tokens (the usernames already kept); from then on
from callers' tokens as they use the API.

Revision ID: 0021
Revises: 0020
Create Date: 2026-12-03
"""

import sqlalchemy as sa
from alembic import op

from src.db import schema_for

revision = "0021"
down_revision = "0020"
branch_labels = None
depends_on = None


def upgrade() -> None:
    schema = schema_for(op.get_bind())
    users = op.create_table(
        "users",
        sa.Column("subject", sa.String(255), primary_key=True),
        sa.Column("username", sa.String(255)),
        sa.Column("email", sa.String(255)),
        sa.Column(
            "seen_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        schema=schema,
    )
    bind = op.get_bind()
    known: dict[str, str] = {}
    for table in ("memberships", "personal_tokens"):
        source = sa.table(
            table, sa.column("subject"), sa.column("username"), schema=schema
        )
        for subject, username in bind.execute(
            sa.select(source.c.subject, source.c.username).where(
                source.c.username.is_not(None)
            )
        ):
            known.setdefault(subject, username)
    if known:
        op.bulk_insert(
            users, [{"subject": s, "username": u} for s, u in sorted(known.items())]
        )


def downgrade() -> None:
    schema = schema_for(op.get_bind())
    op.drop_table("users", schema=schema)
