"""Repos: Icechunk repos registered in projects, and the commits their ingests report
(ADR-0021). Gridded runs' tasks name their repo as ``{project, name, ref}``: earlier
runs' repo names become ``public.<name>``, where the platform's repos are registered.

Revision ID: 0031
Revises: 0030
Create Date: 2026-12-21
"""

import sqlalchemy as sa
from alembic import op

from src.db import schema_for

revision = "0031"
down_revision = "0030"
branch_labels = None
depends_on = None


def upgrade() -> None:
    schema = schema_for(op.get_bind())
    projects = f"{schema}.projects" if schema else "projects"
    repos = f"{schema}.repos" if schema else "repos"
    op.create_table(
        "repos",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("project_id", sa.Uuid(), nullable=False),
        sa.Column("name", sa.String(60), nullable=False),
        sa.Column("location", sa.String(1024), nullable=False),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column("grid_name", sa.String(60), nullable=True),
        sa.Column("append_dim", sa.String(64), nullable=False),
        sa.Column("time_step", sa.String(32), nullable=True),
        sa.Column("variables", sa.JSON(), nullable=False),
        sa.Column("first_step", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_step", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_by", sa.String(255), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(["project_id"], [f"{projects}.id"], ondelete="CASCADE"),
        sa.UniqueConstraint("project_id", "name"),
        schema=schema,
    )
    op.create_table(
        "repo_writes",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("repo_id", sa.Uuid(), nullable=False),
        sa.Column("mode", sa.String(16), nullable=False),
        sa.Column("snapshot_id", sa.String(64), nullable=False),
        sa.Column("first_step", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_step", sa.DateTime(timezone=True), nullable=True),
        sa.Column("notes", sa.JSON(), nullable=True),
        sa.Column("written_by", sa.String(255), nullable=False),
        sa.Column(
            "written_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(["repo_id"], [f"{repos}.id"], ondelete="CASCADE"),
        sa.UniqueConstraint("repo_id", "snapshot_id"),
        schema=schema,
    )
    op.create_index(
        "ix_repo_writes_repo_written_at",
        "repo_writes",
        ["repo_id", "written_at"],
        schema=schema,
    )
    _retask(schema, _as_ref)


def _retask(schema: str | None, change) -> None:
    """Apply ``change`` to each gridded run's task."""
    runs = sa.table(
        "runs", sa.column("id"), sa.column("kind"), sa.column("task", sa.JSON),
        schema=schema,
    )  # fmt: skip
    bind = op.get_bind()
    gridded = sa.select(runs.c.id, runs.c.task).where(
        runs.c.kind.in_(("weights", "mean_areal"))
    )
    for run_id, task in bind.execute(gridded).all():
        if task and "repo" in task:
            new = {**task, "repo": change(task["repo"])}
            bind.execute(runs.update().where(runs.c.id == run_id).values(task=new))


def _as_ref(repo):
    if not isinstance(repo, str):
        return repo
    return {"project": "public", "name": repo, "ref": f"public.{repo}"}


def _as_name(repo):
    return repo["name"] if isinstance(repo, dict) else repo


def downgrade() -> None:
    schema = schema_for(op.get_bind())
    _retask(schema, _as_name)
    op.drop_index(
        "ix_repo_writes_repo_written_at", table_name="repo_writes", schema=schema
    )
    op.drop_table("repo_writes", schema=schema)
    op.drop_table("repos", schema=schema)
