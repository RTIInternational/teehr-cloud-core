"""Saved dashboards: saving them, what they read, and the runs they show.

A dashboard names saved evaluations of its project; each panel shows its
evaluation's latest succeeded run (any version), or a run it pins.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from src.dashboard_spec import (
    DashboardSpec,
    EvaluationSource,
    load_dashboard,
    referenced_evaluations,
    stored_dashboard,
)
from src.models import (
    Dashboard,
    Evaluation,
    EvaluationVersion,
    JobStatus,
    Project,
    Run,
)


class BadReferences(ValueError):
    """A dashboard names evaluations or runs that aren't in its project."""

    def __init__(self, problems: list[str]) -> None:
        super().__init__("; ".join(problems))
        self.problems = problems


@dataclass(frozen=True)
class SourceRun:
    """The run a dashboard shows for one evaluation (``run_id`` None: none has
    succeeded yet). ``run_version`` below ``evaluation_version``: the latest version
    hasn't run yet."""

    evaluation: str
    evaluation_version: int
    run_id: uuid.UUID | None
    run_version: int | None
    finished_at: datetime | None


@dataclass(frozen=True)
class DashboardUse:
    """A dashboard that reads an evaluation."""

    name: str
    title: str


def spec_hash(spec: DashboardSpec) -> str:
    """The hash of the normalized spec (defaults left out, keys sorted)."""
    normalized = spec.model_dump(by_alias=True, mode="json", exclude_defaults=True)
    return hashlib.sha256(json.dumps(normalized, sort_keys=True).encode()).hexdigest()


def get_dashboard(session: Session, project: Project, name: str) -> Dashboard | None:
    return session.scalar(
        select(Dashboard).where(
            Dashboard.project_id == project.id, Dashboard.name == name
        )
    )


def _evaluations(
    session: Session, project: Project, slugs: set[str]
) -> dict[str, Evaluation]:
    rows = session.scalars(
        select(Evaluation).where(
            Evaluation.project_id == project.id, Evaluation.slug.in_(slugs)
        )
    )
    return {e.slug: e for e in rows}


def check_references(
    session: Session, project: Project, spec: DashboardSpec
) -> list[str]:
    """What's wrong with what the spec names: evaluations not saved in the project,
    and pinned runs that aren't succeeded runs of their evaluation."""
    found = _evaluations(session, project, spec.evaluations())
    problems = [
        f"evaluation {slug!r} isn't saved in project {project.name!r}"
        for slug in sorted(spec.evaluations() - set(found))
    ]
    for panel in spec.panels:
        source = panel.source
        if not isinstance(source, EvaluationSource) or source.run is None:
            continue
        run = session.get(Run, source.run)
        evaluation = found.get(source.evaluation)
        version = (
            session.get(EvaluationVersion, run.evaluation_version_id)
            if run is not None and run.evaluation_version_id is not None
            else None
        )
        if (
            run is None
            or evaluation is None
            or version is None
            or version.evaluation_id != evaluation.id
        ):
            problems.append(
                f"panel {panel.id!r}: run {source.run} isn't a run of "
                f"{source.evaluation!r}"
            )
        elif run.status != JobStatus.SUCCEEDED.value:
            problems.append(
                f"panel {panel.id!r}: run {source.run} is {run.status}, not succeeded"
            )
    return problems


def save_dashboard(
    session: Session, project: Project, name: str, raw: dict[str, Any], subject: str
) -> tuple[Dashboard, bool]:
    """Create or update a saved dashboard; a changed spec bumps its version.

    Returns the dashboard and whether it was created. Raises pydantic's
    ``ValidationError`` for an invalid spec and :class:`BadReferences` for
    evaluations or runs that aren't in the project. Doesn't commit.
    """
    spec = load_dashboard(raw)
    problems = check_references(session, project, spec)
    if problems:
        raise BadReferences(problems)
    digest = spec_hash(spec)
    stored = spec.model_dump(by_alias=True, mode="json", exclude_defaults=True)
    dashboard = get_dashboard(session, project, name)
    if dashboard is None:
        dashboard = Dashboard(
            project_id=project.id,
            name=name,
            spec=stored,
            spec_hash=digest,
            version=1,
            created_by=subject,
            updated_by=subject,
        )
        session.add(dashboard)
        session.flush()
        return dashboard, True
    if dashboard.spec_hash != digest:
        dashboard.spec, dashboard.spec_hash = stored, digest
        dashboard.version += 1
        dashboard.updated_by = subject
        dashboard.updated_at = datetime.now(UTC)
        session.flush()
    return dashboard, False


def resolve_runs(
    session: Session, project: Project, spec: DashboardSpec
) -> list[SourceRun]:
    """The latest succeeded run of each evaluation the dashboard reads.

    Any version counts: after an edit, the dashboard keeps showing the last results
    until the new version has run. Panels pinned to a run carry their own.
    """
    out = []
    found = _evaluations(session, project, spec.evaluations())
    for slug, evaluation in sorted(found.items()):
        versions = {
            v.id: v.version
            for v in session.scalars(
                select(EvaluationVersion).where(
                    EvaluationVersion.evaluation_id == evaluation.id
                )
            )
        }
        run = session.scalar(
            select(Run)
            .where(
                Run.evaluation_version_id.in_(versions),
                Run.status == JobStatus.SUCCEEDED.value,
            )
            .order_by(Run.finished_at.desc())
            .limit(1)
        )
        out.append(
            SourceRun(
                evaluation=slug,
                evaluation_version=max(versions.values(), default=0),
                run_id=run.id if run else None,
                run_version=versions.get(run.evaluation_version_id) if run else None,
                finished_at=run.finished_at if run else None,
            )
        )
    return out


def dashboards_using(
    session: Session, project: Project, evaluation: str
) -> list[DashboardUse]:
    """The project's dashboards that read ``evaluation``, by name."""
    rows = session.scalars(
        select(Dashboard)
        .where(Dashboard.project_id == project.id)
        .order_by(Dashboard.name)
    )
    used = []
    for d in rows:
        spec = stored_dashboard(d.spec)
        if spec is None:  # saved before a breaking change: its references, unchecked
            if evaluation in referenced_evaluations(d.spec):
                used.append(DashboardUse(d.name, str(d.spec.get("title") or d.name)))
        elif evaluation in spec.evaluations():
            used.append(DashboardUse(d.name, spec.title))
    return used
