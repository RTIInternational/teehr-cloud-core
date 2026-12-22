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
    VARIABLE,
    DashboardSpec,
    EvaluationSource,
    load_dashboard,
    referenced_evaluations,
    stored_dashboard,
)
from src.evaluations import EVALUATION
from src.models import (
    Dashboard,
    Dataset,
    Evaluation,
    EvaluationVersion,
    JobStatus,
    Project,
    Run,
)


def _evaluation_run(session: Session, run_id: uuid.UUID) -> Run | None:
    """The evaluation run by that id (a dashboard shows no other kind)."""
    run = session.get(Run, run_id)
    return run if run is not None and run.kind == EVALUATION else None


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
        run = _evaluation_run(session, source.run)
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


@dataclass(frozen=True)
class _Results:
    """What a run's results hold: its columns, and its levels (``grouping`` values;
    None when the evaluation doesn't stack levels)."""

    evaluation: str
    run_id: uuid.UUID
    columns: frozenset[str]
    levels: tuple[str, ...] | None


def _levels(spec: dict[str, Any]) -> tuple[str, ...] | None:
    """The ``grouping`` values a spec's results carry: ``all`` and one per set of its
    first stage's rollup or grouping sets (named by the set's last column)."""
    stages = spec.get("aggregate") or []
    first = stages[0] if stages and isinstance(stages[0], dict) else {}
    rollup = first.get("rollup") or []
    sets = (
        [rollup[:i] for i in range(len(rollup), -1, -1)]
        if rollup
        else first.get("grouping_sets")
    )
    if not sets:
        return None
    return tuple(dict.fromkeys(s[-1] if s else "all" for s in sets))


def _results(
    session: Session, project: Project, evaluation: str, run_id: uuid.UUID
) -> _Results | None:
    """A run's results: columns from its results dataset's record, levels from the
    spec version it ran (no table is read). None if either can't be found."""
    run = _evaluation_run(session, run_id)
    name = ((run.task or {}) if run else {}).get("results_dataset")
    dataset = (
        session.scalar(
            select(Dataset).where(
                Dataset.project_id == project.id, Dataset.name == name
            )
        )
        if name
        else None
    )
    if run is None or dataset is None or not dataset.columns:
        return None
    version = (
        session.get(EvaluationVersion, run.evaluation_version_id)
        if run.evaluation_version_id
        else None
    )
    columns = frozenset(c["name"] for c in dataset.columns if c.get("name"))
    levels = _levels(version.spec) if version and "grouping" in columns else None
    return _Results(evaluation, run.id, columns, levels)


def check_columns(
    session: Session, project: Project, spec: DashboardSpec, runs: list[SourceRun]
) -> list[str]:
    """Warnings for columns and levels a dashboard names that the results it would
    show don't have: a typo, a metric the evaluation doesn't compute, a level it
    doesn't make. Checked against each evaluation's latest succeeded run (or a
    panel's pinned run); an evaluation with no succeeded run isn't checked.

    A variable used where a column goes is checked by its options."""
    latest = {r.evaluation: r.run_id for r in runs if r.run_id is not None}
    cache: dict[uuid.UUID, _Results | None] = {}

    def results(evaluation: str, run_id: uuid.UUID | None) -> _Results | None:
        if run_id is None:
            return None
        if run_id not in cache:
            cache[run_id] = _results(session, project, evaluation, run_id)
        return cache[run_id]

    def names(value: str) -> list[str]:
        """The columns ``value`` stands for: itself, or a variable's options."""
        whole = VARIABLE.fullmatch(value)
        if whole is None:
            return [] if "$" in value else [value]
        variable = spec.variables.get(whole.group(1))
        return list(variable.options or []) if variable else []

    out: list[str] = []

    def check(where: str, held: _Results, wanted: list[str], what: str) -> None:
        for column in wanted:
            for name in names(column):
                if name not in held.columns:
                    out.append(
                        f"{where}: {what} {name!r} isn't a column of "
                        f"{held.evaluation!r}'s results (run {str(held.run_id)[:8]})"
                    )

    def check_levels(where: str, held: _Results, value: Any) -> None:
        if held.levels is None:
            return
        values = value if isinstance(value, list) else [value]
        for v in values:
            for level in names(v) if isinstance(v, str) else []:
                if level not in held.levels:
                    out.append(
                        f"{where}: grouping {level!r} isn't one of "
                        f"{held.evaluation!r}'s levels ({', '.join(held.levels)})"
                    )

    for name, variable in spec.variables.items():
        source = variable.from_
        held = source and results(source.evaluation, latest.get(source.evaluation))
        if source is None or held is None:
            continue
        where = f"variable {name!r}"
        check(where, held, [source.column, *source.where], "column")
        if "grouping" in source.where:
            check_levels(where, held, source.where["grouping"])

    for panel in spec.panels:
        source = panel.source
        if not isinstance(source, EvaluationSource):
            continue
        held = results(source.evaluation, source.run or latest.get(source.evaluation))
        if held is None:
            continue
        where = f"panel {panel.id!r}"
        y = panel.y if isinstance(panel.y, list) else [panel.y] if panel.y else []
        wanted = [c for c in (panel.x, panel.series, panel.color) if c] + y
        wanted += list(panel.columns or []) + list(panel.sort or {})
        wanted += list(panel.over or [])
        if panel.value is not None:
            wanted += [panel.value.column, *(panel.value.over or [])]
        check(where, held, wanted, "column")
        check(where, held, list(panel.where), "filter column")
        if "grouping" in panel.where:
            check_levels(where, held, panel.where["grouping"])
    return out
