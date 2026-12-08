"""Domain lookups: units, periods and variables visible to a project.

A project sees the public rows plus its own. A name is defined once across both,
so a lookup in a project's scope is never ambiguous.
"""

import uuid

import pyarrow.compute as pc
from sqlalchemy import or_, select
from sqlalchemy.orm import Session

from src.models import Period, Unit, Variable

DomainModel = type[Unit] | type[Period] | type[Variable]


def key_column(model: DomainModel):
    return model.symbol if model is Unit else model.name


def visible(model: DomainModel, project_id: uuid.UUID | None):
    """Rows visible in a scope: public, plus the project's own."""
    scope = model.project_id.is_(None)
    if project_id is not None:
        scope = or_(scope, model.project_id == project_id)
    return select(model).where(scope)


def lookup(session: Session, model, name: str, project_id: uuid.UUID | None):
    """The row named ``name`` in a scope; a unit also by any of its aliases (ADR-0005:
    CF/UDUNITS spellings are accepted wherever a unit is given)."""
    found = session.scalar(visible(model, project_id).where(key_column(model) == name))
    if found is None and model is Unit and name:
        for unit in session.scalars(visible(Unit, project_id)):
            if name in (unit.aliases or ()):
                return unit
    return found


def unit_symbol(
    session: Session, name: str, project_id: uuid.UUID | None
) -> str | None:
    """The symbol of the unit ``name`` (a symbol or an alias), or None if unknown."""
    unit = lookup(session, Unit, name, project_id)
    return unit.symbol if unit is not None else None


def unit_names_taken(
    session: Session, names: list[str], project_id: uuid.UUID | None
) -> list[str]:
    """Which of a new unit's ``names`` (its symbol and aliases) already name a unit
    where it would be visible, by symbol or alias: for a project unit, in public or
    that project; for a public unit, anywhere."""
    query = select(Unit)
    if project_id is not None:
        query = query.where(
            or_(Unit.project_id.is_(None), Unit.project_id == project_id)
        )
    known: set[str] = set()
    for unit in session.scalars(query):
        known.add(unit.symbol)
        known.update(unit.aliases or ())
    return sorted(set(names) & known)


def taken(session: Session, model, name: str, project_id: uuid.UUID | None) -> bool:
    """Whether ``name`` is already defined where a new row would be visible: for
    a project row, in public or that project; for a public row, anywhere."""
    query = select(model.id).where(key_column(model) == name)
    if project_id is not None:
        query = query.where(
            or_(model.project_id.is_(None), model.project_id == project_id)
        )
    return session.scalar(query.limit(1)) is not None


def convert(values, source: Unit, target: Unit):
    """Values in ``source`` as ``target`` (same dimension), through SI:
    ``si = v * to_si + offset`` (ADR-0005)."""
    if source.symbol == target.symbol:
        return values
    si = pc.add(pc.multiply(values, source.to_si), source.offset)
    return pc.divide(pc.subtract(si, target.offset), target.to_si)
